//! Reconcile and finalize detached engine runs (`mrsm reconcile runs`, `mrsm abandon run <id>`).
//!
//! An engine run whose owning process crashed (`SIGKILL`, OOM, container restart) can leave a row
//! in `mrsm_engine_runs` with `finished IS NULL`. That open run blocks operations such as
//! `mrsm rename pipe` and keeps the run-history API reporting the run as `running`.
//!
//! [`reconcile_runs`] finalizes a run only after proving its owner is gone:
//!
//! 1. **Same host + dead PID** (`mrsm:<host>:<pid>` matching this host, OS reports `ESRCH`):
//!    provably dead immediately. Lingering pipe leases held by that dead holder are also released.
//! 2. **Other host or non-process holder** (e.g., a job name, another container hostname, or a
//!    production database restored onto a different host): provably detached only when **no** live
//!    run-admission lease exists, **no** live pipe lease is held by `run.holder` on any of the
//!    run's pipes, **and** the run's last observed activity (`started`, node timestamps, or events)
//!    is older than `stale_after` (default 10 minutes).
//!
//! Live runs — or runs whose liveness cannot be proven — are never finalized.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use meerschaum_connector::ConnectorError;
use meerschaum_core::holder::{
    HolderProcess, PidStatus, holder_process, host_name, local_pid_status,
};
use meerschaum_core::{Map, Pipe};
use serde::{Deserialize, Serialize};

use crate::engine::EngineConfig;
use crate::instance_state::{InstanceState, run_from_doc};
use crate::node::PipeRef;
use crate::read::EngineReader;
use crate::registry::ConnectorRegistry;
use crate::runs::{EnginePipe, NodeStatus, RunRecord, RunRow};
use crate::state::StateWriter;

/// Default inactivity threshold before a non-local run with zero live leases is considered
/// detached (twice the 300-second run-admission lease TTL).
pub const DEFAULT_STALE_AFTER: Duration = Duration::from_secs(600);

/// Internal lease metric acquired by [`crate::Engine`] for caller-supplied run IDs.
pub const ADMISSION_LEASE_METRIC: &str = "engine_run_admission";

/// Deterministic lease holder used by `RunAdmission` (at most 256 bytes so SQL lease columns accept
/// it) so a dead local process's admission lease can be released cleanly on abandonment.
pub(crate) fn admission_lease_holder(process_holder: &str, run_id: &str) -> String {
    let raw = format!("admission:{process_holder}:{run_id}");
    if raw.len() <= 256 {
        raw
    } else {
        use sha2::{Digest, Sha256};
        let digest: String = Sha256::digest(raw.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        format!("admission:{digest}")
    }
}

/// Options for [`reconcile_runs`].
#[derive(Debug, Clone)]
pub struct ReconcileOptions {
    /// Specific run IDs to evaluate. When empty, all unfinished runs on the home instance are
    /// inspected.
    pub run_ids: Vec<String>,
    /// Preview only: assess liveness and report what would change without mutating engine state
    /// or releasing leases.
    pub dry_run: bool,
    /// Minimum idle duration since the run's last observed activity before a non-local or
    /// non-process holder with no live leases may be finalized.
    pub stale_after: Duration,
    /// Optional caller-provided reason appended to the abandonment message.
    pub reason: Option<String>,
}

impl Default for ReconcileOptions {
    fn default() -> Self {
        Self {
            run_ids: Vec::new(),
            dry_run: false,
            stale_after: DEFAULT_STALE_AFTER,
            reason: None,
        }
    }
}

/// Action taken (or planned, on `--dry`) for one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileAction {
    /// Detached run was finalized with a finish timestamp and failure status.
    Finalized,
    /// Dry run: detached run would be finalized.
    WouldFinalize,
    /// Run's owner is live or cannot be proven dead; left untouched.
    RefusedLive,
    /// Run already has a finish timestamp; nothing to do.
    SkippedAlreadyFinished,
    /// Requested run ID does not exist on this instance.
    NotFound,
    /// Evaluating or updating the run failed; fail closed.
    Error,
}

/// Evidence collected when checking whether an unfinished run's owner is alive or gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunLiveness {
    /// Holder names this host and the OS confirmed the PID does not exist (`ESRCH`).
    DeadLocalPid {
        /// Local hostname recorded in the holder string.
        host: String,
        /// Dead process ID.
        pid: u32,
    },
    /// Non-local or non-process holder has no live leases and no recent activity.
    DetachedStale {
        /// Recorded holder string.
        holder: String,
        /// Seconds elapsed since the run's latest recorded activity.
        idle_seconds: i64,
    },
    /// Holder names this host and the process is still alive.
    LiveLocalPid {
        /// Local hostname recorded in the holder string.
        host: String,
        /// Live process ID.
        pid: u32,
    },
    /// A live run-admission or per-pipe lease was observed for this run.
    LiveLease {
        /// Human-readable description of the active lease.
        detail: String,
    },
    /// Non-local or non-process holder has no live lease yet, but recent activity is within
    /// `stale_after`.
    RecentActivity {
        /// Recorded holder string.
        holder: String,
        /// Seconds elapsed since the run's latest recorded activity.
        idle_seconds: i64,
        /// Required idle threshold in seconds.
        stale_after_seconds: i64,
    },
    /// Owner liveness could not be proven (for example, lease inspection is unsupported or an
    /// instance is unreachable).
    Unprovable {
        /// Why liveness could not be proven.
        reason: String,
    },
}

impl RunLiveness {
    /// Whether the evidence proves the run's owner is gone and finalization is safe.
    pub fn is_provably_dead(&self) -> bool {
        matches!(
            self,
            RunLiveness::DeadLocalPid { .. } | RunLiveness::DetachedStale { .. }
        )
    }

    /// Concise human-readable explanation of the liveness verdict.
    pub fn summary(&self) -> String {
        match self {
            RunLiveness::DeadLocalPid { host, pid } => {
                format!("owner process {pid} on host '{host}' is no longer running")
            }
            RunLiveness::DetachedStale {
                holder,
                idle_seconds,
            } => format!(
                "no live leases remain for holder '{holder}' and no activity was recorded for {idle_seconds}s"
            ),
            RunLiveness::LiveLocalPid { host, pid } => {
                format!("owner process {pid} on host '{host}' is still running")
            }
            RunLiveness::LiveLease { detail } => detail.clone(),
            RunLiveness::RecentActivity {
                holder,
                idle_seconds,
                stale_after_seconds,
            } => format!(
                "holder '{holder}' had activity {idle_seconds}s ago (below stale threshold {stale_after_seconds}s)"
            ),
            RunLiveness::Unprovable { reason } => reason.clone(),
        }
    }
}

/// Outcome for one run inspected by [`reconcile_runs`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileRunOutcome {
    /// Run ID.
    pub run_id: String,
    /// Recorded holder string (empty when the run was not found).
    pub holder: String,
    /// When the run started (`None` when not found).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started: Option<DateTime<Utc>>,
    /// What happened (or would happen on `--dry`).
    pub action: ReconcileAction,
    /// Liveness verdict, when evaluated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub liveness: Option<RunLiveness>,
    /// Finish timestamp written (or proposed on `--dry`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished: Option<DateTime<Utc>>,
    /// Number of unfinished node rows marked failed (or that would be marked failed on `--dry`).
    pub nodes_updated: usize,
    /// Number of lingering dead-holder pipe leases released.
    pub leases_released: usize,
    /// Explanation of the outcome.
    pub message: String,
}

/// Report returned by [`reconcile_runs`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    /// Whether this was a dry-run preview.
    pub dry_run: bool,
    /// Home instance inspected.
    pub instance: String,
    /// Per-run outcomes.
    pub runs: Vec<ReconcileRunOutcome>,
}

impl ReconcileReport {
    /// Number of runs actually finalized.
    pub fn finalized_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|r| r.action == ReconcileAction::Finalized)
            .count()
    }

    /// Number of runs that would be finalized on a dry run.
    pub fn would_finalize_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|r| r.action == ReconcileAction::WouldFinalize)
            .count()
    }

    /// Number of runs refused because their owner is live or unprovable.
    pub fn refused_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|r| r.action == ReconcileAction::RefusedLive)
            .count()
    }

    /// Number of runs that failed with an error or were not found.
    pub fn error_count(&self) -> usize {
        self.runs
            .iter()
            .filter(|r| matches!(r.action, ReconcileAction::Error | ReconcileAction::NotFound))
            .count()
    }
}

fn pipe_from_ref_on(pipe_ref: &PipeRef, instance_override: Option<&str>) -> Option<Pipe> {
    let parts = pipe_ref.parts();
    Pipe::builder(parts.connector_keys, parts.metric_key)
        .location(parts.location_key)
        .instance(instance_override.unwrap_or(parts.instance_keys))
        .build()
        .ok()
}

fn admission_pipe(home_instance: &str, run_id: &str) -> Option<Pipe> {
    Pipe::builder("mrsm", ADMISSION_LEASE_METRIC)
        .location(Some(run_id))
        .instance(home_instance)
        .build()
        .ok()
}

fn run_pipe_refs(record: &RunRecord) -> Vec<PipeRef> {
    let mut seen = BTreeSet::new();
    for node in &record.nodes {
        seen.insert(node.pipe_ref.clone());
    }
    for target in &record.run.targets {
        seen.insert(target.clone());
    }
    seen.into_iter().collect()
}

fn last_activity_time(record: &RunRecord, last_event: Option<DateTime<Utc>>) -> DateTime<Utc> {
    let mut latest = record.run.started;
    for node in &record.nodes {
        if let Some(t) = node.started
            && t > latest
        {
            latest = t;
        }
        if let Some(t) = node.finished
            && t > latest
        {
            latest = t;
        }
    }
    if let Some(t) = last_event
        && t > latest
    {
        latest = t;
    }
    latest
}

fn unfinished_node_count(record: &RunRecord) -> usize {
    record
        .nodes
        .iter()
        .filter(|n| n.finished.is_none() && n.status == NodeStatus::Pending)
        .count()
}

fn abandonment_message(
    existing: Option<&str>,
    liveness: &RunLiveness,
    caller_reason: Option<&str>,
) -> String {
    let mut line = format!("Abandoned: {}.", liveness.summary());
    if let Some(reason) = caller_reason.map(str::trim).filter(|s| !s.is_empty()) {
        line.push_str(&format!(" ({reason})"));
    }
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(prev) => format!("{prev}\n{line}"),
        None => line,
    }
}

/// Assess whether an unfinished run's owning process is provably gone.
///
/// This function is strictly read-only and never mutates leases or engine state.
pub async fn assess_run_liveness(
    record: &RunRecord,
    last_event_ts: Option<DateTime<Utc>>,
    registry: &dyn ConnectorRegistry,
    home_instance: &str,
    stale_after: Duration,
    now: DateTime<Utc>,
) -> Result<RunLiveness, String> {
    let holder = &record.run.holder;

    // 1. Same-host process check: authoritative when the OS confirms alive or dead.
    if let HolderProcess::Local(pid) = holder_process(holder) {
        let host = host_name().unwrap_or("localhost").to_string();
        match local_pid_status(pid) {
            PidStatus::Alive => return Ok(RunLiveness::LiveLocalPid { host, pid }),
            PidStatus::Dead => return Ok(RunLiveness::DeadLocalPid { host, pid }),
            PidStatus::Unknown => {}
        }
    }

    // 2. Non-local / non-process / unknown-PID holder: prove no live leases exist AND activity is
    //    older than `stale_after`.
    let home_conn = registry
        .instance(home_instance)
        .map_err(|e| format!("cannot reach instance '{home_instance}': {e}"))?;

    let Some(admit) = admission_pipe(home_instance, &record.run.run_id) else {
        return Ok(RunLiveness::Unprovable {
            reason: format!(
                "cannot construct admission lease reference for run '{}'",
                record.run.run_id
            ),
        });
    };
    match home_conn.has_live_pipe_lease(&admit, None).await {
        Ok(true) => {
            return Ok(RunLiveness::LiveLease {
                detail: format!(
                    "run admission lease for '{}' is still active",
                    record.run.run_id
                ),
            });
        }
        Ok(false) => {}
        Err(ConnectorError::NotImplemented(_)) => {
            return Ok(RunLiveness::Unprovable {
                reason: format!(
                    "instance '{home_instance}' does not support lease inspection to verify non-local holder '{holder}'"
                ),
            });
        }
        Err(e) => {
            return Err(format!(
                "cannot inspect run admission lease for '{}': {e}",
                record.run.run_id
            ));
        }
    }

    let lease_holder = (!holder.is_empty()).then_some(holder.as_str());
    for pipe_ref in run_pipe_refs(record) {
        // Resolve against the pipe's recorded instance when explicitly registered in `registry`;
        // otherwise fall back to `home_conn` so aliased restores (`-i sql:restore`) and API
        // instances (`-i api:main`, whose rows carry the server's backing label) check leases on
        // the exact instance being reconciled without touching unrelated configured databases.
        let (conn, pipe) = match registry.instance(pipe_ref.instance_keys()) {
            Ok(c) => {
                let Some(p) = pipe_from_ref_on(&pipe_ref, None) else {
                    return Ok(RunLiveness::Unprovable {
                        reason: format!(
                            "cannot parse pipe reference '{}' to verify leases",
                            pipe_ref.as_str()
                        ),
                    });
                };
                (c, p)
            }
            Err(_) => {
                let Some(p) = pipe_from_ref_on(&pipe_ref, Some(home_instance)) else {
                    return Ok(RunLiveness::Unprovable {
                        reason: format!(
                            "cannot parse pipe reference '{}' to verify leases",
                            pipe_ref.as_str()
                        ),
                    });
                };
                (home_conn.clone(), p)
            }
        };
        match conn.has_live_pipe_lease(&pipe, lease_holder).await {
            Ok(true) => {
                let detail = match lease_holder {
                    Some(h) => format!("pipe lease on {} is still held by '{h}'", pipe_ref.label()),
                    None => format!("pipe lease on {} is still active", pipe_ref.label()),
                };
                return Ok(RunLiveness::LiveLease { detail });
            }
            Ok(false) => {}
            Err(ConnectorError::NotImplemented(_)) => {
                return Ok(RunLiveness::Unprovable {
                    reason: format!(
                        "instance '{}' does not support lease inspection for {}",
                        pipe_ref.instance_keys(),
                        pipe_ref.label()
                    ),
                });
            }
            Err(e) => {
                return Err(format!("cannot inspect lease on {}: {e}", pipe_ref.label()));
            }
        }
    }

    let latest = last_activity_time(record, last_event_ts);
    let idle_seconds = (now - latest).num_seconds().max(0);
    let stale_after_seconds = i64::try_from(stale_after.as_secs()).unwrap_or(i64::MAX);
    if idle_seconds < stale_after_seconds {
        return Ok(RunLiveness::RecentActivity {
            holder: holder.clone(),
            idle_seconds,
            stale_after_seconds,
        });
    }

    Ok(RunLiveness::DetachedStale {
        holder: holder.clone(),
        idle_seconds,
    })
}

async fn load_unfinished_runs(state: &InstanceState) -> Result<Vec<RunRow>, String> {
    let rows = state
        .read_rows(state.home(), EnginePipe::Runs, Map::new(), None)
        .await
        .map_err(|e| format!("cannot read engine runs on '{}': {e}", state.home()))?;
    let mut unfinished: Vec<RunRow> = rows
        .iter()
        .filter_map(run_from_doc)
        .filter(|run| run.finished.is_none())
        .collect();
    unfinished.sort_by(|a, b| {
        a.started
            .cmp(&b.started)
            .then_with(|| a.run_id.cmp(&b.run_id))
    });
    Ok(unfinished)
}

async fn latest_event_timestamp(
    reader: &EngineReader,
    run_id: &str,
) -> Result<Option<DateTime<Utc>>, String> {
    reader
        .events_after(run_id, None)
        .await
        .map(|events| events.into_iter().map(|e| e.ts).max())
        .map_err(|e| format!("cannot read events for run '{run_id}': {e}"))
}

async fn release_dead_holder_leases(
    record: &RunRecord,
    registry: &dyn ConnectorRegistry,
    home_instance: &str,
) -> usize {
    let holder = &record.run.holder;
    if holder.is_empty() {
        return 0;
    }
    let mut released = 0usize;
    let home_conn = registry.instance(home_instance).ok();
    if let Some(conn) = &home_conn
        && let Some(admit) = admission_pipe(home_instance, &record.run.run_id)
    {
        let admit_holder = admission_lease_holder(holder, &record.run.run_id);
        if matches!(
            conn.release_pipe_lease(&admit, &admit_holder).await,
            Ok(true)
        ) {
            released += 1;
        }
    }
    for pipe_ref in run_pipe_refs(record) {
        let (conn, pipe) = match registry.instance(pipe_ref.instance_keys()) {
            Ok(c) => {
                let Some(p) = pipe_from_ref_on(&pipe_ref, None) else {
                    continue;
                };
                (c, p)
            }
            Err(_) => {
                let Some(c) = home_conn.clone() else {
                    continue;
                };
                let Some(p) = pipe_from_ref_on(&pipe_ref, Some(home_instance)) else {
                    continue;
                };
                (c, p)
            }
        };
        if matches!(conn.release_pipe_lease(&pipe, holder).await, Ok(true)) {
            released += 1;
        }
    }
    released
}

/// Inspect unfinished runs on `config.home_instance` and finalize those whose owner is provably
/// dead (or report what would change when `opts.dry_run` is `true`).
pub async fn reconcile_runs(
    registry: Arc<dyn ConnectorRegistry>,
    config: EngineConfig,
    opts: &ReconcileOptions,
) -> Result<ReconcileReport, String> {
    let home = config.home_instance.clone();
    let state = InstanceState::new(registry.clone(), &home);
    let reader = EngineReader::new(registry.clone(), config.clone());
    let now = Utc::now();

    let target_ids: Vec<String> = if opts.run_ids.is_empty() {
        load_unfinished_runs(&state)
            .await?
            .into_iter()
            .map(|r| r.run_id)
            .collect()
    } else {
        let mut deduped = Vec::new();
        let mut seen = BTreeSet::new();
        for id in &opts.run_ids {
            if seen.insert(id.clone()) {
                deduped.push(id.clone());
            }
        }
        deduped
    };

    let home_conn = registry
        .instance(&home)
        .map_err(|e| format!("cannot reach instance '{home}': {e}"))?;

    let mut outcomes = Vec::with_capacity(target_ids.len());
    for run_id in target_ids {
        let record = match state.load_run(&run_id).await {
            Ok(Some(rec)) => rec,
            Ok(None) => {
                outcomes.push(ReconcileRunOutcome {
                    run_id: run_id.clone(),
                    holder: String::new(),
                    started: None,
                    action: ReconcileAction::NotFound,
                    liveness: None,
                    finished: None,
                    nodes_updated: 0,
                    leases_released: 0,
                    message: format!("Run '{run_id}' was not found on '{home}'."),
                });
                continue;
            }
            Err(e) => {
                outcomes.push(ReconcileRunOutcome {
                    run_id: run_id.clone(),
                    holder: String::new(),
                    started: None,
                    action: ReconcileAction::Error,
                    liveness: None,
                    finished: None,
                    nodes_updated: 0,
                    leases_released: 0,
                    message: format!("Cannot read run '{run_id}': {e}"),
                });
                continue;
            }
        };

        if let Some(finished) = record.run.finished {
            outcomes.push(ReconcileRunOutcome {
                run_id,
                holder: record.run.holder.clone(),
                started: Some(record.run.started),
                action: ReconcileAction::SkippedAlreadyFinished,
                liveness: None,
                finished: Some(finished),
                nodes_updated: 0,
                leases_released: 0,
                message: "Run already has a finish timestamp.".into(),
            });
            continue;
        }

        let last_event = match latest_event_timestamp(&reader, &run_id).await {
            Ok(ts) => ts,
            Err(err) => {
                outcomes.push(ReconcileRunOutcome {
                    run_id,
                    holder: record.run.holder.clone(),
                    started: Some(record.run.started),
                    action: ReconcileAction::Error,
                    liveness: None,
                    finished: None,
                    nodes_updated: 0,
                    leases_released: 0,
                    message: err,
                });
                continue;
            }
        };
        let liveness = match assess_run_liveness(
            &record,
            last_event,
            registry.as_ref(),
            &home,
            opts.stale_after,
            now,
        )
        .await
        {
            Ok(v) => v,
            Err(err) => {
                outcomes.push(ReconcileRunOutcome {
                    run_id,
                    holder: record.run.holder.clone(),
                    started: Some(record.run.started),
                    action: ReconcileAction::Error,
                    liveness: None,
                    finished: None,
                    nodes_updated: 0,
                    leases_released: 0,
                    message: err,
                });
                continue;
            }
        };

        if !liveness.is_provably_dead() {
            let reason = liveness.summary();
            outcomes.push(ReconcileRunOutcome {
                run_id,
                holder: record.run.holder.clone(),
                started: Some(record.run.started),
                action: ReconcileAction::RefusedLive,
                liveness: Some(liveness),
                finished: None,
                nodes_updated: 0,
                leases_released: 0,
                message: format!("Refused to finalize live or unprovable run: {reason}."),
            });
            continue;
        }

        let abandon_msg = abandonment_message(
            record.run.message.as_deref(),
            &liveness,
            opts.reason.as_deref(),
        );
        let pending_nodes = unfinished_node_count(&record);

        if opts.dry_run {
            outcomes.push(ReconcileRunOutcome {
                run_id,
                holder: record.run.holder.clone(),
                started: Some(record.run.started),
                action: ReconcileAction::WouldFinalize,
                liveness: Some(liveness),
                finished: Some(now),
                nodes_updated: pending_nodes,
                leases_released: 0,
                message: abandon_msg,
            });
            continue;
        }

        let native_result = home_conn
            .finalize_detached_engine_run(&home, &run_id, now, &abandon_msg)
            .await;

        let (finalized, nodes_updated) = match native_result {
            Ok(Some((false, _))) => {
                outcomes.push(ReconcileRunOutcome {
                    run_id,
                    holder: record.run.holder.clone(),
                    started: Some(record.run.started),
                    action: ReconcileAction::SkippedAlreadyFinished,
                    liveness: Some(liveness),
                    finished: None,
                    nodes_updated: 0,
                    leases_released: 0,
                    message: "Run was finalized concurrently before update.".into(),
                });
                continue;
            }
            Ok(Some((true, nodes_updated))) => (true, nodes_updated),
            Ok(None) => {
                // Non-SQL backend fallback: persist the updated RunRecord via StateWriter.
                let mut updated = record.clone();
                updated.run.finished = Some(now);
                updated.run.success = Some(false);
                updated.run.message = Some(abandon_msg.clone());
                let mut count = 0usize;
                for node in &mut updated.nodes {
                    if node.finished.is_none() && node.status == NodeStatus::Pending {
                        node.status = NodeStatus::Failed;
                        node.finished = Some(now);
                        if node.message.is_none() {
                            node.message = Some(abandon_msg.clone());
                        }
                        count += 1;
                    }
                }
                match state.record_run(&updated).await {
                    Ok(()) => (true, count),
                    Err(e) => {
                        let message = format!("Failed to finalize run '{run_id}': {e}");
                        outcomes.push(ReconcileRunOutcome {
                            run_id,
                            holder: record.run.holder.clone(),
                            started: Some(record.run.started),
                            action: ReconcileAction::Error,
                            liveness: Some(liveness),
                            finished: None,
                            nodes_updated: 0,
                            leases_released: 0,
                            message,
                        });
                        continue;
                    }
                }
            }
            Err(e) => {
                let message = format!("Failed to finalize run '{run_id}': {e}");
                outcomes.push(ReconcileRunOutcome {
                    run_id,
                    holder: record.run.holder.clone(),
                    started: Some(record.run.started),
                    action: ReconcileAction::Error,
                    liveness: Some(liveness),
                    finished: None,
                    nodes_updated: 0,
                    leases_released: 0,
                    message,
                });
                continue;
            }
        };

        let leases_released = if finalized {
            release_dead_holder_leases(&record, registry.as_ref(), &home).await
        } else {
            0
        };

        outcomes.push(ReconcileRunOutcome {
            run_id,
            holder: record.run.holder.clone(),
            started: Some(record.run.started),
            action: ReconcileAction::Finalized,
            liveness: Some(liveness),
            finished: Some(now),
            nodes_updated,
            leases_released,
            message: abandon_msg,
        });
    }

    Ok(ReconcileReport {
        dry_run: opts.dry_run,
        instance: home,
        runs: outcomes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::Action;
    use crate::runs::NodeRow;

    fn sample_record(run_id: &str, holder: &str, started: DateTime<Utc>) -> RunRecord {
        let pipe_ref = PipeRef::from_string("sql:main|sql:src|readings|None");
        RunRecord {
            run: RunRow {
                run_id: run_id.to_string(),
                started,
                finished: None,
                success: None,
                message: None,
                targets: vec![pipe_ref.clone()],
                workers: 1,
                num_nodes: 1,
                resumed_from: None,
                holder: holder.to_string(),
                selection: None,
            },
            nodes: vec![NodeRow::new(run_id, &pipe_ref, Action::Root, "root")],
        }
    }

    #[test]
    fn abandonment_message_preserves_existing_text() {
        let liveness = RunLiveness::DeadLocalPid {
            host: "box".into(),
            pid: 99999,
        };
        let msg = abandonment_message(Some("partial warning"), &liveness, Some("cutover prep"));
        assert!(msg.starts_with("partial warning\nAbandoned: owner process 99999"));
        assert!(msg.ends_with("(cutover prep)"));
    }

    #[test]
    fn liveness_dead_classification_is_strict() {
        assert!(
            RunLiveness::DeadLocalPid {
                host: "h".into(),
                pid: 1
            }
            .is_provably_dead()
        );
        assert!(
            RunLiveness::DetachedStale {
                holder: "mrsm:other:1".into(),
                idle_seconds: 900
            }
            .is_provably_dead()
        );
        assert!(
            !RunLiveness::LiveLocalPid {
                host: "h".into(),
                pid: 1
            }
            .is_provably_dead()
        );
        assert!(
            !RunLiveness::LiveLease {
                detail: "active".into()
            }
            .is_provably_dead()
        );
        assert!(
            !RunLiveness::RecentActivity {
                holder: "mrsm:other:1".into(),
                idle_seconds: 10,
                stale_after_seconds: 600
            }
            .is_provably_dead()
        );
        assert!(
            !RunLiveness::Unprovable {
                reason: "no lease support".into()
            }
            .is_provably_dead()
        );
    }

    #[tokio::test]
    async fn assess_run_liveness_refuses_current_live_process() {
        let holder = meerschaum_core::holder::process_holder();
        let rec = sample_record("run-live", &holder, Utc::now() - chrono::TimeDelta::days(3));
        let registry = crate::registry::StaticRegistry::new();
        let verdict = assess_run_liveness(
            &rec,
            None,
            &registry,
            "sql:main",
            Duration::from_secs(1),
            Utc::now(),
        )
        .await
        .unwrap();
        assert!(!verdict.is_provably_dead(), "{verdict:?}");
        assert!(matches!(verdict, RunLiveness::LiveLocalPid { .. }));
    }

    #[test]
    fn run_pipe_refs_deduplicates_nodes_and_targets() {
        let rec = sample_record("r1", "mrsm:box:1", Utc::now());
        assert_eq!(run_pipe_refs(&rec).len(), 1);
        assert_eq!(unfinished_node_count(&rec), 1);
    }
}
