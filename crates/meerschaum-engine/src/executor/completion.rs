//! Handle completed attempts in batches, including retries, sync status and newly ready children.

use super::Dispatcher;
use super::attempt::TaskOutput;
use super::contract::{RetryPolicy, SyncExecutor};
use super::leasing::LeaseSource;
use crate::events::EventKind;
use crate::node::PipeRef;
use crate::plan::{Action, ParentState};
use crate::runs::NodeStatus;
use crate::state::{StateSource, StateWriter};
use meerschaum_core::success::SyncResult;
use std::collections::HashSet;
use std::time::Duration;
use tokio::task::JoinSet;

impl<S, E, L> Dispatcher<'_, '_, S, E, L>
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    /// Record a node's final sync outcome in its pipe's sync status (C2, [`crate::status`]).
    pub(super) fn record_status(
        &self,
        r: &PipeRef,
        result: &SyncResult,
        elapsed: Option<Duration>,
    ) {
        let mut outcome = crate::status::outcome_of(result, !self.flat);
        if outcome.duration_seconds.is_none() {
            outcome.duration_seconds = elapsed.map(|d| d.as_secs_f64());
        }
        outcome.run_id = Some(self.emitter.run_id().to_string());
        if let Some(row) = self.rows.get(r) {
            outcome = outcome.with_registration(row.registration_id.clone());
            outcome.attempts = row.attempts.max(1);
            outcome.chunks = row.num_chunks as u64;
            if let (Some(started), Some(finished)) = (row.started, row.finished) {
                // Final timing includes earlier attempts and retry backoff.
                outcome.duration_seconds = Some(
                    (finished - started).num_microseconds().unwrap_or(0).max(0) as f64
                        / 1_000_000.0,
                );
            }
        }
        self.ctx.state.record_sync_status(r, outcome);
    }

    pub(super) fn finish(&mut self, r: &PipeRef, status: NodeStatus, message: Option<String>) {
        self.outcome.insert(
            r.clone(),
            match status {
                NodeStatus::Succeeded => ParentState::Succeeded,
                NodeStatus::Failed | NodeStatus::UpstreamFailed => ParentState::Failed,
                _ => ParentState::Idle,
            },
        );
        if let Some(row) = self.rows.get_mut(r) {
            row.status = status;
            if message.is_some() {
                row.message = message;
            }
        }
        for c in self.children.get(r).cloned().unwrap_or_default() {
            if let Some(d) = self.indegree.get_mut(&c) {
                *d -= 1;
                if *d == 0 {
                    self.newly_ready.push(c);
                }
            }
        }
    }
}

/// Combine an early pass's result with the next pass's.
fn merge_results(first: SyncResult, second: SyncResult) -> SyncResult {
    let mut out = second;
    out.inserted += first.inserted;
    out.updated += first.updated;
    out.upserted += first.upserted;
    out.deleted += first.deleted;
    let mut intervals = first.changed_intervals;
    intervals.append(&mut out.changed_intervals);
    out.changed_intervals = intervals;
    out.duration = match (first.duration, out.duration) {
        (Some(a), Some(b)) => Some(a + b),
        (a, b) => a.or(b),
    };
    out.begin = first.begin.or(out.begin);
    out
}

pub(super) async fn handle_finished<S, E, L>(
    d: &mut Dispatcher<'_, '_, S, E, L>,
    joined: Result<TaskOutput, tokio::task::JoinError>,
    join: &mut JoinSet<TaskOutput>,
    resolved: &mut HashSet<PipeRef>,
    ready: &mut Vec<PipeRef>,
) where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    let ctx = d.ctx;
    let options = d.options;
    // Take every node that finished by now: they share one scheduling pass and one write.
    let mut finished = vec![joined];
    while let Some(joined) = join.try_join_next() {
        finished.push(joined);
    }
    for joined in finished {
        let output = match joined {
            Ok(o) => o,
            Err(e) => {
                // A panicking executor: the node is unknown here, so record a run warning.
                d.state_warnings.push(format!("a sync task panicked: {e}"));
                continue;
            }
        };
        match output {
            TaskOutput::Retry(r) => {
                if options.plan_authority.is_some() {
                    resolved.remove(&r);
                }
                ready.push(r);
            }
            TaskOutput::Done {
                early: true,
                pipe_ref: r,
                result,
                started,
                ..
            } => {
                d.early_running.remove(&r);
                let node = d.early_plans.remove(&r);
                if let Some(row) = d.rows.get_mut(&r) {
                    row.started.get_or_insert(started);
                }
                let result = match result.success {
                    true => match ctx.executor.before_cursor_advance(&r) {
                        Ok(()) => result,
                        Err(e) => SyncResult::new(false, e),
                    },
                    false => result,
                };
                match (result.success, node) {
                    (true, Some(node)) => {
                        d.write_cursors(&node).await;
                        d.cached.invalidate(&r);
                        let merged = match d.early.remove(&r) {
                            Some(prev) => merge_results(prev, result),
                            None => result,
                        };
                        d.early.insert(r, merged);
                    }
                    (false, _) => {
                        // The final pass retries everything the early pass left unconsumed.
                        d.state_warnings.push(format!(
                            "{}: an early chunk-pipelined pass failed: {}",
                            r.label(),
                            result.message
                        ));
                    }
                    _ => {}
                }
                ready.append(&mut d.newly_ready);
            }
            TaskOutput::Done {
                pipe_ref: r,
                attempt,
                result,
                started,
                finished,
                elapsed,
                contended,
                issued_batch,
                ..
            } => {
                d.progress.finish(&r);
                // Between the data commit and the cursor advance (§14 crash injection).
                let result = match result.success {
                    true => match ctx.executor.before_cursor_advance(&r) {
                        Ok(()) => result,
                        Err(e) if issued_batch => {
                            let mut partial = result;
                            partial.success = false;
                            partial.message = e;
                            partial
                        }
                        Err(e) => {
                            let mut failed = SyncResult::new(false, e);
                            failed.duration = result.duration;
                            failed
                        }
                    },
                    false => result,
                };
                let result = match (result.success, d.early.remove(&r)) {
                    (true, Some(prev)) => merge_results(prev, result),
                    (_, Some(prev)) => {
                        d.early.insert(r.clone(), prev);
                        result
                    }
                    _ => result,
                };
                if let Some(row) = d.rows.get_mut(&r) {
                    row.attempts = attempt;
                    row.started.get_or_insert(started);
                    row.finished = Some(finished);
                    row.message = Some(result.message.clone());
                    if issued_batch && !result.success {
                        row.inserted = result.inserted;
                        row.updated = result.updated;
                        row.upserted = result.upserted;
                        row.deleted = result.deleted;
                    }
                }
                if result.success {
                    if let Some(row) = d.rows.get_mut(&r) {
                        row.duration_seconds =
                            Some(result.duration.unwrap_or(elapsed).as_secs_f64());
                        row.inserted = result.inserted;
                        row.updated = result.updated;
                        row.upserted = result.upserted;
                        row.deleted = result.deleted;
                    }
                    d.on_success(&r, &result).await;
                    d.record_status(&r, &result, Some(elapsed));
                    d.finish(&r, NodeStatus::Succeeded, None);
                } else if !issued_batch && meerschaum_core::access::is_lock_refusal(&result.message)
                {
                    // Locked after the plan was made (`parameters['locks']`): not a failure
                    // and never retried; children use its current data.
                    if let Some(row) = d.rows.get_mut(&r) {
                        row.action = Action::Locked;
                        row.reason = result.message.clone();
                    }
                    d.emitter.emit(
                        Some(&r),
                        EventKind::NodeSkipped {
                            reason: result.message.clone(),
                        },
                    );
                    d.finish(&r, NodeStatus::Locked, Some(result.message.clone()));
                } else {
                    let policy = ctx
                        .graph
                        .node(&r)
                        .map(|n| RetryPolicy::from_parameters(&n.record.parameters))
                        .unwrap_or_default();
                    let will_retry = !issued_batch && attempt <= policy.max;
                    d.emitter.emit(
                        Some(&r),
                        EventKind::NodeFailed {
                            error: result.message.clone(),
                            traceback: None,
                            attempt,
                            will_retry,
                        },
                    );
                    if will_retry {
                        let backoff = policy.backoff;
                        join.spawn(async move {
                            tokio::time::sleep(backoff).await;
                            TaskOutput::Retry(r)
                        });
                    } else {
                        // A lease held by another process: that process is syncing the pipe
                        // and records its own outcome; this attempt synced nothing.
                        if !contended {
                            d.record_status(&r, &result, Some(elapsed));
                        }
                        d.finish(&r, NodeStatus::Failed, Some(result.message.clone()));
                    }
                }
                ready.append(&mut d.newly_ready);
            }
        }
    }
}
