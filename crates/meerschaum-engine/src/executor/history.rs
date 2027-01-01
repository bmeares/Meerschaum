//! Persist run progress, summarize the final node outcomes and retry the final history write.

use super::Dispatcher;
use super::contract::SyncExecutor;
use super::leasing::LeaseSource;
use crate::events::EventKind;
use crate::node::PipeRef;
use crate::plan::Plan;
use crate::runs::{NodeStatus, RunRecord, RunRow};
use crate::state::{StateSource, StateWriter};
use chrono::Utc;
use std::time::Duration;

/// How long a scheduling pass keeps the attempts it chose, to record them in one write, while it
/// resolves other nodes: at least, and at most where writes are slow.
pub(super) const CHOSEN_WAIT: [Duration; 2] = [Duration::from_millis(50), Duration::from_secs(1)];

impl<S, E, L> Dispatcher<'_, '_, S, E, L>
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    pub(super) async fn persist_progress(&mut self, run: &RunRow) {
        if let Some(active) = &self.options.history_started
            && !active.load(std::sync::atomic::Ordering::Acquire)
        {
            if self.rows.values().all(|row| {
                row.attempts == 0 && matches!(row.status, NodeStatus::Pending | NodeStatus::Skipped)
            }) {
                return;
            }
            active.store(true, std::sync::atomic::Ordering::Release);
        }
        let record = RunRecord {
            run: run.clone(),
            nodes: self
                .rows
                .values()
                .filter(|row| self.persisted_rows.get(&row.pipe_ref) != Some(*row))
                .cloned()
                .collect(),
        };
        if record.nodes.is_empty() {
            return;
        }
        // The header of a running run does not change: it is written with the first nodes and
        // again when the run finishes.
        let began = tokio::time::Instant::now();
        let recorded = if self.header_recorded {
            self.ctx.state.record_nodes(&record).await
        } else {
            self.ctx.state.record_run(&record).await
        };
        self.chosen_wait = (began.elapsed() * 4).clamp(CHOSEN_WAIT[0], CHOSEN_WAIT[1]);
        if let Err(error) = recorded {
            let warning = format!("cannot record run progress: {error}");
            if !self.state_warnings.contains(&warning) {
                self.state_warnings.push(warning);
            }
        } else {
            self.header_recorded = true;
            self.state_warnings
                .retain(|warning| !warning.starts_with("cannot record run progress:"));
            for row in record.nodes {
                self.persisted_rows.insert(row.pipe_ref.clone(), row);
            }
        }
    }
}

/// A run's summary in plain words, listing only the counts that are not zero: `2 synced, 1 up
/// to date` (`Nothing to sync.` for a run of no pipes). The machine-readable counts are the
/// run's node rows ([`RunRecord::nodes`]).
pub fn run_summary(counts: &[(usize, &str)]) -> String {
    let parts: Vec<String> = counts
        .iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, what)| format!("{n} {what}"))
        .collect();
    if parts.is_empty() {
        "Nothing to sync.".to_string()
    } else {
        parts.join(", ")
    }
}

pub(super) async fn finish_run<S, E, L>(
    d: Dispatcher<'_, '_, S, E, L>,
    plan: &Plan,
    running: &RunRow,
    targets: Vec<PipeRef>,
    record_final: bool,
) -> RunRecord
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    let ctx = d.ctx;
    let options = d.options;
    let run_id = &running.run_id;
    let started = running.started;
    let count = |s: NodeStatus| d.rows.values().filter(|r| r.status == s).count();
    let failed = count(NodeStatus::Failed);
    let upstream_failed = count(NodeStatus::UpstreamFailed);
    let pending = count(NodeStatus::FlushPending);
    let success = failed == 0 && upstream_failed == 0 && count(NodeStatus::Pending) == 0;
    let mut message = run_summary(&[
        (count(NodeStatus::Succeeded), "synced"),
        (count(NodeStatus::Skipped), "up to date"),
        (count(NodeStatus::Observed), "listening for new data"),
        (count(NodeStatus::Locked), "locked"),
        (failed, "failed"),
        (upstream_failed, "not synced because a parent failed"),
        (pending, "waiting for flush approval"),
        (count(NodeStatus::Pending), "not started"),
    ]);
    for w in &d.state_warnings {
        message.push_str("\nwarning: ");
        message.push_str(w);
    }
    d.emitter.emit(
        None,
        EventKind::RunFinished {
            success,
            message: message.clone(),
        },
    );
    let mut record = RunRecord {
        run: RunRow {
            run_id: run_id.clone(),
            started,
            finished: Some(Utc::now()),
            success: Some(success),
            message: Some(message),
            targets,
            workers: options.workers,
            num_nodes: plan.nodes.len(),
            resumed_from: options.plan.resumed_from.clone(),
            holder: options.holder.clone(),
            selection: options.selection.clone(),
        },
        nodes: d.rows.into_values().collect(),
    };
    if record_final {
        record_finished_run(ctx.state, &mut record).await;
    }
    record
}

pub(crate) async fn record_finished_run<S: StateWriter>(state: &S, record: &mut RunRecord) {
    const BACKOFFS_MS: [u64; 2] = [100, 250];
    let mut last_error = None;
    for attempt in 0..=BACKOFFS_MS.len() {
        match state.record_run(record).await {
            Ok(()) => return,
            Err(e) => {
                last_error = Some(e);
                if let Some(&delay_ms) = BACKOFFS_MS.get(attempt) {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
    }
    let Some(e) = last_error else { return };

    // Full node+header write failed: still attempt to persist the finished run header so the run
    // is never left with `finished IS NULL` (nodes were already persisted incrementally).
    if !record.nodes.is_empty() {
        let header_only = RunRecord {
            run: record.run.clone(),
            nodes: Vec::new(),
        };
        if state.record_run(&header_only).await.is_ok() {
            tracing::warn!(
                "Recorded finished run header for {} after node write failure: {e}",
                record.run.run_id
            );
            if let Some(message) = record.run.message.as_mut() {
                message.push_str(&format!("\nwarning: cannot record final node rows: {e}"));
            }
            return;
        }
    }

    // The run happened; only its history is missing. Say so (it used to be silent).
    tracing::warn!("Cannot record engine run {}: {e}", record.run.run_id);
    if let Some(message) = record.run.message.as_mut() {
        message.push_str(&format!("\nwarning: cannot record the run: {e}"));
    }
}
