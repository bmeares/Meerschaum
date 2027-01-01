//! The engine executor (§5.5, D11).
//!
//! - A **dynamic ready queue** (Kahn's algorithm) on tokio: a node is ready when all of its
//!   in-selection parents finished.
//! - **Priority** is the HEFT upward rank from an EWMA [`crate::schedule::DurationSource`]; ties go to plan order.
//! - **Concurrency limits**: the global worker count, per-connector and per-instance semaphores,
//!   and the Python worker pool. A ready node is dispatched only when every permit it needs is
//!   free, so a waiting node never holds a worker slot.
//! - **Re-planning**: a provisional node is re-planned with [`crate::plan::plan_node`] when its parents
//!   finish, against the state their syncs produced.
//! - **Failures** mark every descendant `upstream_failed`; independent branches keep running.
//!   Per-pipe retry policy: `parameters['retry'] = {max: 3, backoff_seconds: 30}`.
//! - **Leases**: a per-pipe lease through a [`LeaseSource`] is held (and renewed) while a node
//!   syncs, so two jobs never sync the same pipe at once.
//! - **Write ordering**: a node's edge cursors and definition hash are written only after its
//!   sync succeeds.
//!
//! Each node runs through a [`SyncExecutor`] (D11): [`crate::native::NativeExecutor`] runs the
//! native `Pipe.sync()` flow over the connector traits (Python connectors reach it through the
//! worker's `PythonConnector`); [`FakeExecutor`] serves tests. Continuous mode lives in
//! [`crate::engine::Engine::run_loop`]. The queue can overlap chunks for runners that publish progress.
//!
//! The run starts here. `queue` drives dispatch, `resolution` re-plans nodes, and `attempt`
//! owns the lease. `completion` handles results, `cursors` advances state and `history` records the run.

mod attempt;
mod completion;
mod contract;
mod cursors;
mod fake;
mod history;
mod leasing;
mod pipelining;
mod queue;
mod resolution;

pub use contract::{
    ExecuteContext, ExecutorOptions, Limits, NodeEvents, Priority, RetryPolicy, SyncExecutor,
    SyncRequest,
};
pub use fake::{FakeExecutor, FakeStep};
pub(crate) use history::record_finished_run;
pub use history::run_summary;
use history::{CHOSEN_WAIT, finish_run};
pub use leasing::{
    LeaseError, LeaseSource, MemoryLeases, NoLeases, drain_lease_releases, with_pipe_lease,
};
pub(crate) use leasing::{LeaseHold, process_holds_lease};
pub use pipelining::ChunkProgress;
use queue::run_ready;

use crate::events::{Emitter, EventKind};
use crate::node::PipeRef;
use crate::plan::{ParentState, Plan, PlannedNode};
use crate::runs::{NodeRow, RunRecord, RunRow, new_run_id};
use crate::schedule::schedule;
use crate::state::{CachedState, StateSource, StateWriter};
use chrono::Utc;
use indexmap::IndexMap;
use meerschaum_core::success::SyncResult;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

struct Dispatcher<'a, 'c, S, E, L> {
    ctx: &'c ExecuteContext<'a, S, E, L>,
    options: &'c ExecutorOptions,
    flat: bool,
    emitter: Emitter,
    cached: CachedState<'a, S>,
    planned: HashMap<PipeRef, PlannedNode>,
    rows: IndexMap<PipeRef, NodeRow>,
    persisted_rows: HashMap<PipeRef, NodeRow>,
    /// The running run's header is stored.
    header_recorded: bool,
    /// How long chosen nodes wait for others ([`CHOSEN_WAIT`]).
    chosen_wait: Duration,
    outcome: HashMap<PipeRef, ParentState>,
    indegree: HashMap<PipeRef, usize>,
    children: HashMap<PipeRef, Vec<PipeRef>>,
    parents: HashMap<PipeRef, Vec<PipeRef>>,
    newly_ready: Vec<PipeRef>,
    attempts: HashMap<PipeRef, u32>,
    state_warnings: Vec<String>,
    /// Chunk pipelining (R6): what running chunked parents have committed.
    progress: Arc<ChunkProgress>,
    pipelining: bool,
    /// Results of early passes (a child synced while its parents were still running).
    early: HashMap<PipeRef, SyncResult>,
    /// Nodes with an early pass in flight.
    early_running: HashSet<PipeRef>,
    /// Parent commit count seen by a node's last early pass.
    early_seen: HashMap<PipeRef, u64>,
    /// The plan each in-flight early pass runs.
    early_plans: HashMap<PipeRef, PlannedNode>,
}

/// Run a plan to completion and return the run record (also persisted through
/// [`StateWriter::record_run`]).
pub async fn execute<S, E, L>(
    ctx: ExecuteContext<'_, S, E, L>,
    plan: Plan,
    options: &ExecutorOptions,
) -> RunRecord
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    execute_inner(ctx, plan, options, true).await
}

/// The engine persists the final record after its event flusher has drained.
pub(crate) async fn execute_deferred<S, E, L>(
    ctx: ExecuteContext<'_, S, E, L>,
    plan: Plan,
    options: &ExecutorOptions,
) -> RunRecord
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    execute_inner(ctx, plan, options, false).await
}

async fn execute_inner<S, E, L>(
    ctx: ExecuteContext<'_, S, E, L>,
    plan: Plan,
    options: &ExecutorOptions,
    record_final: bool,
) -> RunRecord
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    let run_id = options.run_id.clone().unwrap_or_else(new_run_id);
    let emitter = Emitter::new(&run_id, ctx.sink.clone());
    let sched = schedule(&plan, ctx.durations);
    let started = Utc::now();
    let order: HashMap<PipeRef, usize> = plan
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.pipe_ref.clone(), i))
        .collect();
    let mut rows: IndexMap<PipeRef, NodeRow> = IndexMap::new();
    for n in &plan.nodes {
        let mut row = NodeRow::new(&run_id, &n.pipe_ref, n.action, &n.reason);
        row.registration_id = ctx
            .graph
            .node(&n.pipe_ref)
            .and_then(|node| meerschaum_connector::sync_metrics::observed_registration(&node.pipe));
        if let Some(t) = sched.nodes.get(&n.pipe_ref) {
            row.planned_start_seconds = Some(t.earliest_start.as_secs_f64());
            row.slack_seconds = Some(t.slack.as_secs_f64());
            row.planned_duration_seconds = Some(t.duration.as_secs_f64());
        }
        rows.insert(n.pipe_ref.clone(), row);
    }
    let mut indegree: HashMap<PipeRef, usize> =
        plan.nodes.iter().map(|n| (n.pipe_ref.clone(), 0)).collect();
    let mut children: HashMap<PipeRef, Vec<PipeRef>> = HashMap::new();
    let mut parents: HashMap<PipeRef, Vec<PipeRef>> = HashMap::new();
    for (p, c) in &plan.edges {
        if order.contains_key(p) && order.contains_key(c) {
            *indegree.get_mut(c).expect("in plan") += 1;
            children.entry(p.clone()).or_default().push(c.clone());
            parents.entry(c.clone()).or_default().push(p.clone());
        }
    }
    let targets: Vec<PipeRef> = ctx.subgraph.targets.iter().cloned().collect();
    emitter.emit(
        None,
        EventKind::RunStarted {
            nodes: plan.nodes.len(),
            workers: options.workers,
            targets: targets.clone(),
        },
    );
    for n in &plan.nodes {
        emitter.emit(
            Some(&n.pipe_ref),
            EventKind::NodePlanned {
                action: n.action,
                reason: n.reason.clone(),
                provisional: n.provisional,
            },
        );
    }

    let mut d = Dispatcher {
        ctx: &ctx,
        options,
        flat: plan.flat,
        emitter: emitter.clone(),
        cached: CachedState::new(ctx.state),
        planned: plan
            .nodes
            .iter()
            .map(|n| (n.pipe_ref.clone(), n.clone()))
            .collect(),
        rows,
        persisted_rows: HashMap::new(),
        header_recorded: false,
        chosen_wait: CHOSEN_WAIT[0],
        outcome: HashMap::new(),
        indegree,
        children,
        parents,
        newly_ready: Vec::new(),
        attempts: HashMap::new(),
        state_warnings: Vec::new(),
        progress: Arc::new(ChunkProgress::default()),
        pipelining: options.plan_authority.is_none()
            && options.chunk_pipelining
            && !plan.flat
            && ctx.executor.supports_chunk_pipelining(),
        early: HashMap::new(),
        early_running: HashSet::new(),
        early_seen: HashMap::new(),
        early_plans: HashMap::new(),
    };

    let running = RunRow {
        run_id: run_id.clone(),
        started,
        finished: None,
        success: None,
        message: None,
        targets: targets.clone(),
        workers: options.workers,
        num_nodes: plan.nodes.len(),
        resumed_from: options.plan.resumed_from.clone(),
        holder: options.holder.clone(),
        selection: options.selection.clone(),
    };
    d.persist_progress(&running).await;
    run_ready(&mut d, &plan, &sched, &order, &running).await;
    finish_run(d, &plan, &running, targets, record_final).await
}

#[cfg(test)]
mod accepted_tests;
#[cfg(test)]
mod tests;
