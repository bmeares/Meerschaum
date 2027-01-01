//! The engine executor's node runner, requests, concurrency limits and retry policy.

use super::pipelining::ChunkProgress;
use crate::events::{Emitter, EventKind, EventSink};
use crate::graph::Graph;
use crate::node::{PipeRecord, PipeRef};
use crate::plan::{Action, Bounds, PlanOptions, Span};
use crate::schedule::DurationSource;
use crate::selection::Subgraph;
use meerschaum_core::success::SyncResult;
use meerschaum_core::{Map, Value};
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Emits events for one node from inside a [`SyncExecutor`] (chunk progress).
#[derive(Debug, Clone)]
pub struct NodeEvents {
    pub(super) emitter: Emitter,
    pub(super) pipe_ref: PipeRef,
}

impl NodeEvents {
    /// Emit an event for this node.
    pub fn emit(&self, kind: EventKind) {
        self.emitter.emit(Some(&self.pipe_ref), kind);
    }
}

/// Everything a node runner needs to sync one node.
#[derive(Debug, Clone)]
pub struct SyncRequest {
    /// This attempt's continuation of its Main-issued node.
    pub delivery: Option<meerschaum_connector::batch_delivery::NodeDelivery>,
    /// The run.
    pub run_id: String,
    /// The node.
    pub pipe_ref: PipeRef,
    /// The node's record (keys and parameters).
    pub record: PipeRecord,
    /// The action (`root`, `incremental`, `backfill` or `flush`).
    pub action: Action,
    /// Clear (or atomically shadow-swap) the pipe first (`flush`).
    pub clear: bool,
    /// Whether a clearing flush should build a shadow table and swap it atomically.
    pub flush_swap: bool,
    /// Overall bounds.
    pub bounds: Option<Bounds>,
    /// The dirty ranges (`backfill`).
    pub ranges: Vec<Span>,
    /// The chunk list (empty: the sync chooses).
    pub chunks: Vec<Span>,
    /// 1 for the first attempt.
    pub attempt: u32,
    /// Event emitter for chunk progress.
    pub events: NodeEvents,
    /// Set when chunk pipelining is on: publish the ledger sequence numbers committed so far
    /// after every finished window (see [`ChunkProgress`]).
    pub progress: Option<Arc<ChunkProgress>>,
}

/// Runs one node's sync (D11). Implementations: the native Rust `Pipe::sync`, the Python
/// adapter, and [`super::fake::FakeExecutor`].
pub trait SyncExecutor: Send + Sync + 'static {
    /// Sync one node. Failures are returned as an unsuccessful [`SyncResult`], never raised.
    fn sync(&self, request: SyncRequest) -> impl Future<Output = SyncResult> + Send;

    /// Whether this executor publishes [`SyncRequest::progress`] after every window, so the
    /// engine may overlap a child's chunks with the parent's (`--chunk-pipelining`).
    fn supports_chunk_pipelining(&self) -> bool {
        false
    }

    /// Called after a node's sync succeeded (its data is committed) and before the executor
    /// records the success, which advances its edge cursors and definition hash (graph runs;
    /// the node's lease is already released). `Err` fails the attempt with the data committed
    /// (crash injection, §14). The native executor forwards it to its
    /// [`crate::FaultInjector`].
    fn before_cursor_advance(&self, node: &PipeRef) -> Result<(), String> {
        let _ = node;
        Ok(())
    }
}

/// Concurrency limits beyond the global worker count (`system.engine.limits`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Limits {
    /// Per connector keys (`system.engine.limits.connectors['sql:main'] = 4`).
    pub connectors: HashMap<String, usize>,
    /// Per instance keys.
    pub instances: HashMap<String, usize>,
    /// The Python worker pool size (nodes with [`PipeRecord::python`]).
    pub python_workers: Option<usize>,
}

/// A per-pipe retry policy (`parameters['retry'] = {max: 3, backoff_seconds: 30}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RetryPolicy {
    /// Retries after the first attempt.
    pub max: u32,
    /// Fixed delay before each retry.
    pub backoff: Duration,
}

impl RetryPolicy {
    /// Read `parameters['retry']`; missing or invalid values mean no retries.
    pub fn from_parameters(parameters: &Map) -> RetryPolicy {
        let Some(Value::Map(r)) = parameters.get("retry") else {
            return RetryPolicy::default();
        };
        RetryPolicy {
            max: r
                .get("max")
                .and_then(Value::as_i64)
                .map_or(0, |m| u32::try_from(m.max(0)).unwrap_or(u32::MAX)),
            backoff: r
                .get("backoff_seconds")
                .and_then(Value::as_f64)
                .filter(|s| s.is_finite() && *s >= 0.0)
                .map_or(Duration::ZERO, Duration::from_secs_f64),
        }
    }
}

/// Executor options.
#[derive(Debug, Clone)]
pub struct ExecutorOptions {
    /// Delay loop history until the first node starts work or finishes with a non-skip status.
    pub history_started: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Optional trusted Main plan source; absent on ordinary runs.
    pub plan_authority: Option<Arc<dyn crate::PlanAuthority>>,
    /// Whether the operation can observe a whole-pipe watermark for progress events.
    pub report_global_watermarks: bool,
    /// The global worker count.
    pub workers: usize,
    /// Per-connector, per-instance and Python limits.
    pub limits: Limits,
    /// The lease holder name (the job name or `mrsm:<host>:<pid>`).
    pub holder: String,
    /// Lease time-to-live; renewed every third of it while syncing.
    pub lease_ttl: Duration,
    /// How long to wait for a lease held by someone else before failing the attempt.
    pub lease_wait: Duration,
    /// How often to retry a held lease.
    pub lease_poll: Duration,
    /// `--chunk-pipelining` (R6). Enabled only for runners that publish progress.
    pub chunk_pipelining: bool,
    /// Use this run ID instead of a generated readable UTC ID.
    pub run_id: Option<String>,
    /// The planner options used to re-plan provisional nodes (must match the plan's).
    pub plan: PlanOptions,
    /// Interactive flush decision applied to pending-confirmation flushes (when executing a plan
    /// directly or carrying an `AcceptDefinition` decision from `Engine::run`).
    pub flush_decision: Option<crate::engine::FlushDecision>,
    /// The selection as JSON, recorded on the run row for `--resume`.
    pub selection: Option<String>,
    /// Dispatch order among ready nodes.
    pub priority: Priority,
}

/// How ready nodes are ordered when more are ready than can run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Priority {
    /// HEFT upward rank (the critical path first), ties in plan order (§5.5).
    #[default]
    UpwardRank,
    /// Plan order only. Flat selections use it so `-w 1` laps sync in v4's order.
    PlanOrder,
}

impl Default for ExecutorOptions {
    fn default() -> Self {
        ExecutorOptions {
            history_started: None,
            plan_authority: None,
            report_global_watermarks: true,
            workers: 4,
            limits: Limits::default(),
            holder: meerschaum_core::holder::process_holder(),
            lease_ttl: Duration::from_secs(60),
            lease_wait: Duration::from_secs(30),
            lease_poll: Duration::from_millis(500),
            chunk_pipelining: false,
            run_id: None,
            plan: PlanOptions::default(),
            flush_decision: None,
            selection: None,
            priority: Priority::UpwardRank,
        }
    }
}

/// What [`super::execute`] runs against.
pub struct ExecuteContext<'a, S, E, L> {
    /// The pipe graph.
    pub graph: &'a Graph,
    /// The selection the plan was made from.
    pub subgraph: &'a Subgraph,
    /// Engine state (read for re-planning, written for cursors, hashes and run history).
    pub state: &'a S,
    /// The node runner.
    pub executor: Arc<E>,
    /// The lease source.
    pub leases: Arc<L>,
    /// The event sink.
    pub sink: Arc<dyn EventSink>,
    /// Duration estimates for priorities and CPM.
    pub durations: &'a dyn DurationSource,
}
