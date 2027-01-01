use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use meerschaum_core::success::{Bound, SyncResult};
use meerschaum_core::{Map, Value};

use super::*;
use crate::StateError;
use crate::events::{Event, EventSink, VecSink};
use crate::graph::{Graph, GraphOptions};
use crate::ledger::EdgeCursor;
use crate::node::PipeRecord;
use crate::plan::{Action, Bounds, PlanOptions, plan};
use crate::runs::NodeStatus;
use crate::schedule::EwmaDurations;
use crate::selection::{Depth, Pipeline, Selection};
use crate::state::{MemoryState, MemoryStateData, StateSource, StateWriter};
use tokio::sync::Semaphore;

fn params(json: &str) -> Map {
    Value::from_json_str(json).unwrap().to_map()
}

fn rec(metric: &str, json: &str) -> PipeRecord {
    PipeRecord::new("sql:main", "sql:main", metric, None).with_parameters(params(json))
}

fn r(metric: &str) -> PipeRef {
    PipeRef::new("sql:main", "sql:main", metric, None)
}

fn dt(day: u32, hour: u32) -> Bound {
    Bound::Datetime(Utc.with_ymd_and_hms(2026, 10, day, hour, 0, 0).unwrap())
}

struct Harness {
    graph: Graph,
    state: Arc<MemoryState>,
    fake: Arc<FakeExecutor>,
    leases: Arc<MemoryLeases>,
    sink: Arc<VecSink>,
    durations: EwmaDurations,
}

impl Harness {
    fn new(records: Vec<PipeRecord>, state: MemoryStateData) -> Harness {
        let state = Arc::new(MemoryState::new(state));
        Harness {
            graph: Graph::build(records, &GraphOptions::default()),
            fake: Arc::new(FakeExecutor::new(
                Duration::from_millis(10),
                Some(state.clone()),
            )),
            state,
            leases: Arc::new(MemoryLeases::default()),
            sink: Arc::new(VecSink::default()),
            durations: EwmaDurations::new(0.5, Duration::from_secs(10)),
        }
    }

    async fn run(&self, selection: Selection, options: ExecutorOptions) -> (Plan, RunRecord) {
        self.run_with_leases(selection, options, self.leases.clone())
            .await
    }

    async fn run_with_leases<L: LeaseSource>(
        &self,
        selection: Selection,
        options: ExecutorOptions,
        leases: Arc<L>,
    ) -> (Plan, RunRecord) {
        let sub = Pipeline::new(selection).resolve(&self.graph).unwrap();
        let plan = plan(&self.graph, &sub, &*self.state, &options.plan).await;
        let ctx = ExecuteContext {
            graph: &self.graph,
            subgraph: &sub,
            state: &*self.state,
            executor: self.fake.clone(),
            leases,
            sink: self.sink.clone(),
            durations: &self.durations,
        };
        let record = execute(ctx, plan.clone(), &options).await;
        (plan, record)
    }
}

/// The backend committed its claim, but has not acknowledged it to its caller yet.
struct PausedAcquireLeases {
    inner: MemoryLeases,
    committed: tokio::sync::Notify,
    acknowledge: Semaphore,
    pause_first: std::sync::atomic::AtomicBool,
    released: Mutex<Vec<String>>,
}

impl PausedAcquireLeases {
    fn new() -> Self {
        Self {
            inner: MemoryLeases::default(),
            committed: tokio::sync::Notify::new(),
            acknowledge: Semaphore::new(0),
            pause_first: std::sync::atomic::AtomicBool::new(true),
            released: Mutex::new(Vec::new()),
        }
    }
}

impl LeaseSource for PausedAcquireLeases {
    async fn acquire(
        &self,
        node: &PipeRef,
        holder: &str,
        ttl: Duration,
    ) -> Result<bool, StateError> {
        let acquired = self.inner.acquire(node, holder, ttl).await?;
        if acquired && self.pause_first.swap(false, Ordering::SeqCst) {
            self.committed.notify_one();
            self.acknowledge.acquire().await.unwrap().forget();
        }
        Ok(acquired)
    }

    async fn renew(&self, node: &PipeRef, holder: &str, ttl: Duration) -> Result<bool, StateError> {
        self.inner.renew(node, holder, ttl).await
    }

    async fn release(&self, node: &PipeRef, holder: &str) -> Result<(), StateError> {
        self.released.lock().unwrap().push(holder.into());
        self.inner.release(node, holder).await
    }
}

fn run_with_paused_acquire(
    harness: Arc<Harness>,
    leases: Arc<PausedAcquireLeases>,
    holder: &str,
) -> tokio::task::JoinHandle<RunRecord> {
    let holder = holder.to_string();
    tokio::spawn(async move {
        harness
            .run_with_leases(
                Selection::refs([r("a")]),
                ExecutorOptions {
                    holder,
                    ..Default::default()
                },
                leases,
            )
            .await
            .1
    })
}

fn rollup_records() -> Vec<PipeRecord> {
    vec![
        rec(
            "raw",
            r#"{"columns": {"datetime": "ts"}, "verify": {"chunk_hours": 1}}"#,
        ),
        rec(
            "rollup",
            r#"{"columns": {"datetime": "day"}, "verify": {"chunk_days": 1},
                "sql": "SELECT date_trunc('day', ts) AS day, count(*) FROM {{ Pipe('sql:main', 'raw') }} GROUP BY 1"}"#,
        ),
    ]
}

fn rollup_state() -> MemoryStateData {
    let mut s = MemoryStateData::default();
    s.watermarks.insert(r("raw"), Some(dt(12, 9)));
    s.watermarks.insert(r("rollup"), Some(dt(12, 0)));
    s.ledger.insert(
        "sql:main".into(),
        vec![crate::ledger::LedgerEntry {
            pipe_ref: r("raw"),
            seq: 5,
            begin: Some(dt(12, 8)),
            end: Some(dt(12, 9)),
            created: Utc::now(),
        }],
    );
    s.cursors.insert(
        "sql:main".into(),
        vec![EdgeCursor {
            parent_ref: r("raw"),
            child_ref: r("rollup"),
            seq: 5,
            parent_watermark_at_cursor: Some(dt(12, 9)),
            role: Default::default(),
        }],
    );
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_result_reporting_does_not_inflate_recorded_concurrency() {
    struct SlowReporting(std::sync::atomic::AtomicBool);
    impl EventSink for SlowReporting {
        fn emit(&self, event: Event) {
            if matches!(event.kind, EventKind::NodeFinished { .. })
                && !self.0.swap(true, Ordering::SeqCst)
            {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
    let h = Harness::new(
        (0..8).map(|i| rec(&format!("root_{i}"), "{}")).collect(),
        MemoryStateData::default(),
    );
    let sub = Pipeline::new(Selection::refs((0..8).map(|i| r(&format!("root_{i}")))))
        .resolve(&h.graph)
        .unwrap();
    let options = ExecutorOptions {
        workers: 2,
        ..Default::default()
    };
    let planned = plan(&h.graph, &sub, &*h.state, &options.plan).await;
    let record = execute(
        ExecuteContext {
            graph: &h.graph,
            subgraph: &sub,
            state: &*h.state,
            executor: h.fake.clone(),
            leases: h.leases.clone(),
            sink: Arc::new(SlowReporting(std::sync::atomic::AtomicBool::new(false))),
            durations: &h.durations,
        },
        planned,
        &options,
    )
    .await;
    assert!(record.run.success.unwrap());
    assert_eq!(h.fake.peak_concurrency(), 2);
    let mut spans = Vec::new();
    for row in record.nodes {
        spans.push((row.started.unwrap(), 1));
        spans.push((row.finished.unwrap(), -1));
    }
    spans.sort();
    let mut running = 0;
    for (_, change) in spans {
        running += change;
        assert!(
            running <= 2,
            "the timeline must count actual attempts, not delayed result processing"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn rollup_is_replanned_after_its_parent_syncs() {
    let h = Harness::new(rollup_records(), rollup_state());
    // raw syncs one new hour of data: a ledger entry and a new watermark.
    h.fake.script(
        &r("raw"),
        FakeStep {
            ledger: vec![("sql:main".into(), Some(dt(12, 9)), Some(dt(12, 10)))],
            watermark: Some(Some(dt(12, 10))),
            ..FakeStep::ok(Duration::from_secs(1))
        },
    );
    let sel = Selection::refs([r("rollup")]).with_parents(Some(Depth::All));
    let (plan, record) = h.run(sel, ExecutorOptions::default()).await;
    // Statically, rollup has nothing to do (cursor-first skip), provisional on raw.
    let p = plan.node(&r("rollup")).unwrap();
    assert_eq!((p.action, p.provisional), (Action::Skip, true));
    // After raw synced, rollup is re-planned and runs an incremental sync, capped at raw's
    // new watermark.
    assert_eq!(h.fake.synced(), vec![r("raw"), r("rollup")]);
    let call = &h.fake.calls()[1];
    assert_eq!(call.action, Action::Incremental);
    let bounds = call.bounds.unwrap();
    assert_eq!(bounds.begin, crate::plan::Begin::At(dt(11, 0)));
    assert_eq!(bounds.end, Some(dt(12, 10)));
    assert_eq!(
        record.node(&r("rollup")).unwrap().status,
        NodeStatus::Succeeded
    );
    // The cursor moved past the new entry, with the parent watermark it consumed.
    let cursor = h
        .state
        .cursor("sql:main", &r("raw"), &r("rollup"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cursor.seq, 6);
    assert_eq!(cursor.parent_watermark_at_cursor, Some(dt(12, 10)));
    assert!(
        h.sink
            .names(Some(&r("raw")))
            .contains(&"watermark_advanced")
    );
    assert!(record.run.success.unwrap());
}

#[tokio::test(start_paused = true)]
async fn rollup_stays_skipped_when_its_parent_brings_nothing() {
    let h = Harness::new(rollup_records(), rollup_state());
    let sel = Selection::refs([r("rollup")]).with_parents(Some(Depth::All));
    let (_, record) = h.run(sel, ExecutorOptions::default()).await;
    assert_eq!(h.fake.synced(), vec![r("raw")]);
    assert_eq!(
        record.node(&r("rollup")).unwrap().status,
        NodeStatus::Skipped
    );
    // The baseline definition hash is recorded for both nodes.
    let data = h.state.snapshot();
    assert_eq!(data.definition_hashes.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn failures_propagate_and_retries_follow_the_policy() {
    let records = vec![
        rec("a", r#"{"retry": {"max": 2, "backoff_seconds": 30}}"#),
        rec("b", r#"{"parents": ["Pipe('sql:main', 'a')"]}"#),
        rec("c", r#"{"parents": ["Pipe('sql:main', 'b')"]}"#),
        rec("x", "{}"),
    ];
    let h = Harness::new(records, MemoryStateData::default());
    for _ in 0..3 {
        h.fake.script(&r("a"), FakeStep::fail("connection reset"));
    }
    let sel = Selection::refs([r("c"), r("x")]).with_parents(Some(Depth::All));
    let start = tokio::time::Instant::now();
    let (_, record) = h.run(sel, ExecutorOptions::default()).await;
    assert_eq!(
        h.fake.synced().iter().filter(|p| **p == r("a")).count(),
        3,
        "one attempt plus two retries"
    );
    assert!(
        start.elapsed() >= Duration::from_secs(60),
        "two 30 s backoffs"
    );
    assert_eq!(record.node(&r("a")).unwrap().status, NodeStatus::Failed);
    assert_eq!(record.node(&r("a")).unwrap().attempts, 3);
    assert_eq!(
        record.node(&r("b")).unwrap().status,
        NodeStatus::UpstreamFailed
    );
    assert_eq!(
        record.node(&r("c")).unwrap().status,
        NodeStatus::UpstreamFailed
    );
    assert_eq!(record.node(&r("x")).unwrap().status, NodeStatus::Succeeded);
    assert!(!record.run.success.unwrap());

    // --resume re-plans only what failed or never ran.
    h.fake.script(&r("a"), FakeStep::ok(Duration::ZERO));
    let options = ExecutorOptions {
        plan: PlanOptions {
            completed: record.completed_nodes(),
            resumed_from: Some(record.run.run_id.clone()),
            ..PlanOptions::default()
        },
        ..ExecutorOptions::default()
    };
    let before = h.fake.synced().len();
    let sel = Selection::refs([r("c"), r("x")]).with_parents(Some(Depth::All));
    let (plan, resumed) = h.run(sel, options).await;
    assert_eq!(plan.node(&r("x")).unwrap().action, Action::Skip);
    assert_eq!(&h.fake.synced()[before..], &[r("a"), r("b"), r("c")]);
    assert!(resumed.run.success.unwrap());
    assert_eq!(resumed.run.resumed_from, Some(record.run.run_id.clone()));
}

#[tokio::test(start_paused = true)]
async fn semaphores_cap_concurrency() {
    let mut records: Vec<PipeRecord> = (0..6).map(|i| rec(&format!("p{i}"), "{}")).collect();
    records.push(PipeRecord::new("sql:main", "plugin:x", "py", None));
    records[6].python = true;
    let h = Harness::new(records, MemoryStateData::default());
    let mut limits = Limits::default();
    limits.connectors.insert("sql:main".into(), 2);
    let options = ExecutorOptions {
        workers: 8,
        limits,
        ..ExecutorOptions::default()
    };
    let sel = Selection::filter(Default::default());
    let (_, record) = h.run(sel, options).await;
    assert_eq!(record.nodes.len(), 7);
    // Two sql:main nodes plus the plugin node.
    assert_eq!(h.fake.peak_concurrency(), 3);
    assert!(record.run.success.unwrap());

    let h = Harness::new(
        (0..3).map(|i| rec(&format!("p{i}"), "{}")).collect(),
        MemoryStateData::default(),
    );
    let options = ExecutorOptions {
        workers: 0,
        ..ExecutorOptions::default()
    };
    let (_, record) = h.run(Selection::filter(Default::default()), options).await;
    assert!(record.nodes.iter().all(|n| n.status == NodeStatus::Failed));
}

#[tokio::test(start_paused = true)]
async fn critical_path_goes_first() {
    let records = vec![
        rec("short", "{}"),
        rec("root", "{}"),
        rec("long", r#"{"parents": ["Pipe('sql:main', 'root')"]}"#),
    ];
    let mut h = Harness::new(records, MemoryStateData::default());
    h.durations
        .observe(&r("long"), Action::Incremental, Duration::from_secs(100));
    let options = ExecutorOptions {
        workers: 1,
        ..ExecutorOptions::default()
    };
    let sel = Selection::refs([r("short"), r("long")]).with_parents(Some(Depth::All));
    h.run(sel, options).await;
    assert_eq!(h.fake.synced(), vec![r("root"), r("long"), r("short")]);
}

#[tokio::test(start_paused = true)]
async fn a_held_lease_fails_the_attempt() {
    let h = Harness::new(vec![rec("a", "{}")], MemoryStateData::default());
    h.leases
        .acquire(&r("a"), "another-job", Duration::from_secs(3600))
        .await
        .unwrap();
    let options = ExecutorOptions {
        lease_wait: Duration::from_secs(2),
        lease_poll: Duration::from_millis(250),
        ..ExecutorOptions::default()
    };
    let (_, record) = h.run(Selection::refs([r("a")]), options).await;
    let row = record.node(&r("a")).unwrap();
    assert_eq!(row.status, NodeStatus::Failed);
    assert!(
        row.message
            .as_deref()
            .unwrap()
            .contains("another process is syncing")
    );
    assert!(h.fake.synced().is_empty());
    assert_eq!(h.leases.holder(&r("a")).as_deref(), Some("another-job"));
}

#[tokio::test(start_paused = true)]
async fn a_held_lease_is_not_recorded_as_a_failed_sync() {
    let h = Harness::new(
        vec![rec("a", "{}"), rec("b", "{}")],
        MemoryStateData::default(),
    );
    h.leases
        .acquire(&r("a"), "another-job", Duration::from_secs(3600))
        .await
        .unwrap();
    h.fake.script(&r("b"), FakeStep::fail("the source is down"));
    let options = ExecutorOptions {
        lease_wait: Duration::from_secs(2),
        lease_poll: Duration::from_millis(250),
        ..ExecutorOptions::default()
    };
    let (_, record) = h.run(Selection::refs([r("a"), r("b")]), options).await;
    assert_eq!(record.node(&r("a")).unwrap().status, NodeStatus::Failed);
    assert_eq!(record.node(&r("b")).unwrap().status, NodeStatus::Failed);
    let statuses = h.state.snapshot().sync_statuses;
    // Another process is syncing `a` (and records that sync itself); `b` really failed.
    assert!(!statuses.contains_key(&r("a")), "{statuses:?}");
    let b = &statuses[&r("b")];
    assert!(!b.success);
    assert_eq!(b.consecutive_failures, 1);
    assert_eq!(b.message, "the source is down");
}

#[tokio::test(start_paused = true)]
async fn flush_pending_does_not_block_descendants() {
    let records = vec![
        rec("src", r#"{"sql": "SELECT 2", "flush": {"mode": "clear"}}"#),
        rec("dst", r#"{"parents": ["Pipe('sql:main', 'src')"]}"#),
    ];
    let mut state = MemoryStateData::default();
    state.definition_hashes.insert(r("src"), "v3:0000".into());
    let h = Harness::new(records, state);
    let sel = Selection::refs([r("dst")]).with_parents(Some(Depth::All));
    let (first, record) = h.run(sel, ExecutorOptions::default()).await;
    assert_eq!(first.node(&r("src")).unwrap().action, Action::FlushPending);
    assert_eq!(
        record.node(&r("src")).unwrap().status,
        NodeStatus::FlushPending
    );
    assert_eq!(h.fake.synced(), vec![r("dst")]);
    // The run names the pipe and how to approve, for the CLI to print (never a silent stop).
    let result = crate::engine::RunResult {
        success: true,
        message: String::new(),
        plan: None,
        record: Some(record.clone()),
        outcomes: Vec::new(),
        critical_path: Vec::new(),
        warnings: Vec::new(),
        duration: std::time::Duration::ZERO,
    };
    let pending = result.flush_pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].pipe_ref, r("src"));
    assert!(pending[0].reason.contains("--yes"), "{}", pending[0].reason);
    assert_eq!(result.lap_summary(1).flush_pending, pending);
    assert!(
        result
            .lap_summary(1)
            .v4_message("1 second")
            .contains("1 not synced: flush_pending")
    );
    assert!(
        h.sink
            .names(Some(&r("src")))
            .contains(&"node_flush_pending")
    );
    // The stale hash is kept until someone approves or dismisses.
    assert_eq!(
        h.state.snapshot().definition_hashes[&r("src")],
        "v3:0000".to_string()
    );

    // With --yes, the opted-in flush clears/swaps and re-syncs, then records the new hash.
    let options = ExecutorOptions {
        plan: PlanOptions {
            yes: true,
            ..PlanOptions::default()
        },
        ..ExecutorOptions::default()
    };
    let sel = Selection::refs([r("src")]);
    let sub = Pipeline::new(sel.with_children(Some(Depth::All)))
        .resolve(&h.graph)
        .unwrap();
    let plan = plan(&h.graph, &sub, &*h.state, &options.plan).await;
    assert_eq!(plan.node(&r("src")).unwrap().action, Action::Flush);
    let ctx = ExecuteContext {
        graph: &h.graph,
        subgraph: &sub,
        state: &*h.state,
        executor: h.fake.clone(),
        leases: h.leases.clone(),
        sink: h.sink.clone(),
        durations: &h.durations,
    };
    execute(ctx, plan, &options).await;
    let last = h
        .fake
        .calls()
        .into_iter()
        .find(|c| c.pipe_ref == r("src"))
        .unwrap();
    assert!(last.clear);
    assert!(last.flush_swap);
    assert_ne!(
        h.state.snapshot().definition_hashes[&r("src")],
        "v3:0000".to_string()
    );
}

#[tokio::test(start_paused = true)]
async fn forward_sync_default_advances_hash_without_clearing() {
    let records = vec![rec("src", r#"{"sql": "SELECT 2"}"#)];
    let mut state = MemoryStateData::default();
    state.definition_hashes.insert(r("src"), "v3:0000".into());
    let h = Harness::new(records, state);
    let sel = Selection::refs([r("src")]).with_graph(true);
    let (planned, record) = h
        .run(
            sel,
            ExecutorOptions {
                plan: PlanOptions {
                    yes: true,
                    foreground: false,
                    ..PlanOptions::default()
                },
                ..ExecutorOptions::default()
            },
        )
        .await;
    let node = planned.node(&r("src")).unwrap();
    assert_eq!(node.action, Action::Root);
    assert!(node.definition_changed);
    assert!(!node.clear);
    assert!(
        node.warnings.iter().any(|w| w.contains("syncing forward")),
        "{:?}",
        node.warnings
    );
    assert_eq!(
        record.node(&r("src")).unwrap().status,
        NodeStatus::Succeeded
    );
    let call = h.fake.calls().into_iter().next().unwrap();
    assert!(!call.clear);
    assert_eq!(
        h.state.snapshot().definition_hashes[&r("src")],
        h.graph.node(&r("src")).unwrap().definition_hash
    );
}

#[tokio::test(start_paused = true)]
async fn accept_definition_and_skip_flush_dismiss_pending_without_clearing() {
    // 1. AcceptDefinition on an interactive flush prompt persists the new hash and runs forward.
    let records = vec![rec(
        "src",
        r#"{"sql": "SELECT 2", "flush": {"mode": "clear"}}"#,
    )];
    let mut state = MemoryStateData::default();
    state.definition_hashes.insert(r("src"), "v3:0000".into());
    let h = Harness::new(records, state);
    let sel = Selection::refs([r("src")]).with_graph(true);
    let options = ExecutorOptions {
        plan: PlanOptions {
            interactive: true,
            foreground: true,
            ..PlanOptions::default()
        },
        flush_decision: Some(crate::engine::FlushDecision::AcceptDefinition),
        ..ExecutorOptions::default()
    };
    let (planned, record) = h.run(sel, options).await;
    assert_eq!(planned.node(&r("src")).unwrap().action, Action::Flush);
    assert!(planned.node(&r("src")).unwrap().requires_confirmation);
    assert_eq!(
        record.node(&r("src")).unwrap().status,
        NodeStatus::Succeeded
    );
    let call = h.fake.calls().into_iter().next().unwrap();
    assert!(!call.clear);
    assert_eq!(call.action, Action::Root);
    assert_eq!(
        h.state.snapshot().definition_hashes[&r("src")],
        h.graph.node(&r("src")).unwrap().definition_hash
    );

    // 2. `--skip-flush` persists the new hash even when the node ends up `Skipped` (no new
    //    upstream data).
    let records = vec![
        rec("parent", r#"{"columns": {"datetime": "ts"}}"#),
        rec(
            "child",
            r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 2", "flush": "clear",
                "parents": ["Pipe('sql:main', 'parent')"]}"#,
        ),
    ];
    let mut state = MemoryStateData::default();
    state.watermarks.insert(r("parent"), Some(Bound::Int(10)));
    state.watermarks.insert(r("child"), Some(Bound::Int(10)));
    state.definition_hashes.insert(r("child"), "v3:0000".into());
    let h = Harness::new(records, state);
    let sel = Selection::refs([r("child")]).with_parents(Some(Depth::All));
    let options = ExecutorOptions {
        plan: PlanOptions {
            skip_flush: true,
            ..PlanOptions::default()
        },
        ..ExecutorOptions::default()
    };
    let (_, record) = h.run(sel, options).await;
    assert_eq!(
        record.node(&r("child")).unwrap().status,
        NodeStatus::Skipped
    );
    assert_eq!(
        h.state.snapshot().definition_hashes[&r("child")],
        h.graph.node(&r("child")).unwrap().definition_hash
    );
}

#[tokio::test(start_paused = true)]
async fn bounded_graph_sync_dismisses_flush_pending_and_advances_hash() {
    let records = vec![rec(
        "src",
        r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 2", "flush": {"mode": "clear"}}"#,
    )];
    let mut state = MemoryStateData::default();
    state.definition_hashes.insert(r("src"), "v3:0000".into());
    let h = Harness::new(records, state);
    let sel = Selection::refs([r("src")]).with_graph(true);
    let sub = Pipeline::new(sel.clone()).resolve(&h.graph).unwrap();

    // Unbounded without approval pauses in FlushPending.
    let pending_plan = plan(&h.graph, &sub, &*h.state, &PlanOptions::default()).await;
    assert_eq!(
        pending_plan.node(&r("src")).unwrap().action,
        Action::FlushPending
    );
    assert!(pending_plan.node(&r("src")).unwrap().is_blocking_flush());
    assert!(pending_plan.has_blocking_flush());

    // Bounded graph sync runs the requested window without clearing and advances stored hash.
    let options = ExecutorOptions {
        plan: PlanOptions {
            begin: Some(dt(10, 0)),
            end: Some(dt(11, 0)),
            ..PlanOptions::default()
        },
        ..ExecutorOptions::default()
    };
    let (planned, record) = h.run(sel, options).await;
    let node = planned.node(&r("src")).unwrap();
    assert_eq!(node.action, Action::Root);
    assert!(node.definition_changed);
    assert!(!node.clear);
    assert!(!node.is_blocking_flush());
    assert!(
        node.warnings
            .iter()
            .any(|w| w.contains("bounded sync accepts the new definition")),
        "{:?}",
        node.warnings
    );
    assert_eq!(
        record.node(&r("src")).unwrap().status,
        NodeStatus::Succeeded
    );
    let call = h.fake.calls().into_iter().next().unwrap();
    assert!(!call.clear);
    assert_eq!(
        call.bounds,
        Some(Bounds {
            begin: crate::plan::Begin::At(dt(10, 0)),
            end: Some(dt(11, 0)),
        })
    );
    assert_eq!(
        h.state.snapshot().definition_hashes[&r("src")],
        h.graph.node(&r("src")).unwrap().definition_hash
    );

    // Subsequent unbounded plan sees no definition change and no FlushPending.
    let after_plan = plan(&h.graph, &sub, &*h.state, &PlanOptions::default()).await;
    let after = after_plan.node(&r("src")).unwrap();
    assert_eq!(after.action, Action::Root);
    assert!(!after.definition_changed);
    assert!(!after_plan.has_blocking_flush());
}

struct LostLease;
impl LeaseSource for LostLease {
    async fn acquire(&self, _: &PipeRef, _: &str, _: Duration) -> Result<bool, StateError> {
        Ok(true)
    }
    async fn renew(&self, _: &PipeRef, _: &str, _: Duration) -> Result<bool, StateError> {
        Ok(false)
    }
    async fn release(&self, _: &PipeRef, _: &str) -> Result<(), StateError> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_lease_cancels_sync_before_it_commits() {
    let h = Harness::new(vec![rec("a", "{}")], MemoryStateData::default());
    let mut step = FakeStep::ok(Duration::from_secs(60));
    step.watermark = Some(Some(Bound::Int(99)));
    h.fake.script(&r("a"), step);
    let selection = Selection::refs([r("a")]);
    let sub = Pipeline::new(selection).resolve(&h.graph).unwrap();
    let options = ExecutorOptions {
        lease_ttl: Duration::from_secs(3),
        ..Default::default()
    };
    let plan = plan(&h.graph, &sub, &*h.state, &options.plan).await;
    let record = execute(
        ExecuteContext {
            graph: &h.graph,
            subgraph: &sub,
            state: &*h.state,
            executor: h.fake.clone(),
            leases: Arc::new(LostLease),
            sink: h.sink.clone(),
            durations: &h.durations,
        },
        plan,
        &options,
    )
    .await;
    let row = record.node(&r("a")).unwrap();
    assert_eq!(row.status, NodeStatus::Failed);
    assert!(row.message.as_deref().unwrap().contains("lost during sync"));
    assert_eq!(h.state.watermark(&r("a")).await.unwrap(), None);
}

/// Dropping a run mid-sync (Ctrl-C, a closed request) hands the held leases back at once
/// instead of leaving them to their TTL.
#[tokio::test(start_paused = true)]
async fn a_cancelled_acquire_is_drained_before_the_next_holder_can_sync() {
    let harness = Arc::new(Harness::new(
        vec![rec("a", "{}")],
        MemoryStateData::default(),
    ));
    let leases = Arc::new(PausedAcquireLeases::new());
    let task = run_with_paused_acquire(harness.clone(), leases.clone(), "cancelled");
    leases.committed.notified().await;
    assert_eq!(leases.inner.holder(&r("a")).as_deref(), Some("cancelled"));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let mut drain = Box::pin(drain_lease_releases(Duration::from_secs(3)));
    assert!(
        std::future::poll_fn(|context| {
            std::task::Poll::Ready(drain.as_mut().poll(context).is_pending())
        })
        .await,
        "the committed but unacknowledged acquire must be counted during drain"
    );
    leases.acknowledge.add_permits(1);
    drain.await;
    assert_eq!(leases.inner.holder(&r("a")), None);
    assert_eq!(*leases.released.lock().unwrap(), ["cancelled"]);
    let next = run_with_paused_acquire(harness, leases, "next")
        .await
        .unwrap();
    assert_eq!(next.run.success, Some(true), "{next:?}");
    assert_eq!(next.node(&r("a")).unwrap().status, NodeStatus::Succeeded);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_acquire_never_releases_a_successor_holders_lease() {
    let harness = Arc::new(Harness::new(
        vec![rec("a", "{}")],
        MemoryStateData::default(),
    ));
    let leases = Arc::new(PausedAcquireLeases::new());
    let task = run_with_paused_acquire(harness, leases.clone(), "cancelled");
    leases.committed.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // Another holder legitimately replaced the claim before the delayed acknowledgement.
    leases.inner.release(&r("a"), "cancelled").await.unwrap();
    assert!(
        leases
            .inner
            .acquire(&r("a"), "successor", Duration::from_secs(60))
            .await
            .unwrap()
    );
    leases.acknowledge.add_permits(1);
    drain_lease_releases(Duration::from_secs(3)).await;
    assert_eq!(leases.inner.holder(&r("a")).as_deref(), Some("successor"));
    assert_eq!(*leases.released.lock().unwrap(), ["cancelled"]);
}

#[tokio::test(start_paused = true)]
async fn an_acknowledged_acquire_releases_exactly_once_after_sync() {
    let harness = Arc::new(Harness::new(
        vec![rec("a", "{}")],
        MemoryStateData::default(),
    ));
    let leases = Arc::new(PausedAcquireLeases::new());
    let task = run_with_paused_acquire(harness, leases.clone(), "normal");
    leases.committed.notified().await;
    assert_eq!(leases.inner.holder(&r("a")).as_deref(), Some("normal"));
    leases.acknowledge.add_permits(1);
    let result = task.await.unwrap();
    assert_eq!(result.run.success, Some(true), "{result:?}");
    drain_lease_releases(Duration::from_secs(3)).await;
    assert_eq!(leases.inner.holder(&r("a")), None);
    assert_eq!(*leases.released.lock().unwrap(), ["normal"]);
}

/// Dropping a run after acquisition also hands its already-held leases back.
#[tokio::test(start_paused = true)]
async fn a_cancelled_run_releases_its_leases() {
    let h = Harness::new(
        vec![rec("a", "{}"), rec("b", "{}")],
        MemoryStateData::default(),
    );
    for metric in ["a", "b"] {
        h.fake
            .script(&r(metric), FakeStep::ok(Duration::from_secs(600)));
    }
    let options = ExecutorOptions {
        lease_ttl: Duration::from_secs(60),
        ..Default::default()
    };
    // The run is dropped by the timeout, as `Session::block_on` drops it on Ctrl-C.
    let cancelled = tokio::time::timeout(
        Duration::from_secs(5),
        h.run(Selection::refs([r("a"), r("b")]), options),
    )
    .await;
    assert!(cancelled.is_err(), "the run was still going");
    drain_lease_releases(Duration::from_secs(5)).await;
    let held = h.leases.held.lock().unwrap();
    assert!(held.is_empty(), "leases still held: {held:?}");
}

/// A run that finishes releases its leases itself and arms no release task.
#[tokio::test(start_paused = true)]
async fn a_finished_run_leaves_no_pending_release() {
    let h = Harness::new(vec![rec("a", "{}")], MemoryStateData::default());
    h.fake.script(&r("a"), FakeStep::ok(Duration::from_secs(1)));
    let (_, record) = h
        .run(Selection::refs([r("a")]), ExecutorOptions::default())
        .await;
    assert_eq!(record.node(&r("a")).unwrap().status, NodeStatus::Succeeded);
    assert!(h.leases.held.lock().unwrap().is_empty());
}

fn shifted_records(raw: &str, shifted: &str) -> Vec<PipeRecord> {
    vec![
        rec(raw, r#"{"columns": {"datetime": "ts"}}"#),
        rec(
            shifted,
            &format!(
                r#"{{"columns": {{"datetime": "ts"}},
                    "sql": "SELECT ts + interval '365 days' AS ts FROM {{{{ Pipe('sql:main', '{raw}') }}}}"}}"#
            ),
        ),
    ]
}

fn shifted_state(raw: &str, shifted: &str, child_watermark: Option<Bound>) -> MemoryStateData {
    let mut s = MemoryStateData::default();
    s.watermarks.insert(r(raw), Some(dt(12, 9)));
    s.watermarks.insert(r(shifted), child_watermark);
    s.cursors.insert(
        "sql:main".into(),
        vec![EdgeCursor {
            parent_ref: r(raw),
            child_ref: r(shifted),
            seq: 5,
            parent_watermark_at_cursor: Some(dt(12, 9)),
            role: Default::default(),
        }],
    );
    s
}

fn advance(h: &Harness, raw: &str, hour: u32) {
    h.fake.script(
        &r(raw),
        FakeStep {
            ledger: vec![(
                "sql:main".into(),
                Some(dt(12, hour - 1)),
                Some(dt(12, hour)),
            )],
            watermark: Some(Some(dt(12, hour))),
            ..FakeStep::ok(Duration::from_secs(1))
        },
    );
}

#[tokio::test(start_paused = true)]
async fn a_child_held_back_by_its_parents_watermark_warns_once() {
    let (raw, shifted) = ("held_raw", "held_shifted");
    let h = Harness::new(
        shifted_records(raw, shifted),
        shifted_state(raw, shifted, None),
    );
    let sel = Selection::refs([r(shifted)]).with_parents(Some(Depth::All));
    advance(&h, raw, 10);
    let (_, record) = h.run(sel.clone(), ExecutorOptions::default()).await;
    assert_eq!(h.fake.synced(), vec![r(raw), r(shifted)]);
    assert!(record.run.success.unwrap());
    let message = record.run.message.clone().unwrap();
    assert!(
        message.contains("held_shifted") && message.contains("verify pipes"),
        "{message}"
    );
    // A looping job does not repeat it every lap.
    advance(&h, raw, 11);
    let (_, again) = h.run(sel, ExecutorOptions::default()).await;
    assert!(!again.run.message.unwrap().contains("verify pipes"));
}

#[tokio::test(start_paused = true)]
async fn a_rollup_within_its_backtrack_window_does_not_warn() {
    let h = Harness::new(rollup_records(), rollup_state());
    h.fake.script(
        &r("raw"),
        FakeStep {
            ledger: vec![("sql:main".into(), Some(dt(12, 9)), Some(dt(12, 10)))],
            watermark: Some(Some(dt(12, 10))),
            ..FakeStep::ok(Duration::from_secs(1))
        },
    );
    let sel = Selection::refs([r("rollup")]).with_parents(Some(Depth::All));
    let (_, record) = h.run(sel, ExecutorOptions::default()).await;
    assert_eq!(h.fake.synced(), vec![r("raw"), r("rollup")]);
    assert!(!record.run.message.unwrap().contains("verify pipes"));
}

#[tokio::test(start_paused = true)]
async fn an_advancing_child_does_not_warn() {
    let (raw, shifted) = ("moving_raw", "moving_child");
    let h = Harness::new(
        shifted_records(raw, shifted),
        shifted_state(raw, shifted, Some(dt(1, 0))),
    );
    advance(&h, raw, 10);
    h.fake.script(
        &r(shifted),
        FakeStep {
            watermark: Some(Some(dt(12, 10))),
            ..FakeStep::ok(Duration::from_secs(1))
        },
    );
    let sel = Selection::refs([r(shifted)]).with_parents(Some(Depth::All));
    let (_, record) = h.run(sel, ExecutorOptions::default()).await;
    assert!(!record.run.message.unwrap().contains("verify pipes"));
}

struct FlakyRunState {
    fail_full_attempts: std::sync::atomic::AtomicUsize,
    fail_when_nodes_nonempty: bool,
    recorded: Mutex<Vec<RunRecord>>,
}

impl StateWriter for FlakyRunState {
    async fn put_cursor(&self, _: &str, _: crate::ledger::EdgeCursor) -> Result<(), StateError> {
        Ok(())
    }
    async fn put_definition_hash(&self, _: &PipeRef, _: &str) -> Result<(), StateError> {
        Ok(())
    }
    async fn append_ledger(
        &self,
        _: &str,
        _: &PipeRef,
        _: Vec<(Option<Bound>, Option<Bound>)>,
    ) -> Result<Vec<crate::ledger::LedgerEntry>, StateError> {
        Ok(Vec::new())
    }
    async fn compact_ledger(
        &self,
        _: &str,
        _: &PipeRef,
        _: Option<i64>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<usize, StateError> {
        Ok(0)
    }
    async fn record_run(&self, run: &RunRecord) -> Result<(), StateError> {
        if self.fail_when_nodes_nonempty && !run.nodes.is_empty() {
            return Err(StateError::Other("simulated node write failure".into()));
        }
        let remaining = self.fail_full_attempts.load(Ordering::SeqCst);
        if remaining > 0 {
            self.fail_full_attempts.fetch_sub(1, Ordering::SeqCst);
            return Err(StateError::Other("transient database busy".into()));
        }
        self.recorded.lock().unwrap().push(run.clone());
        Ok(())
    }
}

fn finished_sample_record(run_id: &str) -> RunRecord {
    let pipe_ref = r("raw");
    let now = Utc::now();
    RunRecord {
        run: RunRow {
            run_id: run_id.to_string(),
            started: now,
            finished: Some(now),
            success: Some(true),
            message: Some("1 synced".into()),
            targets: vec![pipe_ref.clone()],
            workers: 1,
            num_nodes: 1,
            resumed_from: None,
            holder: "mrsm:test:1".into(),
            selection: None,
        },
        nodes: vec![NodeRow::new(run_id, &pipe_ref, Action::Root, "root")],
    }
}

#[tokio::test]
async fn record_finished_run_retries_transient_failures() {
    let state = FlakyRunState {
        fail_full_attempts: std::sync::atomic::AtomicUsize::new(2),
        fail_when_nodes_nonempty: false,
        recorded: Mutex::new(Vec::new()),
    };
    let mut record = finished_sample_record("retry-ok");
    record_finished_run(&state, &mut record).await;
    let recorded = state.recorded.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].run.run_id, "retry-ok");
    assert!(recorded[0].run.finished.is_some());
    assert!(
        !record
            .run
            .message
            .as_deref()
            .unwrap_or("")
            .contains("warning:"),
        "{:?}",
        record.run.message
    );
}

#[tokio::test]
async fn record_finished_run_falls_back_to_header_when_nodes_write_fails() {
    let state = FlakyRunState {
        fail_full_attempts: std::sync::atomic::AtomicUsize::new(0),
        fail_when_nodes_nonempty: true,
        recorded: Mutex::new(Vec::new()),
    };
    let mut record = finished_sample_record("header-fallback");
    record_finished_run(&state, &mut record).await;
    let recorded = state.recorded.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].run.run_id, "header-fallback");
    assert!(recorded[0].run.finished.is_some());
    assert!(recorded[0].nodes.is_empty());
    assert!(
        record
            .run
            .message
            .as_deref()
            .unwrap_or("")
            .contains("cannot record final node rows"),
        "{:?}",
        record.run.message
    );
}

#[tokio::test(start_paused = true)]
async fn nodes_that_finish_together_share_one_progress_write() {
    let records = (0..8).map(|i| rec(&format!("p{i}"), "{}")).collect();
    let h = Harness::new(records, MemoryStateData::default());
    let options = ExecutorOptions {
        workers: 4,
        ..ExecutorOptions::default()
    };
    let (_, record) = h.run(Selection::filter(Default::default()), options).await;
    assert!(record.run.success.unwrap());

    let writes = h.state.run_writes.lock().unwrap();
    let headers: Vec<bool> = writes.iter().map(|(header, _)| *header).collect();
    // The plan, one for the first four starting, one for the second four starting (which also
    // records the first four as finished), one for them finishing and one for the finished run.
    assert_eq!(headers, [true, false, false, false, true]);
    for node in &record.nodes {
        let recorded: Vec<(u32, bool)> = writes
            .iter()
            .flat_map(|(_, rows)| rows)
            .filter(|row| row.pipe_ref == node.pipe_ref)
            .map(|row| (row.attempts, row.finished.is_some()))
            .collect();
        // Each node is recorded as planned, started and finished, in that order.
        assert_eq!(
            recorded,
            [(0, false), (1, false), (1, true), (1, true)],
            "{}",
            node.pipe_ref
        );
    }
}

/// Counts the writes a run had made when each of its syncs began.
struct WritesAtStart {
    state: Arc<MemoryState>,
    seen: Mutex<Vec<(PipeRef, u32, bool)>>,
}

impl SyncExecutor for WritesAtStart {
    async fn sync(&self, request: SyncRequest) -> SyncResult {
        let recorded = self
            .state
            .run_writes
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, rows)| rows)
            .any(|row| {
                row.pipe_ref == request.pipe_ref
                    && row.attempts == request.attempt
                    && row.started.is_some()
                    && row.finished.is_none()
            });
        self.seen
            .lock()
            .unwrap()
            .push((request.pipe_ref.clone(), request.attempt, recorded));
        tokio::time::sleep(Duration::from_millis(10)).await;
        SyncResult::new(request.attempt > 1, "Done")
    }
}

#[tokio::test(start_paused = true)]
async fn a_wide_graph_is_recorded_once_per_pass_before_its_syncs_begin() {
    let retried = r#"{"retry": {"max": 1, "backoff_seconds": 1}}"#;
    let mut records: Vec<PipeRecord> = (0..100).map(|i| rec(&format!("p{i}"), retried)).collect();
    records.push(rec("child", r#"{"parents": ["Pipe('sql:main', 'p0')"]}"#));
    let h = Harness::new(records, MemoryStateData::default());
    let options = ExecutorOptions {
        workers: 200,
        ..ExecutorOptions::default()
    };
    let sub = Pipeline::new(Selection::filter(Default::default()))
        .resolve(&h.graph)
        .unwrap();
    let plan = plan(&h.graph, &sub, &*h.state, &options.plan).await;
    let executor = Arc::new(WritesAtStart {
        state: h.state.clone(),
        seen: Mutex::default(),
    });
    let ctx = ExecuteContext {
        graph: &h.graph,
        subgraph: &sub,
        state: &*h.state,
        executor: executor.clone(),
        leases: h.leases.clone(),
        sink: h.sink.clone(),
        durations: &h.durations,
    };
    let record = execute(ctx, plan, &options).await;

    let seen = executor.seen.lock().unwrap();
    assert!(seen.len() >= 200, "{}", seen.len());
    // Every attempt, the retries too, was recorded as running before it ran.
    let missing: Vec<_> = seen.iter().filter(|(_, _, recorded)| !recorded).collect();
    assert!(missing.is_empty(), "{missing:?}");
    assert!(
        record.nodes.iter().all(|row| row.finished.is_some()),
        "{:?}",
        record.run.message
    );
    // The plan, the hundred starting, failing, starting again and finishing, the child doing
    // the same, and the finished run.
    let writes = h.state.run_writes.lock().unwrap().len();
    assert!(writes <= 12, "{writes} writes for {} syncs", seen.len());
}

/// Records when each node began to sync (after its row was written) and how long it takes.
struct TimedStarts {
    recorded: WritesAtStart,
    took: Duration,
    at: Mutex<Vec<(PipeRef, tokio::time::Instant)>>,
}

impl SyncExecutor for TimedStarts {
    async fn sync(&self, request: SyncRequest) -> SyncResult {
        self.at
            .lock()
            .unwrap()
            .push((request.pipe_ref.clone(), tokio::time::Instant::now()));
        let _ = self.recorded.sync(request).await;
        tokio::time::sleep(self.took).await;
        SyncResult::new(true, "Done")
    }
}

/// A parent and its 100 children, which sync for `took` each, `workers` at a time and as many of
/// their connector as `connector` allows, where a write of the run takes `write`: when each child
/// started, in milliseconds after the first cursor was read, and the writes by then.
async fn slow_fan_out(
    took: Duration,
    workers: usize,
    connector: Option<usize>,
    write: Duration,
) -> (Vec<u128>, usize) {
    let mut records = vec![rec("parent", "{}")];
    records.extend((0..100).map(|i| {
        rec(
            &format!("c{i:03}"),
            r#"{"parents": ["Pipe('sql:main', 'parent')"]}"#,
        )
    }));
    let h = Harness::new(records, MemoryStateData::default());
    let mut options = ExecutorOptions {
        workers,
        ..ExecutorOptions::default()
    };
    if let Some(limit) = connector {
        let keys = h
            .graph
            .nodes()
            .next()
            .unwrap()
            .record
            .connector_keys
            .clone();
        options.limits.connectors = [(keys, limit)].into();
    }
    let sub = Pipeline::new(Selection::filter(Default::default()).with_graph(true))
        .resolve(&h.graph)
        .unwrap();
    let plan = plan(&h.graph, &sub, &*h.state, &options.plan).await;
    // Resolving a child takes at least this long from here on.
    *h.state.cursor_delay.lock().unwrap() = Duration::from_millis(10);
    *h.state.write_delay.lock().unwrap() = write;
    let executor = Arc::new(TimedStarts {
        recorded: WritesAtStart {
            state: h.state.clone(),
            seen: Mutex::default(),
        },
        took,
        at: Mutex::default(),
    });
    let ctx = ExecuteContext {
        graph: &h.graph,
        subgraph: &sub,
        state: &*h.state,
        executor: executor.clone(),
        leases: h.leases.clone(),
        sink: h.sink.clone(),
        durations: &h.durations,
    };
    let record = execute(ctx, plan, &options).await;
    assert!(record.run.success.unwrap(), "{:?}", record.run.message);
    let seen = executor.recorded.seen.lock().unwrap();
    assert_eq!(seen.len(), 101);
    assert!(seen.iter().all(|(_, _, recorded)| *recorded), "{seen:?}");
    let at = executor.at.lock().unwrap();
    // The parent syncs for `took` and the 10 ms of `WritesAtStart`.
    let finished = at[0].1 + took + Duration::from_millis(10);
    let starts = at[1..]
        .iter()
        .map(|(_, at)| (*at - finished).as_millis())
        .collect();
    (starts, h.state.run_writes.lock().unwrap().len())
}

#[tokio::test(start_paused = true)]
async fn the_first_nodes_of_a_wide_fan_out_do_not_wait_for_the_others() {
    // Resolving all hundred children takes a second or more.
    let (starts, writes) = slow_fan_out(Duration::from_secs(60), 4, None, Duration::ZERO).await;
    assert!(starts[3] < 200, "{starts:?}");
    assert!(starts[4] > 60_000, "{starts:?}");
    // Three writes for the parent, one for each of the 25 rounds of four and the finished run.
    assert!(writes <= 30, "{writes}");

    // Children that end while the others are being resolved hand their slots on.
    let (starts, writes) = slow_fan_out(Duration::from_millis(1), 4, None, Duration::ZERO).await;
    assert!(starts[20] < 600, "{starts:?}");
    assert!(writes <= 104, "{writes}");

    // With a worker for each child, none ends the wait of those before it.
    let (starts, writes) = slow_fan_out(Duration::from_secs(60), 200, None, Duration::ZERO).await;
    assert!(starts[0] < 200, "{starts:?}");
    assert!(starts[50] < 1_200, "{starts:?}");
    // One for each 50 ms of resolving, at most.
    assert!(writes <= 45, "{writes}");

    // Nor does a free worker while the connector has no slot.
    let (starts, writes) =
        slow_fan_out(Duration::from_millis(1), 200, Some(2), Duration::ZERO).await;
    assert!(starts[10] < 700, "{starts:?}");
    assert!(writes <= 104, "{writes}");

    // Slow writes are made less often.
    let write = Duration::from_millis(100);
    let (starts, writes) = slow_fan_out(Duration::from_secs(60), 200, None, write).await;
    assert!(starts[0] < 1_000, "{starts:?}");
    assert!(writes <= 15, "{writes}");
}

#[tokio::test(start_paused = true)]
async fn connector_limits_add_one_write_to_a_scheduling_pass() {
    // Two nodes for each of 50 connectors that sync one at a time.
    let records = (0..100)
        .map(|i| {
            PipeRecord::new(
                "sql:main",
                &format!("sql:c{:02}", i / 2),
                &format!("m{i:03}"),
                None,
            )
        })
        .collect();
    let h = Harness::new(records, MemoryStateData::default());
    let mut options = ExecutorOptions {
        workers: 200,
        ..ExecutorOptions::default()
    };
    options.limits.connectors = (0..50).map(|i| (format!("sql:c{i:02}"), 1)).collect();
    let (_, record) = h.run(Selection::filter(Default::default()), options).await;
    assert!(record.run.success.unwrap(), "{:?}", record.run.message);
    // The plan, two for each half that starts, one for the last ones and the finished run.
    let writes = h.state.run_writes.lock().unwrap().len();
    assert!(writes <= 7, "{writes}");
}
