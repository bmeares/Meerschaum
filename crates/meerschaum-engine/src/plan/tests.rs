use super::*;
use crate::graph::{GraphOptions, GraphWarning};
use crate::node::PipeRecord;
use crate::selection::{Depth, Pipeline, Selection};
use crate::state::{MemoryState, MemoryStateData};
use chrono::{TimeZone, Utc};
use meerschaum_core::Value;

#[test]
fn chunk_budget_is_per_pipe() {
    let axis = Axis::int("seq", None, 1, 0);
    let ranges = [
        Interval::new(Some(1), Some(4)),
        Interval::new(Some(10), Some(13)),
    ];
    let mut warnings = Vec::new();
    let chunks = chunks_for(&axis, &ranges, 4, &mut warnings, None);
    assert!(
        chunks.len() <= 4,
        "allocated {} chunks for a budget of 4",
        chunks.len()
    );
    for position in [1, 2, 3, 10, 11, 12] {
        assert!(chunks.iter().any(|chunk| {
            chunk
                .begin
                .as_ref()
                .and_then(|value| axis.pos(value))
                .is_none_or(|begin| begin <= position)
                && chunk
                    .end
                    .as_ref()
                    .and_then(|value| axis.pos(value))
                    .is_none_or(|end| position < end)
        }));
    }
    assert!(!warnings.is_empty());
}

#[test]
fn chunk_budget_covers_many_disjoint_ranges() {
    let axis = Axis::int("seq", None, 1, 0);
    let ranges: Vec<_> = (0..20)
        .map(|index| Interval::new(Some(index * 10), Some(index * 10 + 1)))
        .collect();
    let mut warnings = Vec::new();
    let chunks = chunks_for(&axis, &ranges, 4, &mut warnings, None);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].begin, Some(Bound::Int(0)));
    assert_eq!(chunks[0].end, Some(Bound::Int(191)));
    assert!(!warnings.is_empty());
}

#[test]
fn chunk_budget_handles_extreme_integer_bounds_without_expanding() {
    let axis = Axis::int("seq", None, 1, 0);
    let mut warnings = Vec::new();
    let chunks = chunks_for(
        &axis,
        &[Interval::new(Some(i64::MIN), Some(i64::MAX))],
        16,
        &mut warnings,
        None,
    );
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].begin, Some(Bound::Int(i64::MIN)));
    assert_eq!(chunks[0].end, Some(Bound::Int(i64::MAX)));
    assert!(!warnings.is_empty());
}

#[test]
fn chunk_budget_preserves_small_aligned_boundaries() {
    let axis = Axis::int("seq", None, 3, 0);
    for (begin, end) in [(-8, 5), (0, 0), (0, 5), (4, 4), (2, 11)] {
        let expected = get_chunk_bounds(Some(begin), Some(end), true, 3, true, false, None, None)
            .unwrap()
            .into_iter()
            .map(|(begin, end)| to_span(&axis, &Interval::new(begin, end)))
            .collect::<Vec<_>>();
        let actual = chunks_for(
            &axis,
            &[Interval::new(Some(begin), Some(end))],
            16,
            &mut Vec::new(),
            None,
        );
        assert_eq!(actual, expected);
    }
}

fn rec(metric: &str, json: &str) -> PipeRecord {
    PipeRecord::new("sql:main", "sql:main", metric, None)
        .with_parameters(Value::from_json_str(json).unwrap().to_map())
}

fn r(metric: &str) -> PipeRef {
    PipeRef::new("sql:main", "sql:main", metric, None)
}

fn dt(day: u32, hour: u32) -> Bound {
    Bound::Datetime(Utc.with_ymd_and_hms(2026, 10, day, hour, 0, 0).unwrap())
}

async fn plan_for(
    records: Vec<PipeRecord>,
    state: MemoryStateData,
    target: &str,
    options: PlanOptions,
) -> Plan {
    let graph = Graph::build(records, &GraphOptions::default());
    let sub = Pipeline::new(Selection::refs([r(target)]).with_parents(Some(Depth::All)))
        .resolve(&graph)
        .unwrap();
    plan(&graph, &sub, &MemoryState::new(state), &options).await
}

fn pair() -> Vec<PipeRecord> {
    vec![
        rec(
            "p",
            r#"{"columns": {"datetime": "ts"}, "verify": {"chunk_days": 1}}"#,
        ),
        rec(
            "c",
            r#"{"columns": {"datetime": "ts"}, "verify": {"chunk_days": 1},
                "fetch": {"backtrack_minutes": 0}, "parents": ["Pipe('sql:main', 'p')"]}"#,
        ),
    ]
}

#[tokio::test]
async fn watermark_fallback_without_a_cursor() {
    // First engine run, the child is behind: incremental from its own watermark.
    let mut state = MemoryStateData::default();
    state.watermarks.insert(r("p"), Some(dt(12, 6)));
    state.watermarks.insert(r("c"), Some(dt(12, 3)));
    let p = plan_for(pair(), state.clone(), "c", PlanOptions::default()).await;
    let c = p.node(&r("c")).unwrap();
    assert_eq!(c.action, Action::Incremental);
    assert_eq!(
        c.bounds,
        Some(Bounds {
            begin: Begin::At(dt(12, 3)),
            end: Some(dt(12, 6))
        })
    );
    // The child is level with its parent: skip.
    state.watermarks.insert(r("c"), Some(dt(12, 6)));
    let p = plan_for(pair(), state, "c", PlanOptions::default()).await;
    assert_eq!(p.node(&r("c")).unwrap().action, Action::Skip);
}

#[tokio::test]
async fn user_bounds_clamp_and_roots_take_them_verbatim() {
    let mut state = MemoryStateData::default();
    state.watermarks.insert(r("p"), Some(dt(12, 6)));
    state.watermarks.insert(r("c"), Some(dt(10, 0)));
    let options = PlanOptions {
        begin: Some(dt(11, 0)),
        end: Some(dt(12, 0)),
        ..PlanOptions::default()
    };
    let p = plan_for(pair(), state.clone(), "c", options.clone()).await;
    assert_eq!(
        p.node(&r("p")).unwrap().bounds,
        Some(Bounds {
            begin: Begin::At(dt(11, 0)),
            end: Some(dt(12, 0))
        })
    );
    let c = p.node(&r("c")).unwrap();
    assert_eq!(c.action, Action::Incremental);
    assert_eq!(
        c.bounds,
        Some(Bounds {
            begin: Begin::At(dt(11, 0)),
            end: Some(dt(12, 0))
        })
    );
    assert_eq!(c.chunks.len(), 1);
    // Requested bounds entirely past the window: nothing to do.
    let options = PlanOptions {
        begin: Some(dt(13, 0)),
        ..PlanOptions::default()
    };
    let p = plan_for(pair(), state, "c", options).await;
    assert_eq!(p.node(&r("c")).unwrap().action, Action::Skip);
}

#[tokio::test]
async fn a_columns_change_is_a_definition_change() {
    let old =
        Value::from_json_str(r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1"}"#).unwrap();
    let mut state = MemoryStateData::default();
    state.definition_hashes.insert(
        r("p"),
        crate::ledger::definition_hash(old.as_map().unwrap()),
    );
    let options = PlanOptions {
        yes: true,
        ..PlanOptions::default()
    };
    // The same definition: no definition change, no flush.
    let same = vec![rec(
        "p",
        r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1", "flush": {"mode": "clear"}}"#,
    )];
    let p = plan_for(same, state.clone(), "p", options.clone()).await;
    assert_ne!(p.nodes[0].action, Action::Flush);
    assert!(!p.nodes[0].definition_changed);

    // The datetime column was renamed on a pipe opted into `flush: { mode: clear }`: flush.
    let renamed = vec![rec(
        "p",
        r#"{"columns": {"datetime": "time"}, "sql": "SELECT 1", "flush": {"mode": "clear"}}"#,
    )];
    let p = plan_for(renamed, state.clone(), "p", options.clone()).await;
    assert_eq!(p.nodes[0].action, Action::Flush);
    assert!(p.nodes[0].definition_changed);
    assert!(
        p.nodes[0].reason.contains("columns"),
        "{}",
        p.nodes[0].reason
    );

    // Without `flush.mode` and without `auto_flush`, even `--yes` syncs forward with a warning.
    let renamed_default = vec![rec(
        "p",
        r#"{"columns": {"datetime": "time"}, "sql": "SELECT 1"}"#,
    )];
    let p = plan_for(renamed_default, state.clone(), "p", options.clone()).await;
    assert_eq!(p.nodes[0].action, Action::Root);
    assert!(p.nodes[0].definition_changed);
    assert!(!p.nodes[0].clear);
    assert!(!p.has_blocking_flush());
    assert!(
        p.nodes[0]
            .warnings
            .iter()
            .any(|w| w.contains("syncing forward")),
        "{:?}",
        p.nodes[0].warnings
    );

    // A legacy v1 hash (dtypes, fetch, sql only) of an unchanged definition is a baseline.
    let mut legacy = MemoryStateData::default();
    legacy.definition_hashes.insert(
        r("p"),
        crate::ledger::legacy_definition_hash(old.as_map().unwrap()),
    );
    let same = vec![rec(
        "p",
        r#"{"columns": {"datetime": "time"}, "sql": "SELECT 1", "flush": "clear"}"#,
    )];
    let p = plan_for(same, legacy, "p", options).await;
    assert_ne!(p.nodes[0].action, Action::Flush);
}

#[tokio::test]
async fn decline_and_confirm() {
    let records = vec![rec(
        "p",
        r#"{"sql": "SELECT 1", "flush": {"mode": "clear"}}"#,
    )];
    let mut state = MemoryStateData::default();
    state.definition_hashes.insert(r("p"), "v3:old".into());
    let options = PlanOptions {
        interactive: true,
        foreground: true,
        ..PlanOptions::default()
    };
    let mut p = plan_for(records.clone(), state.clone(), "p", options.clone()).await;
    assert!(p.needs_confirmation());
    assert!(p.has_blocking_flush());
    let rendered = p.to_string();
    assert!(rendered.contains("flush?"), "{rendered}");
    assert!(rendered.contains("destructive flush"), "{rendered}");
    p.decline_flushes();
    assert_eq!(p.nodes[0].action, Action::FlushPending);
    assert!(p.has_blocking_flush());

    let mut p = plan_for(records.clone(), state.clone(), "p", options).await;
    p.confirm_flushes();
    assert!(!p.needs_confirmation());
    assert_eq!(p.nodes[0].action, Action::Flush);
    assert!(p.has_blocking_flush());
    assert_eq!(
        p.nodes[0].bounds,
        Some(Bounds {
            begin: Begin::Unbounded,
            end: None
        })
    );

    // Interactive without foreground (e.g. background job) never prompts; it pauses in flush_pending.
    let bg_interactive = PlanOptions {
        interactive: true,
        foreground: false,
        ..PlanOptions::default()
    };
    let p = plan_for(records.clone(), state.clone(), "p", bg_interactive).await;
    assert_eq!(p.nodes[0].action, Action::FlushPending);
    assert!(!p.needs_confirmation());

    // `--skip-flush` dismisses the definition diff without flushing or pausing.
    let skip = PlanOptions {
        skip_flush: true,
        ..PlanOptions::default()
    };
    let p = plan_for(records.clone(), state.clone(), "p", skip).await;
    assert_eq!(p.nodes[0].action, Action::Root);
    assert!(p.nodes[0].definition_changed);
    assert!(!p.nodes[0].clear);
    assert!(!p.has_blocking_flush());
    assert!(
        p.nodes[0]
            .warnings
            .iter()
            .any(|w| w.contains("--skip-flush")),
        "{:?}",
        p.nodes[0].warnings
    );

    // A hash from another scheme is not a change.
    state.definition_hashes.insert(r("p"), "v0:old".into());
    let p = plan_for(records, state, "p", PlanOptions::default()).await;
    assert_eq!(p.nodes[0].action, Action::Root);
}

#[test]
fn action_and_plan_options_accept_legacy_rebuild_aliases() {
    assert_eq!(
        serde_json::from_str::<Action>(r#""rebuild""#).unwrap(),
        Action::Flush
    );
    assert_eq!(
        serde_json::from_str::<Action>(r#""rebuild_pending""#).unwrap(),
        Action::FlushPending
    );
    assert_eq!(serde_json::to_string(&Action::Flush).unwrap(), r#""flush""#);
    assert_eq!(
        serde_json::to_string(&Action::FlushPending).unwrap(),
        r#""flush_pending""#
    );
    let opts: PlanOptions = serde_json::from_str(r#"{"auto_rebuild": true}"#).unwrap();
    assert!(opts.auto_flush);
    assert!(opts.flush_swap);
    assert!(!opts.foreground);
    assert!(!opts.skip_flush);
}

#[test]
fn begin_serde() {
    for (b, json) in [
        (Begin::Default, r#""""#),
        (Begin::Unbounded, "null"),
        (Begin::At(Bound::Int(5)), "5"),
    ] {
        assert_eq!(serde_json::to_string(&b).unwrap(), json);
        assert_eq!(serde_json::from_str::<Begin>(json).unwrap(), b);
    }
    assert!(serde_json::from_str::<Begin>(r#""x""#).is_err());
}

#[test]
fn integer_parent_without_a_unit_warns() {
    let graph = Graph::build(
        [
            rec(
                "landing",
                r#"{"columns": {"datetime": "ts_s"}, "dtypes": {"ts_s": "int"}}"#,
            ),
            rec(
                "clean",
                r#"{"columns": {"datetime": "ts"}, "parents": ["Pipe('sql:main', 'landing')"]}"#,
            ),
        ],
        &GraphOptions::default(),
    );
    assert!(matches!(
        graph.warnings(),
        [GraphWarning::AxisUnitInferred { unit, .. }] if unit == "microsecond"
    ));
}

struct FailingState {
    inner: MemoryState,
    fail_definition_hash: Option<(PipeRef, crate::state::StateError)>,
    fail_watermark: Option<(PipeRef, crate::state::StateError)>,
}

impl crate::state::StateSource for FailingState {
    async fn watermark(&self, node: &PipeRef) -> Result<Option<Bound>, crate::state::StateError> {
        if let Some((target, err)) = &self.fail_watermark
            && target == node
        {
            return Err(err.clone());
        }
        self.inner.watermark(node).await
    }

    async fn definition_hash(
        &self,
        node: &PipeRef,
    ) -> Result<Option<String>, crate::state::StateError> {
        if let Some((target, err)) = &self.fail_definition_hash
            && target == node
        {
            return Err(err.clone());
        }
        self.inner.definition_hash(node).await
    }

    async fn cursor(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        child: &PipeRef,
    ) -> Result<Option<crate::ledger::EdgeCursor>, crate::state::StateError> {
        self.inner.cursor(state_instance, parent, child).await
    }

    async fn ledger_after(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        after_seq: i64,
    ) -> Result<Vec<crate::ledger::LedgerEntry>, crate::state::StateError> {
        self.inner
            .ledger_after(state_instance, parent, after_seq)
            .await
    }

    async fn latest_seq(
        &self,
        state_instance: &str,
        parent: &PipeRef,
    ) -> Result<Option<i64>, crate::state::StateError> {
        self.inner.latest_seq(state_instance, parent).await
    }
}

#[tokio::test]
async fn state_read_failures_record_state_errors_and_mark_plan_unplannable() {
    let graph = Graph::build(
        vec![rec(
            "p",
            r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1"}"#,
        )],
        &GraphOptions::default(),
    );
    let sub = Pipeline::new(Selection::refs([r("p")]).with_graph(true))
        .resolve(&graph)
        .unwrap();

    // Definition hash read failure populates both warnings and state_errors.
    let state = FailingState {
        inner: MemoryState::default(),
        fail_definition_hash: Some((
            r("p"),
            crate::state::StateError::Other("ledger table locked".into()),
        )),
        fail_watermark: None,
    };
    let p = plan(&graph, &sub, &state, &PlanOptions::default()).await;
    assert!(p.has_unplannable_state());
    assert!(!p.has_blocking_flush());
    let node = p.node(&r("p")).unwrap();
    assert!(node.has_unplannable_state());
    assert_eq!(
        node.state_errors,
        vec!["cannot read its stored definition: ledger table locked"]
    );
    assert!(
        node.warnings
            .iter()
            .any(|w| w.contains("cannot read its stored definition: ledger table locked")),
        "{:?}",
        node.warnings
    );
    assert_eq!(
        node.unplannable_state_reasons(),
        vec!["cannot read its stored definition: ledger table locked"]
    );

    // Watermark read failure populates both warnings and state_errors.
    let state = FailingState {
        inner: MemoryState::default(),
        fail_definition_hash: None,
        fail_watermark: Some((
            r("p"),
            crate::state::StateError::Unreachable {
                instance: "sql:main".into(),
                message: "connection refused".into(),
            },
        )),
    };
    let p = plan(&graph, &sub, &state, &PlanOptions::default()).await;
    assert!(p.has_unplannable_state());
    let node = p.node(&r("p")).unwrap();
    assert!(node.has_unplannable_state());
    assert_eq!(
        node.state_errors,
        vec!["cannot read its latest data: instance 'sql:main' is unreachable: connection refused"]
    );
    assert!(
        node.warnings
            .iter()
            .any(|w| w.contains("cannot read its latest data")),
        "{:?}",
        node.warnings
    );
    assert_eq!(
        p.unplannable_state_nodes()
            .map(|n| n.pipe_ref.clone())
            .collect::<Vec<_>>(),
        vec![r("p")]
    );
}

#[tokio::test]
async fn upstream_failed_node_is_unplannable_and_state_errors_serde_is_backwards_compatible() {
    let parent_ref = PipeRef::new("sql:remote", "sql:remote", "p", None);
    let child_ref = r("c");
    let records = vec![
        PipeRecord::new("sql:remote", "sql:remote", "p", None).with_parameters(
            Value::from_json_str(r#"{"columns": {"datetime": "ts"}}"#)
                .unwrap()
                .to_map(),
        ),
        rec(
            "c",
            r#"{"columns": {"datetime": "ts"}, "parents": ["Pipe('sql:remote', 'p', instance='sql:remote')"]}"#,
        ),
    ];
    let graph = Graph::build(records, &GraphOptions::default());
    let sub = Pipeline::new(Selection::refs([child_ref.clone()]).with_parents(Some(Depth::All)))
        .resolve(&graph)
        .unwrap();
    let mut state = MemoryStateData::default();
    state.unreachable_instances.push("sql:remote".into());

    let p = plan(
        &graph,
        &sub,
        &MemoryState::new(state),
        &PlanOptions::default(),
    )
    .await;
    assert!(p.has_unplannable_state());
    assert!(!p.has_blocking_flush());

    let child = p.node(&child_ref).unwrap();
    assert_eq!(child.action, Action::UpstreamFailed);
    assert!(child.state_errors.is_empty());
    assert!(child.has_unplannable_state());
    let reasons = child.unplannable_state_reasons();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(
        reasons[0].contains("sql:remote") && reasons[0].contains("unreachable"),
        "{reasons:?}"
    );
    // Parent also fails reading its own definition_hash/watermark on sql:remote.
    let parent = p.node(&parent_ref).unwrap();
    assert!(parent.has_unplannable_state());
    assert_eq!(parent.state_errors.len(), 2, "{:?}", parent.state_errors);

    // Backwards-compatible serde: empty `state_errors` is omitted from JSON, non-empty is emitted.
    let clean_graph = Graph::build(
        vec![rec("p", r#"{"columns": {"datetime": "ts"}}"#)],
        &GraphOptions::default(),
    );
    let clean_sub = Pipeline::new(Selection::refs([r("p")]).with_graph(true))
        .resolve(&clean_graph)
        .unwrap();
    let clean_plan = plan(
        &clean_graph,
        &clean_sub,
        &MemoryState::default(),
        &PlanOptions::default(),
    )
    .await;
    assert!(!clean_plan.has_unplannable_state());
    let clean_node = clean_plan.node(&r("p")).unwrap();
    let clean_json = serde_json::to_value(clean_node).unwrap();
    assert!(
        clean_json.get("state_errors").is_none(),
        "empty state_errors should be omitted from JSON: {clean_json}"
    );
    let roundtrip: PlannedNode = serde_json::from_value(clean_json).unwrap();
    assert!(roundtrip.state_errors.is_empty());

    let err_json = serde_json::to_value(parent).unwrap();
    assert_eq!(
        err_json
            .get("state_errors")
            .and_then(|v| v.as_array())
            .map(Vec::len),
        Some(2),
        "non-empty state_errors should serialize: {err_json}"
    );
}

/// Counts watermark reads and fails the first read of `flaky`.
struct CountingState {
    inner: MemoryState,
    flaky: PipeRef,
    reads: std::sync::Mutex<Vec<PipeRef>>,
}

impl crate::state::StateSource for CountingState {
    async fn watermark(&self, node: &PipeRef) -> Result<Option<Bound>, crate::state::StateError> {
        let first = {
            let mut reads = self.reads.lock().unwrap();
            reads.push(node.clone());
            reads.iter().filter(|read| *read == node).count() == 1
        };
        if first && *node == self.flaky {
            return Err(crate::state::StateError::Other("connection reset".into()));
        }
        self.inner.watermark(node).await
    }

    async fn definition_hash(
        &self,
        node: &PipeRef,
    ) -> Result<Option<String>, crate::state::StateError> {
        self.inner.definition_hash(node).await
    }

    async fn cursor(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        child: &PipeRef,
    ) -> Result<Option<crate::ledger::EdgeCursor>, crate::state::StateError> {
        self.inner.cursor(state_instance, parent, child).await
    }

    async fn ledger_after(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        after_seq: i64,
    ) -> Result<Vec<crate::ledger::LedgerEntry>, crate::state::StateError> {
        self.inner
            .ledger_after(state_instance, parent, after_seq)
            .await
    }

    async fn latest_seq(
        &self,
        state_instance: &str,
        parent: &PipeRef,
    ) -> Result<Option<i64>, crate::state::StateError> {
        self.inner.latest_seq(state_instance, parent).await
    }
}

/// A cached plan reads a shared parent once, and one failed read does not reach the children.
#[tokio::test]
async fn a_cached_plan_reads_each_watermark_once_and_retries_a_failure() {
    let child = |metric: &str| {
        rec(
            metric,
            r#"{"columns": {"datetime": "ts"}, "sql": "SELECT * FROM {{ Pipe('sql:main', 'p') }}"}"#,
        )
    };
    let graph = Graph::build(
        vec![
            rec("p", r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1"}"#),
            child("c1"),
            child("c2"),
            child("c3"),
        ],
        &GraphOptions::default(),
    );
    let sub = Pipeline::new(Selection::refs([r("p")]).with_children(Some(Depth::All)))
        .resolve(&graph)
        .unwrap();
    let state = |flaky: &str| CountingState {
        inner: MemoryState::default(),
        flaky: r(flaky),
        reads: Default::default(),
    };
    let reads = |state: &CountingState, metric: &str| {
        let reads = state.reads.lock().unwrap();
        reads.iter().filter(|read| **read == r(metric)).count()
    };

    let steady = state("absent");
    let cached = crate::state::CachedState::new(&steady);
    plan(&graph, &sub, &cached, &PlanOptions::default()).await;
    for metric in ["p", "c1", "c2", "c3"] {
        assert_eq!(reads(&steady, metric), 1, "{metric}");
    }

    let flaky = state("p");
    let cached = crate::state::CachedState::new(&flaky);
    let planned = plan(&graph, &sub, &cached, &PlanOptions::default()).await;
    assert_eq!(reads(&flaky, "p"), 2);
    for metric in ["c1", "c2", "c3"] {
        let node = planned.node(&r(metric)).unwrap();
        assert_ne!(node.action, Action::UpstreamFailed, "{}", node.reason);
    }
}
