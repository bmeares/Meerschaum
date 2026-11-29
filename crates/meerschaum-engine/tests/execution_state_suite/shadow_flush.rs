//! Atomic shadow-table swap flushes, failure cleanup, blocked refusal, unsupported fallback,
//! and interactive `ConfirmFn` (`FlushDecision`) end-to-end tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::*;
use indexmap::IndexMap;
use meerschaum_connector::{
    Connector, ConnectorError, ConnectorResult, DataQuery, DateBound, InstanceConnector, PipeId,
    PipesKeys, PipesKeysQuery, ShadowFlushSupport, ShadowSwapOutcome, SyncOptions, async_trait,
};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_connector_sql::driver::SqlValue;
use meerschaum_core::success::SyncResult;
use meerschaum_core::{Map, Pipe, SuccessTuple};
use meerschaum_engine::{
    Action, Depth, Engine, FlushDecision, InstanceState, NodeStatus, RunOptions, Selection,
    StateSource, StaticRegistry,
};
use meerschaum_kernel::Frame;
use serde_json::json;

#[derive(Clone)]
enum SwapBehavior {
    PerformSwap,
    Blocked(String),
    Error(String),
}

struct ShadowTestInstance {
    inner: Arc<SqlConnector>,
    support: ShadowFlushSupport,
    swap_behavior: SwapBehavior,
    fail_shadow_sync: AtomicBool,
    cleared: Mutex<Vec<String>>,
    swapped: Mutex<Vec<(String, String)>>,
    cleaned: Mutex<Vec<String>>,
    synced_targets: Mutex<Vec<String>>,
}

impl ShadowTestInstance {
    fn new(
        inner: Arc<SqlConnector>,
        support: ShadowFlushSupport,
        swap_behavior: SwapBehavior,
    ) -> Self {
        Self {
            inner,
            support,
            swap_behavior,
            fail_shadow_sync: AtomicBool::new(false),
            cleared: Mutex::new(Vec::new()),
            swapped: Mutex::new(Vec::new()),
            cleaned: Mutex::new(Vec::new()),
            synced_targets: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl Connector for ShadowTestInstance {
    fn connector_type(&self) -> &str {
        "sql"
    }
    fn label(&self) -> &str {
        "eng"
    }
    async fn test_connection(&self) -> ConnectorResult<bool> {
        Connector::test_connection(self.inner.as_ref()).await
    }
}

#[async_trait]
impl InstanceConnector for ShadowTestInstance {
    async fn register_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        InstanceConnector::register_pipe(self.inner.as_ref(), pipe).await
    }
    async fn get_pipe_attributes(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        InstanceConnector::get_pipe_attributes(self.inner.as_ref(), pipe).await
    }
    async fn get_pipe_id(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        InstanceConnector::get_pipe_id(self.inner.as_ref(), pipe).await
    }
    async fn fetch_pipes_keys(&self, query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
        InstanceConnector::fetch_pipes_keys(self.inner.as_ref(), query).await
    }
    async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        InstanceConnector::pipe_exists(self.inner.as_ref(), pipe).await
    }
    async fn drop_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        InstanceConnector::drop_pipe(self.inner.as_ref(), pipe).await
    }
    async fn clear_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        if pipe.connector_keys() != "mrsm"
            && let Ok(target) = pipe.target(None)
        {
            self.cleared.lock().unwrap().push(target);
        }
        InstanceConnector::clear_pipe(self.inner.as_ref(), pipe, query).await
    }
    async fn sync_pipe(&self, pipe: &Pipe, frame: Frame, options: &SyncOptions) -> SuccessTuple {
        if pipe.temporary && self.fail_shadow_sync.load(Ordering::SeqCst) {
            return SuccessTuple::fail("simulated shadow sync write failure");
        }
        if let Ok(target) = pipe.target(None) {
            self.synced_targets.lock().unwrap().push(target);
        }
        InstanceConnector::sync_pipe(self.inner.as_ref(), pipe, frame, options).await
    }
    async fn sync_pipe_with_counts(
        &self,
        pipe: &Pipe,
        frame: Frame,
        options: &SyncOptions,
    ) -> SyncResult {
        if pipe.temporary && self.fail_shadow_sync.load(Ordering::SeqCst) {
            return SyncResult::new(false, "simulated shadow sync write failure");
        }
        if let Ok(target) = pipe.target(None) {
            self.synced_targets.lock().unwrap().push(target);
        }
        InstanceConnector::sync_pipe_with_counts(self.inner.as_ref(), pipe, frame, options).await
    }
    async fn get_pipe_data(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        InstanceConnector::get_pipe_data(self.inner.as_ref(), pipe, query).await
    }
    async fn get_sync_time(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        InstanceConnector::get_sync_time(self.inner.as_ref(), pipe, params, newest).await
    }
    async fn get_pipe_rowcount(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        InstanceConnector::get_pipe_rowcount(self.inner.as_ref(), pipe, query).await
    }
    async fn get_pipe_columns_types(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>> {
        InstanceConnector::get_pipe_columns_types(self.inner.as_ref(), pipe).await
    }
    fn shadow_flush_support(&self, _pipe: &Pipe) -> ShadowFlushSupport {
        self.support.clone()
    }
    async fn swap_shadow_pipe(
        &self,
        live: &Pipe,
        shadow: &Pipe,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let live_tbl = live
            .target(None)
            .map_err(|e| ConnectorError::Backend(e.to_string()))?;
        let shadow_tbl = shadow
            .target(None)
            .map_err(|e| ConnectorError::Backend(e.to_string()))?;
        self.swapped
            .lock()
            .unwrap()
            .push((live_tbl.clone(), shadow_tbl.clone()));
        match &self.swap_behavior {
            SwapBehavior::PerformSwap => {
                self.inner
                    .exec(&format!("DROP TABLE IF EXISTS \"{live_tbl}\""))
                    .await
                    .ok_or_else(|| ConnectorError::Backend("failed to drop live table".into()))?;
                self.inner
                    .exec(&format!(
                        "ALTER TABLE \"{shadow_tbl}\" RENAME TO \"{live_tbl}\""
                    ))
                    .await
                    .ok_or_else(|| {
                        ConnectorError::Backend("failed to rename shadow table".into())
                    })?;
                Ok(ShadowSwapOutcome::Swapped)
            }
            SwapBehavior::Blocked(reason) => Ok(ShadowSwapOutcome::Blocked {
                reason: reason.clone(),
            }),
            SwapBehavior::Error(err) => Err(ConnectorError::Backend(err.clone())),
        }
    }
    async fn cleanup_shadow_pipe(&self, shadow: &Pipe) -> SuccessTuple {
        if let Ok(shadow_tbl) = shadow.target(None) {
            self.cleaned.lock().unwrap().push(shadow_tbl.clone());
            let _ = self
                .inner
                .exec(&format!("DROP TABLE IF EXISTS \"{shadow_tbl}\""))
                .await;
        }
        SuccessTuple::success()
    }
}

async fn setup_pair(tag: &str) -> Env {
    let env = env(tag).await;
    env.exec("CREATE TABLE src (ts INTEGER, id INTEGER, v INTEGER)")
        .await;
    env.exec("INSERT INTO src VALUES (1, 1, 10), (2, 1, 20)")
        .await;
    env.register(
        "raw",
        &json!({
            "sql": "SELECT ts, id, v FROM src",
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "int", "id": "int", "v": "int"},
        }),
    )
    .await;
    env.register(
        "clean",
        &json!({
            "sql": "SELECT ts, id, v * 2 AS v FROM {{ Pipe('sql:eng', 'raw', instance='sql:eng') }}",
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "int", "id": "int", "v": "int"},
        }),
    )
    .await;
    let first = env
        .engine()
        .run(RunOptions {
            selection: Some(
                Selection::refs([env.pipe_ref("clean")]).with_parents(Some(Depth::All)),
            ),
            ..Default::default()
        })
        .await;
    assert!(first.success, "{}", first.message);
    env
}

async fn edit_raw_for_clear_flush(env: &Env, sql: &str, swap: Option<bool>) {
    let mut flush = json!({"mode": "clear"});
    if let Some(s) = swap {
        flush["swap"] = json!(s);
    }
    let edited = env.pipe(
        "raw",
        &json!({
            "sql": sql,
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "int", "id": "int", "v": "int"},
            "flush": flush,
        }),
    );
    let res = env.conn.edit_pipe(&edited, false).await;
    assert!(res.success, "{}", res.message);
}

fn engine_with(env: &Env, inst: Arc<ShadowTestInstance>) -> Engine {
    let reg = Arc::new(
        StaticRegistry::new()
            .with_source(INSTANCE, env.conn.clone())
            .with_instance(INSTANCE, inst),
    );
    Engine::new(reg, env.config())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_swap_replaces_live_table_atomically_and_dirties_children() {
    let env = setup_pair("shadow_swap_ok").await;
    edit_raw_for_clear_flush(&env, "SELECT ts, id, v * 10 AS v FROM src", None).await;

    let stub = Arc::new(ShadowTestInstance::new(
        env.conn.clone(),
        ShadowFlushSupport::Supported,
        SwapBehavior::PerformSwap,
    ));
    let engine = engine_with(&env, stub.clone());
    let run = engine
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            yes: true,
            ..Default::default()
        })
        .await;
    assert!(run.success, "{}", run.message);
    let row = run
        .record
        .as_ref()
        .unwrap()
        .node(&env.pipe_ref("raw"))
        .unwrap();
    assert_eq!(row.action, Action::Flush);
    assert_eq!(row.status, NodeStatus::Succeeded);
    assert!(
        stub.cleared.lock().unwrap().is_empty(),
        "must not clear in place"
    );
    assert!(
        stub.cleaned.lock().unwrap().is_empty(),
        "swapped shadow needs no cleanup"
    );
    let swaps = stub.swapped.lock().unwrap().clone();
    assert_eq!(swaps.len(), 1);
    assert!(swaps[0].1.starts_with("_mrsm_flush_"), "{swaps:?}");
    // Live table now holds the new v * 10 values (100, 200).
    let target = env
        .conn
        .pipe_table_name(&env.conn.sql_pipe(&env.pipe("raw", &json!({}))).unwrap());
    assert_eq!(
        env.conn
            .value(&format!("SELECT SUM(v) FROM {target}"))
            .await,
        Some(SqlValue::Int(300))
    );
    // An unbounded dirty ledger entry `(None, None)` was written for `clean`.
    let state = InstanceState::new(env.registry.clone(), INSTANCE);
    let entries = state
        .ledger_after(INSTANCE, &env.pipe_ref("raw"), 0)
        .await
        .unwrap();
    assert!(
        entries.iter().any(|e| e.begin.is_none() && e.end.is_none()),
        "{entries:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_swap_sync_failure_cleans_up_and_preserves_live_table() {
    let env = setup_pair("shadow_swap_fail").await;
    let before = env.table("raw").await;
    edit_raw_for_clear_flush(&env, "SELECT ts, id, v * 10 AS v FROM src", None).await;

    let stub = Arc::new(ShadowTestInstance::new(
        env.conn.clone(),
        ShadowFlushSupport::Supported,
        SwapBehavior::PerformSwap,
    ));
    stub.fail_shadow_sync.store(true, Ordering::SeqCst);
    let engine = engine_with(&env, stub.clone());
    let run = engine
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            yes: true,
            ..Default::default()
        })
        .await;
    assert!(!run.success);
    assert!(stub.swapped.lock().unwrap().is_empty());
    assert!(stub.cleared.lock().unwrap().is_empty());
    assert_eq!(stub.cleaned.lock().unwrap().len(), 1);
    assert_eq!(
        env.table("raw").await,
        before,
        "live table must stay untouched"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_swap_backend_error_cleans_up_and_preserves_live_table() {
    let env = setup_pair("shadow_swap_err").await;
    let before = env.table("raw").await;
    edit_raw_for_clear_flush(&env, "SELECT ts, id, v * 10 AS v FROM src", None).await;

    let stub = Arc::new(ShadowTestInstance::new(
        env.conn.clone(),
        ShadowFlushSupport::Supported,
        SwapBehavior::Error("rename transaction aborted".into()),
    ));
    let engine = engine_with(&env, stub.clone());
    let run = engine
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            yes: true,
            ..Default::default()
        })
        .await;
    assert!(!run.success);
    let msg = run
        .record
        .as_ref()
        .unwrap()
        .node(&env.pipe_ref("raw"))
        .unwrap()
        .message
        .as_deref()
        .unwrap_or("");
    assert!(msg.contains("rename transaction aborted"), "{msg}");
    assert_eq!(stub.cleaned.lock().unwrap().len(), 1);
    assert!(stub.cleared.lock().unwrap().is_empty());
    assert_eq!(
        env.table("raw").await,
        before,
        "live table must stay untouched"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_swap_blocked_refuses_cleanly_cleans_up_and_preserves_live_table() {
    let env = setup_pair("shadow_swap_blocked").await;
    let before = env.table("raw").await;
    edit_raw_for_clear_flush(&env, "SELECT ts, id, v * 10 AS v FROM src", None).await;

    let stub = Arc::new(ShadowTestInstance::new(
        env.conn.clone(),
        ShadowFlushSupport::Supported,
        SwapBehavior::Blocked("dependent view v_raw references this table".into()),
    ));
    let engine = engine_with(&env, stub.clone());
    let run = engine
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            yes: true,
            ..Default::default()
        })
        .await;
    assert!(!run.success);
    let msg = run
        .record
        .as_ref()
        .unwrap()
        .node(&env.pipe_ref("raw"))
        .unwrap()
        .message
        .as_deref()
        .unwrap_or("");
    assert!(msg.contains("dependent view v_raw"), "{msg}");
    assert!(
        msg.contains("Set flush.swap: false to clear in place instead."),
        "{msg}"
    );
    assert_eq!(stub.cleaned.lock().unwrap().len(), 1);
    assert!(stub.cleared.lock().unwrap().is_empty());
    assert_eq!(
        env.table("raw").await,
        before,
        "live table must stay untouched"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_swap_unsupported_warns_and_falls_back_to_clear_in_place() {
    let env = setup_pair("shadow_swap_unsupported").await;
    edit_raw_for_clear_flush(&env, "SELECT ts, id, v * 10 AS v FROM src", None).await;

    let stub = Arc::new(ShadowTestInstance::new(
        env.conn.clone(),
        ShadowFlushSupport::Unsupported {
            reason: "flavor does not support atomic rename".into(),
        },
        SwapBehavior::PerformSwap,
    ));
    let engine = engine_with(&env, stub.clone());
    let run = engine
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            yes: true,
            ..Default::default()
        })
        .await;
    assert!(run.success, "{}", run.message);
    assert!(stub.swapped.lock().unwrap().is_empty());
    assert_eq!(stub.cleared.lock().unwrap().len(), 1);
    let msg = run
        .record
        .as_ref()
        .unwrap()
        .node(&env.pipe_ref("raw"))
        .unwrap()
        .message
        .as_deref()
        .unwrap_or("");
    assert!(
        msg.contains("flavor does not support atomic rename"),
        "{msg}"
    );
    let target = env
        .conn
        .pipe_table_name(&env.conn.sql_pipe(&env.pipe("raw", &json!({}))).unwrap());
    assert_eq!(
        env.conn
            .value(&format!("SELECT SUM(v) FROM {target}"))
            .await,
        Some(SqlValue::Int(300))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirm_callback_accept_definition_dismisses_flush_through_engine_run() {
    let env = setup_pair("confirm_accept").await;
    let before = env.table("raw").await;
    edit_raw_for_clear_flush(&env, "SELECT ts, id, v * 10 AS v FROM src", Some(false)).await;

    // 1. KeepPending leaves the pipe in flush_pending without touching data.
    let keep = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            interactive: true,
            foreground: true,
            confirm: Some(Arc::new(|_| FlushDecision::KeepPending)),
            ..Default::default()
        })
        .await;
    assert!(keep.success, "{}", keep.message);
    assert_eq!(keep.flush_pending().len(), 1);
    assert_eq!(env.table("raw").await, before);

    // 2. AcceptDefinition accepts the new definition, advances the stored hash, and runs forward
    //    without clearing.
    let accept = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            interactive: true,
            foreground: true,
            confirm: Some(Arc::new(|_| FlushDecision::AcceptDefinition)),
            ..Default::default()
        })
        .await;
    assert!(accept.success, "{}", accept.message);
    assert!(accept.flush_pending().is_empty());
    let row = accept
        .record
        .as_ref()
        .unwrap()
        .node(&env.pipe_ref("raw"))
        .unwrap();
    assert_eq!(row.action, Action::Root);
    assert_eq!(row.status, NodeStatus::Succeeded);

    // Next plan sees no definition change.
    let next = env
        .engine()
        .plan(&RunOptions {
            selection: Some(Selection::refs([env.pipe_ref("raw")]).with_graph(true)),
            ..Default::default()
        })
        .await
        .unwrap();
    let node = next.plan.node(&env.pipe_ref("raw")).unwrap();
    assert_eq!(node.action, Action::Root);
    assert!(!node.definition_changed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bare_sync_pipe_enforces_per_pipe_lease_and_succeeds_after_release() {
    use std::time::Duration;

    let env = setup_pair("bare_sync_lease").await;
    let raw = env.pipe(
        "raw",
        &json!({
            "sql": "SELECT ts, id, v FROM src",
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "int", "id": "int", "v": "int"},
        }),
    );
    env.exec("INSERT INTO src VALUES (3, 1, 30)").await;
    let before = env.table("raw").await;

    let engine = env.engine_with(|c| {
        c.lease_wait = Duration::from_millis(200);
        c.lease_poll = Duration::from_millis(25);
    });

    // While an external holder owns the lease on `raw`, bare `Engine::sync_pipe` must refuse
    // cleanly without mutating the table.
    let acquired = env
        .conn
        .acquire_pipe_lease(&raw, "external-holder", Duration::from_secs(30))
        .await
        .unwrap();
    assert!(acquired);

    let contended = engine
        .sync_pipe(&raw, None, &meerschaum_engine::SyncArgs::default())
        .await;
    assert!(!contended.success, "expected lease contention");
    assert!(
        contended.message.contains("another process is syncing"),
        "{}",
        contended.message
    );
    assert_eq!(
        env.table("raw").await,
        before,
        "contended bare sync must leave table untouched"
    );

    // Same-process outer `with_pipe_lease` must also exclude a concurrent `sync_pipe` on the same
    // Engine (distinct per-operation holders).
    env.conn
        .release_pipe_lease(&raw, "external-holder")
        .await
        .unwrap();
    let nested_contended = engine
        .with_pipe_lease(&raw, || async {
            engine
                .sync_pipe(&raw, None, &meerschaum_engine::SyncArgs::default())
                .await
        })
        .await
        .unwrap();
    assert!(!nested_contended.success);
    assert!(
        nested_contended
            .message
            .contains("another process is syncing"),
        "{}",
        nested_contended.message
    );

    // Once released, bare `Engine::sync_pipe` succeeds and syncs row ts=3.
    let synced = engine
        .sync_pipe(&raw, None, &meerschaum_engine::SyncArgs::default())
        .await;
    assert!(synced.success, "{}", synced.message);
    assert_eq!(env.rowcount("raw").await, 3);
}
