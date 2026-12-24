//! Engine state on instances (§5.8, R5, R13): the `mrsm:engine_*` internal pipes.
//!
//! [`InstanceState`] implements [`StateSource`] and [`StateWriter`] over any
//! [`InstanceConnector`]: every row lives in a `temporary`, `static` pipe
//! `Pipe('mrsm', 'engine_<name>', instance=..., target='mrsm_engine_<name>')` (on SQL schema
//! flavors in `_mrsm_internal`, namespaced by the instance schema: [`engine_pipe_on`]), keyed on
//! `pipe_ref` (never `pipe_id`). Writes go through `sync_pipe(check_existing=False,
//! enforce=False, _check_temporary_tables=False)` with rows built in memory, so no dtype
//! inference query precedes them.
//!
//! Where each row lives:
//!
//! | Row | Instance |
//! |---|---|
//! | watermark | read with `get_sync_time` on the pipe's own instance (not persisted) |
//! | definition hash (`engine_state`) | the pipe's own instance |
//! | ledger entries, cursors | the edge's state instance (the child's, §5.1) |
//! | runs, nodes, events | the engine's home instance (`-i`, or the configured default) |
//!
//! **Sequence numbers.** The ledger's per-pipe `seq` is the stored maximum plus one, read under
//! the node's lease (two engine runs never sync the same pipe at once) and an in-process lock.
//! The trait has no atomic counter yet; see the crate README's requests.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, RwLock};

use chrono::{DateTime, Timelike, Utc};
use indexmap::IndexMap;
use meerschaum_connector::pipe_ops::{
    Doc, REMOTE_STATE_HASH_PREFIX, frame_to_docs, remote_state_key,
};
use meerschaum_connector::{ConnectorError, DataQuery, DateBound, InstanceConnector, SyncOptions};
use meerschaum_core::success::Bound;
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::enforce::{PipeDtypesContext, PipeInput, pipe_enforce_dtypes};
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};

use crate::events::EventRow;
use crate::graph::EdgeRole;
use crate::ledger::{EdgeCursor, LedgerEntry};
use crate::node::PipeRef;
use crate::plan::Action;
use crate::registry::ConnectorRegistry;
use crate::runs::{EnginePipe, NodeRow, NodeStatus, RunRecord, RunRow, StateRow};
use crate::state::{StateError, StateSource, StateWriter};
use crate::sync::date_bound_to_bound;

/// The internal pipe for one kind of engine state on an instance, at the default placement
/// (target `mrsm_engine_<name>` beside the instance's tables). Readers and writers use
/// [`engine_pipe_on`], which asks the instance connector where its state lives.
pub fn engine_pipe(instance_keys: &str, kind: EnginePipe) -> Pipe {
    Pipe::builder("mrsm", kind.metric_key())
        .instance(instance_keys)
        .parameters(kind.parameters())
        .kwarg("temporary", true)
        .kwarg("static", true)
        .kwarg("cache", false)
        .build()
        .expect("static engine pipe keys are valid")
}

/// The internal pipe for one kind of engine state on the instance `conn` (registered as
/// `instance_keys`): [`InstanceConnector::engine_state_pipe`], so a SQL instance places it in
/// its internal schema, namespaced by the instance schema (§5.8).
pub async fn engine_pipe_on(
    conn: &dyn InstanceConnector,
    instance_keys: &str,
    kind: EnginePipe,
) -> Result<Pipe, ConnectorError> {
    Ok(conn
        .engine_state_pipe(instance_keys, kind.metric_key())
        .await?
        .unwrap_or_else(|| engine_pipe(instance_keys, kind)))
}

/// A bound as stored in a `json` column: `{"datetime": "<ISO>"}` or `{"int": n}`. Explicitly
/// typed so that a datetime is never confused with a string.
pub fn bound_to_json(b: &Bound) -> serde_json::Value {
    match b {
        Bound::Datetime(dt) => serde_json::json!({"datetime": dt.to_rfc3339()}),
        Bound::Int(i) => serde_json::json!({"int": i}),
    }
}

/// Parse a stored bound (also accepts a bare ISO string or integer).
pub fn bound_from_json(j: &serde_json::Value) -> Option<Bound> {
    match j {
        serde_json::Value::Object(m) => {
            if let Some(i) = m.get("int").and_then(serde_json::Value::as_i64) {
                return Some(Bound::Int(i));
            }
            m.get("datetime")
                .and_then(serde_json::Value::as_str)
                .and_then(parse_dt)
                .map(Bound::Datetime)
        }
        serde_json::Value::Number(n) => n.as_i64().map(Bound::Int),
        serde_json::Value::String(s) => parse_dt(s).map(Bound::Datetime),
        _ => None,
    }
}

fn parse_dt(s: &str) -> Option<DateTime<Utc>> {
    meerschaum_kernel::value::parse_datetime_value(s)
        .map(|d| DateTime::<Utc>::from_naive_utc_and_offset(d.utc, Utc))
}

fn kv_json(b: Option<&Bound>) -> KValue {
    b.map(|b| KValue::json(bound_to_json(b)))
        .unwrap_or(KValue::Null)
}

fn kv_dt(dt: DateTime<Utc>) -> KValue {
    KValue::Datetime(DateTimeValue::utc(dt.naive_utc()))
}

fn kv_opt_dt(dt: Option<DateTime<Utc>>) -> KValue {
    dt.map(kv_dt).unwrap_or(KValue::Null)
}

fn kv_str(s: impl Into<String>) -> KValue {
    KValue::Str(s.into())
}

fn kv_opt_str(s: Option<&str>) -> KValue {
    s.map(kv_str).unwrap_or(KValue::Null)
}

fn kv_float(f: Option<f64>) -> KValue {
    f.map(KValue::Float).unwrap_or(KValue::Null)
}

/// Read a doc field as a bound.
fn doc_bound(doc: &Doc, key: &str) -> Option<Bound> {
    match doc.get(key)? {
        KValue::Json(j) => bound_from_json(&j.to_json()),
        KValue::Str(s) => serde_json::from_str(s)
            .ok()
            .and_then(|j: serde_json::Value| bound_from_json(&j))
            .or_else(|| parse_dt(s).map(Bound::Datetime)),
        KValue::Int(i) => Some(Bound::Int(*i)),
        KValue::Datetime(d) => Some(Bound::Datetime(DateTime::from_naive_utc_and_offset(
            d.utc, Utc,
        ))),
        _ => None,
    }
}

fn doc_str(doc: &Doc, key: &str) -> Option<String> {
    doc.get(key).filter(|v| !v.is_na()).map(|v| match v {
        KValue::Str(s) => s.clone(),
        other => other.py_str(),
    })
}

fn doc_int(doc: &Doc, key: &str) -> Option<i64> {
    match doc.get(key)? {
        KValue::Int(i) => Some(*i),
        KValue::Float(f) if f.is_finite() => Some(*f as i64),
        KValue::Bool(b) => Some(*b as i64),
        KValue::Str(s) => s.trim().parse().ok(),
        KValue::Decimal(d) => Some(d.to_f64() as i64),
        _ => None,
    }
}

fn doc_float(doc: &Doc, key: &str) -> Option<f64> {
    match doc.get(key)? {
        KValue::Float(f) if f.is_finite() => Some(*f),
        KValue::Int(i) => Some(*i as f64),
        KValue::Str(s) => s.trim().parse().ok(),
        KValue::Decimal(d) => Some(d.to_f64()),
        _ => None,
    }
}

fn doc_dt(doc: &Doc, key: &str) -> Option<DateTime<Utc>> {
    match doc.get(key)? {
        KValue::Datetime(d) => Some(DateTime::from_naive_utc_and_offset(d.utc, Utc)),
        KValue::Str(s) => parse_dt(s),
        _ => None,
    }
}

fn doc_bool(doc: &Doc, key: &str) -> Option<bool> {
    match doc.get(key)? {
        KValue::Bool(b) => Some(*b),
        KValue::Int(i) => Some(*i != 0),
        KValue::Str(s) => Some(matches!(s.as_str(), "True" | "true" | "1")),
        _ => None,
    }
}

fn parse_enum<T: serde::de::DeserializeOwned>(s: Option<String>) -> Option<T> {
    serde_json::from_value(serde_json::Value::String(s?)).ok()
}

fn str_map(pairs: &[(&str, Value)]) -> Map {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// The configured dtypes of an engine pipe, as an enforcement context (no instance query).
fn static_ctx(kind: EnginePipe) -> PipeDtypesContext {
    let dtypes: IndexMap<String, String> = match kind.parameters().get("dtypes") {
        Some(Value::Map(m)) => m
            .iter()
            .map(|(k, v)| (k.clone(), meerschaum_core::pyfmt::py_str(v)))
            .collect(),
        _ => IndexMap::new(),
    };
    PipeDtypesContext {
        explicit_dtypes: dtypes.clone(),
        dtypes,
        enforce: true,
        tz_aware: true,
        mixed_numerics: true,
    }
}

/// Build a frame for an engine pipe from rows (dtype-enforced in memory).
pub fn engine_frame(kind: EnginePipe, docs: Vec<Doc>) -> Result<Frame, StateError> {
    pipe_enforce_dtypes(PipeInput::Docs(docs), &static_ctx(kind))
        .map_err(|e| StateError::Other(format!("cannot build {} rows: {e}", kind.metric_key())))
}

fn unreachable(instance: &str, e: impl std::fmt::Display) -> StateError {
    StateError::Unreachable {
        instance: instance.to_string(),
        message: e.to_string(),
    }
}

/// Rows of `mrsm:engine_nodes` as documents. The partition key stays at the run's
/// start across progress updates; `actual_started` records the first sync attempt.
pub fn node_doc(row: &NodeRow, run_started: DateTime<Utc>) -> Doc {
    [
        ("run_id", kv_str(&row.run_id)),
        ("pipe_ref", kv_str(row.pipe_ref.as_str())),
        (
            "registration_ref",
            kv_str(
                row.registration_ref
                    .as_ref()
                    .unwrap_or(&row.pipe_ref)
                    .as_str(),
            ),
        ),
        (
            "registration_id",
            kv_opt_str(row.registration_id.as_deref()),
        ),
        ("action", kv_str(row.action.name())),
        (
            "status",
            kv_str(
                serde_json::to_value(row.status)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
            ),
        ),
        ("reason", kv_str(&row.reason)),
        ("begin", kv_json(row.begin.as_ref())),
        ("end", kv_json(row.end.as_ref())),
        ("num_chunks", KValue::Int(row.num_chunks as i64)),
        ("attempts", KValue::Int(row.attempts as i64)),
        ("started", kv_dt(run_started)),
        ("actual_started", kv_opt_dt(row.started)),
        ("finished", kv_opt_dt(row.finished)),
        ("duration_seconds", kv_float(row.duration_seconds)),
        ("inserted", KValue::Int(row.inserted as i64)),
        ("updated", KValue::Int(row.updated as i64)),
        ("upserted", KValue::Int(row.upserted as i64)),
        ("deleted", KValue::Int(row.deleted as i64)),
        ("message", kv_opt_str(row.message.as_deref())),
        ("planned_start_seconds", kv_float(row.planned_start_seconds)),
        ("slack_seconds", kv_float(row.slack_seconds)),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

/// A `mrsm:engine_nodes` document as a row.
pub fn node_from_doc(doc: &Doc) -> Option<NodeRow> {
    let pipe_ref = PipeRef::from_string(doc_str(doc, "pipe_ref")?);
    let action: Action = parse_enum(doc_str(doc, "action")).unwrap_or(Action::Skip);
    let mut row = NodeRow::new(
        &doc_str(doc, "run_id")?,
        &pipe_ref,
        action,
        &doc_str(doc, "reason").unwrap_or_default(),
    );
    row.status = parse_enum(doc_str(doc, "status")).unwrap_or(NodeStatus::Pending);
    row.registration_id = doc_str(doc, "registration_id");
    row.registration_ref = doc_str(doc, "registration_ref")
        .filter(|reference| reference != row.pipe_ref.as_str())
        .map(PipeRef::from_string);
    row.begin = doc_bound(doc, "begin");
    row.end = doc_bound(doc, "end");
    row.num_chunks = doc_int(doc, "num_chunks").unwrap_or(0).max(0) as usize;
    row.attempts = doc_int(doc, "attempts").unwrap_or(0).max(0) as u32;
    row.started = if doc.contains_key("actual_started") {
        doc_dt(doc, "actual_started")
            .or_else(|| (row.attempts > 0).then(|| doc_dt(doc, "started")).flatten())
    } else {
        doc_dt(doc, "started")
    };
    row.finished = doc_dt(doc, "finished");
    // (Only when the row was read with those columns: history reads select a subset.)
    if doc.contains_key("attempts") && row.attempts == 0 && row.finished.is_none() {
        // Legacy rows without an actual start use the run’s partition timestamp.
        row.started = None;
    }
    row.duration_seconds = doc_float(doc, "duration_seconds");
    row.inserted = doc_int(doc, "inserted").unwrap_or(0).max(0) as u64;
    row.updated = doc_int(doc, "updated").unwrap_or(0).max(0) as u64;
    row.upserted = doc_int(doc, "upserted").unwrap_or(0).max(0) as u64;
    row.deleted = doc_int(doc, "deleted").unwrap_or(0).max(0) as u64;
    row.message = doc_str(doc, "message");
    row.planned_start_seconds = doc_float(doc, "planned_start_seconds");
    row.slack_seconds = doc_float(doc, "slack_seconds");
    Some(row)
}

/// A `mrsm:engine_runs` row as a document.
pub fn run_doc(run: &RunRow) -> Doc {
    [
        ("run_id", kv_str(&run.run_id)),
        ("started", kv_dt(run.started)),
        ("finished", kv_opt_dt(run.finished)),
        (
            "success",
            run.success.map(KValue::Bool).unwrap_or(KValue::Null),
        ),
        ("message", kv_opt_str(run.message.as_deref())),
        (
            "targets",
            KValue::json(serde_json::Value::Array(
                run.targets
                    .iter()
                    .map(|t| serde_json::Value::String(t.to_string()))
                    .collect(),
            )),
        ),
        ("workers", KValue::Int(run.workers as i64)),
        ("num_nodes", KValue::Int(run.num_nodes as i64)),
        ("resumed_from", kv_opt_str(run.resumed_from.as_deref())),
        ("holder", kv_str(&run.holder)),
        ("selection", kv_opt_str(run.selection.as_deref())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

/// A `mrsm:engine_runs` document as a row.
pub fn run_from_doc(doc: &Doc) -> Option<RunRow> {
    let targets = match doc.get("targets") {
        Some(KValue::Json(j)) => j
            .to_json()
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().map(PipeRef::from_string))
            .collect(),
        Some(KValue::Str(s)) => serde_json::from_str::<Vec<String>>(s)
            .unwrap_or_default()
            .into_iter()
            .map(PipeRef::from_string)
            .collect(),
        _ => Vec::new(),
    };
    Some(RunRow {
        run_id: doc_str(doc, "run_id")?,
        started: doc_dt(doc, "started")?,
        finished: doc_dt(doc, "finished"),
        success: doc_bool(doc, "success"),
        message: doc_str(doc, "message"),
        targets,
        workers: doc_int(doc, "workers").unwrap_or(0).max(0) as usize,
        num_nodes: doc_int(doc, "num_nodes").unwrap_or(0).max(0) as usize,
        resumed_from: doc_str(doc, "resumed_from"),
        holder: doc_str(doc, "holder").unwrap_or_default(),
        selection: doc_str(doc, "selection"),
    })
}

/// A run as [`InstanceState::run_activity_rows`] reads it: when it started and how it ended.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivityRow {
    /// The run ID (name, UTC start time, and collision suffix).
    pub run_id: String,
    /// When the run started.
    pub started: DateTime<Utc>,
    /// When the run ended (`None` while running).
    pub finished: Option<DateTime<Utc>>,
    /// Whether it succeeded.
    pub success: Option<bool>,
}

/// A node row as [`InstanceState::window_nodes`] reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowNode {
    /// The run.
    pub run_id: String,
    /// The node.
    pub pipe_ref: PipeRef,
    /// When the run started (the rows' datetime axis).
    pub run_started: DateTime<Utc>,
    /// The planned action.
    pub action: Action,
    /// The outcome.
    pub status: NodeStatus,
    /// Why the planner chose the action.
    pub reason: String,
    /// Sync attempts (more than one: retried).
    pub attempts: u32,
    /// Chunks synced.
    pub num_chunks: usize,
    /// When the node finished.
    pub finished: Option<DateTime<Utc>>,
    /// How long the node's sync took.
    pub duration_seconds: Option<f64>,
}

/// Serializes sequence allocation for one `(instance, pipe_ref)` in this process.
type SeqLock = Arc<tokio::sync::Mutex<()>>;

/// [`StateSource`] + [`StateWriter`] over the instances of a [`ConnectorRegistry`].
pub struct InstanceState {
    registry: Arc<dyn ConnectorRegistry>,
    home: String,
    pipes: RwLock<HashMap<PipeRef, Pipe>>,
    seq_locks: Mutex<HashMap<(String, PipeRef), SeqLock>>,
    /// The pipes whose sync statuses this state recorded since the last
    /// [`InstanceState::flush_sync_statuses`] ([`StateWriter::record_sync_status`]).
    status_refs: Mutex<std::collections::HashSet<String>>,
    read_limit: Option<usize>,
    read_byte_limit: Option<usize>,
}

impl std::fmt::Debug for InstanceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstanceState")
            .field("home", &self.home)
            .finish_non_exhaustive()
    }
}

impl InstanceState {
    /// State over `registry`; runs, nodes and events go to `home_instance`.
    pub fn new(registry: Arc<dyn ConnectorRegistry>, home_instance: &str) -> InstanceState {
        InstanceState {
            registry,
            home: home_instance.to_string(),
            pipes: RwLock::new(HashMap::new()),
            seq_locks: Mutex::new(HashMap::new()),
            status_refs: Mutex::new(std::collections::HashSet::new()),
            read_limit: None,
            read_byte_limit: None,
        }
    }

    /// Bound each state read for a host that accepts only bounded metadata plans.
    /// The extra selected row distinguishes a complete result from truncation.
    pub fn with_read_limit(mut self, limit: usize) -> Self {
        self.read_limit = Some(limit.min(i64::MAX as usize - 1));
        self
    }

    /// Refuse oversized state payloads before materializing documents for planning.
    pub fn with_read_byte_limit(mut self, limit: usize) -> Self {
        self.read_byte_limit = Some(limit);
        self
    }

    /// Wait (up to `timeout`) until the sync statuses recorded so far
    /// ([`StateWriter::record_sync_status`]) are written; successes the debounce holds stay held
    /// (a `--loop` keeps its write rate). A run awaits this before it returns, so its statuses
    /// are stored when it reports; the process writes the held ones before it exits
    /// ([`meerschaum_connector::sync_status::flush`]).
    pub async fn flush_sync_statuses(&self, timeout: std::time::Duration) {
        let refs = std::mem::take(&mut *self.status_refs.lock().unwrap_or_else(|e| e.into_inner()));
        if !refs.is_empty() {
            meerschaum_connector::sync_status::wait_written(&refs, timeout).await;
        }
    }

    /// The home instance (runs, nodes, events).
    pub fn home(&self) -> &str {
        &self.home
    }

    /// Remember the pipes of a graph (their columns are needed to read watermarks).
    pub fn register_pipes(&self, pipes: impl IntoIterator<Item = (PipeRef, Pipe)>) {
        let mut map = self.pipes.write().unwrap_or_else(|e| e.into_inner());
        for (r, p) in pipes {
            map.insert(r, p);
        }
    }

    /// The pipe for a node (the registered one when known, else built from its keys).
    pub fn pipe_for(&self, node: &PipeRef) -> Pipe {
        if let Some(p) = self
            .pipes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(node)
        {
            return p.clone();
        }
        let parts = node.parts();
        Pipe::builder(parts.connector_keys, parts.metric_key)
            .location(parts.location_key)
            .instance(parts.instance_keys)
            .build()
            .unwrap_or_else(|_| engine_pipe(parts.instance_keys, EnginePipe::State))
    }

    fn conn(&self, instance: &str) -> Result<Arc<dyn InstanceConnector>, StateError> {
        self.registry
            .instance(instance)
            .map_err(|e| unreachable(instance, e))
    }

    /// Read engine-state rows.
    pub async fn read_rows(
        &self,
        instance: &str,
        kind: EnginePipe,
        params: Map,
        select: Option<&[&str]>,
    ) -> Result<Vec<Doc>, StateError> {
        let conn = self.conn(instance)?;
        let pipe = engine_pipe_on(conn.as_ref(), instance, kind)
            .await
            .map_err(|e| unreachable(instance, e))?;
        self.read_pipe_rows(conn.as_ref(), instance, &pipe, kind, params, select, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_pipe_rows(
        &self,
        conn: &dyn InstanceConnector,
        instance: &str,
        pipe: &Pipe,
        kind: EnginePipe,
        params: Map,
        select: Option<&[&str]>,
        begin: Option<DateBound>,
    ) -> Result<Vec<Doc>, StateError> {
        // Bounded readers do not retrieve arbitrary extra JSON columns from state tables.
        let narrow: Option<&[&str]> = if self.read_limit.is_some() {
            match kind {
                EnginePipe::State => Some(&["pipe_ref", "definition_hash"]),
                EnginePipe::Ledger => Some(&["pipe_ref", "seq", "begin", "end", "created"]),
                EnginePipe::Cursors => Some(&[
                    "parent_ref",
                    "child_ref",
                    "seq",
                    "parent_watermark_at_cursor",
                    "role",
                ]),
                _ => None,
            }
        } else {
            None
        };
        let q = DataQuery {
            begin,
            params: Some(params),
            select_columns: select
                .or(narrow)
                .map(|s| s.iter().map(|c| c.to_string()).collect()),
            limit: self.read_limit.map(|limit| limit as i64 + 1),
            ..Default::default()
        };
        match conn.get_pipe_data(pipe, &q).await {
            Ok(Some(df)) if self.read_limit.is_some_and(|limit| df.height() > limit) => Err(
                StateError::Other("Engine metadata exceeds the planner's read limit.".into()),
            ),
            Ok(Some(df)) => {
                if let Some(limit) = self.read_byte_limit {
                    let mut bytes = 0usize;
                    for column in df.columns() {
                        for value in column.data.values_ref().iter() {
                            let size = match value {
                                KValue::Str(value) => value.len(),
                                KValue::Bytes(value) => value.len(),
                                KValue::Json(value) => value.as_text().len(),
                                _ => 64,
                            };
                            bytes = bytes.saturating_add(size);
                            if size > 1024 * 1024 || bytes > limit {
                                return Err(StateError::Other(
                                    "Engine metadata exceeds the planner's payload limit.".into(),
                                ));
                            }
                        }
                    }
                }
                Ok(frame_to_docs(&df))
            }
            Ok(None) => Ok(Vec::new()),
            Err(ConnectorError::NotImplemented(m)) => Err(StateError::ReadOnly { instance: m }),
            Err(e) => Err(unreachable(instance, e)),
        }
    }

    /// Write engine-state rows (one `sync_pipe`).
    pub async fn write_rows(
        &self,
        instance: &str,
        kind: EnginePipe,
        docs: Vec<Doc>,
    ) -> Result<(), StateError> {
        if docs.is_empty() {
            return Ok(());
        }
        let conn = self.conn(instance)?;
        let mut pipe = engine_pipe_on(conn.as_ref(), instance, kind)
            .await
            .map_err(|e| unreachable(instance, e))?;
        if matches!(kind, EnginePipe::Nodes | EnginePipe::Cursors) {
            // Allow declared progress and dependency columns on older internal tables.
            pipe.parameters_mut()
                .insert("static".into(), Value::Bool(false));
        }
        let df = engine_frame(kind, docs)?;
        let upsert = pipe.upsert();
        let mut extra = Map::new();
        extra.insert("_check_temporary_tables".into(), Value::Bool(false));
        extra.insert("enforce".into(), Value::Bool(false));
        let res = conn
            .sync_pipe(
                &pipe,
                df,
                &SyncOptions {
                    check_existing: upsert,
                    extra,
                    ..Default::default()
                },
            )
            .await;
        if res.success {
            Ok(())
        } else {
            Err(StateError::Other(format!(
                "cannot write {} on '{instance}': {}",
                kind.metric_key(),
                res.message
            )))
        }
    }

    /// Delete engine-state rows matching `params` (and `end` on the datetime axis).
    pub async fn clear_rows(
        &self,
        instance: &str,
        kind: EnginePipe,
        params: Map,
        end: Option<DateTime<Utc>>,
    ) -> Result<(), StateError> {
        let conn = self.conn(instance)?;
        let pipe = engine_pipe_on(conn.as_ref(), instance, kind)
            .await
            .map_err(|e| unreachable(instance, e))?;
        if !conn.pipe_exists(&pipe).await.unwrap_or(false) {
            return Ok(());
        }
        let res = conn
            .clear_pipe(
                &pipe,
                &DataQuery {
                    params: Some(params),
                    end: end.map(DateBound::utc),
                    ..Default::default()
                },
            )
            .await;
        if res.success {
            Ok(())
        } else {
            Err(StateError::Other(res.message))
        }
    }

    fn seq_lock(&self, instance: &str, pipe_ref: &PipeRef) -> SeqLock {
        self.seq_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry((instance.to_string(), pipe_ref.clone()))
            .or_default()
            .clone()
    }

    async fn seqs(&self, instance: &str, parent: &PipeRef) -> Result<Vec<i64>, StateError> {
        let docs = self
            .read_rows(
                instance,
                EnginePipe::Ledger,
                str_map(&[("pipe_ref", Value::Str(parent.to_string()))]),
                Some(&["seq"]),
            )
            .await?;
        Ok(docs.iter().filter_map(|d| doc_int(d, "seq")).collect())
    }

    /// Load a run and its nodes from the home instance.
    pub async fn load_run(&self, run_id: &str) -> Result<Option<RunRecord>, StateError> {
        let params = str_map(&[("run_id", Value::Str(run_id.to_string()))]);
        let runs = self
            .read_rows(&self.home, EnginePipe::Runs, params.clone(), None)
            .await?;
        let Some(run) = runs.iter().find_map(run_from_doc) else {
            return Ok(None);
        };
        let nodes = self
            .read_rows(&self.home, EnginePipe::Nodes, params, None)
            .await?
            .iter()
            .filter_map(node_from_doc)
            .collect();
        Ok(Some(RunRecord { run, nodes }))
    }

    /// The most recent runs on the home instance, newest first.
    pub async fn recent_runs(&self, limit: usize) -> Result<Vec<RunRow>, StateError> {
        self.recent_runs_query(limit, None, None).await
    }

    /// One indexed time-ordered page. Bounds are pushed into the instance query rather than
    /// reading and sorting the entire history in the caller.
    pub async fn recent_runs_query(
        &self,
        limit: usize,
        since: Option<DateTime<Utc>>,
        before: Option<DateTime<Utc>>,
    ) -> Result<Vec<RunRow>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Runs)
            .await
            .map_err(|e| unreachable(&self.home, e))?;
        let query = DataQuery {
            limit: i64::try_from(limit).ok(),
            order: Some("desc".into()),
            // Some instance datetime expressions have whole-second precision. Page on whole
            // seconds and complete the boundary second before advancing the cursor.
            begin: since.map(|time| DateBound::utc(time.with_nanosecond(0).unwrap_or(time))),
            end: before.map(|time| DateBound::utc(time.with_nanosecond(0).unwrap_or(time))),
            ..Default::default()
        };
        let mut runs = match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => frame_to_docs(&frame)
                .iter()
                .filter_map(run_from_doc)
                .collect(),
            Ok(None) => Vec::new(),
            Err(error) => return Err(unreachable(&self.home, error)),
        };
        runs.sort_by(|a: &RunRow, b: &RunRow| {
            b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id))
        });
        runs.retain(|run| since.is_none_or(|since| run.started >= since));
        runs.truncate(limit);
        Ok(runs)
    }

    /// The runs started at or after `since`, newest first, at most `limit`, with only the
    /// columns that say when a run started and how it ended: `(run_id, started, finished,
    /// success)`. The selection, targets and messages are not read, so a day of a pipeline
    /// that runs every few seconds stays a small read.
    pub async fn run_activity_rows(
        &self,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ActivityRow>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Runs)
            .await
            .map_err(|error| unreachable(&self.home, error))?;
        let query = DataQuery {
            select_columns: Some(
                ["run_id", "started", "finished", "success"]
                    .map(String::from)
                    .to_vec(),
            ),
            limit: i64::try_from(limit).ok(),
            order: Some("desc".into()),
            begin: Some(DateBound::utc(since.with_nanosecond(0).unwrap_or(since))),
            ..Default::default()
        };
        let mut rows: Vec<ActivityRow> = match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => frame_to_docs(&frame)
                .iter()
                .filter_map(|doc| {
                    Some(ActivityRow {
                        run_id: doc_str(doc, "run_id")?,
                        started: doc_dt(doc, "started")?,
                        finished: doc_dt(doc, "finished"),
                        success: doc_bool(doc, "success"),
                    })
                })
                .filter(|row| row.started >= since)
                .collect(),
            Ok(None) => Vec::new(),
            Err(error) => return Err(unreachable(&self.home, error)),
        };
        rows.sort_by(|a, b| b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id)));
        rows.truncate(limit);
        Ok(rows)
    }

    /// Complete the boundary second, including fractional timestamps and ties. Equality on
    /// formatted strings is not portable (SQLite stores space-separated UTC timestamps).
    pub async fn runs_in_second(&self, started: DateTime<Utc>) -> Result<Vec<RunRow>, StateError> {
        let begin = started.with_nanosecond(0).unwrap_or(started);
        let end = begin
            .checked_add_signed(chrono::TimeDelta::seconds(1))
            .ok_or_else(|| {
                StateError::Other("run timestamp is outside the supported range".into())
            })?;
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Runs)
            .await
            .map_err(|error| unreachable(&self.home, error))?;
        let query = DataQuery {
            begin: Some(DateBound::utc(begin)),
            end: Some(DateBound::utc(end)),
            order: Some("desc".into()),
            ..Default::default()
        };
        let mut runs: Vec<RunRow> = match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => frame_to_docs(&frame)
                .iter()
                .filter_map(run_from_doc)
                .filter(|run| run.started >= begin && run.started < end)
                .collect(),
            Ok(None) => Vec::new(),
            Err(error) => return Err(unreachable(&self.home, error)),
        };
        runs.sort_by(|a, b| b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id)));
        Ok(runs)
    }

    /// At most `limit` rows of `kind` on `instance`, newest first on the pipe's datetime axis
    /// (`begin` inclusive when given), with only `columns` when given.
    async fn newest_docs(
        &self,
        instance: &str,
        kind: EnginePipe,
        begin: Option<DateTime<Utc>>,
        columns: Option<&[&str]>,
        limit: usize,
    ) -> Result<Vec<Doc>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(instance)?;
        let pipe = engine_pipe_on(conn.as_ref(), instance, kind)
            .await
            .map_err(|error| unreachable(instance, error))?;
        let query = DataQuery {
            select_columns: columns.map(|columns| columns.iter().map(|c| c.to_string()).collect()),
            limit: i64::try_from(limit).ok(),
            order: Some("desc".into()),
            begin: begin.map(|time| DateBound::utc(time.with_nanosecond(0).unwrap_or(time))),
            ..Default::default()
        };
        match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => Ok(frame_to_docs(&frame)),
            Ok(None) => Ok(Vec::new()),
            Err(ConnectorError::NotImplemented(message)) => {
                Err(StateError::ReadOnly { instance: message })
            }
            Err(error) => Err(unreachable(instance, error)),
        }
    }

    /// The runs started at or after `since`, newest first, at most `limit`: when each started
    /// and ended, how many nodes it planned and, with `selection`, its selection (the saved
    /// Pipelines it ran). Targets and messages are not read.
    pub async fn window_runs(
        &self,
        since: DateTime<Utc>,
        limit: usize,
        selection: bool,
    ) -> Result<Vec<RunRow>, StateError> {
        let mut columns = vec!["run_id", "started", "finished", "success", "num_nodes"];
        if selection {
            columns.push("selection");
        }
        let mut runs: Vec<RunRow> = self
            .newest_docs(
                &self.home,
                EnginePipe::Runs,
                Some(since),
                Some(&columns),
                limit,
            )
            .await?
            .iter()
            .filter_map(run_from_doc)
            .filter(|run| run.started >= since)
            .collect();
        runs.sort_by(|a, b| b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id)));
        runs.truncate(limit);
        Ok(runs)
    }

    /// The node rows of the runs started at or after `since`, newest run first, at most
    /// `limit`, with what a health view shows of them (no bounds, counts or messages).
    pub async fn window_nodes(
        &self,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<WindowNode>, StateError> {
        let columns = [
            "run_id",
            "pipe_ref",
            "action",
            "status",
            "reason",
            "attempts",
            "num_chunks",
            "started",
            "finished",
            "duration_seconds",
        ];
        let mut rows: Vec<WindowNode> = self
            .newest_docs(
                &self.home,
                EnginePipe::Nodes,
                Some(since),
                Some(&columns),
                limit,
            )
            .await?
            .iter()
            .filter_map(|doc| {
                Some(WindowNode {
                    run_id: doc_str(doc, "run_id")?,
                    pipe_ref: PipeRef::from_string(doc_str(doc, "pipe_ref")?),
                    run_started: doc_dt(doc, "started")?,
                    action: parse_enum(doc_str(doc, "action")).unwrap_or(Action::Skip),
                    status: parse_enum(doc_str(doc, "status")).unwrap_or(NodeStatus::Pending),
                    reason: doc_str(doc, "reason").unwrap_or_default(),
                    attempts: doc_int(doc, "attempts").unwrap_or(0).max(0) as u32,
                    num_chunks: doc_int(doc, "num_chunks").unwrap_or(0).max(0) as usize,
                    finished: doc_dt(doc, "finished"),
                    duration_seconds: doc_float(doc, "duration_seconds"),
                })
            })
            .filter(|row| row.run_started >= since)
            .collect();
        rows.sort_by(|a, b| {
            b.run_started
                .cmp(&a.run_started)
                .then_with(|| a.run_id.cmp(&b.run_id))
                .then_with(|| a.pipe_ref.cmp(&b.pipe_ref))
        });
        rows.truncate(limit);
        Ok(rows)
    }

    /// Every edge cursor stored on `instance`.
    pub async fn all_cursors(&self, instance: &str) -> Result<Vec<EdgeCursor>, StateError> {
        let docs = self
            .read_rows(instance, EnginePipe::Cursors, Map::new(), None)
            .await?;
        Ok(docs
            .iter()
            .filter_map(|doc| {
                Some(EdgeCursor {
                    parent_ref: PipeRef::from_string(doc_str(doc, "parent_ref")?),
                    child_ref: PipeRef::from_string(doc_str(doc, "child_ref")?),
                    seq: doc_int(doc, "seq")?,
                    parent_watermark_at_cursor: doc_bound(doc, "parent_watermark_at_cursor"),
                    role: doc_str(doc, "role")
                        .and_then(|role| EdgeRole::parse(&role))
                        .unwrap_or(EdgeRole::Data),
                })
            })
            .collect())
    }

    /// The newest `limit` ledger entries stored on `instance` (every parent), oldest first.
    pub async fn newest_ledger(
        &self,
        instance: &str,
        limit: usize,
    ) -> Result<Vec<LedgerEntry>, StateError> {
        let mut entries: Vec<LedgerEntry> = self
            .newest_docs(instance, EnginePipe::Ledger, None, None, limit)
            .await?
            .iter()
            .filter_map(|doc| {
                Some(LedgerEntry {
                    pipe_ref: PipeRef::from_string(doc_str(doc, "pipe_ref")?),
                    seq: doc_int(doc, "seq")?,
                    begin: doc_bound(doc, "begin"),
                    end: doc_bound(doc, "end"),
                    created: doc_dt(doc, "created").unwrap_or_else(crate::state::epoch),
                })
            })
            .collect();
        entries.sort_by(|a, b| a.pipe_ref.cmp(&b.pipe_ref).then(a.seq.cmp(&b.seq)));
        Ok(entries)
    }

    /// Read nodes for a set of runs, in bounded IN batches (including SQLite/Oracle limits).
    /// The runs themselves have already been read; do not load each run a second time.
    ///
    /// Only what identifies a node and its outcome is read (`pipe_ref`, `registration_ref`,
    /// `registration_id`, `action`, `status`); every other field has its default.
    pub async fn load_nodes_for_runs(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, Vec<NodeRow>>, StateError> {
        let mut out: BTreeMap<String, Vec<NodeRow>> = BTreeMap::new();
        const COLUMNS: [&str; 6] = [
            "run_id",
            "pipe_ref",
            "registration_ref",
            "registration_id",
            "action",
            "status",
        ];
        for ids in run_ids.chunks(128) {
            let params = str_map(&[(
                "run_id",
                Value::List(ids.iter().cloned().map(Value::Str).collect()),
            )]);
            for row in self
                .read_rows(&self.home, EnginePipe::Nodes, params, Some(&COLUMNS))
                .await?
            {
                if let Some(node) = node_from_doc(&row) {
                    out.entry(node.run_id.clone()).or_default().push(node);
                }
            }
        }
        Ok(out)
    }

    /// Recent successful duration samples for selected pipes, preferring the requested action.
    /// Reads project only scheduling fields and bound each pipe to at most 1024 rows.
    pub async fn node_duration_history(
        &self,
        selection: &[(PipeRef, Action)],
        since: Option<DateTime<Utc>>,
        before: Option<DateTime<Utc>>,
        limit: usize,
    ) -> Result<Vec<NodeRow>, StateError> {
        let selection: BTreeSet<_> = selection
            .iter()
            .filter(|(_, action)| action.runs())
            .cloned()
            .collect();
        if selection.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Nodes)
            .await
            .map_err(|error| unreachable(&self.home, error))?;
        let mut rows = Vec::new();
        for (pipe_ref, action) in selection {
            let mut params = str_map(&[
                ("pipe_ref", Value::Str(pipe_ref.as_str().into())),
                ("status", Value::Str("succeeded".into())),
                ("action", Value::Str(action.name().into())),
            ]);
            // A new action may use the same pipe's other successful syncs as a fallback.
            for _ in 0..2 {
                let query = DataQuery {
                    select_columns: Some(
                        [
                            "run_id",
                            "pipe_ref",
                            "action",
                            "status",
                            "started",
                            "actual_started",
                            "attempts",
                            "finished",
                            "duration_seconds",
                        ]
                        .into_iter()
                        .map(String::from)
                        .collect(),
                    ),
                    params: Some(params.clone()),
                    begin: since.map(DateBound::utc),
                    // SQL datetime expressions may round to seconds; enforce the exact
                    // cutoff after reading the bounded page, including its boundary second.
                    end: before.map(|time| {
                        DateBound::utc(
                            time.with_nanosecond(0)
                                .unwrap_or(time)
                                .checked_add_signed(chrono::TimeDelta::seconds(1))
                                .unwrap_or(time),
                        )
                    }),
                    order: Some("desc".into()),
                    limit: Some(limit.min(1024) as i64),
                    ..Default::default()
                };
                let samples: Vec<_> = match conn.get_pipe_data(&pipe, &query).await {
                    Ok(Some(frame)) => frame_to_docs(&frame)
                        .iter()
                        .filter_map(node_from_doc)
                        .filter(|row| row.duration_seconds.is_some())
                        .filter(|row| {
                            before.is_none_or(|end| row.started.is_some_and(|start| start < end))
                        })
                        .collect(),
                    Ok(None) => Vec::new(),
                    Err(error) => return Err(unreachable(&self.home, error)),
                };
                if !samples.is_empty() {
                    rows.extend(samples);
                    break;
                }
                params.shift_remove("action");
            }
        }
        let mut seen = BTreeSet::new();
        rows.retain(|row| seen.insert((row.run_id.clone(), row.pipe_ref.clone(), row.action)));
        rows.sort_by_key(|row| row.started);
        Ok(rows)
    }

    /// Complete successful node rows on the home instance since `since` (oldest first).
    /// Duration estimates use [`Self::node_duration_history`] instead of scanning this history.
    pub async fn node_history(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<NodeRow>, StateError> {
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Nodes)
            .await
            .map_err(|e| unreachable(&self.home, e))?;
        let q = DataQuery {
            params: Some(str_map(&[("status", Value::Str("succeeded".into()))])),
            begin: since.map(DateBound::utc),
            ..Default::default()
        };
        let mut rows: Vec<NodeRow> = match conn.get_pipe_data(&pipe, &q).await {
            Ok(Some(df)) => frame_to_docs(&df)
                .iter()
                .filter_map(node_from_doc)
                .collect(),
            Ok(None) => Vec::new(),
            Err(e) => return Err(unreachable(&self.home, e)),
        };
        rows.sort_by_key(|r| r.started);
        Ok(rows)
    }

    /// Persist events (`mrsm:engine_events`) on the home instance.
    pub async fn write_events(&self, rows: &[EventRow]) -> Result<(), StateError> {
        let docs = rows
            .iter()
            .map(|e| {
                [
                    ("ts", kv_dt(e.ts)),
                    ("run_id", kv_str(&e.run_id)),
                    ("seq", KValue::Int(e.seq as i64)),
                    (
                        "pipe_ref",
                        kv_opt_str(e.pipe_ref.as_ref().map(PipeRef::as_str)),
                    ),
                    ("event", kv_str(&e.event)),
                    (
                        "payload",
                        serde_json::from_str(&e.payload)
                            .map(KValue::json)
                            .unwrap_or_else(|_| kv_str(&e.payload)),
                    ),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect()
            })
            .collect();
        self.write_rows(&self.home, EnginePipe::Events, docs).await
    }

    /// The events of a run, in order.
    pub async fn load_events(&self, run_id: &str) -> Result<Vec<EventRow>, StateError> {
        let docs = self
            .read_rows(
                &self.home,
                EnginePipe::Events,
                str_map(&[("run_id", Value::Str(run_id.to_string()))]),
                None,
            )
            .await?;
        let mut out: Vec<EventRow> = docs
            .iter()
            .filter_map(|d| {
                Some(EventRow {
                    ts: doc_dt(d, "ts")?,
                    run_id: doc_str(d, "run_id")?,
                    seq: doc_int(d, "seq")?.max(0) as u64,
                    pipe_ref: doc_str(d, "pipe_ref").map(PipeRef::from_string),
                    event: doc_str(d, "event")?,
                    payload: match d.get("payload") {
                        Some(KValue::Json(j)) => j.to_string(),
                        Some(KValue::Str(s)) => s.clone(),
                        _ => String::new(),
                    },
                })
            })
            .collect();
        out.sort_by_key(|e| e.seq);
        Ok(out)
    }

    /// Retention (§5.8): delete runs, nodes and events older than `before` on the home
    /// instance. Ledger entries are not aged out: consumed entries are pruned by compaction
    /// ([`StateWriter::compact_ledger`]), and an unconsumed entry must survive until its children
    /// read it.
    pub async fn prune_history(&self, before: DateTime<Utc>) -> Vec<StateError> {
        let conn = match self.conn(&self.home) {
            Ok(conn) => conn,
            Err(error) => return vec![error],
        };
        let mut errors = Vec::new();
        for kind in [EnginePipe::Runs, EnginePipe::Nodes, EnginePipe::Events] {
            let pipe = match engine_pipe_on(conn.as_ref(), &self.home, kind).await {
                Ok(pipe) => pipe,
                Err(e) => {
                    errors.push(unreachable(&self.home, e));
                    continue;
                }
            };
            if conn.pipe_exists(&pipe).await.unwrap_or(false) {
                let result = conn.expire_history(&pipe, DateBound::utc(before)).await;
                if !result.success {
                    errors.push(StateError::Other(result.message));
                }
            }
        }
        errors
    }
}

impl StateSource for InstanceState {
    async fn oldest_watermark(&self, node: &PipeRef) -> Result<Option<Bound>, StateError> {
        let instance = node.instance_keys().to_string();
        let conn = self.conn(&instance)?;
        let pipe = self.pipe_for(node);
        if pipe.column("datetime").is_none() {
            return Ok(None);
        }
        conn.get_sync_time(&pipe, None, false)
            .await
            .map(|time| time.as_ref().and_then(date_bound_to_bound))
            .map_err(|error| unreachable(&instance, error))
    }

    async fn watermark(&self, node: &PipeRef) -> Result<Option<Bound>, StateError> {
        let instance = node.instance_keys().to_string();
        let conn = self.conn(&instance)?;
        let pipe = self.pipe_for(node);
        if pipe.column("datetime").is_none() {
            return Ok(None);
        }
        match conn.get_sync_time(&pipe, None, true).await {
            Ok(t) => Ok(t.as_ref().and_then(date_bound_to_bound)),
            Err(e) => Err(unreachable(&instance, e)),
        }
    }

    async fn definition_hash(&self, node: &PipeRef) -> Result<Option<String>, StateError> {
        let docs = self
            .read_rows(
                node.instance_keys(),
                EnginePipe::State,
                str_map(&[("pipe_ref", Value::Str(node.to_string()))]),
                Some(&["pipe_ref", "definition_hash"]),
            )
            .await?;
        Ok(docs.iter().find_map(|d| doc_str(d, "definition_hash")))
    }

    async fn cursor(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        child: &PipeRef,
    ) -> Result<Option<EdgeCursor>, StateError> {
        let docs = self
            .read_rows(
                state_instance,
                EnginePipe::Cursors,
                str_map(&[
                    ("parent_ref", Value::Str(parent.to_string())),
                    ("child_ref", Value::Str(child.to_string())),
                ]),
                None,
            )
            .await?;
        let Some(d) = docs.iter().find(|d| doc_int(d, "seq").is_some()) else {
            return Ok(None);
        };
        let role = match doc_str(d, "role") {
            None => EdgeRole::Data,
            Some(value) => EdgeRole::parse(&value)
                .ok_or_else(|| StateError::Other(format!("unknown dependency role '{value}'")))?,
        };
        Ok(Some(EdgeCursor {
            parent_ref: parent.clone(),
            child_ref: child.clone(),
            seq: doc_int(d, "seq").expect("a cursor sequence was selected"),
            parent_watermark_at_cursor: doc_bound(d, "parent_watermark_at_cursor"),
            role,
        }))
    }

    async fn ledger_after(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        after_seq: i64,
    ) -> Result<Vec<LedgerEntry>, StateError> {
        if after_seq == i64::MAX {
            return Ok(Vec::new());
        }
        let conn = self.conn(state_instance)?;
        let params = str_map(&[("pipe_ref", Value::Str(parent.to_string()))]);
        let docs = if conn.connector_type() == "sql" {
            let pipe = ledger_seq_pipe(
                engine_pipe_on(conn.as_ref(), state_instance, EnginePipe::Ledger)
                    .await
                    .map_err(|e| unreachable(state_instance, e))?,
            );
            self.read_pipe_rows(
                conn.as_ref(),
                state_instance,
                &pipe,
                EnginePipe::Ledger,
                params,
                None,
                Some(DateBound::Int(after_seq.saturating_add(1))),
            )
            .await?
        } else {
            self.read_rows(state_instance, EnginePipe::Ledger, params, None)
                .await?
        };
        let mut out: Vec<LedgerEntry> = docs
            .iter()
            .filter_map(|d| {
                let seq = doc_int(d, "seq")?;
                (seq > after_seq).then(|| LedgerEntry {
                    pipe_ref: parent.clone(),
                    seq,
                    begin: doc_bound(d, "begin"),
                    end: doc_bound(d, "end"),
                    created: doc_dt(d, "created").unwrap_or_else(crate::state::epoch),
                })
            })
            .collect();
        out.sort_by_key(|e| e.seq);
        Ok(out)
    }

    async fn latest_seq(
        &self,
        state_instance: &str,
        parent: &PipeRef,
    ) -> Result<Option<i64>, StateError> {
        let conn = self.conn(state_instance)?;
        if conn.connector_type() == "sql" {
            let pipe = ledger_seq_pipe(
                engine_pipe_on(conn.as_ref(), state_instance, EnginePipe::Ledger)
                    .await
                    .map_err(|e| unreachable(state_instance, e))?,
            );
            let params = str_map(&[("pipe_ref", Value::Str(parent.to_string()))]);
            return match conn.get_sync_time(&pipe, Some(&params), true).await {
                Ok(Some(DateBound::Int(seq))) => Ok(Some(seq)),
                Ok(_) => Ok(None),
                Err(ConnectorError::NotImplemented(m)) => Err(StateError::ReadOnly { instance: m }),
                Err(e) => Err(unreachable(state_instance, e)),
            };
        }
        Ok(self.seqs(state_instance, parent).await?.into_iter().max())
    }
}

/// View of the `engine_ledger` temporary pipe with `seq` as its integer axis so SQL instances
/// push `MAX(seq)` (`get_sync_time`) and `seq >= after_seq + 1` (`DataQuery.begin`) into SQL
/// instead of loading a pipe's full ledger history into memory.
fn ledger_seq_pipe(mut pipe: Pipe) -> Pipe {
    let mut columns = match pipe.parameters().get("columns") {
        Some(Value::Map(m)) => m.clone(),
        _ => Map::new(),
    };
    columns.insert("datetime".into(), Value::Str("seq".into()));
    columns.shift_remove("seq");
    pipe.parameters_mut()
        .insert("columns".into(), Value::Map(columns));
    pipe
}

fn cursor_doc(cursor: &EdgeCursor) -> Doc {
    [
        ("parent_ref", kv_str(cursor.parent_ref.as_str())),
        ("child_ref", kv_str(cursor.child_ref.as_str())),
        ("seq", KValue::Int(cursor.seq)),
        ("role", kv_str(cursor.role.as_str())),
        (
            "parent_watermark_at_cursor",
            kv_json(cursor.parent_watermark_at_cursor.as_ref()),
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

impl InstanceState {
    /// Record, on `owner`'s home instance, that engine state of `owner` is written onto
    /// `state_instance` (a cross-instance child's). A removed pipe's instance reads these
    /// markers to forget that state too ([`remote_state_key`]). Nothing is recorded
    /// for state on the owner's own instance. Failing to record is logged, never fatal: the
    /// state write that follows still proceeds.
    async fn note_remote_state(&self, owner: &PipeRef, state_instance: &str) {
        if owner.instance_keys() == state_instance {
            return;
        }
        let doc: Doc = [
            (
                "pipe_ref",
                kv_str(remote_state_key(owner.as_str(), state_instance)),
            ),
            (
                "definition_hash",
                kv_str(format!("{REMOTE_STATE_HASH_PREFIX}{state_instance}")),
            ),
            ("updated", kv_dt(Utc::now())),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        if let Err(e) = self
            .write_rows(owner.instance_keys(), EnginePipe::State, vec![doc])
            .await
        {
            tracing::warn!(
                "{}: cannot record that its engine state is on '{state_instance}': {e}",
                owner.label()
            );
        }
    }
}

impl StateWriter for InstanceState {
    async fn put_cursor(&self, state_instance: &str, cursor: EdgeCursor) -> Result<(), StateError> {
        self.note_remote_state(&cursor.parent_ref, state_instance)
            .await;
        self.write_rows(
            state_instance,
            EnginePipe::Cursors,
            vec![cursor_doc(&cursor)],
        )
        .await
    }

    async fn put_cursors(
        &self,
        state_instance: &str,
        cursors: Vec<EdgeCursor>,
    ) -> Result<(), StateError> {
        // One upsert for all of a node's edges on this instance.
        let mut parents: Vec<&PipeRef> = Vec::new();
        for cursor in &cursors {
            if !parents.contains(&&cursor.parent_ref) {
                parents.push(&cursor.parent_ref);
            }
        }
        for parent in parents {
            self.note_remote_state(parent, state_instance).await;
        }
        self.write_rows(
            state_instance,
            EnginePipe::Cursors,
            cursors.iter().map(cursor_doc).collect(),
        )
        .await
    }

    async fn put_definition_hash(&self, node: &PipeRef, hash: &str) -> Result<(), StateError> {
        let row = StateRow {
            pipe_ref: node.clone(),
            definition_hash: hash.to_string(),
            updated: Utc::now(),
        };
        let doc: Doc = [
            ("pipe_ref", kv_str(row.pipe_ref.as_str())),
            ("definition_hash", kv_str(&row.definition_hash)),
            ("updated", kv_dt(row.updated)),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        self.write_rows(node.instance_keys(), EnginePipe::State, vec![doc])
            .await
    }

    async fn append_ledger(
        &self,
        state_instance: &str,
        pipe_ref: &PipeRef,
        spans: Vec<(Option<Bound>, Option<Bound>)>,
    ) -> Result<Vec<LedgerEntry>, StateError> {
        if spans.is_empty() {
            return Ok(Vec::new());
        }
        let lock = self.seq_lock(state_instance, pipe_ref);
        let _guard = lock.lock().await;
        let last = self
            .latest_seq(state_instance, pipe_ref)
            .await?
            .unwrap_or(0);
        let created = Utc::now();
        let entries: Vec<LedgerEntry> = (last + 1..)
            .zip(spans)
            .map(|(seq, (begin, end))| LedgerEntry {
                pipe_ref: pipe_ref.clone(),
                seq,
                begin,
                end,
                created,
            })
            .collect();
        let docs = entries
            .iter()
            .map(|e| {
                [
                    ("created", kv_dt(e.created)),
                    ("pipe_ref", kv_str(e.pipe_ref.as_str())),
                    ("seq", KValue::Int(e.seq)),
                    ("begin", kv_json(e.begin.as_ref())),
                    ("end", kv_json(e.end.as_ref())),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect()
            })
            .collect();
        self.note_remote_state(pipe_ref, state_instance).await;
        self.write_rows(state_instance, EnginePipe::Ledger, docs)
            .await?;
        Ok(entries)
    }

    async fn compact_ledger(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        through_seq: Option<i64>,
        unread_since: DateTime<Utc>,
    ) -> Result<usize, StateError> {
        let conn = self.conn(state_instance)?;
        match conn
            .compact_engine_ledger(state_instance, parent.as_str(), through_seq, unread_since)
            .await
        {
            Ok(Some(deleted)) => return Ok(deleted as usize),
            Ok(None) => {}
            Err(e) => return Err(unreachable(state_instance, e)),
        }
        let docs = self
            .read_rows(
                state_instance,
                EnginePipe::Ledger,
                str_map(&[("pipe_ref", Value::Str(parent.to_string()))]),
                Some(&["seq", "created"]),
            )
            .await?;
        let entries: Vec<LedgerEntry> = docs
            .iter()
            .filter_map(|d| {
                Some(LedgerEntry {
                    pipe_ref: parent.clone(),
                    seq: doc_int(d, "seq")?,
                    begin: None,
                    end: None,
                    created: doc_dt(d, "created").unwrap_or_else(crate::state::epoch),
                })
            })
            .collect();
        // The newest entry is never deleted: it carries the pipe's sequence high-water mark, so
        // the next entry continues the sequence instead of restarting below the cursors.
        let newest = entries.iter().map(|e| e.seq).max();
        let seqs: Vec<i64> = entries
            .iter()
            .filter(|e| {
                Some(e.seq) != newest && crate::ledger::consumed(e, through_seq, unread_since)
            })
            .map(|e| e.seq)
            .collect();
        for chunk in seqs.chunks(500) {
            self.clear_rows(
                state_instance,
                EnginePipe::Ledger,
                str_map(&[
                    ("pipe_ref", Value::Str(parent.to_string())),
                    (
                        "seq",
                        Value::List(chunk.iter().map(|s| Value::Int(*s)).collect()),
                    ),
                ]),
                None,
            )
            .await?;
        }
        Ok(seqs.len())
    }

    fn record_sync_status(&self, node: &PipeRef, outcome: crate::status::SyncOutcome) {
        let pipe = self.pipe_for(node);
        if !meerschaum_connector::sync_status::is_recorded(&pipe) {
            return;
        }
        let conn = match self.registry.instance(node.instance_keys()) {
            Ok(conn) => conn,
            Err(e) => {
                tracing::debug!("Cannot record the sync status of {}: {e}", node.label());
                return;
            }
        };
        meerschaum_connector::sync_status::record(conn, &pipe, outcome);
        self.status_refs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pipe.pipe_ref());
    }

    async fn record_run(&self, run: &RunRecord) -> Result<(), StateError> {
        // Restricted API readers need the original queued node identities before a header
        // can expose whole-run metadata. Never publish a header before its first snapshots.
        self.record_nodes(run).await?;
        self.write_rows(&self.home, EnginePipe::Runs, vec![run_doc(&run.run)])
            .await
    }

    async fn record_nodes(&self, run: &RunRecord) -> Result<(), StateError> {
        self.write_rows(
            &self.home,
            EnginePipe::Nodes,
            run.nodes
                .iter()
                .map(|n| node_doc(n, run.run.started))
                .collect(),
        )
        .await
    }
}

#[cfg(test)]
mod tests;
