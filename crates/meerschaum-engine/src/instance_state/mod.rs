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

mod history;
mod rows;

pub use rows::{
    bound_from_json, bound_to_json, engine_frame, node_doc, node_from_doc, run_doc, run_from_doc,
};
use rows::{cursor_doc, doc_bound, doc_dt, doc_int, kv_dt, kv_json, kv_str};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use chrono::{DateTime, Timelike, Utc};
use meerschaum_connector::engine_state::doc_str;
use meerschaum_connector::pipe_ops::{
    Doc, REMOTE_STATE_HASH_PREFIX, frame_to_docs, map_of, remote_state_key,
};
use meerschaum_connector::{ConnectorError, DataQuery, DateBound, InstanceConnector, SyncOptions};
use meerschaum_core::success::Bound;
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::value::Value as KValue;

use crate::graph::EdgeRole;
use crate::ledger::{EdgeCursor, LedgerEntry};
use crate::node::PipeRef;
use crate::plan::Action;
use crate::registry::ConnectorRegistry;
use crate::runs::{EnginePipe, NodeStatus, RunRecord, StateRow};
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

fn unreachable(instance: &str, e: impl std::fmt::Display) -> StateError {
    StateError::Unreachable {
        instance: instance.to_string(),
        message: e.to_string(),
    }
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
                map_of(&[("pipe_ref", Value::Str(parent.to_string()))]),
                Some(&["seq"]),
            )
            .await?;
        Ok(docs.iter().filter_map(|d| doc_int(d, "seq")).collect())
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
                map_of(&[("pipe_ref", Value::Str(node.to_string()))]),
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
                map_of(&[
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
        let params = map_of(&[("pipe_ref", Value::Str(parent.to_string()))]);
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
            let params = map_of(&[("pipe_ref", Value::Str(parent.to_string()))]);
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
                map_of(&[("pipe_ref", Value::Str(parent.to_string()))]),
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
                map_of(&[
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
