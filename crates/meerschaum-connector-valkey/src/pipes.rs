//! Register, read and remove Valkey pipes. See `sync` for document upserts and
//! `pipeline_move` for the atomic move of a saved Pipeline.

mod pipeline_move;
mod sync;
pub use sync::python_dtype_name;

use crate::backend::ScoreBound;
use crate::backend::WriteOp;
use crate::connector::{ValkeyConnector, be, docs_frame};
use crate::keys::{
    COLON, PIPES_COUNTER, PIPES_TABLE, get_datetime_column_key, get_document_key, get_pipe_key,
    get_pipe_parameters_key, quote_table,
};
use crate::pyjson::{dumps_doc, loads_doc, serialize_document};
use indexmap::IndexMap;
use meerschaum_connector::pipe_ops::{self, Doc};
use meerschaum_connector::traits::{
    ConnectorError, ConnectorResult, DataQuery, DateBound, PipeId, PipeKeysEntry, PipesKeysQuery,
};
use meerschaum_core::pyfmt::{JsonStyle, json_dumps, py_str};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::enforce::{PipeInput, pandas_astype, pipe_enforce_dtypes};
use meerschaum_kernel::query::{QueryOptions, query_df};
use meerschaum_kernel::value::Value as KValue;

/// A client-side check before a queued Valkey command cannot revoke that command after a
/// server wait. Keep authenticated scoped mutations unavailable until the backend has an
/// atomic original-authority condition; ordinary local connector use is unchanged.
fn scoped_mutation_refusal() -> Option<SuccessTuple> {
    meerschaum_connector::mutation::current().map(|_| {
        SuccessTuple::fail(
            "Authorized Valkey writes after server lock acquisition are not yet supported.",
        )
    })
}

/// `pipe.target` on a Valkey instance (no per-flavor truncation).
pub fn pipe_target(pipe: &Pipe) -> String {
    pipe.target(None).unwrap_or_else(|_| pipe.target_legacy())
}

/// `[col for col in pipe.columns.values() if col]`.
pub fn index_columns(pipe: &Pipe) -> Vec<String> {
    pipe.columns()
        .values()
        .filter(|v| v.truthy())
        .map(py_str)
        .collect()
}

/// The columns whose null-like strings (`'None'`, `'NA'`, `''`, ...) are text: the
/// declared text columns and the text index columns
/// ([`meerschaum_core::dtypes::null_marker_text_columns`]; the stored `valkey.dtypes` are the
/// inferred ones).
pub fn null_marker_columns(pipe: &Pipe, parameters: &Map) -> Vec<String> {
    let explicit = pipe_ops::configured_dtypes(parameters);
    let stored = valkey_dtypes(parameters);
    let index = index_columns(pipe);
    meerschaum_core::dtypes::null_marker_text_columns(explicit.iter(), index.iter(), |c| {
        explicit.get(c).or_else(|| stored.get(c)).cloned()
    })
}

/// `pipe.parameters.get('valkey', {}).get('dtypes', {})`.
pub fn valkey_dtypes(parameters: &Map) -> IndexMap<String, String> {
    match parameters.get("valkey").and_then(|v| v.get("dtypes")) {
        Some(Value::Map(m)) => m.iter().map(|(k, v)| (k.clone(), py_str(v))).collect(),
        _ => IndexMap::new(),
    }
}

/// `json.dumps(parameters, separators=(',', ':'))`.
pub fn dumps_parameters(parameters: &Map) -> String {
    json_dumps(&Value::Map(parameters.clone()), JsonStyle::Compact, true)
}

/// A pipe's stored parameters document (`{}` when it is missing or unreadable).
fn stored_parameters(document: Option<String>) -> Map {
    document
        .filter(|document| !document.is_empty())
        .and_then(|document| Value::from_json_str(&document).ok())
        .map(|parameters| parameters.to_map())
        .unwrap_or_default()
}

impl ValkeyConnector {
    /// The persisted parameters of a pipe (`None` if it is not registered).
    pub async fn get_pipe_parameters(&self, pipe: &Pipe) -> ConnectorResult<Option<Map>> {
        if self.get_pipe_id(pipe).await?.is_none() {
            return Ok(None);
        }
        let key = get_pipe_parameters_key(
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        );
        Ok(Some(stored_parameters(self.get(&key).await?)))
    }

    /// The registered pipes with their IDs and parameters, which Valkey keeps outside the list of
    /// keys: read together instead of three commands per pipe. A registration that went away since the
    /// list was read is left out.
    pub async fn registered_pipes(
        &self,
        query: &PipesKeysQuery,
    ) -> ConnectorResult<Vec<(Option<PipeId>, PipeKeysEntry)>> {
        /// The registrations of one `MGET`.
        const BATCH: usize = 500;
        let entries = self.fetch_pipes_keys(query).await?;
        let mut registered = Vec::with_capacity(entries.len());
        for batch in entries.chunks(BATCH) {
            let keys: Vec<String> = batch
                .iter()
                .flat_map(|entry| {
                    let location = entry.location_key.as_deref().filter(|key| *key != "None");
                    let (connector, metric) = (&entry.connector_keys, &entry.metric_key);
                    [
                        get_pipe_key(connector, metric, location),
                        get_pipe_parameters_key(connector, metric, location),
                    ]
                })
                .collect();
            let values = self.backend.mget(&keys).await.map_err(be)?;
            for ((entry, keys), values) in batch.iter().zip(keys.chunks(2)).zip(values.chunks(2)) {
                let id = values[0].as_deref().and_then(|id| id.trim().parse().ok());
                let Some(id) = id else { continue };
                // `MGET` has no error for a key of another type: a `GET` does.
                let parameters = match &values[1] {
                    Some(parameters) => Some(parameters.clone()),
                    None => self.get(&keys[1]).await?,
                };
                let mut entry = entry.clone();
                entry.location_key = entry.location_key.filter(|key| key != "None");
                entry.extra = Some(Value::Map(stored_parameters(parameters)));
                registered.push((Some(PipeId::Int(id)), entry));
            }
        }
        Ok(registered)
    }

    /// Insert the pipe's attributes into the internal `pipes` table.
    pub async fn register_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        if let Some(refused) = scoped_mutation_refusal() {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::protected_refusal(self, pipe, "register") {
            return refused;
        }
        let pipe_key = get_pipe_key(
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        );
        let parameters_key = get_pipe_parameters_key(
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        );
        let parameters_str = dumps_parameters(pipe.raw_parameters());
        let result: ConnectorResult<Option<SuccessTuple>> = async {
            if self.get(&pipe_key).await?.is_some() {
                return Ok(Some(SuccessTuple::fail(format!(
                    "{pipe} is already registered."
                ))));
            }
            let pipe_id = self.backend.incr(PIPES_COUNTER).await.map_err(be)?;
            let doc: Doc = [
                ("pipe_id".to_string(), KValue::Int(pipe_id)),
                (
                    "connector_keys".to_string(),
                    KValue::Str(pipe.connector_keys().to_string()),
                ),
                (
                    "metric_key".to_string(),
                    KValue::Str(pipe.metric_key().to_string()),
                ),
                (
                    "location_key".to_string(),
                    KValue::Str(pipe.location_key().unwrap_or("None").to_string()),
                ),
            ]
            .into_iter()
            .collect();
            // The writes of `push_docs([doc], PIPES_TABLE, datetime_column='pipe_id')` and the
            // parameters key, applied with the claim of the pipe's key in one atomic step: of
            // two processes registering the pipe at once only one writes its row, and a
            // failure (or a dropped future) leaves either everything or nothing.
            let ops = [
                WriteOp::ZAdd {
                    key: quote_table(PIPES_TABLE),
                    member: dumps_doc(&doc, true),
                    score: pipe_id as f64,
                },
                WriteOp::Set {
                    key: get_datetime_column_key(PIPES_TABLE),
                    value: "pipe_id".into(),
                },
                WriteOp::Set {
                    key: parameters_key.clone(),
                    value: parameters_str.clone(),
                },
            ];
            let pipe_id_str = pipe_id.to_string();
            match self
                .backend
                .claim_and_write(&pipe_key, &pipe_id_str, &ops)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    return Ok(Some(SuccessTuple::fail(format!(
                        "{pipe} is already registered."
                    ))));
                }
                // A reply lost after the script ran (e.g. a timeout) still registered the pipe.
                Err(e) => {
                    if self.backend.get(&pipe_key).await.ok().flatten() != Some(pipe_id_str) {
                        return Err(be(e));
                    }
                }
            }
            Ok(None)
        }
        .await;
        match result {
            Ok(Some(fail)) => fail,
            Ok(None) => SuccessTuple::success(),
            Err(e) => SuccessTuple::fail(format!("Failed to register {pipe}:\n{e}")),
        }
    }

    /// Return the ID for the pipe if it exists (`int(get(pipe_key))`).
    pub async fn get_pipe_id(&self, pipe: &Pipe) -> ConnectorResult<Option<i64>> {
        let pipe_key = get_pipe_key(
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        );
        let identity = self
            .get(&pipe_key)
            .await
            .ok()
            .flatten()
            .and_then(|s| s.trim().parse::<i64>().ok());
        pipe.set_registration_id(identity.map(|identity| identity.to_string()));
        Ok(identity)
    }

    /// Return the pipe's document: keys, `parameters` and `pipe_id` (`{}` if unregistered).
    pub async fn get_pipe_attributes(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        let Some(pipe_id) = self.get_pipe_id(pipe).await? else {
            return Ok(Map::new());
        };
        let parameters = self.get_pipe_parameters(pipe).await?.unwrap_or_default();
        let mut attrs = Map::new();
        attrs.insert(
            "connector_keys".into(),
            Value::Str(pipe.connector_keys().to_string()),
        );
        attrs.insert(
            "metric_key".into(),
            Value::Str(pipe.metric_key().to_string()),
        );
        attrs.insert(
            "location_key".into(),
            pipe.location_key().map(String::from).into(),
        );
        attrs.insert("parameters".into(), Value::Map(parameters));
        attrs.insert("pipe_id".into(), Value::Int(pipe_id));
        Ok(attrs)
    }

    /// Persist the pipe's in-memory parameters.
    pub async fn edit_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        if let Some(refused) = scoped_mutation_refusal() {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::protected_refusal(self, pipe, "edit") {
            return refused;
        }
        match self.get_pipe_id(pipe).await {
            Ok(Some(_)) => {}
            Ok(None) => return SuccessTuple::fail(format!("{pipe} is not registered.")),
            Err(e) => return SuccessTuple::fail(e.to_string()),
        }
        let key = get_pipe_parameters_key(
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        );
        match self
            .set(&key, &dumps_parameters(pipe.raw_parameters()))
            .await
        {
            Ok(()) => SuccessTuple::success(),
            Err(e) => SuccessTuple::fail(e.to_string()),
        }
    }

    /// Check whether a pipe's target "table" exists.
    pub async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        let table_name = quote_table(&pipe_target(pipe));
        Ok(self.backend.exists(&table_name).await.map_err(be)? != 0)
    }

    /// Drop a pipe's documents, its table and the stored dtypes.
    pub async fn drop_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        if let Some(refused) = scoped_mutation_refusal() {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::protected_refusal(self, pipe, "drop") {
            return refused;
        }
        if let Some(refused) =
            meerschaum_connector::lock_refusal(self, pipe, meerschaum_core::access::LockOp::Drop)
                .await
        {
            return refused;
        }
        match self.pipe_exists(pipe).await {
            Ok(true) => {}
            Ok(false) => {
                return SuccessTuple::ok(format!("{pipe} does not exist, so it was not dropped."));
            }
            Err(e) => return SuccessTuple::fail(e.to_string()),
        }
        let target = pipe_target(pipe);
        let table_name = quote_table(&target);
        let dt_col = pipe.column("datetime");

        let deleted: ConnectorResult<()> = async {
            let members: Vec<String> = if dt_col.is_some() {
                self.backend
                    .zrange(&table_name, 0, -1, false)
                    .await
                    .map_err(be)?
                    .into_iter()
                    .map(|(m, _)| m)
                    .collect()
            } else {
                self.backend.smembers(&table_name).await.map_err(be)?
            };
            let mut keys_to_delete = Vec::new();
            for member in members {
                let doc = loads_doc(&member)?;
                let ix_str = match doc.get("ix") {
                    Some(KValue::Str(s)) if !s.is_empty() => s.clone(),
                    _ => continue,
                };
                let ix_doc = ix_string_to_doc(&ix_str);
                let keys: Vec<String> = ix_doc.keys().cloned().collect();
                keys_to_delete.push(get_document_key(&ix_doc, &keys, Some(&table_name)));
            }
            for batch in keys_to_delete.chunks(1000) {
                self.backend.del(batch).await.map_err(be)?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = deleted {
            return SuccessTuple::fail(format!("Failed to delete documents for {pipe}:\n{e}"));
        }
        if let Err(e) = self.drop_table(&target).await {
            return SuccessTuple::fail(format!("Failed to drop {pipe}:\n{e}"));
        }

        // PARITY: v4 resets `valkey.dtypes` in the *in-memory* parameters and persists them all
        // (`_pipes.py`, `drop_pipe`). A pipe built without `valkey` in memory falls back to the
        // persisted parameters so the reset is not silently skipped.
        let mut parameters = pipe.raw_parameters().clone();
        if !parameters.contains_key("valkey")
            && !pipe.temporary
            && let Ok(Some(persisted)) = self.get_pipe_parameters(pipe).await
            && persisted.contains_key("valkey")
        {
            parameters = persisted;
        }
        if !parameters.contains_key("valkey") {
            return SuccessTuple::success();
        }
        if let Some(Value::Map(vk)) = parameters.get_mut("valkey") {
            vk.insert("dtypes".into(), Value::Map(Map::new()));
        }
        if !pipe.temporary {
            let mut edited = pipe.clone();
            edited.set_parameters(parameters);
            let res = self.edit_pipe(&edited).await;
            if !res.success {
                return res;
            }
        }
        SuccessTuple::success()
    }

    /// Drop the pipe and delete its registration.
    pub async fn delete_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        if let Some(refused) = scoped_mutation_refusal() {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::protected_refusal(self, pipe, "delete") {
            return refused;
        }
        // Deleting drops the pipe's documents first: a `drop` or `delete` lock refuses it
        // before anything changes.
        if let Some(refused) = meerschaum_connector::lock_refusal(
            self,
            pipe,
            meerschaum_core::access::LockOp::DeleteAndDrop,
        )
        .await
        {
            return refused;
        }
        let dropped = self.drop_pipe(pipe).await;
        if !dropped.success {
            return dropped;
        }
        let pipe_id = match self.get_pipe_id(pipe).await {
            Ok(Some(id)) => id,
            Ok(None) => return SuccessTuple::fail(format!("{pipe} is not registered.")),
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let res: ConnectorResult<()> = async {
            let pipe_key = get_pipe_key(
                pipe.connector_keys(),
                pipe.metric_key(),
                pipe.location_key(),
            );
            let parameters_key = get_pipe_parameters_key(
                pipe.connector_keys(),
                pipe.metric_key(),
                pipe.location_key(),
            );
            self.backend.del(&[pipe_key]).await.map_err(be)?;
            self.backend.del(&[parameters_key]).await.map_err(be)?;
            let mut params = Map::new();
            params.insert("pipe_id".into(), Value::Int(pipe_id));
            let df = self
                .read(PIPES_TABLE, None, None, Some(&params), None, None, None)
                .await?;
            if let Some(doc) = df
                .map(|df| pipe_ops::frame_to_docs(&df))
                .and_then(|d| d.into_iter().next())
            {
                self.backend
                    .zrem(PIPES_TABLE, &serialize_document(&doc))
                    .await
                    .map_err(be)?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => SuccessTuple::success(),
            Err(e) => SuccessTuple::fail(e.to_string()),
        }
    }

    /// Query a pipe's documents and return the DataFrame (`None` if the table does not exist).
    pub async fn get_pipe_data(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        Ok(self
            .get_pipe_data_with_budget(pipe, query, None, false)
            .await?
            .0)
    }

    /// Metrics-only bounded candidates; ordinary reads retain their parity behavior.
    pub(crate) async fn get_pipe_data_bounded(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        budget: usize,
    ) -> ConnectorResult<(Option<Frame>, bool)> {
        self.get_pipe_data_with_budget(pipe, query, Some(budget), false)
            .await
    }

    /// Remove a bounded old metrics batch and its exact sorted-set members. Ordinary clear
    /// keeps its legacy behavior; metric retention must not accumulate stale index entries.
    pub(crate) async fn expire_metric_rows(&self, before_micros: i64) -> ConnectorResult<()> {
        let pipe = meerschaum_connector::sync_metrics::metrics_pipe(self).await?;
        let table = quote_table(&pipe_target(&pipe));
        let members = self
            .backend
            .zrangebyscore_limit(
                &table,
                ScoreBound::NegInf,
                ScoreBound::Value(before_micros.saturating_sub(1) as f64),
                meerschaum_connector::sync_metrics::MAX_ROWS,
                false,
            )
            .await
            .map_err(be)?;
        if members.is_empty() {
            return Ok(());
        }
        let indices = index_columns(&pipe);
        let mut keys = Vec::with_capacity(members.len());
        for member in &members {
            let doc = loads_doc(member)?;
            if let Some(KValue::Str(identity)) = doc.get("ix") {
                keys.push(get_document_key(
                    &ix_string_to_doc(identity),
                    &indices,
                    Some(&table),
                ));
            }
        }
        if !keys.is_empty() {
            self.backend.del(&keys).await.map_err(be)?;
        }
        for member in members {
            self.backend.zrem(&table, &member).await.map_err(be)?;
        }
        Ok(())
    }

    /// `strict` makes a document that cannot be read an error instead of an empty result.
    async fn get_pipe_data_with_budget(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        budget: Option<usize>,
        strict: bool,
    ) -> ConnectorResult<(Option<Frame>, bool)> {
        if !self.pipe_exists(pipe).await? {
            return Ok((None, false));
        }
        let parameters = pipe.parameters();
        let vk_dtypes = valkey_dtypes(parameters);
        let dt_col = pipe.column("datetime");
        let target = pipe_target(pipe);
        let table_name = quote_table(&target);
        let indices = index_columns(pipe);
        let begin = query.begin.as_ref().map(DateBound::to_value);
        let end = query.end.as_ref().map(DateBound::to_value);

        let (candidates, capped) = if let Some(budget) = budget {
            let (min, max) = Self::score_bounds(begin.as_ref(), end.as_ref())?;
            let mut members = self
                .backend
                .zrangebyscore_limit(
                    &table_name,
                    min,
                    max,
                    budget + 1,
                    query
                        .order
                        .as_deref()
                        .is_some_and(|order| order.eq_ignore_ascii_case("desc")),
                )
                .await
                .map_err(be)?;
            let capped = members.len() > budget;
            members.truncate(budget);
            let docs = members
                .iter()
                .map(|member| loads_doc(member).map_err(ConnectorError::from))
                .collect::<ConnectorResult<Vec<_>>>()?;
            (docs, capped)
        } else {
            (
                self.read_docs(&target, begin.as_ref(), end.as_ref())
                    .await?,
                false,
            )
        };
        let ix_docs: Vec<Doc> = candidates
            .into_iter()
            .map(|doc| match doc.get("ix") {
                Some(KValue::Str(s)) => ix_string_to_doc(s),
                _ => Doc::new(),
            })
            .collect();
        let mut docs: Vec<Doc> = Vec::new();
        for ix_doc in &ix_docs {
            let key = get_document_key(ix_doc, &indices, Some(&table_name));
            match self.get(&key).await {
                Ok(Some(s)) if !s.is_empty() => docs.push(loads_doc(&s)?),
                Ok(_) => {}
                Err(e) if strict => return Err(e),
                Err(e) => {
                    tracing::warn!("Failed to fetch documents for {pipe}:\n{e}");
                    docs.clear();
                    break;
                }
            }
        }

        let ctx = pipe_ops::dtypes_context(self, pipe, parameters).await?;
        let ignore_dt_cols: Vec<String> = ctx
            .dtypes
            .iter()
            .filter(|(_, t)| !meerschaum_core::dtypes::are_dtypes_equal(t, "datetime"))
            .map(|(c, _)| c.clone())
            .collect();
        let mut df = docs_frame(&docs, &ignore_dt_cols, !ctx.tz_aware)?;
        for (col, typ) in &vk_dtypes {
            let Ok(data) = df.data(col) else { continue };
            if let Ok(casted) = pandas_astype(col, data, typ) {
                let _ = df.set(col, casted);
            }
        }
        let df = pipe_enforce_dtypes(PipeInput::Frame(df), &ctx)
            .map_err(|e| ConnectorError::Backend(e.to_string()))?;

        let params = query
            .params
            .as_ref()
            .map(pipe_ops::params_to_query)
            .map(|p| pipe_ops::coerce_params_to_frame(p, &df))
            .unwrap_or_default();
        let opts = if df.height() == 0 {
            QueryOptions {
                select_columns: query.select_columns.clone(),
                omit_columns: query.omit_columns.clone(),
                ..Default::default()
            }
        } else {
            QueryOptions {
                params,
                begin,
                end,
                datetime_column: dt_col,
                select_columns: query.select_columns.clone(),
                omit_columns: query.omit_columns.clone(),
                reset_index: true,
                coerce_types: false,
                // Declared text / index columns match null-like strings as text.
                literal_null_markers: null_marker_columns(pipe, parameters),
            }
        };
        let result = query_df(&df, &opts).map_err(|e| ConnectorError::Backend(e.to_string()))?;
        Ok((Some(result.frame), capped))
    }

    /// Return the PostgreSQL-style column types of the stored `valkey.dtypes`.
    pub async fn get_pipe_columns_types(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>> {
        if !self.pipe_exists(pipe).await? {
            return Ok(IndexMap::new());
        }
        Ok(valkey_dtypes(pipe.parameters())
            .into_iter()
            .map(|(col, typ)| (col, crate::dbtypes::get_postgresql_type_from_pd_type(&typ)))
            .collect())
    }

    /// Delete rows within `begin`, `end` and `params`.
    ///
    /// PARITY: v4 removes the index entry with `ZREM` / `SREM` of the bare index key, which never
    /// matches the stored `{"ix": ...}` members, so only the document keys are deleted and the
    /// sorted set keeps stale entries (`_pipes.py`, `clear_pipe`). Reads skip them; the
    /// unfiltered rowcount still counts them.
    pub async fn clear_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        if let Some(refused) = scoped_mutation_refusal() {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::protected_refusal(self, pipe, "clear") {
            return refused;
        }
        if let Some(refused) =
            meerschaum_connector::lock_refusal(self, pipe, meerschaum_core::access::LockOp::Clear)
                .await
        {
            return refused;
        }
        let dt_col = pipe.column("datetime");
        let q = DataQuery {
            begin: query.begin.clone(),
            end: query.end.clone(),
            params: query.params.clone(),
            ..Default::default()
        };
        let existing = match self.get_pipe_data(pipe, &q).await {
            Ok(Some(df)) => pipe_ops::pipe_postprocess(pipe, df, &q),
            Ok(None) => return SuccessTuple::ok("Deleted 0 rows."),
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        if existing.height() == 0 {
            return SuccessTuple::ok("Deleted 0 rows.");
        }
        let docs = pipe_ops::frame_to_docs(&existing);
        let table_name = quote_table(&pipe_target(pipe));
        let indices = index_columns(pipe);
        for doc in &docs {
            let set_doc_key = get_document_key(doc, &indices, None);
            let table_doc_key = get_document_key(doc, &indices, Some(&table_name));
            let res = async {
                if dt_col.is_some() {
                    self.backend.zrem(&table_name, &set_doc_key).await?;
                } else {
                    self.backend.srem(&table_name, &set_doc_key).await?;
                }
                self.backend.del(&[table_doc_key]).await
            }
            .await;
            if let Err(e) = res {
                return SuccessTuple::fail(format!("Failed to delete documents:\n{e}"));
            }
        }
        let n = docs.len();
        SuccessTuple::ok(format!("Deleted {n} row{}.", if n != 1 { "s" } else { "" }))
    }

    /// Return the newest (or oldest) value of the datetime axis.
    ///
    /// PARITY: `params` is ignored on Valkey (`_pipes.py`, `get_sync_time`).
    pub async fn get_sync_time(
        &self,
        pipe: &Pipe,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        let Some(dt_col) = pipe.column("datetime") else {
            return Ok(None);
        };
        let dt_typ = pipe_ops::configured_dtypes(pipe.parameters())
            .get(&dt_col)
            .cloned()
            .unwrap_or_else(|| "datetime".into());
        let table_name = quote_table(&pipe_target(pipe));
        let vals = match self.backend.zrange(&table_name, 0, 0, newest).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("{e}");
                return Ok(None);
            }
        };
        let Some((member, _)) = vals.into_iter().next() else {
            return Ok(None);
        };
        let doc = loads_doc(&member)?;
        let Some(val) = doc.get(&dt_col).filter(|v| !v.is_na()) else {
            return Ok(None);
        };
        if meerschaum_core::dtypes::are_dtypes_equal(&dt_typ, "int") {
            return Ok(match val {
                KValue::Int(i) => Some(DateBound::Int(*i)),
                other => other.py_str().trim().parse().ok().map(DateBound::Int),
            });
        }
        Ok(match val {
            KValue::Datetime(d) => Some(DateBound::Datetime(d.clone())),
            other => match meerschaum_kernel::value::parse_datetime_value(&other.py_str()) {
                Some(d) => Some(DateBound::Datetime(d)),
                None => {
                    tracing::warn!("Failed to parse sync time for {pipe}:\n{}", other.py_str());
                    None
                }
            },
        })
    }

    /// Return the number of documents in the pipe's set (filtered through `get_data` when
    /// `begin`, `end` or `params` are given).
    pub async fn get_pipe_rowcount(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        if !self.pipe_exists(pipe).await? {
            return Ok(Some(0));
        }
        let table_name = quote_table(&pipe_target(pipe));
        let no_params = query.params.as_ref().is_none_or(|p| p.is_empty());
        if query.begin.is_none() && query.end.is_none() && no_params {
            let n = if pipe.column("datetime").is_some() {
                self.backend.zcard(&table_name).await
            } else {
                self.backend.scard(&table_name).await
            };
            return Ok(n.ok());
        }
        let q = DataQuery {
            begin: query.begin.clone(),
            end: query.end.clone(),
            params: query.params.clone(),
            ..Default::default()
        };
        Ok(Some(
            self.get_pipe_data(pipe, &q)
                .await?
                .map_or(0, |df| df.height() as i64),
        ))
    }

    /// `InstanceConnector::get_pipe_rowcount_checked`: the documents `clear_pipe` reads, where one
    /// that cannot be read is an error. [`Self::get_pipe_rowcount`] also counts stale index entries.
    pub async fn get_pipe_rowcount_checked(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<i64> {
        let (rows, _) = self
            .get_pipe_data_with_budget(pipe, query, None, true)
            .await?;
        Ok(rows.map_or(0, |df| df.height() as i64))
    }

    /// Return the keys for the registered pipes (list form with an empty parameters dict).
    ///
    /// PARITY: the pipes table holds no parameters, so `tags` never match an inclusive tag
    /// (`_pipes.py`, `fetch_pipes_keys`).
    pub async fn fetch_pipes_keys(
        &self,
        query: &PipesKeysQuery,
    ) -> ConnectorResult<Vec<PipeKeysEntry>> {
        let Ok(Some(df)) = self
            .read(PIPES_TABLE, None, None, None, None, None, None)
            .await
        else {
            return Ok(Vec::new());
        };
        if df.height() == 0 {
            return Ok(Vec::new());
        }
        let mut q = Map::new();
        let list = |v: &[String]| Value::List(v.iter().map(|s| Value::Str(s.clone())).collect());
        if !query.connector_keys.is_empty() {
            q.insert("connector_keys".into(), list(&query.connector_keys));
        }
        if !query.metric_keys.is_empty() {
            q.insert("metric_key".into(), list(&query.metric_keys));
        }
        if !query.location_keys.is_empty() {
            let lks: Vec<String> = query
                .location_keys
                .iter()
                .map(|l| l.clone().unwrap_or_else(|| "None".into()))
                .collect();
            q.insert("location_key".into(), list(&lks));
        }
        if let Some(p) = &query.params {
            for (k, v) in p {
                q.insert(k.clone(), v.clone());
            }
        }
        let filtered = if q.is_empty() {
            df
        } else {
            query_df(
                &df,
                &QueryOptions {
                    params: pipe_ops::params_to_query(&q),
                    ..Default::default()
                },
            )
            .map_err(|e| ConnectorError::Backend(e.to_string()))?
            .frame
        };
        let keys: Vec<PipeKeysEntry> = pipe_ops::frame_to_docs(&filtered)
            .iter()
            .map(|doc| {
                let s = |k: &str| doc.get(k).map(|v| v.py_str()).unwrap_or_default();
                PipeKeysEntry {
                    connector_keys: s("connector_keys"),
                    metric_key: s("metric_key"),
                    location_key: Some(s("location_key")),
                    extra: Some(Value::Map(Map::new())),
                }
            })
            .collect();
        // Meerschaum's internal pipes stay out of listings unless the query names `mrsm`.
        let hide = meerschaum_connector::hides_internal_pipes(query);
        let keys: Vec<PipeKeysEntry> = keys
            .into_iter()
            .filter(|e| {
                !hide || e.connector_keys != meerschaum_connector::policy::INTERNAL_CONNECTOR_KEYS
            })
            .collect();
        if query.tags.is_empty() {
            return Ok(keys);
        }
        let groups: Vec<(Vec<String>, Vec<String>)> = query
            .tags
            .iter()
            .map(|t| {
                let mut inc = Vec::new();
                let mut exc = Vec::new();
                for tag in t.split(',') {
                    match tag.strip_prefix('_') {
                        Some(rest) => exc.push(rest.to_string()),
                        None => inc.push(tag.to_string()),
                    }
                }
                (inc, exc)
            })
            .collect();
        Ok(keys
            .into_iter()
            .filter(|entry| {
                let pipe_tags: Vec<String> = match &entry.extra {
                    Some(Value::Map(m)) => match m.get("tags") {
                        Some(Value::List(items)) => items.iter().map(py_str).collect(),
                        _ => Vec::new(),
                    },
                    _ => Vec::new(),
                };
                // PARITY: a failing group only `continue`s, so every group must pass.
                groups.iter().all(|(inc, exc)| {
                    inc.iter().all(|t| pipe_tags.contains(t))
                        && !exc.iter().any(|t| pipe_tags.contains(t))
                })
            })
            .collect())
    }
}

/// `string_to_dict(ix.replace(COLON, ':'))` as a document of kernel values.
pub fn ix_string_to_doc(ix: &str) -> Doc {
    match meerschaum_core::pyfmt::string_to_dict(&ix.replace(COLON, ":")) {
        Ok(m) => m
            .iter()
            .map(|(k, v)| (k.clone(), pipe_ops::core_to_kernel(v)))
            .collect(),
        Err(_) => Doc::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ix_round_trip() {
        let doc = ix_string_to_doc("station-_a,ts-_1704067200");
        assert!(matches!(doc.get("station"), Some(KValue::Str(s)) if s == "a"));
        assert!(matches!(doc.get("ts"), Some(KValue::Int(1704067200))));
        let keys: Vec<String> = doc.keys().cloned().collect();
        assert_eq!(
            get_document_key(&doc, &keys, Some("t")),
            "t:indices:station-_a,ts-_1704067200"
        );
    }
}
