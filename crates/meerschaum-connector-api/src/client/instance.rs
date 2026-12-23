//! `Connector` / `InstanceConnector` for `APIConnector`.

use std::time::Duration;

use indexmap::IndexMap;
use meerschaum_core::users::{Token, User};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;
use uuid::Uuid;

use crate::models::{LeaseRequest, TokenModel};
use crate::pipe_ops::Doc;
use crate::traits::{
    ColumnIndexInfo, Connector, ConnectorError, ConnectorResult, DataQuery, DateBound,
    InstanceConnector, PipeId, PipesKeys, PipesKeysQuery, PluginRecord, RenamePipeReport,
    RenamePipeRequest, SyncOptions, async_trait,
};

use super::APIConnector;

#[async_trait]
impl Connector for APIConnector {
    fn native_api_target(&self) -> Option<meerschaum_connector::api_target::NativeApiTarget> {
        self.configured_native_target()
    }

    fn connector_type(&self) -> &str {
        self.logical_identity.as_ref().map_or("api", |(typ, _)| typ)
    }

    fn label(&self) -> &str {
        APIConnector::label(self)
    }

    fn is_protected(&self) -> bool {
        APIConnector::is_protected(self)
    }

    async fn test_connection(&self) -> ConnectorResult<bool> {
        self.test_connection_inner().await
    }

    /// `fetch(pipe, begin, end, params)`: read the source pipe named by
    /// `parameters['fetch']['pipe']` (or legacy `connector_keys` / `metric_key` /
    /// `location_key`) from this API, patching `fetch.params` and selecting
    /// `fetch.select_columns` / `fetch.omit_columns`. One read: an error, never a truncated
    /// frame, when the source has more rows than its server sends at once (a sync reads it in
    /// chunks, [`Connector::fetch_chunked`]).
    async fn fetch(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<Option<Frame>> {
        if self
            .logical_identity
            .as_ref()
            .is_some_and(|(typ, _)| typ != "api")
        {
            return self.fetch_registered_source(pipe, query).await;
        }
        let Some((source, q)) = self.fetch_source(pipe, query)? else {
            return Ok(None);
        };
        super::chunked::fetch_whole(self, &source, &q).await
    }

    fn source_replace_transport(
        &self,
    ) -> Option<meerschaum_connector::source_replace::SourceReplaceTransport> {
        self.replacement_transport()
    }

    fn fetch_replace_refusal(&self) -> Option<&'static str> {
        self.logical_identity
            .as_ref()
            .filter(|(typ, _)| typ == "sql")
            .map(|_| super::execution_alias::REPLACE_REFUSAL)
    }

    /// The source pipe's rows in windows read one at a time as the sync asks for them (v4:
    /// `get_data(as_iterator=True)`), never past its server's row limit.
    async fn fetch_chunked(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        _sync_chunks: bool,
    ) -> ConnectorResult<Option<crate::traits::ChunkedFetch>> {
        if self
            .logical_identity
            .as_ref()
            .is_some_and(|(typ, _)| typ != "api")
        {
            return Ok(Some(crate::traits::ChunkedFetch {
                chunks: Box::new(super::execution_alias::PagedSource::new(
                    self.clone(),
                    pipe,
                    query,
                )?),
            }));
        }
        let Some((source, q)) = self.fetch_source(pipe, query)? else {
            // `fetch` warns and answers no data.
            return Ok(None);
        };
        Ok(Some(crate::traits::ChunkedFetch {
            chunks: Box::new(super::chunked::SourceChunks::new(self.clone(), source, q)),
        }))
    }
}

impl APIConnector {
    /// The source pipe of `pipe`'s `fetch` parameters and the query to read it with, or `None`
    /// (warned) when they name none.
    fn fetch_source(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<(Pipe, DataQuery)>> {
        let fetch = match pipe.parameters().get("fetch") {
            Some(Value::Map(m)) if !m.is_empty() => m.clone(),
            _ => {
                super::warnings::warn_fmt!("Missing 'fetch' parameters for {pipe}.");
                return Ok(None);
            }
        };
        let meta = fetch.get("pipe").map(|v| v.to_map()).unwrap_or_default();
        let s = |m: &Map, k: &str| {
            m.get(k)
                .filter(|v| !v.is_null())
                .map(meerschaum_core::pyfmt::py_str)
        };
        let (ck, mk, lk) = if meta.is_empty() {
            (
                s(&fetch, "connector_keys"),
                s(&fetch, "metric_key"),
                s(&fetch, "location_key"),
            )
        } else {
            (
                s(&meta, "connector").or_else(|| s(&meta, "connector_keys")),
                s(&meta, "metric").or_else(|| s(&meta, "metric_key")),
                s(&meta, "location").or_else(|| s(&meta, "location_key")),
            )
        };
        let (Some(ck), Some(mk)) = (ck, mk) else {
            super::warnings::warn_fmt!("Missing `fetch:pipe` keys for {pipe}.");
            return Ok(None);
        };
        let source = Pipe::builder(&ck, &mk)
            .location(lk.as_deref())
            .instance(&self.connector_keys())
            .build()
            .map_err(|e| ConnectorError::Invalid(e.to_string()))?;
        let base = query.params.clone().unwrap_or_default();
        let patch = fetch.get("params").map(|v| v.to_map()).unwrap_or_default();
        let list = |k: &str| -> Option<Vec<String>> {
            fetch.get(k).and_then(|v| v.as_list()).map(|l| {
                l.iter()
                    .map(meerschaum_core::pyfmt::py_str)
                    .collect::<Vec<_>>()
            })
        };
        let q = DataQuery {
            select_columns: list("select_columns"),
            omit_columns: list("omit_columns"),
            params: Some(meerschaum_core::value::apply_patch_maps(&base, &patch)),
            ..query.clone()
        };
        Ok(Some((source, q)))
    }
}

#[async_trait]
impl InstanceConnector for APIConnector {
    fn require_node_delivery(&self, pipe: &Pipe) -> ConnectorResult<()> {
        super::batch_sender::require_node_delivery(self, pipe)
    }

    fn server_filters_existing_rows(&self) -> bool {
        self.logical_identity.is_some()
    }

    async fn prepare_registered_source_replace(
        &self,
        pipe: &Pipe,
        source: &meerschaum_connector::source_replace::SourceReplaceTransport,
        query: &DataQuery,
        options: &SyncOptions,
    ) -> ConnectorResult<Option<Box<dyn meerschaum_connector::source_replace::PreparedSourceReplace>>>
    {
        self.prepare_source_replacement(pipe, source, query, options)
            .await
    }

    async fn engine_run_generations(
        &self,
        run_ids: &[String],
    ) -> ConnectorResult<Option<std::collections::HashMap<String, bool>>> {
        self.get_remote_run_generations(run_ids).await.map(Some)
    }

    async fn saved_pipeline_identity(
        &self,
        name: &str,
    ) -> ConnectorResult<Option<(String, String)>> {
        self.remote_saved_pipeline_identity(name).await
    }

    async fn register_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        APIConnector::register_pipe(self, pipe).await
    }

    async fn get_pipe_attributes(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        let attributes = APIConnector::get_pipe_attributes(self, pipe).await?;
        pipe.set_registration_id(
            attributes
                .get("pipe_id")
                .filter(|identity| !identity.is_null())
                .map(Value::py_str),
        );
        Ok(attributes)
    }

    async fn get_pipe_id(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        let identity = APIConnector::get_pipe_id(self, pipe).await?;
        pipe.set_registration_id(identity.as_ref().map(ToString::to_string));
        Ok(identity)
    }

    async fn get_pipe_id_checked(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        let identity = APIConnector::get_pipe_id_checked(self, pipe).await?;
        pipe.set_registration_id(identity.as_ref().map(ToString::to_string));
        Ok(identity)
    }

    async fn edit_pipe(&self, pipe: &Pipe, patch: bool) -> SuccessTuple {
        APIConnector::edit_pipe(self, pipe, patch).await
    }

    async fn delete_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let res = APIConnector::delete_pipe(self, pipe).await;
        crate::pipe_ops::forget_engine_state_after(self, None, pipe, res).await
    }

    async fn rename_pipe(
        &self,
        pipe: &Pipe,
        request: &RenamePipeRequest,
    ) -> ConnectorResult<RenamePipeReport> {
        APIConnector::rename_pipe(self, pipe, request).await
    }

    async fn fetch_pipes_keys(&self, query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
        APIConnector::fetch_pipes_keys(self, query).await
    }

    async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        APIConnector::pipe_exists(self, pipe).await
    }

    async fn pipe_exists_checked(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        APIConnector::pipe_exists_checked(self, pipe).await
    }

    async fn drop_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let res = APIConnector::drop_pipe(self, pipe).await;
        crate::pipe_ops::forget_engine_state_after(self, None, pipe, res).await
    }

    async fn sync_pipe(&self, pipe: &Pipe, df: Frame, opts: &SyncOptions) -> SuccessTuple {
        APIConnector::sync_pipe(self, pipe, df, opts).await
    }

    /// The server's counts of each posted chunk, summed (the message carries none).
    async fn sync_pipe_with_counts(
        &self,
        pipe: &Pipe,
        df: Frame,
        opts: &SyncOptions,
    ) -> meerschaum_core::success::SyncResult {
        APIConnector::sync_pipe_counted(self, pipe, df, opts).await
    }

    async fn clear_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        let res = APIConnector::clear_pipe(self, pipe, query).await;
        if !crate::pipe_ops::is_full_clear(query) {
            return res;
        }
        crate::pipe_ops::forget_engine_state_after(self, None, pipe, res).await
    }

    async fn get_pipe_data(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        APIConnector::get_pipe_data(self, pipe, query).await
    }

    async fn get_pipe_docs(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<Vec<Doc>> {
        APIConnector::get_pipe_docs(self, pipe, query).await
    }

    async fn get_sync_time(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        APIConnector::get_sync_time(self, pipe, params, newest).await
    }

    async fn get_pipe_rowcount(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        Ok(Some(
            APIConnector::get_pipe_rowcount(self, pipe, query).await?,
        ))
    }

    async fn get_pipe_rowcount_estimate(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        Ok(Some(
            APIConnector::get_pipe_rowcount_estimate(self, pipe, query).await?,
        ))
    }

    async fn get_pipe_rowcount_checked(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<i64> {
        APIConnector::get_pipe_rowcount_checked(self, pipe, query).await
    }

    async fn pipe_has_rows_checked(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
    ) -> ConnectorResult<bool> {
        APIConnector::pipe_has_rows_checked(self, pipe, params).await
    }

    async fn get_pipe_columns_types(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>> {
        Ok(self
            .get_pipe_columns_types_opt(pipe)
            .await?
            .unwrap_or_default())
    }

    async fn get_pipe_columns_indices(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, Vec<ColumnIndexInfo>>> {
        Ok(self
            .get_pipe_columns_indices_opt(pipe)
            .await?
            .unwrap_or_default())
    }

    async fn get_pipe_index_names(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        APIConnector::get_pipe_index_names(self, pipe).await
    }

    async fn get_pipe_size(&self, pipe: &Pipe) -> ConnectorResult<Option<i64>> {
        APIConnector::get_pipe_size(self, pipe).await
    }

    async fn compress_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        APIConnector::compress_pipe(self, pipe).await
    }

    async fn decompress_pipe(&self, pipe: &Pipe, no_policy: bool) -> SuccessTuple {
        APIConnector::decompress_pipe(self, pipe, no_policy).await
    }

    async fn vacuum_pipe(&self, pipe: &Pipe, full: bool) -> SuccessTuple {
        APIConnector::vacuum_pipe(self, pipe, full).await
    }

    async fn analyze_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        APIConnector::analyze_pipe(self, pipe).await
    }

    async fn partition_pipe(&self, pipe: &Pipe, chunk_minutes: Option<i64>) -> SuccessTuple {
        APIConnector::partition_pipe(self, pipe, chunk_minutes).await
    }

    async fn partition_pipe_with_options(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
        rewrite: bool,
    ) -> SuccessTuple {
        APIConnector::partition_pipe_with_options(self, pipe, chunk_minutes, rewrite).await
    }

    async fn acquire_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: Duration,
    ) -> ConnectorResult<bool> {
        self.acquire_engine_lease(&LeaseRequest {
            pipe_ref: pipe.pipe_ref(),
            holder: holder.to_string(),
            ttl_ms: ttl.as_millis() as u64,
        })
        .await
    }

    async fn release_pipe_lease(&self, pipe: &Pipe, holder: &str) -> ConnectorResult<bool> {
        self.release_engine_lease(&LeaseRequest {
            pipe_ref: pipe.pipe_ref(),
            holder: holder.to_string(),
            ttl_ms: 0,
        })
        .await
    }

    async fn has_live_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: Option<&str>,
    ) -> ConnectorResult<bool> {
        self.has_live_engine_lease(&pipe.pipe_ref(), holder).await
    }

    async fn finalize_detached_engine_run(
        &self,
        _instance_keys: &str,
        run_id: &str,
        finished: chrono::DateTime<chrono::Utc>,
        message: &str,
    ) -> ConnectorResult<Option<(bool, usize)>> {
        self.finalize_detached_run_remote(run_id, finished, message)
            .await
    }

    // The sync status lives on the server's instance (`client/sync_status.rs`).
    async fn record_sync_status(
        &self,
        pipe: &Pipe,
        outcomes: &[meerschaum_connector::sync_status::SyncOutcome],
    ) -> ConnectorResult<Option<meerschaum_connector::sync_status::SyncStatus>> {
        self.post_sync_outcomes(pipe, outcomes).await
    }

    async fn get_sync_status(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<Option<meerschaum_connector::sync_status::SyncStatus>> {
        self.get_remote_sync_status(pipe).await
    }

    async fn get_sync_statuses(
        &self,
        instance_keys: &str,
    ) -> ConnectorResult<Vec<meerschaum_connector::sync_status::SyncStatus>> {
        self.get_remote_sync_statuses(instance_keys).await
    }

    async fn record_sync_metrics(
        &self,
        metrics: &[meerschaum_connector::sync_metrics::SyncMetric],
    ) -> ConnectorResult<()> {
        self.post_sync_metrics(metrics).await
    }

    async fn get_engine_metrics(
        &self,
        query: &meerschaum_connector::sync_metrics::MetricsQuery,
    ) -> ConnectorResult<meerschaum_connector::sync_metrics::MetricsResponse> {
        self.get_remote_engine_metrics(query).await
    }

    async fn initialize_engine_metrics(&self) -> ConnectorResult<()> {
        self.initialize_remote_engine_metrics().await
    }

    async fn register_user(&self, user: &mut User) -> SuccessTuple {
        APIConnector::register_user(self, user).await
    }

    async fn get_user_id(&self, user: &User) -> ConnectorResult<Option<Value>> {
        APIConnector::get_user_id(self, user).await
    }

    async fn get_users(&self) -> ConnectorResult<Vec<String>> {
        APIConnector::get_users(self).await
    }

    async fn edit_user(&self, user: &User) -> SuccessTuple {
        APIConnector::edit_user(self, user).await
    }

    async fn delete_user(&self, user: &User) -> SuccessTuple {
        APIConnector::delete_user(self, user).await
    }

    async fn get_user_password_hash(&self, user: &User) -> ConnectorResult<Option<String>> {
        APIConnector::get_user_password_hash(self, user).await
    }

    async fn get_user_type(&self, user: &User) -> ConnectorResult<Option<String>> {
        APIConnector::get_user_type(self, user).await
    }

    /// Only an administrator clears history by time through the API (`POST
    /// /engine/pipes/{metric}/clear` refuses everyone else), so retention is claimed only when the
    /// signed-in user is one: nobody else sends a request bound to be refused.
    async fn claim_history_retention(&self, _kind: &str) -> ConnectorResult<bool> {
        let me = self.get_current_user().await?;
        Ok(me.user_type.as_deref() == Some("admin"))
    }

    async fn get_user_attributes(&self, user: &User) -> ConnectorResult<Option<Map>> {
        Ok(APIConnector::get_user_attributes(self, user)
            .await?
            .and_then(|v| v.as_map().cloned()))
    }

    // The access model lives on the server: teams, users' permissions and emails, a
    // pipe's access and locks travel over the routes it enforces (`client/access.rs`).

    async fn set_user_attributes(&self, user: &User, attributes: &Map) -> SuccessTuple {
        APIConnector::set_user_attributes(self, user, attributes).await
    }

    /// The server's answer (its default role, its view of the user).
    async fn get_user_permissions(&self, user: &User) -> ConnectorResult<Vec<String>> {
        Ok(self
            .get_user_access(&user.username)
            .await?
            .map(|u| u.permissions)
            .unwrap_or_default())
    }

    async fn get_user_role(&self, user: &User) -> ConnectorResult<meerschaum_core::access::Role> {
        match self.get_user_access(&user.username).await? {
            Some(u) => Ok(u.role()),
            None => Err(ConnectorError::Detail(format!(
                "User '{}' does not exist.",
                user.username
            ))),
        }
    }

    /// The address as the server shows it to this caller (other users' addresses only
    /// to administrators and the managers of a team they are in).
    async fn get_user_email(&self, user: &User) -> ConnectorResult<Option<String>> {
        Ok(self
            .get_user_access(&user.username)
            .await?
            .and_then(|u| u.email)
            .filter(|e| !e.trim().is_empty()))
    }

    async fn get_teams(&self) -> ConnectorResult<Vec<meerschaum_core::access::Team>> {
        APIConnector::get_teams(self).await
    }

    async fn get_team(&self, name: &str) -> ConnectorResult<Option<meerschaum_core::access::Team>> {
        APIConnector::get_team(self, name).await
    }

    async fn register_team(&self, team: &mut meerschaum_core::access::Team) -> SuccessTuple {
        APIConnector::register_team(self, team).await
    }

    async fn edit_team(&self, team: &meerschaum_core::access::Team) -> SuccessTuple {
        APIConnector::edit_team(self, team).await
    }

    async fn edit_existing_team(
        &self,
        prior: &meerschaum_core::access::Team,
        team: &meerschaum_core::access::Team,
    ) -> SuccessTuple {
        self.edit_team_with(team, Some(prior)).await
    }

    async fn delete_team(&self, name: &str) -> SuccessTuple {
        APIConnector::delete_team(self, name).await
    }

    async fn rename_team(&self, old_name: &str, new_name: &str) -> SuccessTuple {
        APIConnector::rename_team(self, old_name, new_name).await
    }

    async fn get_user_teams(
        &self,
        username: &str,
    ) -> ConnectorResult<Vec<(String, meerschaum_core::access::TeamRole)>> {
        APIConnector::get_user_teams(self, username).await
    }

    async fn lock_pipe(&self, pipe: &Pipe, locks: &meerschaum_core::access::Locks) -> SuccessTuple {
        APIConnector::lock_pipe(self, pipe, locks).await
    }

    async fn unlock_pipe(
        &self,
        pipe: &Pipe,
        locks: &meerschaum_core::access::Locks,
    ) -> SuccessTuple {
        APIConnector::unlock_pipe(self, pipe, locks).await
    }

    async fn set_pipe_access(
        &self,
        pipe: &Pipe,
        access: &meerschaum_core::access::PipeAccess,
    ) -> SuccessTuple {
        APIConnector::set_pipe_access(self, pipe, access).await
    }

    /// Plugins are registered with their archive through
    /// [`APIConnector::register_plugin`]; without one this fails like v4 without a file.
    async fn register_plugin(&self, plugin: &PluginRecord, _force: bool) -> SuccessTuple {
        SuccessTuple::fail(format!(
            "Failed to register plugin '{plugin}': an archive is required (use `APIConnector::register_plugin`)."
        ))
    }

    async fn get_plugin_version(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        APIConnector::get_plugin_version(self, plugin).await
    }

    async fn get_plugin_attributes(&self, plugin: &PluginRecord) -> ConnectorResult<Map> {
        APIConnector::get_plugin_attributes(self, plugin).await
    }

    async fn get_plugins(
        &self,
        user_id: Option<&Value>,
        search_term: Option<&str>,
    ) -> ConnectorResult<Vec<String>> {
        APIConnector::get_plugins(self, user_id, search_term).await
    }

    async fn delete_plugin(&self, plugin: &PluginRecord) -> SuccessTuple {
        APIConnector::delete_plugin(self, plugin).await
    }

    async fn register_token(&self, token: &mut Token) -> SuccessTuple {
        APIConnector::register_token(self, token).await
    }

    async fn edit_token(&self, token: &Token) -> SuccessTuple {
        APIConnector::edit_token(self, token).await
    }

    async fn invalidate_token(&self, token: &Token) -> SuccessTuple {
        APIConnector::invalidate_token(self, token).await
    }

    async fn delete_token(&self, token: &Token) -> SuccessTuple {
        APIConnector::delete_token(self, token).await
    }

    async fn get_tokens(
        &self,
        _user: Option<&User>,
        labels: Option<&[String]>,
        ids: Option<&[Uuid]>,
    ) -> ConnectorResult<Vec<TokenModel>> {
        match (labels, ids) {
            (None, Some(ids)) => {
                let mut out = Vec::with_capacity(ids.len());
                let mut seen = std::collections::HashSet::new();
                for id in ids {
                    if !seen.insert(*id) {
                        continue;
                    }
                    if let Some(model) = self.get_token_model(Some(*id)).await? {
                        out.push(model);
                    }
                }
                Ok(out)
            }
            (Some(labels), Some(ids)) => {
                let mut out = APIConnector::get_tokens(self, Some(labels)).await?;
                let mut seen: std::collections::HashSet<Uuid> =
                    out.iter().filter_map(|m| m.id).collect();
                for id in ids {
                    if !seen.insert(*id) {
                        continue;
                    }
                    if let Some(model) = self.get_token_model(Some(*id)).await? {
                        out.push(model);
                    }
                }
                Ok(out)
            }
            (labels, None) => APIConnector::get_tokens(self, labels).await,
        }
    }

    async fn get_token_model(&self, token_id: &Uuid) -> ConnectorResult<Option<TokenModel>> {
        APIConnector::get_token_model(self, Some(*token_id)).await
    }

    async fn get_token_scopes(&self, token_id: &Uuid) -> ConnectorResult<Vec<String>> {
        APIConnector::get_token_scopes(self, Some(*token_id)).await
    }

    async fn token_exists(&self, token_id: &Uuid) -> ConnectorResult<bool> {
        APIConnector::token_exists(self, Some(*token_id)).await
    }
}
