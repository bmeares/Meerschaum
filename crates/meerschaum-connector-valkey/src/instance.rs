//! `fetch` (`meerschaum/connectors/valkey/_fetch.py`), the lease pair (§5.8: `SET NX PX`), and
//! the `Connector` / `InstanceConnector` trait implementations.

use std::time::Duration;

use indexmap::IndexMap;
use meerschaum_connector::pipe_ops::Doc;
use meerschaum_connector::traits::{
    ColumnIndexInfo, Connector, ConnectorError, ConnectorResult, DataQuery, DateBound,
    InstanceConnector, PipeId, PipeKeysEntry, PipesKeys, PipesKeysQuery, PluginRecord, SyncOptions,
    async_trait,
};
use meerschaum_core::users::User;
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;

use crate::connector::{ValkeyConnector, be};
use crate::keys::get_lease_key;
use crate::pyjson::loads_doc;

impl ValkeyConnector {
    /// `fetch(pipe, begin, end)`: read the source key named by `parameters['valkey']['key']`:
    /// a set's members, a sorted set's members within the score bounds, or `{key: value}`.
    pub async fn fetch_docs(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<Vec<Doc>> {
        let source_key = match pipe.parameters().get("valkey").and_then(|v| v.get("key")) {
            Some(v) if v.truthy() => meerschaum_core::pyfmt::py_str(v),
            _ => return Ok(Vec::new()),
        };
        let key_type = match self.backend.key_type(&source_key).await {
            Ok(t) => t,
            Err(_) => {
                tracing::warn!("Could not determine the type for key '{source_key}'.");
                return Ok(Vec::new());
            }
        };
        let begin = query.begin.as_ref().map(DateBound::to_value);
        let end = query.end.as_ref().map(DateBound::to_value);
        let (min, max) = Self::score_bounds(begin.as_ref(), end.as_ref())?;
        match key_type.as_str() {
            "set" => self
                .backend
                .smembers(&source_key)
                .await
                .map_err(be)?
                .iter()
                .map(|m| loads_doc(m).map_err(ConnectorError::from))
                .collect(),
            "zset" => self
                .backend
                .zrangebyscore(&source_key, min, max)
                .await
                .map_err(be)?
                .iter()
                .map(|m| loads_doc(m).map_err(ConnectorError::from))
                .collect(),
            _ => {
                let val = self.get(&source_key).await?;
                let mut doc = Doc::new();
                doc.insert(
                    source_key.clone(),
                    val.map(meerschaum_kernel::value::Value::Str)
                        .unwrap_or(meerschaum_kernel::value::Value::Null),
                );
                Ok(vec![doc])
            }
        }
    }

    /// Acquire (or extend, for the current holder) the lease on `pipe` with `SET NX PX`.
    pub async fn acquire_lease(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: Duration,
    ) -> ConnectorResult<bool> {
        let key = get_lease_key(&pipe.pipe_ref());
        let ms = ttl.as_millis().max(1) as u64;
        if self.backend.set_nx_px(&key, holder, ms).await.map_err(be)? {
            return Ok(true);
        }
        self.backend
            .compare_and_pexpire(&key, holder, ms)
            .await
            .map_err(be)
    }

    /// Release the lease on `pipe` if `holder` holds it.
    pub async fn release_lease(&self, pipe: &Pipe, holder: &str) -> ConnectorResult<bool> {
        let key = get_lease_key(&pipe.pipe_ref());
        self.backend
            .compare_and_delete(&key, holder)
            .await
            .map_err(be)
    }

    /// Read-only check for whether a live lease exists on `pipe`.
    pub async fn has_live_lease(&self, pipe: &Pipe, holder: Option<&str>) -> ConnectorResult<bool> {
        let key = get_lease_key(&pipe.pipe_ref());
        let current = self.backend.get(&key).await.map_err(be)?;
        Ok(match (current, holder) {
            (Some(owner), Some(expected)) => owner == expected,
            (Some(_), None) => true,
            (None, _) => false,
        })
    }
}

#[async_trait]
impl Connector for ValkeyConnector {
    fn connector_type(&self) -> &str {
        "valkey"
    }

    fn label(&self) -> &str {
        &self.label
    }

    fn is_protected(&self) -> bool {
        ValkeyConnector::is_protected(self)
    }

    async fn test_connection(&self) -> ConnectorResult<bool> {
        self.ping().await
    }

    async fn fetch(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<Option<Frame>> {
        let docs = self.fetch_docs(pipe, query).await?;
        Ok(Some(
            meerschaum_kernel::docs::frame_from_docs(&docs)
                .map_err(|e| ConnectorError::Backend(e.to_string()))?,
        ))
    }
}

#[async_trait]
impl InstanceConnector for ValkeyConnector {
    async fn update_existing_team_record(
        &self,
        id: uuid::Uuid,
        prior: &meerschaum_core::access::Team,
        team: &meerschaum_core::access::Team,
    ) -> ConnectorResult<bool> {
        let table = crate::keys::quote_table(&crate::pipes::pipe_target(&self.get_teams_pipe()));
        let column = "team_id".to_string();
        let identity = [(
            column.clone(),
            meerschaum_kernel::Value::Str(id.to_string()),
        )]
        .into();
        let key = crate::keys::get_document_key(&identity, &[column], Some(&table));
        let Some(previous) = self.get(&key).await? else {
            return Ok(false);
        };
        let mut doc = loads_doc(&previous)?;
        if meerschaum_connector::teams::team_of_doc(&doc).as_ref() != Some(prior) {
            return Ok(false);
        }
        doc.insert(
            "members".into(),
            (&meerschaum_core::access::members_value(&team.members)).into(),
        );
        doc.insert(
            "attributes".into(),
            (&Value::Map(team.attributes.clone())).into(),
        );
        self.backend
            .compare_and_set(&key, &previous, &crate::pyjson::serialize_document(&doc))
            .await
            .map_err(be)
    }

    async fn confirm_team_absence(&self, id: uuid::Uuid) -> ConnectorResult<bool> {
        let pipe = self.get_teams_pipe();
        let target = crate::pipes::pipe_target(&pipe);
        let table = crate::keys::quote_table(&target);
        let key = "team_id".to_string();
        let doc = [(key.clone(), meerschaum_kernel::Value::Str(id.to_string()))].into();
        let identity = crate::keys::get_document_key(&doc, &[key], None);
        // The UUID document is authoritative. A normal clear leaves its serialized
        // index member behind. Errors reading the document or catalog are never absence.
        if !self.pipe_exists(&pipe).await?
            || self
                .get(&format!("{table}:indices:{identity}"))
                .await?
                .is_some()
        {
            return Ok(false);
        }
        let members = self.backend.smembers(&table).await.map_err(be)?;
        for member in &members {
            match loads_doc(member)?.get("ix") {
                Some(meerschaum_kernel::Value::Str(ix))
                    if ix
                        .strip_prefix("team_id-_")
                        .is_some_and(|value| uuid::Uuid::parse_str(value).is_ok()) => {}
                _ => return Ok(false),
            }
        }
        Ok(!members.is_empty())
    }

    async fn move_pipeline_registration(
        &self,
        source: &Pipe,
        new_name: &str,
        expected: &Map,
        parameters: &Map,
    ) -> ConnectorResult<bool> {
        ValkeyConnector::move_pipeline_registration(self, source, new_name, expected, parameters)
            .await
    }
    async fn register_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        ValkeyConnector::register_pipe(self, pipe).await
    }

    async fn get_pipe_attributes(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        ValkeyConnector::get_pipe_attributes(self, pipe).await
    }

    async fn get_pipe_id(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        Ok(ValkeyConnector::get_pipe_id(self, pipe)
            .await?
            .map(PipeId::Int))
    }

    async fn edit_pipe(&self, pipe: &Pipe, _patch: bool) -> SuccessTuple {
        // Valkey stores the in-memory parameters as they are: a `parameters` lock allows
        // changing `locks` only.
        if let Some(refused) = meerschaum_connector::edit_refusal(self, pipe, false).await {
            return refused;
        }
        ValkeyConnector::edit_pipe(self, pipe).await
    }

    async fn delete_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let res = ValkeyConnector::delete_pipe(self, pipe).await;
        meerschaum_connector::pipe_ops::forget_engine_state_after(self, None, pipe, res).await
    }

    async fn fetch_pipes_keys(&self, query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
        Ok(PipesKeys::List(
            ValkeyConnector::fetch_pipes_keys(self, query).await?,
        ))
    }

    async fn registered_pipes(
        &self,
        query: &PipesKeysQuery,
    ) -> ConnectorResult<Vec<(Option<PipeId>, PipeKeysEntry)>> {
        ValkeyConnector::registered_pipes(self, query).await
    }

    async fn read_engine_metric_rows(
        &self,
        metric: &str,
        query: &DataQuery,
    ) -> ConnectorResult<(Vec<Doc>, bool)> {
        let Some(pipe) = self
            .engine_state_pipe(&self.connector_keys(), metric)
            .await?
        else {
            return Ok((Vec::new(), false));
        };
        let budget = query.limit.unwrap_or(5_001).clamp(1, 10_000) as usize;
        let (frame, capped) = self.get_pipe_data_bounded(&pipe, query, budget).await?;
        Ok((
            frame
                .as_ref()
                .map(meerschaum_connector::pipe_ops::frame_to_docs)
                .unwrap_or_default(),
            capped,
        ))
    }

    async fn expire_engine_metrics(&self, before_micros: i64) -> ConnectorResult<()> {
        self.expire_metric_rows(before_micros).await
    }

    async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        ValkeyConnector::pipe_exists(self, pipe).await
    }

    async fn drop_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let res = ValkeyConnector::drop_pipe(self, pipe).await;
        meerschaum_connector::pipe_ops::forget_engine_state_after(self, None, pipe, res).await
    }

    async fn sync_pipe(&self, pipe: &Pipe, df: Frame, opts: &SyncOptions) -> SuccessTuple {
        ValkeyConnector::sync_pipe(self, pipe, df, opts).await
    }

    async fn clear_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        let res = ValkeyConnector::clear_pipe(self, pipe, query).await;
        if !meerschaum_connector::pipe_ops::is_full_clear(query) {
            return res;
        }
        meerschaum_connector::pipe_ops::forget_engine_state_after(self, None, pipe, res).await
    }

    async fn get_pipe_data(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        ValkeyConnector::get_pipe_data(self, pipe, query).await
    }

    async fn get_sync_time(
        &self,
        pipe: &Pipe,
        _params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        ValkeyConnector::get_sync_time(self, pipe, newest).await
    }

    async fn get_pipe_rowcount(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        ValkeyConnector::get_pipe_rowcount(self, pipe, query).await
    }

    async fn get_pipe_rowcount_checked(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<i64> {
        ValkeyConnector::get_pipe_rowcount_checked(self, pipe, query).await
    }

    async fn get_pipe_columns_types(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>> {
        ValkeyConnector::get_pipe_columns_types(self, pipe).await
    }

    async fn get_pipe_columns_indices(
        &self,
        _pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, Vec<ColumnIndexInfo>>> {
        Ok(IndexMap::new())
    }

    async fn acquire_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: Duration,
    ) -> ConnectorResult<bool> {
        self.acquire_lease(pipe, holder, ttl).await
    }

    async fn release_pipe_lease(&self, pipe: &Pipe, holder: &str) -> ConnectorResult<bool> {
        self.release_lease(pipe, holder).await
    }

    async fn has_live_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: Option<&str>,
    ) -> ConnectorResult<bool> {
        self.has_live_lease(pipe, holder).await
    }

    fn get_users_pipe(&self) -> Pipe {
        self.valkey_users_pipe()
    }

    async fn register_user(&self, user: &mut User) -> SuccessTuple {
        self.valkey_register_user(user).await
    }

    async fn register_first_user(&self, user: &mut User) -> ConnectorResult<bool> {
        self.valkey_register_first_user(user).await
    }

    async fn get_user_id(&self, user: &User) -> ConnectorResult<Option<Value>> {
        Ok(self.valkey_get_user_id(user).await?.map(Value::Str))
    }

    async fn edit_user(&self, user: &User) -> SuccessTuple {
        self.valkey_edit_user(user).await
    }

    async fn delete_user(&self, user: &User) -> SuccessTuple {
        // It also removes the user from every team and clears their ownership of pipes.
        self.valkey_delete_user(user).await
    }

    async fn set_user_attributes(&self, user: &User, attributes: &Map) -> SuccessTuple {
        self.valkey_set_user_attributes(user, attributes).await
    }

    async fn get_users(&self) -> ConnectorResult<Vec<String>> {
        self.valkey_get_users().await
    }

    // A failed read is an error (the server then refuses the request): never "no attributes",
    // which grants every scope, or "no such user".
    async fn get_user_password_hash(&self, user: &User) -> ConnectorResult<Option<String>> {
        self.valkey_get_user_password_hash(user).await
    }

    async fn get_user_type(&self, user: &User) -> ConnectorResult<Option<String>> {
        self.valkey_get_user_type(user).await
    }

    async fn get_user_attributes(&self, user: &User) -> ConnectorResult<Option<Map>> {
        self.valkey_get_user_attributes(user).await
    }

    fn get_plugins_pipe(&self) -> Pipe {
        self.valkey_plugins_pipe()
    }

    async fn register_plugin(&self, plugin: &PluginRecord, _force: bool) -> SuccessTuple {
        self.valkey_register_plugin(plugin).await
    }

    async fn register_plugin_as_owner(&self, plugin: &PluginRecord, _force: bool) -> SuccessTuple {
        self.valkey_register_plugin_as_owner(plugin).await
    }

    async fn get_plugin_version(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        Ok(self.valkey_get_plugin_version(plugin).await)
    }

    async fn get_plugin_user_id(&self, plugin: &PluginRecord) -> ConnectorResult<Option<Value>> {
        Ok(self.valkey_get_plugin_user_id(plugin).await.map(Value::Str))
    }

    async fn get_plugin_username(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        Ok(self.valkey_get_plugin_username(plugin).await)
    }

    async fn get_plugin_attributes(&self, plugin: &PluginRecord) -> ConnectorResult<Map> {
        Ok(self.valkey_get_plugin_attributes(plugin).await)
    }

    async fn delete_plugin(&self, plugin: &PluginRecord) -> SuccessTuple {
        self.valkey_delete_plugin(plugin).await
    }
}
