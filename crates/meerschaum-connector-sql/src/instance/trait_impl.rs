//! `Connector` and `InstanceConnector` for [`SqlConnector`], delegating to the inherent methods.
//!
//! Every async entry point on [`SqlConnector`] enforces lazy default-schema discovery
//! (`ensure_schema`) and, for pipe-data / DDL operations, cross-pipe template resolution
//! (`prepare_pipe` / `bind_pipe`) inside the canonical inherent method itself so inherent callers,
//! trait callers, and the Python façade share one invariant.
//!
//! Only two trait methods bridge synchronous inherent helpers (`get_pipe_index_names`,
//! `engine_state_pipe`) and call `ensure_schema` directly here. The three methods without a
//! direct `ensure_schema` call in this module are:
//! 1. `test_connection`: pure connectivity probe (`SELECT 1`), independent of default schema.
//! 2. `validate_windowed_frame`: read-only native window preflight.
//! 3. `get_pipe_docs`: delegates directly to `SqlConnector::get_pipe_docs` (`bind_pipe`).
//!
//! Signature mismatches with the SQL semantics (the trait is owned by `meerschaum-connector`):
//! - `get_plugin_id` returns the integer `plugin_id` as a string (SQL ids are integers).
//! - `delete_plugin` keeps the SQL success tuple for unregistered plugins (`(True, ...)`).
//! - `fetch(pipe, DataQuery)` maps an absent `begin` to an unbounded query (Python's `''`
//!   default needs the instance sync time, which the source connector does not know).

use indexmap::IndexMap;
use meerschaum_connector::{
    ChunkStream, ColumnIndexInfo, Connector, ConnectorError, ConnectorResult, DataQuery, DateBound,
    InplaceBegin, InplaceObserver, InplaceSyncOptions, InstanceConnector, PipeId, PipesKeys,
    PipesKeysQuery, PluginRecord, ShadowFlushSupport, ShadowSwapOutcome, SyncOptions, async_trait,
    pipe_ops,
};
use meerschaum_core::users::User;
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;

use super::SqlConnector;
use super::fetch::{FetchArgs, metadef_bound};

/// `SQLConnector.get_users_pipe()` (`_users.py:15`).
pub fn sql_users_pipe(instance_keys: &str) -> Pipe {
    let s = |pairs: &[(&str, &str)]| -> Value {
        Value::Map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), Value::Str(v.to_string())))
                .collect(),
        )
    };
    Pipe::builder("mrsm", "users")
        .instance(instance_keys)
        .kwarg("temporary", true)
        .kwarg("cache", true)
        .kwarg("static", true)
        .kwarg("null_indices", false)
        .kwarg("enforce", false)
        .kwarg("autoincrement", true)
        .kwarg("columns", s(&[("primary", "user_id")]))
        .kwarg(
            "dtypes",
            s(&[
                ("user_id", "int"),
                ("username", "string"),
                ("attributes", "json"),
                ("user_type", "string"),
            ]),
        )
        .kwarg("indices", s(&[("unique", "username")]))
        .build()
        .expect("static internal pipe keys are valid")
}

#[async_trait]
impl Connector for SqlConnector {
    fn connector_type(&self) -> &str {
        "sql"
    }

    fn label(&self) -> &str {
        &self.label
    }

    fn is_thread_safe(&self) -> bool {
        SqlConnector::is_thread_safe(self)
    }

    fn pipe_target_refusal(&self, pipe: &Pipe) -> Option<String> {
        if self.flavor != crate::Flavor::Geopackage {
            return None;
        }
        let resolved = self.sql_pipe(pipe).ok()?;
        super::geopackage::is_system_target(&resolved.target).then(|| {
            "A pipe cannot target GeoPackage catalog or spatial-index storage tables.".into()
        })
    }

    fn is_protected(&self) -> bool {
        SqlConnector::is_protected(self)
    }

    async fn test_connection(&self) -> ConnectorResult<bool> {
        Ok(self.value(self.flavor.test_query()).await.is_some())
    }

    async fn fetch(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<Option<Frame>> {
        let args = fetch_args(query);
        SqlConnector::fetch(self, pipe, &args).await
    }

    async fn get_sync_time_remote(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        let query = DataQuery {
            params: params.cloned(),
            ..Default::default()
        };
        self.immutable_remote_bound(pipe, &fetch_args(&query), newest)
            .await
    }

    async fn get_rowcount_remote(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        self.immutable_remote_count(pipe, &fetch_args(query)).await
    }

    async fn immutable_sync_remote_daily_counts(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<std::collections::BTreeMap<i64, i64>> {
        let source = self.fetch_query(pipe, &fetch_args(query)).await?;
        self.immutable_daily_counts(pipe, &source).await
    }

    async fn immutable_sync_fetch_by_id(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        watermarks: &[(String, DateBound)],
        joined: bool,
    ) -> ConnectorResult<Option<Frame>> {
        self.immutable_fetch_by_id(pipe, &fetch_args(query), watermarks, joined)
            .await
    }

    async fn immutable_sync_remote_cpi(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        points: i64,
    ) -> ConnectorResult<meerschaum_connector::CpiSeries> {
        let source = self.fetch_query(pipe, &fetch_args(query)).await?;
        self.immutable_cpi_samples(pipe, query, &source, points)
            .await
    }

    async fn immutable_sync_fetch_cpi(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        polynomials: &meerschaum_connector::CpiPolynomials,
    ) -> ConnectorResult<Frame> {
        self.immutable_fetch_cpi(pipe, query, &fetch_args(query), polynomials)
            .await
    }

    async fn fetch_stream(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        chunksize: usize,
    ) -> ConnectorResult<Option<Box<dyn ChunkStream>>> {
        if !self.streams_fetch() {
            return Ok(None);
        }
        let args = fetch_args(query);
        Ok(SqlConnector::fetch_stream(self, pipe, &args, chunksize)
            .await?
            .map(|stream| Box::new(stream) as Box<dyn ChunkStream>))
    }

    fn exclusive_storage(&self) -> Option<String> {
        SqlConnector::exclusive_storage(self)
    }
}

/// The fetch arguments of a connector query (an absent `begin` is unbounded; module docs).
fn fetch_args(query: &DataQuery) -> FetchArgs {
    FetchArgs {
        begin: metadef_bound(query.begin.as_ref()),
        end: metadef_bound(query.end.as_ref()),
        params: query
            .params
            .as_ref()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
        ..Default::default()
    }
}

#[async_trait]
impl InstanceConnector for SqlConnector {
    async fn update_existing_team_record(
        &self,
        id: uuid::Uuid,
        prior: &meerschaum_core::access::Team,
        team: &meerschaum_core::access::Team,
    ) -> ConnectorResult<bool> {
        use crate::driver::{
            SqlParam,
            params::{placeholder, typed_placeholder},
        };
        let pipe = self.bind_pipe(&self.get_teams_pipe()).await?;
        let table = self.pipe_table_name(&pipe);
        let id = SqlParam::Text(id.to_string());
        let f = self.flavor();
        let sql = format!(
            "UPDATE {table} SET members={}, attributes={} WHERE team_id={} AND name={}",
            placeholder(f, 1),
            placeholder(f, 2),
            typed_placeholder(f, 3, &id, "uuid"),
            placeholder(f, 4),
        );
        let members = meerschaum_core::access::members_value(&team.members);
        let params = [
            self.json_param(members.as_map().expect("team members are a map")),
            self.json_param(&team.attributes),
            id,
            SqlParam::Text(team.name.clone()),
        ];
        // SQLite starts with BEGIN IMMEDIATE. DuckDB detects conflicting writes at commit.
        // All other drivers lock the matching row before comparing the authorization snapshot.
        use crate::flavor::DriverFamily;
        let (hint, suffix) = match f.driver_family() {
            DriverFamily::Mssql => (" WITH (UPDLOCK, HOLDLOCK)", ""),
            DriverFamily::Sqlite | DriverFamily::Duckdb => ("", ""),
            _ => ("", " FOR UPDATE"),
        };
        let select = format!(
            "SELECT team_id, name, members, attributes FROM {table}{hint} WHERE team_id={}{suffix}",
            typed_placeholder(f, 1, &params[2], "uuid")
        );
        let mut tx = self.driver().begin_write().await.map_err(super::be)?;
        let updated: crate::Result<bool> = async {
            let rows = tx.read_frame_with(&select, &params[2..3]).await?;
            let docs = super::frame_docs(&rows);
            if docs
                .first()
                .and_then(meerschaum_connector::teams::team_of_doc)
                .as_ref()
                != Some(prior)
            {
                return Ok(false);
            }
            Ok(tx.exec_with(&sql, &params).await? == 1)
        }
        .await;
        match updated {
            Ok(true) => {
                tx.commit().await.map_err(super::be)?;
                Ok(true)
            }
            Ok(false) => {
                tx.rollback().await.map_err(super::be)?;
                Ok(false)
            }
            Err(error) => {
                tx.rollback().await.map_err(super::be)?;
                Err(super::be(error))
            }
        }
    }

    async fn confirm_team_absence(&self, id: uuid::Uuid) -> ConnectorResult<bool> {
        let pipe = self.get_teams_pipe();
        let query = DataQuery {
            params: Some(
                [(
                    "team_id".into(),
                    meerschaum_core::Value::Str(id.to_string()),
                )]
                .into(),
            ),
            ..Default::default()
        };
        Ok(self
            .get_pipe_data(&pipe, &query)
            .await?
            .is_some_and(|frame| frame.height() == 0))
    }

    fn supports_windowed_writes(&self) -> bool {
        matches!(
            self.flavor(),
            crate::Flavor::Sqlite | crate::Flavor::Mysql | crate::Flavor::Mariadb
        )
    }

    async fn validate_windowed_frame(
        &self,
        pipe: &Pipe,
        frame: &Frame,
        options: &SyncOptions,
        window: &meerschaum_connector::mutation::DataWindow,
    ) -> ConnectorResult<()> {
        if matches!(self.flavor(), crate::Flavor::Mysql | crate::Flavor::Mariadb) {
            self.innodb_append_plan(pipe, frame, options, window)?;
            return Ok(());
        }
        self.preflight_window_frame(pipe, frame, options, window)
            .await
    }

    fn supports_inplace_sync(&self) -> bool {
        true
    }

    async fn sync_pipe_inplace(
        &self,
        pipe: &Pipe,
        opts: &InplaceSyncOptions,
        observer: Option<&dyn InplaceObserver>,
    ) -> SuccessTuple {
        use crate::queries::metadef::Bound;
        let begin = match &opts.begin {
            InplaceBegin::Default => Bound::Default,
            InplaceBegin::Unbounded => Bound::None,
            InplaceBegin::At(b) => metadef_bound(Some(b)),
        };
        SqlConnector::sync_pipe_inplace_replacing(
            self,
            pipe,
            opts.params.as_ref(),
            begin,
            metadef_bound(opts.end.as_ref()),
            opts.check_existing,
            opts.replace,
            observer,
        )
        .await
    }

    async fn register_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::register_pipe(self, pipe).await
    }

    async fn get_pipe_attributes(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        SqlConnector::get_pipe_attributes(self, pipe).await
    }

    async fn get_pipe_id(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        Ok(SqlConnector::get_pipe_id(self, pipe)
            .await?
            .map(PipeId::Int))
    }

    async fn edit_pipe(&self, pipe: &Pipe, patch: bool) -> SuccessTuple {
        SqlConnector::edit_pipe(self, pipe, patch).await
    }

    async fn move_pipeline_registration(
        &self,
        source: &Pipe,
        new_name: &str,
        expected: &Map,
        parameters: &Map,
    ) -> ConnectorResult<bool> {
        SqlConnector::move_pipeline_registration(self, source, new_name, expected, parameters).await
    }

    async fn delete_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::delete_pipe(self, pipe).await
    }

    async fn rename_pipe(
        &self,
        pipe: &Pipe,
        request: &meerschaum_connector::RenamePipeRequest,
    ) -> ConnectorResult<meerschaum_connector::RenamePipeReport> {
        SqlConnector::rename_pipe(self, pipe, request).await
    }

    async fn fetch_pipes_keys(&self, query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
        SqlConnector::fetch_pipes_keys(self, query).await
    }

    fn supports_registered_source_table(&self) -> bool {
        self.flavor == crate::Flavor::Postgresql
    }

    fn pipe_table_reference(&self, pipe: &Pipe) -> Option<String> {
        // An undiscovered default schema would name the wrong table: no reference at all.
        if !self.schema_known() {
            return None;
        }
        let loaded = self.with_registered_parameters(pipe);
        let sp = self.sql_pipe(&loaded).ok()?;
        Some(self.pipe_table_name(&sp))
    }

    fn pipe_table_schema(&self, pipe: &Pipe) -> Option<String> {
        let sp = self.sql_pipe(pipe).ok()?;
        self.get_pipe_schema(&sp)
    }

    fn pipe_target_aliases(&self, pipe: &Pipe) -> Vec<String> {
        let Ok(sp) = self.sql_pipe(pipe) else {
            return Vec::new();
        };
        // `sql_item_name` also truncates explicit targets, which `Pipe::target` leaves
        // intact. Keep its plain name as well as its qualified/quoted reference.
        let physical = crate::ident::truncate_item_name(&sp.target, self.flavor);
        let mut aliases = vec![physical.clone(), self.pipe_table_name(&sp)];
        if let Some(limit) = self.sql_identifier_byte_limit() {
            // PostgreSQL clips identifiers on a UTF-8 boundary, after the compatibility
            // naming algorithm has applied its character limit.
            let mut end = physical.len().min(limit);
            while !physical.is_char_boundary(end) {
                end -= 1;
            }
            let clipped = physical[..end].to_string();
            if !aliases.contains(&clipped) {
                aliases.push(clipped);
            }
        }
        aliases
    }

    fn sql_flavor(&self) -> Option<&str> {
        Some(self.flavor.as_str())
    }

    fn sql_identifier_byte_limit(&self) -> Option<usize> {
        matches!(
            self.flavor,
            crate::Flavor::Postgresql
                | crate::Flavor::Postgis
                | crate::Flavor::Timescaledb
                | crate::Flavor::TimescaledbHa
                | crate::Flavor::Citus
        )
        .then_some(63)
    }

    async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        SqlConnector::pipe_exists(self, pipe).await
    }

    async fn pipe_exists_checked(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        SqlConnector::pipe_exists_checked(self, pipe).await
    }

    async fn drop_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::drop_pipe(self, pipe).await
    }

    async fn drop_pipe_indices(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::drop_pipe_indices(self, pipe, None).await
    }

    async fn create_pipe_indices(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::create_pipe_indices(self, pipe, None).await
    }

    async fn sync_pipe(&self, pipe: &Pipe, df: Frame, opts: &SyncOptions) -> SuccessTuple {
        SqlConnector::sync_pipe(self, pipe, df, opts).await
    }

    async fn claim_history_retention(&self, kind: &str) -> ConnectorResult<bool> {
        let pipe = Pipe::builder("mrsm", "history_retention")
            .location(Some(kind))
            .instance(&self.keys())
            .build()
            .map_err(super::be)?;
        self.acquire_pipe_lease(
            &pipe,
            &uuid::Uuid::new_v4().to_string(),
            std::time::Duration::from_secs(3600),
        )
        .await
    }

    async fn expire_history(&self, pipe: &Pipe, end: DateBound) -> SuccessTuple {
        self.clear_pipe_with_retention(
            pipe,
            &DataQuery {
                end: Some(end),
                ..Default::default()
            },
            true,
        )
        .await
    }

    async fn clear_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        SqlConnector::clear_pipe(self, pipe, query).await
    }

    fn shadow_flush_support(&self, pipe: &Pipe) -> ShadowFlushSupport {
        SqlConnector::shadow_flush_support(self, pipe)
    }

    fn shadow_target_name(&self, pipe: &Pipe, token: &str) -> ConnectorResult<String> {
        SqlConnector::shadow_target_name(self, pipe, token)
    }

    async fn swap_shadow_pipe(
        &self,
        live: &Pipe,
        shadow: &Pipe,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        SqlConnector::swap_shadow_pipe(self, live, shadow).await
    }

    async fn cleanup_shadow_pipe(&self, shadow: &Pipe) -> SuccessTuple {
        SqlConnector::cleanup_shadow_pipe(self, shadow).await
    }

    async fn get_pipe_data(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        SqlConnector::get_pipe_data(self, pipe, query).await
    }

    async fn get_pipe_docs(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Vec<IndexMap<String, meerschaum_kernel::Value>>> {
        SqlConnector::get_pipe_docs(self, pipe, query).await
    }

    async fn get_backtrack_data(
        &self,
        pipe: &Pipe,
        backtrack_minutes: i64,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        SqlConnector::get_backtrack_data(self, pipe, Some(backtrack_minutes), query).await
    }

    async fn get_sync_time(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        SqlConnector::get_sync_time(self, pipe, params, newest, false).await
    }

    async fn get_pipe_rowcount(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        SqlConnector::get_pipe_rowcount(self, pipe, query).await
    }

    async fn immutable_sync_watermarks(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Vec<(String, DateBound)>> {
        self.immutable_target_watermarks(pipe, query).await
    }

    async fn immutable_sync_daily_counts(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<std::collections::BTreeMap<i64, i64>> {
        let target = self.immutable_target_query(pipe, query).await?;
        self.immutable_daily_counts(pipe, &target).await
    }

    async fn immutable_sync_target_cpi(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        points: i64,
    ) -> ConnectorResult<meerschaum_connector::CpiSeries> {
        let target = self.immutable_target_query(pipe, query).await?;
        self.immutable_cpi_samples(pipe, query, &target, points)
            .await
    }

    async fn get_pipe_rowcount_estimate(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        SqlConnector::get_pipe_rowcount_estimate(self, pipe, query, None).await
    }

    async fn pipe_has_rows_checked(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
    ) -> ConnectorResult<bool> {
        SqlConnector::pipe_has_rows_checked(self, pipe, params).await
    }

    async fn get_pipe_schema_plan(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<meerschaum_connector::SchemaPlan> {
        SqlConnector::get_pipe_schema_plan(self, pipe).await
    }

    async fn apply_pipe_schema(
        &self,
        pipe: &Pipe,
        plan: &meerschaum_connector::SchemaPlan,
        safe_only: bool,
    ) -> SuccessTuple {
        SqlConnector::apply_pipe_schema(self, pipe, plan, safe_only).await
    }

    async fn get_pipe_columns_types(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>> {
        SqlConnector::get_pipe_columns_types(self, pipe).await
    }

    async fn get_pipe_columns_indices(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, Vec<ColumnIndexInfo>>> {
        Ok(SqlConnector::get_pipe_columns_indices(self, pipe)
            .await?
            .into_iter()
            .map(|(col, docs)| {
                (
                    col,
                    docs.into_iter()
                        .map(|d| ColumnIndexInfo {
                            name: d.name.unwrap_or_default(),
                            index_type: d.type_.unwrap_or_default(),
                        })
                        .collect(),
                )
            })
            .collect())
    }

    async fn get_pipe_index_names(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        let sp = self.bind_pipe(pipe).await?;
        Ok(SqlConnector::get_pipe_index_names(self, &sp)?
            .into_iter()
            .map(|(k, v)| (k, Value::Str(v)))
            .collect())
    }

    async fn deduplicate_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        SqlConnector::deduplicate_pipe(self, pipe, query).await
    }

    async fn get_pipe_size(&self, pipe: &Pipe) -> ConnectorResult<Option<i64>> {
        self.get_pipe_size_checked(pipe).await
    }

    async fn compress_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::compress_pipe(self, pipe, false).await
    }

    async fn apply_compression_policy(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::apply_compression_policy(self, pipe).await
    }

    async fn create_instance_tables(&self) -> ConnectorResult<bool> {
        self.ensure_instance_tables_checked(true).await
    }

    async fn decompress_pipe(&self, pipe: &Pipe, no_policy: bool) -> SuccessTuple {
        SqlConnector::decompress_pipe(self, pipe, no_policy).await
    }

    async fn vacuum_pipe(&self, pipe: &Pipe, full: bool) -> SuccessTuple {
        SqlConnector::vacuum_pipe(self, pipe, full).await
    }

    async fn analyze_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        SqlConnector::analyze_pipe(self, pipe).await
    }

    async fn acquire_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: std::time::Duration,
    ) -> ConnectorResult<bool> {
        SqlConnector::acquire_pipe_lease(self, pipe, holder, ttl).await
    }

    async fn release_pipe_lease(&self, pipe: &Pipe, holder: &str) -> ConnectorResult<bool> {
        SqlConnector::release_pipe_lease(self, pipe, holder).await
    }

    async fn has_live_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: Option<&str>,
    ) -> ConnectorResult<bool> {
        SqlConnector::has_live_pipe_lease(self, pipe, holder).await
    }

    async fn finalize_detached_engine_run(
        &self,
        instance_keys: &str,
        run_id: &str,
        finished: chrono::DateTime<chrono::Utc>,
        message: &str,
    ) -> ConnectorResult<Option<(bool, usize)>> {
        SqlConnector::finalize_detached_engine_run(self, instance_keys, run_id, finished, message)
            .await
    }

    async fn engine_state_pipe(
        &self,
        instance_keys: &str,
        metric_key: &str,
    ) -> ConnectorResult<Option<Pipe>> {
        // The namespace depends on the instance schema: ask the database first if unknown.
        self.ensure_schema().await?;
        Ok(SqlConnector::engine_state_pipe(
            self,
            instance_keys,
            metric_key,
        ))
    }

    async fn compact_engine_ledger(
        &self,
        instance_keys: &str,
        parent_ref: &str,
        through_seq: Option<i64>,
        unread_since: chrono::DateTime<chrono::Utc>,
    ) -> ConnectorResult<Option<u64>> {
        self.ensure_schema().await?;
        self.compact_engine_ledger_rows(instance_keys, parent_ref, through_seq, unread_since)
            .await
    }

    async fn aggregate_sync_metrics(
        &self,
        query: &DataQuery,
        begin_micros: i64,
        bucket_width_micros: i64,
        max_groups: usize,
    ) -> ConnectorResult<
        Option<(
            Vec<meerschaum_connector::sync_metrics::MetricAggregate>,
            bool,
        )>,
    > {
        self.aggregate_sync_metrics_query(query, begin_micros, bucket_width_micros, max_groups)
            .await
    }

    async fn partition_pipe(&self, pipe: &Pipe, chunk_minutes: Option<i64>) -> SuccessTuple {
        SqlConnector::partition_pipe(self, pipe, chunk_minutes).await
    }

    async fn partition_pipe_with_options(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
        rewrite: bool,
    ) -> SuccessTuple {
        SqlConnector::partition_pipe_with_options(self, pipe, chunk_minutes, rewrite).await
    }

    // Users (`_users.py`): the `mrsm_users` table.

    fn get_users_pipe(&self) -> Pipe {
        sql_users_pipe(&self.keys())
    }

    async fn register_user(&self, user: &mut User) -> SuccessTuple {
        SqlConnector::register_user(self, user).await
    }

    async fn register_first_user(&self, user: &mut User) -> ConnectorResult<bool> {
        SqlConnector::register_first_user(self, user).await
    }

    async fn get_user_id(&self, user: &User) -> ConnectorResult<Option<Value>> {
        SqlConnector::get_user_id(self, user).await
    }

    async fn get_username(&self, user_id: &Value) -> ConnectorResult<Option<Value>> {
        SqlConnector::get_username(self, user_id).await
    }

    async fn get_users(&self) -> ConnectorResult<Vec<String>> {
        SqlConnector::get_users(self).await
    }

    async fn edit_user(&self, user: &User) -> SuccessTuple {
        SqlConnector::edit_user(self, user).await
    }

    async fn delete_user(&self, user: &User) -> SuccessTuple {
        // It also removes the user from every team and clears their ownership of pipes.
        SqlConnector::delete_user(self, user).await
    }

    async fn set_user_attributes(&self, user: &User, attributes: &Map) -> SuccessTuple {
        SqlConnector::set_user_attributes(self, user, attributes).await
    }

    async fn get_user_password_hash(&self, user: &User) -> ConnectorResult<Option<String>> {
        SqlConnector::get_user_password_hash(self, user).await
    }

    async fn get_user_type(&self, user: &User) -> ConnectorResult<Option<String>> {
        SqlConnector::get_user_type(self, user).await
    }

    async fn get_user_attributes(&self, user: &User) -> ConnectorResult<Option<Map>> {
        SqlConnector::get_user_attributes(self, user).await
    }

    async fn get_user_email(&self, user: &User) -> ConnectorResult<Option<String>> {
        SqlConnector::get_user_email(self, user).await
    }

    // Plugins (`_plugins.py`): the `mrsm_plugins` table.

    fn get_plugins_pipe(&self) -> Pipe {
        pipe_ops::plugins_pipe(&self.keys(), "int")
    }

    async fn register_plugin(&self, plugin: &PluginRecord, force: bool) -> SuccessTuple {
        SqlConnector::register_plugin(self, plugin, force).await
    }

    async fn register_plugin_as_owner(&self, plugin: &PluginRecord, force: bool) -> SuccessTuple {
        SqlConnector::register_plugin_as_owner(self, plugin, force).await
    }

    async fn get_plugin_id(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        Ok(SqlConnector::get_plugin_id(self, plugin)
            .await?
            .map(|i| i.to_string()))
    }

    async fn get_plugin_version(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        SqlConnector::get_plugin_version(self, plugin).await
    }

    async fn get_plugin_user_id(&self, plugin: &PluginRecord) -> ConnectorResult<Option<Value>> {
        Ok(SqlConnector::get_plugin_user_id(self, plugin)
            .await?
            .map(Value::Int))
    }

    async fn get_plugin_username(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        SqlConnector::get_plugin_username(self, plugin).await
    }

    async fn get_plugin_attributes(&self, plugin: &PluginRecord) -> ConnectorResult<Map> {
        SqlConnector::get_plugin_attributes(self, plugin).await
    }

    async fn get_plugins(
        &self,
        user_id: Option<&Value>,
        search_term: Option<&str>,
    ) -> ConnectorResult<Vec<String>> {
        SqlConnector::get_plugins(self, user_id, search_term).await
    }

    async fn delete_plugin(&self, plugin: &PluginRecord) -> SuccessTuple {
        SqlConnector::delete_plugin(self, plugin).await
    }

    // Tokens: the generic pipe-based implementation (`instance/_tokens.py`) with the SQL users
    // pipe's `user_id` dtype.

    fn get_tokens_pipe(&self) -> Pipe {
        pipe_ops::tokens_pipe(&self.keys(), "int")
    }
}

impl From<ConnectorError> for crate::SqlError {
    fn from(e: ConnectorError) -> Self {
        crate::SqlError::InvalidArgument(e.to_string())
    }
}
