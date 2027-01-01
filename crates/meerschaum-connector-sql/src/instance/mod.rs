//! The SQL instance connector: pipes, users, plugins and maintenance on a SQL database
//! (port of `meerschaum/connectors/sql/_pipes.py`, `_instance.py`, `tables/`, `_users.py`,
//! `_plugins.py`, `_fetch.py`, `_partition.py`, `_compress.py` and `_maintenance.py`).
//!
//! Every Python method is an async inherent method on [`SqlConnector`] with the same name and
//! semantics; [`meerschaum_connector::InstanceConnector`] is implemented on top of them
//! (`trait_impl`). Query text comes from the builders in [`crate::queries`] (golden-tested
//! against v4); user values reach the database either through Python's own escaping
//! (`build_where`, `dateadd_str`, quote doubling) or as bound parameters.
//!
//! The `_mrsm_internal` schema and the `mrsm_pipes` / `mrsm_users` / `mrsm_plugins` /
//! `mrsm_temp_tables` tables keep v4's names and column layout, so a v4.1 instance is read as is.
//!
//! Connection setup and shared state live here. See `settings` for instance defaults,
//! `statements` for query execution and `engine_state` for internal pipe placement.

mod catalog;
pub mod data;
pub mod engine_ledger;
mod engine_state;
pub mod env_provider;
pub mod fetch;
pub mod geopackage;
mod immutable_sync;
pub mod indices;
mod inference;
pub mod inplace;
mod leases;
pub mod maintenance;
mod metrics;
mod mysql_append;
pub mod partition;
pub mod pipes;
pub mod plugins;
pub mod reflect;
pub mod registered_source;
pub mod rename;
pub mod retry;
pub mod schema;
mod settings;
mod statements;
pub mod sync;
pub mod tables;
mod trait_impl;
pub mod unique_keys;
pub mod users;
pub mod values;

pub use engine_state::engine_state_namespace;
pub use settings::{InstanceSettings, TemporaryTargetConfig};

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use indexmap::{IndexMap, IndexSet};
use meerschaum_connector::{ConnectorError, ConnectorResult, InstanceProvider};
use meerschaum_core::{Pipe, static_config};
use meerschaum_kernel::Frame;
use meerschaum_kernel::value::Value as KValue;

use crate::driver::{SqlDriver, SqlValue};
use crate::error::{Result, SqlError};
use crate::flavor::Flavor;
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::ConnectorCtx;
use crate::uri::ConnectionSpec;

#[derive(Debug, Default)]
struct State {
    /// `_in_memory_temp_tables`: the temporary tables that are ready to drop.
    temp_tables: IndexSet<String>,
    /// Those of `temp_tables` without a row in `mrsm_temp_tables`: their owner drops them at once,
    /// and only the ones it cannot drop are written down for a later sync.
    unlogged_temp_tables: HashSet<String>,
    /// `_stale_temporary_tables_check_timestamp`.
    stale_check: Option<Instant>,
    /// Whether the instance tables were created (or found) in this process.
    tables_ready: bool,
    leases_ready: bool,
    /// When the caller lacks privilege on `internal_schema` (e.g. a per-schema PostgreSQL role),
    /// store `mrsm_pipe_leases` in the connector's own schema instead.
    leases_in_instance_schema: bool,
    /// `db_version`.
    db_version: Option<String>,
    /// Whether the PostGIS catalog views exist (`SqlConnector::postgis_catalog`).
    postgis_catalog: Option<bool>,
    /// Executed statements, when the query log is enabled (tests record emitted DDL).
    query_log: Option<Vec<String>>,
    /// `_compress_upsert_warned_pipes`.
    compress_upsert_warned: HashMap<String, ()>,
}

/// A `sql:<label>` instance connector.
pub struct SqlConnector {
    label: String,
    flavor: Flavor,
    spec: ConnectionSpec,
    driver: SqlDriver,
    /// `self.schema`. Unset on a lazily built connector with no configured schema until
    /// `discover_default_schema` asks the database; `fallback_schema` answers meanwhile.
    schema: std::sync::OnceLock<Option<String>>,
    fallback_schema: Option<String>,
    internal_schema: Option<String>,
    /// The configuration the instance methods read.
    pub settings: InstanceSettings,
    state: Mutex<State>,
    /// What the catalog said about tables, for `settings.catalog_cache_seconds`.
    catalog: Mutex<catalog::CatalogCache>,
    /// Connectors for `{{ Pipe(..., instance='sql:other') }}` references to other instances.
    provider: Mutex<Option<Arc<dyn InstanceProvider>>>,
}

impl std::fmt::Debug for SqlConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlConnector")
            .field("label", &self.label)
            .field("flavor", &self.flavor)
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for SqlConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sql:{}", self.label)
    }
}

/// Convert a crate error into a connector error.
pub(crate) fn be(e: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::Backend(e.to_string())
}

impl SqlConnector {
    /// Connect to the database described by `spec` with the default settings.
    pub async fn connect(label: &str, spec: ConnectionSpec) -> Result<Self> {
        let settings = InstanceSettings::defaults(spec.flavor);
        Self::connect_with(label, spec, settings).await
    }

    /// Connect with explicit settings.
    pub async fn connect_with(
        label: &str,
        spec: ConnectionSpec,
        settings: InstanceSettings,
    ) -> Result<Self> {
        let started = std::time::Instant::now();
        meerschaum_core::dprint!("Connecting sql:{label} ({}).", {
            // The password is never printed.
            let port = spec.port.map(|p| p.to_string());
            [
                ("flavor", Some(spec.flavor.as_str())),
                ("host", spec.host.as_deref()),
                ("port", port.as_deref()),
                ("database", spec.database.as_deref()),
                ("username", spec.username.as_deref()),
            ]
            .iter()
            .filter_map(|(k, v)| v.map(|v| format!("{k}={v}")))
            .collect::<Vec<_>>()
            .join(", ")
        });
        let driver = SqlDriver::connect(&spec).await?;
        meerschaum_core::dprint!("Connected sql:{label} in {:?}.", started.elapsed());
        let flavor = spec.flavor;
        // `SQLConnector.schema`: the configured schema, else the database's default schema
        // (`sqlalchemy.inspect(engine).default_schema_name`), `None` on schema-less flavors.
        let schema = if flavor.no_schema() {
            None
        } else if let Some(s) = spec.schema.clone().filter(|s| !s.is_empty()) {
            Some(s)
        } else {
            match query_default_schema(&driver, flavor).await {
                Some(s) => Some(s),
                None => flavor.default_schema().map(str::to_string),
            }
        };
        // `SQLConnector.internal_schema`.
        let internal_schema = if flavor.no_schema() {
            schema.clone()
        } else {
            Some(static_config().sql.internal_schema.clone())
        };
        Ok(SqlConnector {
            label: label.to_string(),
            flavor,
            spec,
            driver,
            schema: std::sync::OnceLock::from(schema.clone()),
            fallback_schema: schema,
            internal_schema,
            settings,
            state: Mutex::new(State::default()),
            catalog: Mutex::new(catalog::CatalogCache::default()),
            provider: Mutex::new(None),
        })
    }

    /// A connector whose pool connects lazily. `self.schema` is the configured schema; with
    /// none, it is the flavor's default until `discover_default_schema` asks the database
    /// (`current_schema()` / `SCHEMA_NAME()`: a role's `search_path` or a login's default
    /// schema differs from `public` / `dbo`). Query building works offline; the first
    /// database call opens a connection. Must be called within a Tokio runtime.
    pub fn connect_lazy(
        label: &str,
        spec: ConnectionSpec,
        settings: InstanceSettings,
    ) -> Result<Self> {
        let driver = SqlDriver::connect_lazy(&spec)?;
        Ok(Self::from_lazy_driver(label, spec, settings, driver))
    }

    /// A SQLite/GeoPackage diagnostic connector that cannot create or write its database and
    /// leaves its journal mode unchanged. Other flavors are refused. Requires a Tokio runtime.
    pub fn connect_lazy_sqlite_read_only(
        label: &str,
        spec: ConnectionSpec,
        settings: InstanceSettings,
    ) -> Result<Self> {
        let driver = SqlDriver::connect_lazy_sqlite_read_only(&spec)?;
        Ok(Self::from_lazy_driver(label, spec, settings, driver))
    }

    fn from_lazy_driver(
        label: &str,
        spec: ConnectionSpec,
        settings: InstanceSettings,
        driver: SqlDriver,
    ) -> Self {
        let flavor = spec.flavor;
        let configured = spec.schema.clone().filter(|s| !s.is_empty());
        let fallback_schema = if flavor.no_schema() {
            None
        } else {
            configured
                .clone()
                .or_else(|| flavor.default_schema().map(str::to_string))
        };
        // Known now: schema-less flavors and a configured schema. Otherwise discovered later.
        let schema = std::sync::OnceLock::new();
        if flavor.no_schema() || configured.is_some() {
            let _ = schema.set(fallback_schema.clone());
        }
        let internal_schema = if flavor.no_schema() {
            fallback_schema.clone()
        } else {
            Some(static_config().sql.internal_schema.clone())
        };
        SqlConnector {
            label: label.to_string(),
            flavor,
            spec,
            driver,
            schema,
            fallback_schema,
            internal_schema,
            settings,
            state: Mutex::new(State::default()),
            catalog: Mutex::new(catalog::CatalogCache::default()),
            provider: Mutex::new(None),
        }
    }

    /// Whether `self.schema` is settled (configured, schema-less, or discovered), not the flavor
    /// default standing in for a schema not asked of the database yet.
    pub fn schema_known(&self) -> bool {
        self.schema.get().is_some()
    }

    /// The gate of every entry point: a lazily built connector with no configured schema asks
    /// the database for it before any table name is built, and refuses to run (rather than use
    /// the flavor default, which a non-default `search_path` or default schema would make the
    /// wrong schema) while the database cannot be asked.
    pub async fn require_schema(&self) -> ConnectorResult<()> {
        if self.schema.get().is_some() {
            return Ok(());
        }
        self.discover_default_schema()
            .await
            .map(|_| ())
            .map_err(|e| {
                ConnectorError::Backend(format!(
                    "Could not determine the default schema of '{}': {e}",
                    self.label
                ))
            })
    }

    /// Canonical private entry guard: settle the default schema on lazy connectors.
    pub(crate) async fn ensure_schema(&self) -> ConnectorResult<()> {
        self.require_schema().await
    }

    /// Canonical private pipe-entry guard: settle the default schema, resolve cross-pipe
    /// templates (`prepare_pipe`), and bind the pipe to this connector (`sql_pipe`). The bound
    /// pipe dereferences to the prepared `Pipe` (one copy of the pipe per call).
    pub(crate) async fn bind_pipe(&self, pipe: &Pipe) -> ConnectorResult<SqlPipe> {
        self.ensure_schema().await?;
        if !meerschaum_connector::template::needs_instance_resolution(pipe) {
            return Ok(self.sql_pipe(pipe)?);
        }
        let prepared = self.prepare_pipe(pipe).await;
        Ok(self.sql_pipe_owned(prepared)?)
    }

    /// Ask the database for its default schema when none is configured (one query, cached
    /// like v4's `SQLConnector.schema`). Returns the schema now in effect. An unreachable
    /// database is an error and leaves the flavor default in place, so a later call retries.
    pub async fn discover_default_schema(&self) -> Result<Option<String>> {
        if let Some(known) = self.schema.get() {
            return Ok(known.clone());
        }
        let Some(query) = default_schema_query(self.flavor) else {
            return Ok(self.fallback_schema.clone());
        };
        let found = match self.driver.value(query).await? {
            Some(SqlValue::Text(s)) => Some(s),
            // `current_schema()` is `NULL` with an empty `search_path`.
            _ => self.fallback_schema.clone(),
        };
        Ok(self.schema.get_or_init(|| found).clone())
    }

    /// `SQLConnector(label, uri=uri)`.
    pub async fn from_uri(label: &str, uri: &str) -> Result<Self> {
        let spec = ConnectionSpec::from_uri(uri, Some(label), None)?;
        Self::connect(label, spec).await
    }

    /// The connector label.
    pub fn label(&self) -> &str {
        &self.label
    }

    /// `str(connector)`: `sql:<label>`.
    pub fn keys(&self) -> String {
        format!("sql:{}", self.label)
    }

    /// `self.flavor`.
    pub fn flavor(&self) -> Flavor {
        self.flavor
    }

    /// `self.schema`.
    pub fn schema(&self) -> Option<&str> {
        self.schema
            .get()
            .unwrap_or(&self.fallback_schema)
            .as_deref()
    }

    /// `self.instance_schema` (the schema of the `mrsm_*` tables).
    pub fn instance_schema(&self) -> Option<&str> {
        self.schema()
    }

    /// `self.internal_schema` (`_mrsm_internal` on schema flavors).
    pub fn internal_schema(&self) -> Option<&str> {
        self.internal_schema.as_deref()
    }

    /// `self.database`.
    pub fn database(&self) -> Option<&str> {
        self.spec.database.as_deref()
    }

    /// The connection spec.
    pub fn spec(&self) -> &ConnectionSpec {
        &self.spec
    }

    /// The underlying driver (`read`, `exec`, `value` for the Rust core and Rust plugins).
    pub fn driver(&self) -> &SqlDriver {
        &self.driver
    }

    /// The query-builder context (`self.flavor`, `self.schema`).
    pub fn ctx(&self) -> ConnectorCtx {
        ConnectorCtx::with_schema(self.flavor, self.schema())
    }

    /// Bind a pipe to this instance (its flavor-truncated `target` and the configured defaults).
    pub fn sql_pipe(&self, pipe: &Pipe) -> Result<SqlPipe> {
        self.sql_pipe_owned(pipe.clone())
    }

    /// [`sql_pipe`](Self::sql_pipe) of a pipe the caller no longer needs.
    fn sql_pipe_owned(&self, pipe: Pipe) -> Result<SqlPipe> {
        Ok(SqlPipe::new(pipe, self.flavor)?.with_defaults(
            self.settings.pipe_defaults.clone(),
            self.settings.backtrack_minutes,
        ))
    }

    /// Set the connectors cross-instance `{{ Pipe() }}` references resolve against.
    pub fn set_instance_provider(&self, provider: Arc<dyn InstanceProvider>) {
        *self.provider.lock().unwrap_or_else(|e| e.into_inner()) = Some(provider);
    }

    /// The provider that reaches other instances: the one set with
    /// [`set_instance_provider`](Self::set_instance_provider), else the `MRSM_SQL_<LABEL>`
    /// environment connectors.
    pub(crate) fn instance_provider(&self) -> Arc<dyn InstanceProvider> {
        let provider = self
            .provider
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match provider {
            Some(p) => p,
            None => crate::instance::env_provider::EnvSqlProvider::shared(),
        }
    }

    /// `pipe` with its parameters resolved against the registered state of every pipe it
    /// references (`{{ Pipe() }}` templates, `reference(s)`), on this instance or the one the
    /// reference names. The raw parameters (what persistence writes) are untouched.
    ///
    /// Called at the entry points the engine and the façade use (`InstanceConnector` methods,
    /// `fetch`, `get_pipe_metadef`, the `facade` wrappers); a pipe without cross-pipe templates
    /// is returned as is. Warnings (unreachable instance, failed template) go to `tracing`.
    pub async fn prepare_pipe(&self, pipe: &Pipe) -> Pipe {
        if !meerschaum_connector::template::needs_instance_resolution(pipe) {
            return pipe.clone();
        }
        let provider = self
            .provider
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let fallback = crate::instance::env_provider::EnvSqlProvider::shared();
        let provider: &dyn InstanceProvider = match &provider {
            Some(p) => p.as_ref(),
            None => fallback.as_ref(),
        };
        let (out, warnings) = meerschaum_connector::resolve_pipe(
            pipe,
            self,
            Some(provider),
            &self.settings.pipe_defaults,
        )
        .await;
        for w in warnings {
            tracing::warn!("{w}");
        }
        out
    }

    /// `pipe` carrying the parameters registered on this instance, so a table reference for a
    /// pipe built from keys only (`{{ Pipe('a', 'b') }}`) names its explicit `target`, as
    /// `Pipe.target` does in Python (which reads the registered parameters).
    ///
    /// `InstanceConnector::pipe_table_reference` is synchronous; the lookup runs on the current
    /// multi-threaded Tokio runtime (every runtime the CLI, bindings and server build). On any
    /// other context, or when the pipe is unregistered or names its own target, the pipe is
    /// returned as is.
    pub(crate) fn with_registered_parameters(&self, pipe: &Pipe) -> Pipe {
        let raw = pipe.raw_parameters();
        if ["target", "target_name", "target_table"]
            .iter()
            .any(|k| raw.contains_key(*k))
        {
            return pipe.clone();
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return pipe.clone();
        };
        if handle.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
            return pipe.clone();
        }
        let attrs = tokio::task::block_in_place(|| handle.block_on(self.get_pipe_attributes(pipe)));
        match attrs
            .ok()
            .and_then(|a| a.get("parameters").map(meerschaum_core::Value::to_map))
        {
            Some(registered) => {
                let mut out = pipe.clone();
                out.set_parameters(meerschaum_core::value::apply_patch_maps(&registered, raw));
                out
            }
            None => pipe.clone(),
        }
    }

    /// `self.get_pipe_schema(pipe)`.
    pub fn get_pipe_schema(&self, pipe: &SqlPipe) -> Option<String> {
        self.ctx().get_pipe_schema(pipe)
    }

    /// `sql_item_name(pipe.target, self.flavor, self.get_pipe_schema(pipe))`.
    pub fn pipe_table_name(&self, pipe: &SqlPipe) -> String {
        sql_item_name(
            &pipe.target,
            self.flavor,
            self.get_pipe_schema(pipe).as_deref(),
        )
    }

    /// `self.IS_THREAD_SAFE`.
    pub fn is_thread_safe(&self) -> bool {
        match self.flavor {
            Flavor::Duckdb | Flavor::Oracle => false,
            Flavor::Sqlite | Flavor::Geopackage => !self.spec.is_memory(),
            _ => true,
        }
    }

    /// `self.get_temporary_target(target, transact_id, label)`.
    pub fn get_temporary_target(
        &self,
        target: &str,
        transact_id: Option<&str>,
        label: Option<&str>,
    ) -> String {
        let cfg = &self.settings.temporary_target;
        let transact_id = transact_id.map(str::to_string).unwrap_or_else(|| {
            meerschaum_core::users::generate_password(cfg.transaction_id_length)
                .unwrap_or_else(|_| "0000".into())
        });
        let mut out = format!("{}{}{}{}", cfg.prefix, target, cfg.separator, transact_id);
        if let Some(l) = label.filter(|l| !l.is_empty()) {
            out.push_str(&cfg.separator);
            out.push_str(l);
        }
        out
    }

    pub(crate) fn mark_tables_ready(&self) {
        self.state.lock().expect("state").tables_ready = true;
    }

    pub(crate) fn tables_ready(&self) -> bool {
        self.state.lock().expect("state").tables_ready
    }

    pub(crate) fn record_temp_tables(&self, tables: &[String], ready_to_drop: bool) {
        let mut st = self.state.lock().expect("state");
        for t in tables {
            if ready_to_drop {
                st.temp_tables.insert(t.clone());
            } else {
                st.temp_tables.shift_remove(t);
            }
        }
    }

    /// Note staged tables to be dropped by the caller's next `drop_temporary_tables()`, without
    /// writing them down first.
    pub(crate) fn stage_temp_tables_for_drop(&self, tables: &[String]) {
        let mut st = self.state.lock().expect("state");
        for t in tables {
            st.temp_tables.insert(t.clone());
            st.unlogged_temp_tables.insert(t.clone());
        }
    }

    /// Take the tables that are ready to drop (each is handed to one caller), and those of them
    /// that have no row in `mrsm_temp_tables`.
    pub(crate) fn take_ready_temp_tables(&self) -> (Vec<String>, HashSet<String>) {
        let mut st = self.state.lock().expect("state");
        let ready = std::mem::take(&mut st.temp_tables).into_iter().collect();
        (ready, std::mem::take(&mut st.unlogged_temp_tables))
    }

    pub(crate) fn stale_check(&self) -> Option<Instant> {
        self.state.lock().expect("state").stale_check
    }

    pub(crate) fn set_stale_check(&self, at: Instant) {
        self.state.lock().expect("state").stale_check = Some(at);
    }

    pub(crate) fn warn_compress_upsert_once(&self, key: &str) -> bool {
        self.state
            .lock()
            .expect("state")
            .compress_upsert_warned
            .insert(key.to_string(), ())
            .is_none()
    }
}

/// Read a frame's rows as documents.
pub(crate) fn frame_docs(df: &Frame) -> Vec<IndexMap<String, KValue>> {
    meerschaum_connector::pipe_ops::frame_to_docs(df)
}

/// A cell as an optional string (`None` for nulls).
pub(crate) fn kv_str(v: Option<&KValue>) -> Option<String> {
    match v {
        None => None,
        Some(v) if v.is_na() => None,
        Some(KValue::Str(s)) => Some(s.clone()),
        Some(KValue::Json(j)) => Some(j.to_string()),
        Some(other) => Some(other.py_str()),
    }
}

/// A cell as an optional integer.
pub(crate) fn kv_int(v: Option<&KValue>) -> Option<i64> {
    match v? {
        KValue::Int(i) => Some(*i),
        KValue::Float(f) if f.fract() == 0.0 => Some(*f as i64),
        KValue::Bool(b) => Some(*b as i64),
        KValue::Decimal(d) => d.to_plain_string().parse().ok(),
        KValue::Str(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Map a crate error to a connector error (`?` helper).
impl From<SqlError> for ConnectorError {
    fn from(e: SqlError) -> Self {
        ConnectorError::Backend(e.to_string())
    }
}

/// The query `sqlalchemy.inspect(engine).default_schema_name` runs on a server flavor.
fn default_schema_query(flavor: Flavor) -> Option<&'static str> {
    if flavor.no_schema() {
        return None;
    }
    Some(match flavor {
        Flavor::Mssql => "SELECT SCHEMA_NAME()",
        _ => "SELECT current_schema()",
    })
}

/// The database's default schema, or `None` when it cannot be read.
async fn query_default_schema(driver: &SqlDriver, flavor: Flavor) -> Option<String> {
    match driver.value(default_schema_query(flavor)?).await {
        Ok(Some(SqlValue::Text(s))) => Some(s),
        _ => None,
    }
}

#[cfg(test)]
mod entry_seam_tests {
    use super::*;
    use crate::facade::IfExists;
    use crate::instance::data::DataQueryOptions;
    use crate::queries::metadef::Bound;
    use crate::uri::ConnectorAttributes;
    use meerschaum_connector::{DataQuery, PipesKeysQuery, SyncOptions};
    use meerschaum_core::Value;
    use meerschaum_kernel::enforce::PipeInput;
    use meerschaum_kernel::{Column, Frame};

    fn unreachable_lazy_postgres(port: u16) -> SqlConnector {
        let spec = ConnectionSpec::from_attributes(&ConnectorAttributes {
            flavor: Some(Flavor::Postgresql),
            host: Some("127.0.0.1".into()),
            port: Some(port),
            username: Some("mrsm".into()),
            password: Some("mrsm".into()),
            database: Some("mrsm".into()),
            ..Default::default()
        })
        .expect("spec");
        let conn = SqlConnector::connect_lazy(
            "lazy_pg",
            spec,
            InstanceSettings::defaults(Flavor::Postgresql),
        )
        .expect("lazy connector");
        assert!(
            !conn.schema_known(),
            "lazy postgres without configured schema must defer schema discovery"
        );
        conn
    }

    fn sample_frame(id: i64, extra: Option<&str>) -> Frame {
        let mut cols = vec![
            Column::object("id", vec![KValue::Int(id)]),
            Column::object("val", vec![KValue::Int(id * 10)]),
        ];
        if let Some(text) = extra {
            cols.push(Column::object("extra", vec![KValue::Str(text.into())]));
        }
        Frame::new(cols).expect("frame")
    }

    #[tokio::test]
    async fn lazy_connector_enforces_schema_discovery_on_inherent_and_facade_methods() {
        let (_socket, port) = meerschaum_connector::testing::bound_local_socket();
        let conn = unreachable_lazy_postgres(port);
        let mut pipe = Pipe::builder("sql:lazy_pg", "seam_check")
            .instance("sql:lazy_pg")
            .parameters(
                Value::from_json_str(
                    r#"{"columns":{"datetime":"id"},"fetch":{"definition":"SELECT 1 AS id"}}"#,
                )
                .unwrap()
                .to_map(),
            )
            .build()
            .unwrap();
        let df = sample_frame(1, None);
        let cached: IndexMap<String, String> = [
            ("id".into(), "BIGINT".into()),
            ("val".into(), "BIGINT".into()),
        ]
        .into();
        let schema_err = "Could not determine the default schema of 'lazy_pg'";

        // Inherent methods must enforce lazy schema discovery, not silently use the fallback.
        let res = conn.register_pipe(&pipe).await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");
        assert!(
            conn.get_pipe_id(&pipe)
                .await
                .unwrap_err()
                .to_string()
                .contains(schema_err)
        );
        assert!(
            conn.get_pipe_attributes(&pipe)
                .await
                .unwrap_err()
                .to_string()
                .contains(schema_err)
        );
        assert!(
            conn.fetch_pipes_keys(&PipesKeysQuery::default())
                .await
                .unwrap_err()
                .to_string()
                .contains(schema_err)
        );
        let res = conn
            .sync_pipe(&pipe, df.clone(), &SyncOptions::default())
            .await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");
        assert!(
            conn.get_pipe_data(&pipe, &DataQuery::default())
                .await
                .unwrap_err()
                .to_string()
                .contains(schema_err)
        );
        let res = conn.delete_pipe(&pipe).await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");
        let res = conn.drop_pipe(&pipe).await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");
        let res = conn.clear_pipe(&pipe, &DataQuery::default()).await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");
        let res = conn
            .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, true)
            .await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");

        // Facade methods must also enforce schema discovery even when caller cache is supplied.
        assert!(
            conn.get_sync_time_cached(&pipe, None, true, false, Some(cached.clone()))
                .await
                .unwrap_err()
                .to_string()
                .contains(schema_err)
        );
        assert!(
            conn.get_pipe_rowcount_cached(&pipe, &DataQuery::default(), Some(cached.clone()))
                .await
                .unwrap_err()
                .to_string()
                .contains(schema_err)
        );
        let res = conn
            .sync_pipe_mut_cached(
                &mut pipe,
                df.clone(),
                &SyncOptions::default(),
                Some(cached.clone()),
            )
            .await;
        assert!(!res.success && res.message.contains(schema_err), "{res:?}");
        assert!(
            conn.get_pipe_data_and_state_with(
                &pipe,
                &DataQuery::default(),
                &DataQueryOptions::default(),
                Some(cached.clone()),
            )
            .await
            .unwrap_err()
            .to_string()
            .contains(schema_err)
        );
        assert!(
            conn.get_pipe_docs_frame_cached(
                &pipe,
                &DataQuery::default(),
                false,
                Some(cached.clone())
            )
            .await
            .unwrap_err()
            .to_string()
            .contains(schema_err)
        );
        let (ok, msg) = conn
            .frame_to_sql(&df, "lazy_tbl", None, IfExists::Replace, &cached, &[], None)
            .await;
        assert!(!ok && msg.contains(schema_err), "{msg}");
    }

    #[tokio::test]
    async fn a_sync_hands_its_layout_out_once() {
        let conn = SqlConnector::from_uri("cat_take", "sqlite:///:memory:")
            .await
            .expect("sqlite");
        let pipe = Pipe::builder("cat", "take")
            .instance("sql:cat_take")
            .parameters(
                Value::from_json_str(r#"{"columns":{"datetime":"id"}}"#)
                    .unwrap()
                    .to_map(),
            )
            .build()
            .unwrap();
        let other = Pipe::builder("cat", "other")
            .instance("sql:cat_take")
            .build()
            .unwrap();
        let sync = |id: i64, extra: Option<&'static str>| {
            let conn = &conn;
            let pipe = &pipe;
            async move {
                let res = conn
                    .sync(
                        pipe,
                        PipeInput::Frame(sample_frame(id, extra)),
                        &SyncOptions::default(),
                    )
                    .await;
                assert!(res.success, "{}", res.message);
            }
        };

        // The sync that created the table hands nothing out (whatever the catalog cache holds).
        sync(1, None).await;
        assert!(conn.take_synced_columns_types(&pipe).is_none());

        // A sync into the existing table hands its layout out, once, for its own pipe only.
        sync(2, None).await;
        let handed = conn
            .take_synced_columns_types(&pipe)
            .expect("a sync into an existing table hands its layout out");
        assert_eq!(handed, conn.get_pipe_columns_types(&pipe).await.unwrap());
        assert!(conn.take_synced_columns_types(&pipe).is_none(), "once");
        assert!(conn.take_synced_columns_types(&other).is_none());

        // A sync that added a column hands out the layout after the `ADD COLUMN`.
        sync(3, Some("x")).await;
        let handed = conn.take_synced_columns_types(&pipe).expect("layout");
        assert!(handed.contains_key("extra"), "{handed:?}");
        assert_eq!(handed, conn.get_pipe_columns_types(&pipe).await.unwrap());

        // An untaken layout does not outlive its table.
        sync(4, None).await;
        assert!(conn.drop_pipe(&pipe).await.success);
        assert!(conn.take_synced_columns_types(&pipe).is_none());
    }
}
