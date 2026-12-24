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

mod catalog;
pub mod data;
pub mod engine_ledger;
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
pub mod sync;
pub mod tables;
mod trait_impl;
pub mod unique_keys;
pub mod users;
pub mod values;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use indexmap::IndexMap;
use meerschaum_connector::{ConnectorError, ConnectorResult, InstanceProvider};
use meerschaum_core::pipe::PipeDefaults;
use meerschaum_core::{Config, Pipe, static_config};
use meerschaum_kernel::Frame;
use meerschaum_kernel::value::Value as KValue;

use crate::driver::{SqlDriver, SqlParam, SqlTransaction, SqlValue};
use crate::error::{Result, SqlError};
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::ConnectorCtx;
use crate::queries::table::get_table_exists_query;
use crate::uri::ConnectionSpec;

/// `system:connectors:sql:instance:temporary_target`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporaryTargetConfig {
    /// `prefix` (default `_`).
    pub prefix: String,
    /// `transaction_id_length` (default 4).
    pub transaction_id_length: usize,
    /// `separator` (default `_`).
    pub separator: String,
}

impl Default for TemporaryTargetConfig {
    fn default() -> Self {
        TemporaryTargetConfig {
            prefix: "_".into(),
            transaction_id_length: 4,
            separator: "_".into(),
        }
    }
}

/// The configuration values the SQL instance methods read with `get_config`.
#[derive(Debug, Clone, PartialEq)]
pub struct InstanceSettings {
    /// `system:connectors:sql:chunksize` (default 100,000).
    pub chunksize: i64,
    /// `system:connectors:sql:bulk_insert:<flavor>` (PostgreSQL family and MSSQL by default).
    pub bulk_insert: bool,
    /// `system:connectors:sql:instance:temporary_target`.
    pub temporary_target: TemporaryTargetConfig,
    /// `system:connectors:sql:instance:max_partitions_per_sync` (default 10,000).
    pub max_partitions_per_sync: usize,
    /// `system:connectors:sql:instance:stale_temporary_tables_minutes` (default 1440).
    pub stale_temporary_tables_minutes: i64,
    /// `pipes:sync:filter_params_index_limit` (default 250).
    pub filter_params_index_limit: usize,
    /// `pipes:parameters:fetch:backtrack_minutes` (default 1440).
    pub backtrack_minutes: i64,
    /// The pipe defaults (`verify:chunk_minutes`, the default instance, autotime column).
    pub pipe_defaults: PipeDefaults,
    /// `pipes:dtypes:columns_types_cache_seconds` (default 60): how long the connector keeps
    /// what the catalog said about a table (existence, columns types, indices; see
    /// `instance/catalog.rs`). `0` asks every time.
    pub catalog_cache_seconds: f64,
}

impl InstanceSettings {
    /// The built-in defaults (`meerschaum/config/_default.py`).
    pub fn defaults(flavor: Flavor) -> Self {
        InstanceSettings {
            chunksize: 100_000,
            bulk_insert: matches!(
                flavor,
                Flavor::Postgresql
                    | Flavor::Postgis
                    | Flavor::Citus
                    | Flavor::Timescaledb
                    | Flavor::TimescaledbHa
                    | Flavor::Mssql
            ),
            temporary_target: TemporaryTargetConfig::default(),
            max_partitions_per_sync: crate::queries::partition::MAX_PARTITIONS_PER_SYNC,
            stale_temporary_tables_minutes: 1440,
            filter_params_index_limit: 250,
            backtrack_minutes: crate::pipe::DEFAULT_BACKTRACK_MINUTES,
            pipe_defaults: PipeDefaults::default(),
            catalog_cache_seconds: 60.0,
        }
    }

    /// Read the settings from a config registry, falling back to the defaults.
    pub fn from_config(flavor: Flavor, config: &Config) -> Self {
        let d = Self::defaults(flavor);
        let opts = meerschaum_core::config::GetOptions {
            warn: false,
            ..Default::default()
        };
        let get = |keys: &[&str]| -> Option<meerschaum_core::Value> {
            let (valid, v) = config.get_with(keys, opts);
            (valid && !v.is_null()).then_some(v)
        };
        let int = |keys: &[&str]| get(keys).and_then(|v| meerschaum_core::pyfmt::py_int(&v));
        let tt = |key: &str| {
            get(&[
                "system",
                "connectors",
                "sql",
                "instance",
                "temporary_target",
                key,
            ])
        };
        InstanceSettings {
            chunksize: int(&["system", "connectors", "sql", "chunksize"]).unwrap_or(d.chunksize),
            bulk_insert: get(&[
                "system",
                "connectors",
                "sql",
                "bulk_insert",
                flavor.as_str(),
            ])
            .map(|v| v.truthy())
            .unwrap_or(false),
            temporary_target: TemporaryTargetConfig {
                prefix: tt("prefix")
                    .map(|v| v.py_str())
                    .unwrap_or(d.temporary_target.prefix),
                transaction_id_length: tt("transaction_id_length")
                    .and_then(|v| meerschaum_core::pyfmt::py_int(&v))
                    .map(|i| i.max(0) as usize)
                    .unwrap_or(3),
                separator: tt("separator")
                    .map(|v| v.py_str())
                    .unwrap_or(d.temporary_target.separator),
            },
            max_partitions_per_sync: crate::queries::partition::max_partitions_per_sync(config),
            stale_temporary_tables_minutes: int(&[
                "system",
                "connectors",
                "sql",
                "instance",
                "stale_temporary_tables_minutes",
            ])
            .unwrap_or(d.stale_temporary_tables_minutes),
            filter_params_index_limit: int(&["pipes", "sync", "filter_params_index_limit"])
                .map(|i| i.max(0) as usize)
                .unwrap_or(d.filter_params_index_limit),
            backtrack_minutes: int(&["pipes", "parameters", "fetch", "backtrack_minutes"])
                .unwrap_or(d.backtrack_minutes),
            pipe_defaults: PipeDefaults::from_config(config),
            catalog_cache_seconds: get(&["pipes", "dtypes", "columns_types_cache_seconds"])
                .and_then(|v| v.as_f64())
                .unwrap_or(d.catalog_cache_seconds),
        }
    }
}

#[derive(Debug, Default)]
struct State {
    /// `_in_memory_temp_tables`: temporary table → ready to drop.
    temp_tables: IndexMap<String, bool>,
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

    /// The suffix of this instance's engine-state targets ([`engine_state_namespace`] over
    /// `self.schema`). Meaningful once the schema is known (`require_schema`).
    pub fn engine_state_namespace(&self) -> Option<String> {
        engine_state_namespace(self.flavor, self.schema())
    }

    /// The Syncing Engine's state pipe `mrsm:<metric_key>` on this instance (§5.8): on schema
    /// flavors in the internal schema (`_mrsm_internal`), with the target namespaced by the
    /// instance schema ([`engine_state_namespace`]) so that instances sharing a database keep
    /// disjoint state; on schema-less flavors beside the instance tables, where v4 also puts
    /// its temporary tables. `None` for a metric that is not engine state. Built from the
    /// schema in effect: the `InstanceConnector` method asks the database for it first.
    pub fn engine_state_pipe(&self, instance_keys: &str, metric_key: &str) -> Option<Pipe> {
        let mut parameters = meerschaum_connector::pipe_ops::engine_state_parameters(metric_key)?;
        let internal = self.internal_schema().filter(|_| !self.flavor.no_schema());
        if let Some(internal) = internal {
            let target = match self.engine_state_namespace() {
                Some(ns) => format!("mrsm_{metric_key}_{ns}"),
                None => format!("mrsm_{metric_key}"),
            };
            parameters.insert(
                "schema".into(),
                meerschaum_core::Value::Str(internal.into()),
            );
            parameters.insert("target".into(), meerschaum_core::Value::Str(target));
        }
        Pipe::builder("mrsm", metric_key)
            .instance(instance_keys)
            .parameters(parameters)
            .kwarg("temporary", true)
            .kwarg("static", true)
            .kwarg("cache", false)
            .build()
            .ok()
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

    // ------------------------------------------------------------------------------------------
    // Query log (tests record the exact statements emitted).
    // ------------------------------------------------------------------------------------------

    /// Start recording every executed statement.
    pub fn enable_query_log(&self) {
        self.state.lock().expect("state").query_log = Some(Vec::new());
    }

    /// Return and clear the recorded statements.
    pub fn take_query_log(&self) -> Vec<String> {
        self.state
            .lock()
            .expect("state")
            .query_log
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    fn log(&self, sql: &str) {
        // Debug output for the statement comes from the driver (every statement passes it).
        if let Some(log) = self.state.lock().expect("state").query_log.as_mut() {
            log.push(sql.to_string());
        }
        // Every statement passes here first: a DDL forgets the catalog answers about its tables.
        self.note_catalog_statement(sql);
    }

    // ------------------------------------------------------------------------------------------
    // `_sql.py` essentials: `exec`, `exec_queries`, `value`, `read` with Python's failure modes.
    // ------------------------------------------------------------------------------------------

    /// `self.exec(query, silent=True)`: the rows affected, or `None` on failure.
    pub async fn exec(&self, sql: &str) -> Option<u64> {
        self.exec_checked(sql).await.ok()
    }

    /// [`exec`](Self::exec) keeping the failure, for callers that report its cause (a
    /// scoped write refused by its authority check, a database error).
    pub async fn exec_checked(&self, sql: &str) -> crate::Result<u64> {
        self.log(sql);
        let result = self.driver.exec(sql).await;
        self.note_catalog_statement(sql);
        if let Err(e) = &result {
            self.forget_catalog_failed(sql);
            tracing::debug!("Failed to execute query:\n{sql}\n{e}");
        }
        result
    }

    /// `self.exec(query)` with bound parameters.
    pub async fn exec_params(&self, sql: &str, params: &[SqlParam]) -> Option<u64> {
        self.exec_params_checked(sql, params).await.ok()
    }

    /// [`exec_params`](Self::exec_params) keeping the failure (see
    /// [`exec_checked`](Self::exec_checked)).
    pub async fn exec_params_checked(&self, sql: &str, params: &[SqlParam]) -> crate::Result<u64> {
        self.log(sql);
        let result = self.driver.exec_with(sql, params).await;
        self.note_catalog_statement(sql);
        if let Err(e) = &result {
            self.forget_catalog_failed(sql);
            tracing::warn!("Failed to execute query:\n{sql}\n{e}");
        }
        result
    }

    /// `self.exec_queries(queries, break_on_error, rollback)`.
    pub async fn exec_queries(
        &self,
        queries: &[String],
        break_on_error: bool,
        rollback: bool,
    ) -> Vec<Option<u64>> {
        for q in queries {
            self.log(q);
        }
        if queries.is_empty() {
            return Vec::new();
        }
        let result = self
            .driver
            .exec_queries(queries, break_on_error, rollback)
            .await;
        for q in queries {
            self.note_catalog_statement(q);
        }
        match result {
            Ok(r) => {
                for (q, res) in queries.iter().zip(&r) {
                    if res.is_none() {
                        self.forget_catalog_failed(q);
                    }
                }
                r
            }
            Err(e) => {
                for q in queries {
                    self.forget_catalog_failed(q);
                }
                tracing::warn!("Failed to execute queries:\n{e}");
                vec![None]
            }
        }
    }

    /// `all(self.exec_queries(...))`.
    pub async fn exec_queries_all(
        &self,
        queries: &[String],
        break_on_error: bool,
        rollback: bool,
    ) -> bool {
        self.exec_queries(queries, break_on_error, rollback)
            .await
            .iter()
            .all(Option::is_some)
    }

    /// `self.value(query, silent=True)`: errors become `None`.
    pub async fn value(&self, sql: &str) -> Option<SqlValue> {
        self.log(sql);
        match self.driver.value(sql).await {
            Ok(v) => v.filter(|v| !v.is_null()),
            Err(e) => {
                self.forget_catalog_failed(sql);
                tracing::debug!("Failed to fetch value:\n{sql}\n{e}");
                None
            }
        }
    }

    /// `self.value(query)` with bound parameters.
    pub async fn value_params(
        &self,
        sql: &str,
        params: &[SqlParam],
    ) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value_with(sql, params)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// `self.read(query)` as a kernel frame.
    pub async fn read(&self, sql: &str) -> Result<Frame> {
        self.log(sql);
        let result = self.driver.read_frame(sql).await;
        if result.is_err() {
            self.forget_catalog_failed(sql);
        }
        result
    }

    /// `self.read(query)` with bound parameters.
    pub async fn read_params(&self, sql: &str, params: &[SqlParam]) -> Result<Frame> {
        self.log(sql);
        let result = self.driver.read_frame_with(sql, params).await;
        if result.is_err() {
            self.forget_catalog_failed(sql);
        }
        result
    }

    /// [`read`](SqlConnector::read) for a catalog query (explicit result columns, text that
    /// repeats): prepared once per pooled connection on PostgreSQL
    /// (see [`SqlDriver::read_frame_catalog`]).
    pub async fn read_catalog(&self, sql: &str) -> Result<Frame> {
        self.log(sql);
        self.driver.read_frame_catalog(sql).await
    }

    /// [`read_params`](SqlConnector::read_params) for a catalog query (see
    /// [`read_catalog`](SqlConnector::read_catalog)).
    pub async fn read_params_catalog(&self, sql: &str, params: &[SqlParam]) -> Result<Frame> {
        self.log(sql);
        self.driver.read_frame_with_catalog(sql, params).await
    }

    /// [`value`](SqlConnector::value) for a catalog query (see
    /// [`read_catalog`](SqlConnector::read_catalog)).
    pub async fn value_catalog(&self, sql: &str) -> Option<SqlValue> {
        self.log(sql);
        match self.driver.value_catalog(sql).await {
            Ok(v) => v.filter(|v| !v.is_null()),
            Err(e) => {
                tracing::debug!("Failed to fetch value:\n{sql}\n{e}");
                None
            }
        }
    }

    /// [`value_params`](SqlConnector::value_params) for a catalog query (see
    /// [`read_catalog`](SqlConnector::read_catalog)).
    pub async fn value_params_catalog(
        &self,
        sql: &str,
        params: &[SqlParam],
    ) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value_with_catalog(sql, params)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// `table_exists(table, self, schema)` (`utils/sql.py`). A table seen within
    /// `settings.catalog_cache_seconds` is not asked about again (see `instance/catalog.rs`).
    pub async fn table_exists(&self, table: &str, schema: Option<&str>) -> bool {
        let schema = if self.flavor.no_schema() {
            None
        } else {
            schema
        };
        let ttl = self.catalog_ttl();
        let generation = {
            let cache = self.catalog();
            if ttl.is_some_and(|ttl| cache.exists(table, schema, ttl)) {
                return true;
            }
            cache.generation()
        };
        let query = get_table_exists_query(table, self.flavor, schema);
        let exists = self.value_catalog(&query).await.is_some();
        if exists && ttl.is_some() {
            self.catalog().put_exists(table, schema, generation);
        }
        exists
    }

    /// [`table_exists`](SqlConnector::table_exists) that reports a failed query (an unreachable
    /// database, a permission error) as an error instead of "no table": the reads `Pipe`
    /// methods make (`get_data`, `get_rowcount`, `get_sync_time`) raise database errors. Shares
    /// `table_exists`' cache of tables seen.
    pub async fn table_exists_checked(
        &self,
        table: &str,
        schema: Option<&str>,
    ) -> ConnectorResult<bool> {
        let schema = if self.flavor.no_schema() {
            None
        } else {
            schema
        };
        // A table seen within `settings.catalog_cache_seconds` is not asked about again (only
        // positive answers are kept; see `instance/catalog.rs`).
        let ttl = self.catalog_ttl();
        let generation = {
            let cache = self.catalog();
            if ttl.is_some_and(|ttl| cache.exists(table, schema, ttl)) {
                return Ok(true);
            }
            cache.generation()
        };
        let query = get_table_exists_query(table, self.flavor, schema);
        self.log(&query);
        let exists = self
            .driver
            .value_catalog(&query)
            .await
            .map_err(be)?
            .is_some_and(|v| !v.is_null());
        if exists && ttl.is_some() {
            self.catalog().put_exists(table, schema, generation);
        }
        Ok(exists)
    }

    /// [`value`](SqlConnector::value) that returns the database error instead of `None`.
    pub async fn value_checked(&self, sql: &str) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value(sql)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// [`value_catalog`](SqlConnector::value_catalog) that returns the database error instead
    /// of `None`.
    pub async fn value_catalog_checked(&self, sql: &str) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value_catalog(sql)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// `self.db_version`.
    pub async fn db_version(&self) -> Option<String> {
        if let Some(v) = self.state.lock().expect("state").db_version.clone() {
            return Some(v);
        }
        let query = crate::queries::table::get_db_version_query(self.flavor);
        let v = self.value(&query).await.map(|v| v.to_string())?;
        // PARITY: `get_db_version` returns the server's version string as is.
        self.state.lock().expect("state").db_version = Some(v.clone());
        Some(v)
    }

    /// Whether the PostGIS geometry lookup
    /// ([`get_postgis_geo_columns_types_query`](crate::queries::table::get_postgis_geo_columns_types_query))
    /// can run here: asked once per connector
    /// ([`POSTGIS_CATALOG_QUERY`](crate::queries::table::POSTGIS_CATALOG_QUERY)) and remembered.
    /// `false` outside the PostgreSQL family and while the database cannot answer (not
    /// remembered then). With `tx`, the question is asked in that transaction (it cannot fail
    /// there), so no second connection is taken while the transaction holds one.
    pub(crate) async fn postgis_catalog(&self, tx: Option<&mut SqlTransaction>) -> bool {
        if self.flavor.driver_family() != DriverFamily::Postgres {
            return false;
        }
        if let Some(known) = self.state.lock().expect("state").postgis_catalog {
            return known;
        }
        let query = crate::queries::table::POSTGIS_CATALOG_QUERY;
        let frame = match tx {
            Some(t) => t.read_frame(query).await,
            None => self.driver.read_frame_catalog(query).await,
        };
        let Some(exists) = frame.ok().and_then(|df| {
            frame_docs(&df)
                .first()
                .and_then(|d| kv_int(d.get("exists")))
        }) else {
            return false;
        };
        let exists = exists == 1;
        self.state.lock().expect("state").postgis_catalog = Some(exists);
        exists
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
            st.temp_tables.insert(t.clone(), ready_to_drop);
        }
    }

    /// Note staged tables to be dropped by the caller's next `drop_temporary_tables()`, without
    /// writing them down first.
    pub(crate) fn stage_temp_tables_for_drop(&self, tables: &[String]) {
        let mut st = self.state.lock().expect("state");
        for t in tables {
            st.temp_tables.insert(t.clone(), true);
            st.unlogged_temp_tables.insert(t.clone());
        }
    }

    /// Take the tables that are ready to drop (each is handed to one caller), and those of them
    /// that have no row in `mrsm_temp_tables`.
    pub(crate) fn take_ready_temp_tables(&self) -> (Vec<String>, HashSet<String>) {
        let mut st = self.state.lock().expect("state");
        let ready: Vec<String> = st
            .temp_tables
            .iter()
            .filter(|(_, ready)| **ready)
            .map(|(t, _)| t.clone())
            .collect();
        st.temp_tables.retain(|_, ready| !*ready);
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

/// The longest instance schema used verbatim in an engine-state target; longer or non-plain
/// schemas get a hashed suffix of exactly one character more, so the two forms never meet.
const ENGINE_NAMESPACE_VERBATIM_MAX: usize = 15;

/// The suffix that namespaces the Syncing Engine's state targets in the shared internal schema
/// (`_mrsm_internal.mrsm_engine_<kind>_<suffix>`), so two instances on one database whose
/// connector schemas differ never share state (§5.8).
///
/// - `None` (no suffix) on schema-less flavors (the targets stay beside the instance tables)
///   and for no schema or the flavor's default schema (`public`, `dbo`).
/// - The schema itself when it is a plain identifier (`[A-Za-z0-9_]`) of at most 15
///   characters.
/// - Otherwise exactly 16 characters: the schema's first (at most 7) characters, lowercased,
///   with anything but ASCII letters and digits as `_`, then `_`, then the leading hex digits
///   of the schema's SHA-256 (at least 8).
///
/// The longest target is then `mrsm_engine_cursors_` + 16 = 36 characters, and every name
/// derived from it (`IX_<target>_<columns>` indices, `<target>_p_<bound>` partitions,
/// `pf_`/`ps_` partition functions) stays under PostgreSQL's 63-byte limit, so v4's lossy
/// `truncate_item_name` never applies to them.
pub fn engine_state_namespace(flavor: Flavor, schema: Option<&str>) -> Option<String> {
    if flavor.no_schema() {
        return None;
    }
    let schema = schema.filter(|s| !s.is_empty())?;
    if Some(schema) == flavor.default_schema() {
        return None;
    }
    let plain = schema
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain && schema.len() <= ENGINE_NAMESPACE_VERBATIM_MAX {
        return Some(schema.to_string());
    }
    use sha2::{Digest, Sha256};
    let prefix: String = schema
        .chars()
        .take(7)
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let digest = hex::encode(Sha256::digest(schema.as_bytes()));
    let hex_len = ENGINE_NAMESPACE_VERBATIM_MAX - prefix.len();
    Some(format!("{prefix}_{}", &digest[..hex_len]))
}

#[cfg(test)]
mod engine_state_tests {
    use super::*;

    const KINDS: [&str; 7] = [
        "engine_state",
        "engine_ledger",
        "engine_cursors",
        "engine_runs",
        "engine_nodes",
        "engine_events",
        "engine_sync_status",
    ];

    #[test]
    fn default_and_schemaless_have_no_suffix() {
        for flavor in [
            Flavor::Postgresql,
            Flavor::Postgis,
            Flavor::Timescaledb,
            Flavor::TimescaledbHa,
            Flavor::Citus,
            Flavor::Cockroachdb,
        ] {
            assert_eq!(engine_state_namespace(flavor, Some("public")), None);
            assert_eq!(engine_state_namespace(flavor, None), None);
            assert_eq!(engine_state_namespace(flavor, Some("")), None);
        }
        assert_eq!(engine_state_namespace(Flavor::Mssql, Some("dbo")), None);
        // `public` is only PostgreSQL's default.
        assert_eq!(
            engine_state_namespace(Flavor::Mssql, Some("public")).as_deref(),
            Some("public")
        );
        for flavor in [
            Flavor::Sqlite,
            Flavor::Geopackage,
            Flavor::Mysql,
            Flavor::Mariadb,
            Flavor::Duckdb,
            Flavor::Oracle,
        ] {
            assert_eq!(engine_state_namespace(flavor, Some("analytics")), None);
        }
    }

    #[test]
    fn plain_short_schemas_are_verbatim() {
        let f = Flavor::Postgresql;
        assert_eq!(
            engine_state_namespace(f, Some("analytics")).as_deref(),
            Some("analytics")
        );
        assert_eq!(
            engine_state_namespace(f, Some("Mixed_Case_15ch")).as_deref(),
            Some("Mixed_Case_15ch")
        );
        assert_eq!(
            engine_state_namespace(f, Some("_mrsm_internal")).as_deref(),
            Some("_mrsm_internal")
        );
    }

    #[test]
    fn long_or_odd_schemas_are_hashed_to_sixteen_characters() {
        let f = Flavor::Postgresql;
        let cases = [
            "sixteen_chars_ab",
            "a_much_longer_schema_name_than_fits",
            "a_much_longer_schema_name_than_fitz",
            "a-b",
            "Spaced Schema",
            "ümlaut",
        ];
        let mut seen = std::collections::HashSet::new();
        for s in cases {
            let ns = engine_state_namespace(f, Some(s)).unwrap();
            assert_eq!(ns.len(), ENGINE_NAMESPACE_VERBATIM_MAX + 1, "{s} -> {ns}");
            assert!(
                ns.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
                "{ns}"
            );
            // Deterministic.
            assert_eq!(engine_state_namespace(f, Some(s)).unwrap(), ns);
            assert!(seen.insert(ns), "{s} collides");
        }
        assert!(
            engine_state_namespace(f, Some("a-b"))
                .unwrap()
                .starts_with("a_b_")
        );
        assert!(
            engine_state_namespace(f, Some("a_much_longer_schema_name_than_fits"))
                .unwrap()
                .starts_with("a_much__")
        );
    }

    /// Every target and every index and partition name derived from it stays under the
    /// flavor's limit, so `truncate_item_name` (lossy) never shortens them.
    #[test]
    fn derived_names_fit_without_truncation() {
        let schemas = [
            "abcdefghijklmno",
            "a_much_longer_schema_name_than_fits_any_identifier_limit_xxxxxxxxxxxx",
        ];
        for flavor in [Flavor::Postgresql, Flavor::Timescaledb, Flavor::Mssql] {
            let limit = flavor.max_name_len();
            for schema in schemas {
                let ns = engine_state_namespace(flavor, Some(schema)).unwrap();
                for kind in KINDS {
                    let target = format!("mrsm_{kind}_{ns}");
                    let mut params =
                        meerschaum_connector::pipe_ops::engine_state_parameters(kind).unwrap();
                    params.insert("target".into(), meerschaum_core::Value::Str(target.clone()));
                    params.insert(
                        "schema".into(),
                        meerschaum_core::Value::Str("_mrsm_internal".into()),
                    );
                    let pipe = Pipe::builder("mrsm", kind)
                        .instance("sql:x")
                        .parameters(params)
                        .kwarg("temporary", true)
                        .kwarg("static", true)
                        .build()
                        .unwrap();
                    let sp = SqlPipe::new(pipe, flavor).unwrap();
                    let ctx = ConnectorCtx::with_schema(flavor, Some("_mrsm_internal"));
                    let mut names: Vec<String> =
                        crate::queries::index::get_pipe_index_names(&ctx, &sp)
                            .into_values()
                            .collect();
                    // The unique index and constraint of an upsert pipe.
                    let cols = sp
                        .pipe()
                        .parameters()
                        .get("columns")
                        .map(|c| c.to_map().values().map(|v| v.py_str()).collect::<Vec<_>>())
                        .unwrap_or_default();
                    names.push(format!("IX_{target}_{}", cols.join("_")));
                    names.push(format!("UQ_{target}_{}", cols.join("_")));
                    names.push(format!("IX_{target}_unique"));
                    names.push(format!("{target}_p_20260101000000"));
                    names.push(format!("pf_{target}"));
                    names.push(format!("ps_{target}"));
                    names.push(target.clone());
                    for name in names {
                        assert!(name.len() < limit, "{name} ({}) >= {limit}", name.len());
                        assert!(name.len() <= 63, "{name}");
                        assert_eq!(crate::ident::truncate_item_name(&name, flavor), name);
                    }
                }
            }
        }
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
