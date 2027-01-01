//! Read instance settings, pipe defaults and the temporary target naming policy.

use crate::flavor::Flavor;
use meerschaum_core::Config;
use meerschaum_core::pipe::PipeDefaults;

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
