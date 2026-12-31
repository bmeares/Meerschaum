//! The checks a [`SqlPolicy`] runs, in its order: v4's read-only statement and protected-table
//! checks, Meerschaum's internal tables and the functions that run query text, `MRSM{...}`
//! config references, the tables of hidden pipes and the catalog, and the source broker's
//! function allowlist; with the keyword and catalog lists they read.

use super::cockroach;
use super::lexer::{
    Readings, Token, ascii_word_spans, contains_word, identifier_chains, opens_call, plain_spaces,
    unquoted_words,
};
use super::{
    HiddenTables, MUTATING_FUNCTIONS, MUTATING_KEYWORDS, MUTATING_WORD_PREFIXES, PROTECTED_TABLES,
    READ_ONLY_STARTS, SqlError, SqlPolicy,
};

/// Catalog schemas: a qualified name starting with one of these reads the catalog.
const CATALOG_SCHEMAS: &[&str] = &[
    "information_schema",
    "pg_catalog",
    "sys",
    "mysql",
    "performance_schema",
    "sqlite_temp_schema",
    "pg_toast",
    "timescaledb_information",
    "timescaledb_experimental",
    "_timescaledb_cache",
    "_timescaledb_catalog",
    "_timescaledb_config",
    "_timescaledb_internal",
];

/// Oracle's catalog views, after `all_`, `cdb_`, `dba_` or `user_`.
const ORACLE_VIEWS: &[&str] = &[
    "catalog",
    "col_comments",
    "cons_columns",
    "constraints",
    "dependencies",
    "extents",
    "external_tables",
    "ind_columns",
    "ind_statistics",
    "indexes",
    "lobs",
    "mviews",
    "object_tables",
    "objects",
    "part_tables",
    "segments",
    "sequences",
    "source",
    "synonyms",
    "tab_col_statistics",
    "tab_cols",
    "tab_columns",
    "tab_comments",
    "tab_histograms",
    "tab_modifications",
    "tab_partitions",
    "tab_privs",
    "tab_statistics",
    "tables",
    "triggers",
    "views",
];

/// Catalog tables, views and functions (any qualification).
const CATALOG_NAMES: &[&str] = &[
    "all_objects",
    "all_tab_cols",
    "all_tab_columns",
    "all_tables",
    "all_views",
    "citus_shards",
    "citus_tables",
    "dba_objects",
    "dba_tables",
    "dbstat",
    "duckdb_columns",
    "duckdb_constraints",
    "duckdb_databases",
    "duckdb_dependencies",
    "duckdb_indexes",
    "duckdb_schemas",
    "duckdb_sequences",
    "duckdb_tables",
    "duckdb_triggers",
    "duckdb_views",
    "geography_columns",
    "geometry_columns",
    "gpkg_contents",
    "gpkg_extensions",
    "gpkg_geometry_columns",
    "gpkg_ogr_contents",
    "pg_attribute",
    "pg_class",
    "pg_constraint",
    "pg_index",
    "pg_indexes",
    "pg_matviews",
    "pg_namespace",
    "pg_policies",
    "pg_policy",
    "pg_publication_tables",
    "pg_rewrite",
    "pg_rules",
    "pg_seclabels",
    "pg_sequences",
    "pg_tables",
    "pg_trigger",
    "pg_type",
    "pg_views",
    "pragma_show",
    "pragma_table_info",
    "pragma_table_list",
    "raster_columns",
    "raster_overviews",
    "sqlite_master",
    "sqlite_schema",
    "sqlite_sequence",
    "sqlite_stat1",
    "sqlite_stat2",
    "sqlite_temp_master",
    "sqlite_temp_schema",
    "syscolumns",
    "syscomments",
    "sysconstraints",
    "sysdepends",
    "sysforeignkeys",
    "sysindexes",
    "sysindexkeys",
    "sysobjects",
    "sysreferences",
    "user_objects",
    "user_tab_cols",
    "user_tab_columns",
    "user_tables",
    "user_views",
];

/// Functions that run the query text they are given, read tables named in text, export whole
/// tables, schemas or databases, or read the database's files, so they could reach Meerschaum's
/// internal tables without naming them: PostgreSQL's XML exports, `ts_stat`, `ts_rewrite`,
/// `pg_read_file` and `pg_read_binary_file` (and the `dblink` and `tablefunc` extensions'
/// `dblink` and `crosstab`), Oracle's `DBMS_XMLGEN` / `DBMS_XMLQUERY` (`getxml`, `getxmltype`,
/// `newcontext`) and XQuery (`xmlquery`, `xmltable`, whose `fn:collection` reads tables by name),
/// and DuckDB's `query` and `query_table`. Each is refused wherever its name appears, except
/// `query` (a common column name), which is refused when it is called.
const TEXT_QUERY_FUNCTIONS: &[&str] = &[
    "crosstab",
    "cursor_to_xml",
    "cursor_to_xmlschema",
    "database_to_xml",
    "database_to_xml_and_xmlschema",
    "database_to_xmlschema",
    "dblink",
    "dblink_exec",
    "dblink_open",
    "dblink_send_query",
    "dburitype",
    "getxml",
    "getxmltype",
    "httpuritype",
    "newcontext",
    "pg_read_binary_file",
    "pg_read_file",
    "query",
    "query_table",
    "query_to_xml",
    "query_to_xml_and_xmlschema",
    "query_to_xmlschema",
    "schema_to_xml",
    "schema_to_xml_and_xmlschema",
    "schema_to_xmlschema",
    "table_to_xml",
    "table_to_xml_and_xmlschema",
    "table_to_xmlschema",
    "ts_rewrite",
    "ts_stat",
    "urifactory",
    "xdburitype",
    "xmlquery",
    "xmltable",
];

/// Catalog tables and functions that show rows of other tables, or the SQL and the passwords of
/// other sessions: planner statistics (`pg_stats` has samples of every column, so the password
/// hashes of `mrsm_users`), statement histories, page readers and the database's own accounts.
const ROW_CATALOG: &[&str] = &[
    "aud$",
    "citus_lock_waits",
    "citus_stats",
    "duckdb_logs",
    "duckdb_logs_parsed",
    "duckdb_prepared_statements",
    "duckdb_secrets",
    "fga_log$",
    "flashback_transaction_query",
    "fn_get_sql",
    "get_raw_page",
    "hist_head$",
    "histgrm$",
    "link$",
    "performance_schema",
    "pg_authid",
    "pg_backend_memory_contexts",
    "pg_cursors",
    "pg_dist_authinfo",
    "pg_dist_poolinfo",
    "pg_prepared_statements",
    "pg_shadow",
    "pg_statistic",
    "pg_statistic_ext_data",
    "pg_stats",
    "pg_stats_ext",
    "pg_stats_ext_exprs",
    "pg_subscription",
    "pg_user_mapping",
    "pg_user_mappings",
    "query_store_plan",
    "query_store_query_text",
    "sql_logins",
    "sqlite_stat3",
    "sqlite_stat4",
    "syscacheobjects",
    "syslogins",
    "sysprocesses",
    "unified_audit_trail",
    "user$",
    "user_history$",
];

/// The beginnings of such names, those of TimescaleDB's chunks among them.
const ROW_CATALOG_PREFIXES: &[&str] = &[
    "_compressed_hypertable_",
    "_hyper_",
    "citus_dist_stat_",
    "citus_stat_",
    "compress_hyper_",
    "crdb_",
    "dm_db_stats_",
    "dm_dist_requests",
    "dm_exec_",
    "dm_fts_index_keywords",
    "dm_pdw_",
    "dm_tran_persistent_version_store",
    "dm_tran_version_store",
    "dm_xe_",
    "fn_dblog",
    "fn_dump_dblog",
    "fn_full_dblog",
    "pg_dist_background_",
    "pg_get_backend_memory_",
    "pg_get_wal_",
    "pg_largeobject",
    "pg_qualstats",
    "pg_stat_activity",
    "pg_stat_get_",
    "pg_stat_statements",
    "pg_toast",
    "wrh$_",
    "wri$_",
    "wrr$_",
];

/// Such views of `information_schema` and MySQL's `sys`, whose names alone are ordinary.
const ROW_VIEWS: &[&str] = &[
    "_pg_user_mappings",
    "column_statistics",
    "innodb_lock_waits",
    "innodb_locks",
    "innodb_trx",
    "processlist",
    "schema_table_lock_waits",
    "session",
    "statement_analysis",
    "user_mapping_options",
];

/// Oracle's views of such data, behind `all_`, `cdb_`, `dba_` and `user_`. Those of columns have
/// their lowest and highest values.
const ORACLE_ROW_VIEWS: &[&str] = &[
    "audit_object",
    "audit_session",
    "audit_statement",
    "audit_trail",
    "col_pending_stats",
    "common_audit_trail",
    "fga_audit_trail",
    "hist_sql_plan",
    "hist_sqlbind",
    "hist_sqltext",
    "part_col_statistics",
    "part_histograms",
    "sql_plan_baselines",
    "sql_profiles",
    "sqlset_binds",
    "sqlset_plans",
    "sqlset_statements",
    "subpart_col_statistics",
    "subpart_histograms",
    "tab_col_statistics",
    "tab_cols",
    "tab_columns",
    "tab_histgrm_pending_stats",
    "tab_histograms",
];

/// Whether `lower` shows rows or SQL that a query does not name: see [`ROW_CATALOG`].
pub(super) fn is_row_catalog(lower: &str) -> bool {
    let starts = |prefixes: &[&str]| prefixes.iter().any(|prefix| lower.starts_with(prefix));
    ROW_CATALOG.contains(&lower)
        || starts(ROW_CATALOG_PREFIXES)
        // Oracle's dynamic views, and MySQL's `sys.x$session`.
        || starts(&["v$", "gv$", "v_$", "gv_$", "x$"])
        || lower.split_once('_').is_some_and(|(whose, view)| {
            ["all", "cdb", "dba", "user"].contains(&whose) && ORACLE_ROW_VIEWS.contains(&view)
        })
}

/// [`is_row_catalog`] for a name behind a schema: see [`ROW_VIEWS`]. SQL Server has the SQL of
/// jobs in `msdb` and changed rows in `cdc`, `pg_cron` the SQL of its jobs, and Citus the lowest
/// and highest values of columns.
pub(super) fn is_row_view(schema: &str, name: &str, flavor: Option<&str>) -> bool {
    let (schema, name) = (schema.to_ascii_lowercase(), name.to_ascii_lowercase());
    schema == "mysql"
        || schema == "system" && cockroach::is_system_table(&name, flavor)
        || schema == "cdc" && (name.ends_with("_ct") || name.starts_with("fn_cdc_get_"))
        || schema == "cron" && ["job", "job_run_details"].contains(&name.as_str())
        || schema.starts_with("columnar") && name == "chunk"
        || ["information_schema", "sys"].contains(&schema.as_str())
            && (ROW_VIEWS.contains(&name.as_str()) || name.starts_with("statements_with_"))
}

/// DuckDB functions refused when they are called. Its connections refuse other files on their own
/// (`enable_external_access`), but not these: readers of the open database's own file (which holds
/// every table), functions that run or sample what computed text names, and functions that change
/// the shared database from inside a `SELECT` (file logging stops the whole process).
const DUCKDB_FUNCTIONS: &[&str] = &[
    "add_grammar_extension",
    "checkpoint",
    "create_external_resource",
    "deregister_external_resource",
    "destroy_external_resource",
    "disable_logging",
    "disable_profiling",
    "duckdb_table_sample",
    "enable_logging",
    "enable_profiling",
    "force_checkpoint",
    "histogram_values",
    "json_execute_serialized_sql",
    "json_serialize_plan",
    "pandas_scan",
    "parquet_bloom_probe",
    "parquet_file_metadata",
    "parquet_full_metadata",
    "parquet_kv_metadata",
    "parquet_metadata",
    "parquet_page_index",
    "parquet_scan",
    "parquet_schema",
    "pragma_storage_info",
    "read_blob",
    "read_csv",
    "read_csv_auto",
    "read_duckdb",
    "read_json",
    "read_json_auto",
    "read_json_objects",
    "read_json_objects_auto",
    "read_ndjson",
    "read_ndjson_auto",
    "read_ndjson_objects",
    "read_parquet",
    "read_single_csv_file",
    "read_single_json_file",
    "read_single_parquet_file",
    "read_text",
    "register_external_resource",
    "register_external_resource_type",
    "remove_grammar_extension",
    "sniff_csv",
    "storage_info",
    "truncate_duckdb_logs",
    "write_log",
];

/// What a query may not call, besides [`MUTATING_FUNCTIONS`]: functions that read the
/// server's files, reach other servers, change the session of a pooled connection or write.
const SERVER_FUNCTIONS: &[&str] = &[
    "bfilename",
    "dm_os_enumerate_filesystem",
    "dm_os_file_exists",
    "dm_xcs_enumerate_blobdirectory",
    "fn_dbslog",
    "fn_filelog",
    "fn_get_audit_file",
    "fn_get_audit_file_v2",
    "fn_ledger_retrieve_digests_from_url",
    "fn_msxe_read_event_stream",
    "fn_sqlagent_job_history",
    "fn_sqlagent_jobs",
    "fn_sqlagent_jobsteps",
    "fn_sqlagent_jobsteps_logs",
    "fn_trace_gettable",
    "fn_xcs_get_file_rowcount",
    "fn_xe_file_target_read_file",
    "lo_creat",
    "lo_create",
    "lo_from_bytea",
    "lo_put",
    "lo_truncate",
    "lowrite",
    "opendatasource",
    "openquery",
    "openrowset",
    "pg_current_logfile",
    "pg_logical_emit_message",
    "set_config",
    "sys_eval",
    "sys_exec",
];

/// The functions of PostgreSQL that start with `pg_` and may be called: they show types, names,
/// sizes and settings. The others read files and other sessions, wait, or change the server.
const PG_FUNCTIONS: &[&str] = &[
    "pg_backend_pid",
    "pg_basetype",
    "pg_char_to_encoding",
    "pg_client_encoding",
    "pg_collation_for",
    "pg_column_compression",
    "pg_column_is_updatable",
    "pg_column_size",
    "pg_conf_load_time",
    "pg_current_snapshot",
    "pg_current_xact_id",
    "pg_current_xact_id_if_assigned",
    "pg_database_size",
    "pg_describe_object",
    "pg_encoding_max_length",
    "pg_encoding_to_char",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_function_arguments",
    "pg_get_function_identity_arguments",
    "pg_get_function_result",
    "pg_get_functiondef",
    "pg_get_indexdef",
    "pg_get_keywords",
    "pg_get_partition_constraintdef",
    "pg_get_partkeydef",
    "pg_get_ruledef",
    "pg_get_serial_sequence",
    "pg_get_statisticsobjdef",
    "pg_get_triggerdef",
    "pg_get_userbyid",
    "pg_get_viewdef",
    "pg_has_role",
    "pg_indexes_size",
    "pg_input_error_info",
    "pg_input_is_valid",
    "pg_is_in_recovery",
    "pg_is_other_temp_schema",
    "pg_lsn",
    "pg_my_temp_schema",
    "pg_partition_ancestors",
    "pg_partition_root",
    "pg_partition_tree",
    "pg_postmaster_start_time",
    "pg_relation_filenode",
    "pg_relation_is_updatable",
    "pg_relation_size",
    "pg_sequence_last_value",
    "pg_size_bytes",
    "pg_size_pretty",
    "pg_snapshot_xip",
    "pg_snapshot_xmax",
    "pg_snapshot_xmin",
    "pg_table_size",
    "pg_tablespace_size",
    "pg_timezone_abbrevs",
    "pg_timezone_names",
    "pg_total_relation_size",
    "pg_typeof",
    "pg_visible_in_snapshot",
    "pg_wal_lsn_diff",
    "pg_xact_commit_timestamp",
];

/// Functions of PostgreSQL's extensions (PostGIS, TimescaleDB, `tablefunc`, `xml2`) that build
/// SQL from their arguments, read a table named in text or change the database, however they are
/// called. Found by reading `pg_proc`: the functions with an `EXECUTE`, the volatile ones and
/// those written in C that take text.
const EXTENSION_FUNCTIONS: &[&str] = &[
    "_registermissingfaces",
    "_st_adjacentedges",
    "_st_mintolerance",
    "add_columnstore_policy",
    "add_compaction_policy",
    "add_compression_policy",
    "add_continuous_aggregate_policy",
    "add_dimension",
    "add_job",
    "add_policies",
    "add_reorder_policy",
    "add_retention_policy",
    "addedge",
    "addface",
    "addgeometrycolumn",
    "addnode",
    "addoverviewconstraints",
    "addrasterconstraints",
    "addtosearchpath",
    "alter_columnar_table_reset",
    "alter_columnar_table_set",
    "alter_job",
    "alter_old_partitions_set_access_method",
    "alter_policies",
    "alter_role_if_exists",
    "alter_table_set_access_method",
    "asgml",
    "assign_distributed_transaction_id",
    "attach_tablespace",
    "broadcast_intermediate_result",
    "check_distributed_deadlocks",
    "chunk_statistics_reset",
    "columnar_finish_pg_upgrade",
    "compact_chunk",
    "compress_chunk",
    "connectby",
    "convert_to_columnstore",
    "convert_to_rowstore",
    "create_census_base_tables",
    "create_distributed_function",
    "create_distributed_table_concurrently",
    "create_hypertable",
    "create_intermediate_result",
    "create_reference_table",
    "create_time_partitions",
    "debug_standardize_address",
    "decompress_chunk",
    "delete_job",
    "detach_tablespace",
    "detach_tablespaces",
    "disable_chunk_skipping",
    "drop_chunks",
    "drop_old_time_partitions",
    "dropgeometrycolumn",
    "dropgeometrytable",
    "dropoverviewconstraints",
    "droprasterconstraints",
    "enable_chunk_skipping",
    "fetch_intermediate_results",
    "findlayer",
    "findvertexsegmentpairsbelowdistance",
    "fix_all_partition_shard_index_names",
    "fix_partition_shard_index_names",
    "fix_pre_citus10_partitioned_table_constraint_names",
    "fix_pre_citus14_colocation_group_collation_mismatches",
    "get_snapshot_based_node_split_plan",
    "get_tract",
    "getedgebypoint",
    "getfacebypoint",
    "getfacecontainingpoint",
    "getnodebypoint",
    "getnodeedges",
    "getringedges",
    "install_geocode_settings",
    "install_missing_indexes",
    "install_pagc_tables",
    "isolate_tenant_to_new_shard",
    "loader_load_staged_data",
    "lock_relation_if_exists",
    "lock_shard_metadata",
    "lock_shard_resources",
    "move_chunk",
    "notify_constraint_dropped",
    "pgrowlocks",
    "polygonize",
    "populate_geometry_columns",
    "postgis_extensions_upgrade",
    "postgres_fdw_disconnect",
    "postgres_fdw_disconnect_all",
    "read_intermediate_result",
    "read_intermediate_results",
    "rebalance_table_shards",
    "recover_prepared_transactions",
    "remove_columnstore_policy",
    "remove_compaction_policy",
    "remove_compression_policy",
    "remove_continuous_aggregate_policy",
    "remove_local_tables_from_metadata",
    "remove_policies",
    "remove_reorder_policy",
    "remove_retention_policy",
    "removeunusedprimitives",
    "reorder_chunk",
    "replicate_reference_tables",
    "replicate_table_shards",
    "set_adaptive_chunking",
    "set_chunk_time_interval",
    "set_geocode_setting",
    "set_integer_now_func",
    "set_number_partitions",
    "set_partitioning_interval",
    "setsearchpathforinstall",
    "st_addedgemodface",
    "st_addedgenewfaces",
    "st_addisoedge",
    "st_addisonode",
    "st_changeedgegeom",
    "st_createoverview",
    "st_estimated_extent",
    "st_estimatedextent",
    "st_findextent",
    "st_fromflatgeobuftotable",
    "st_getfaceedges",
    "st_getfacegeometry",
    "st_modedgeheal",
    "st_modedgesplit",
    "st_moveisonode",
    "st_newedgeheal",
    "st_newedgessplit",
    "st_remedgemodface",
    "st_remedgenewface",
    "st_remisonode",
    "st_removeisoedge",
    "st_removeisonode",
    "st_retile",
    "st_valuecount",
    "st_valuepercent",
    "standardize_address",
    "start_metadata_sync_to_all_nodes",
    "start_metadata_sync_to_node",
    "stop_metadata_sync_to_node",
    "timescaledb_post_restore",
    "timescaledb_pre_restore",
    "truncate_local_data_after_distributing_table",
    "undistribute_table",
    "update_distributed_table_colocation",
    "updategeometrysrid",
    "updaterastersrid",
    "verify_heapam",
    "xpath_table",
    "xslt_process",
];

/// The beginnings of such names, pgRouting's and Citus's among them. PostGIS's topology functions
/// have `topo` anywhere.
const EXTENSION_FUNCTION_PREFIXES: &[&str] = &[
    "_add_overview_",
    "_add_raster_",
    "_drop_overview_",
    "_drop_raster_",
    "_pgr_",
    "_postgis_",
    "_st_mapalgebra",
    "_st_valuecount",
    "_updaterastersrid",
    "bm25_",
    "bt_",
    "citus_",
    "crosstab",
    "dblink",
    "heap_force_",
    "hypopg",
    "lo_",
    "loread",
    "master_",
    "pgr_",
    "pgstat",
    "run_command_on_",
    "st_mapalgebra",
    "worker_",
];

/// Schemas of extensions whose functions all do so.
const EXTENSION_SCHEMAS: &[&str] = &[
    "_timescaledb_functions",
    "_timescaledb_internal",
    "citus_internal",
    "columnar_internal",
    "cron",
    "partman",
    "pgq",
    "repack",
    "timescaledb_experimental",
    "topology",
];

/// The words after `SHOW` (and `DESCRIBE`) that list tables or their columns.
const SHOW_CATALOG: &[&str] = &[
    "__show_tables_expanded",
    "all",
    "columns",
    "create",
    "databases",
    "extended",
    "fields",
    "full",
    "index",
    "indexes",
    "keys",
    "open",
    "schemas",
    "table",
    "tables",
    "triggers",
];

/// The words after `SHOW` that show accounts (with password hashes on MariaDB) and statements.
const SHOW_ROWS: &[&str] = &[
    "analyze",
    "binlog",
    "engine",
    "explain",
    "grants",
    "processlist",
    "relaylog",
];

const SET_OPERATORS: &[&str] = &["except", "intersect", "union"];

/// Whether a name in lower case is one of the database's catalog tables.
pub(super) fn is_catalog_name(name: &str, flavor: Option<&str>) -> bool {
    let starts = |prefixes: &[&str]| prefixes.iter().any(|prefix| name.starts_with(prefix));
    let oracle = || {
        starts(&["v$", "gv$", "v_$", "gv_$"])
            || [
                "cat", "cols", "dict", "ind", "obj", "seq", "syn", "tab", "tabs",
            ]
            .contains(&name)
            || name.split_once('_').is_some_and(|(whose, view)| {
                ["all", "cdb", "dba", "user"].contains(&whose) && ORACLE_VIEWS.contains(&view)
            })
    };
    CATALOG_NAMES.contains(&name)
        || starts(&["pg_stat"])
        || is_row_catalog(name)
        || flavor == Some("oracle") && oracle()
}

/// Whether the table `part` holds rows of the table `name`: a partition as the SQL connector names
/// it (`{name}_p_{bound}`, with every section shortened when that is too long), or a Citus shard.
pub(super) fn is_partition(part: &str, name: &str, flavor: Option<&str>) -> bool {
    let Some((base, bound)) = part.rsplit_once('_') else {
        return false;
    };
    let digits = bound.strip_prefix('n').unwrap_or(bound);
    if bound.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if flavor == Some("citus") && base == name {
        return true;
    }
    let Some(base) = base.strip_suffix("_p") else {
        return false;
    };
    let (short, long) = (base.split('_'), name.split('_'));
    let sections = part.split('_').count();
    base == name
        || part.len() + 2 * sections >= 64
            && short.clone().count() == long.clone().count()
            && short.zip(long).all(|(short, long)| long.starts_with(short))
}

/// Whether a schema is the database's catalog.
pub(super) fn is_catalog_schema(schema: &str) -> bool {
    let schema = schema.trim().trim_matches(['"', '`', '[', ']']);
    CATALOG_SCHEMAS
        .iter()
        .any(|name| schema.eq_ignore_ascii_case(name))
}

/// Ordinary pure SQL functions, syntax keywords and parameterized type names the source broker
/// permits. Database file/network readers and user-defined functions can escape table-name
/// guards, so the source broker deliberately allows only this small unqualified set.
const SOURCE_BROKER_PURE_FUNCTIONS: &[&str] = &[
    "abs",
    "avg",
    "cast",
    "ceil",
    "ceiling",
    "char_length",
    "coalesce",
    "concat",
    "concat_ws",
    "convert",
    "count",
    "date",
    "datetime",
    "dense_rank",
    "extract",
    "floor",
    "ifnull",
    "julianday",
    "lag",
    "lead",
    "length",
    "lower",
    "ltrim",
    "max",
    "min",
    "nullif",
    "rank",
    "replace",
    "round",
    "row_number",
    "rtrim",
    "strftime",
    "substr",
    "substring",
    "sum",
    "time",
    "trim",
    "unixepoch",
    "upper",
    "in",
    "exists",
    "as",
    "over",
    "filter",
    "when",
    "not",
    "by",
    "values",
    "from",
    "where",
    "select",
    "with",
    "and",
    "or",
    "top",
    "char",
    "varchar",
    "nvarchar",
    "nchar",
    "decimal",
    "numeric",
    "number",
    "varbinary",
    "binary",
    "timestamp",
    "timestamptz",
    "timetz",
    "datetime2",
    "datetimeoffset",
];

/// One check of a policy, run in the policy's order.
#[derive(Debug, Clone, Copy)]
pub(super) enum Step {
    /// Refuse executable comments (`/*! ... */`) under any reading.
    Lexing,
    /// One statement under every reading, which stays inside the parentheses a definition is put
    /// in (a `;` or an unmatched `)` would leave them and could write) and does not write itself.
    Enclosed,
    /// One read-only statement under every reading (or a bare table name); includes `Lexing`.
    ReadOnly,
    /// v4's protected-table refusal on unquoted words.
    ProtectedTables,
    /// Meerschaum's internal tables and the functions that run query text.
    InternalTables,
    /// `MRSM{...}` config references.
    ConfigReference,
    /// The tables of hidden pipes, and the catalog while there are any.
    HiddenTables,
    /// The source broker's pure-function allowlist and file-table refusal.
    SourceBroker,
    /// Functions that reach outside the query.
    ServerFunctions,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Phrasing {
    pub(super) subject: &'static str,
    pub(super) internal_context: &'static str,
}

impl Phrasing {
    const DEFINITION: Self = Self {
        subject: "a SQL definition",
        internal_context: "in a pipe's definition",
    };
    const API_QUERY: Self = Self {
        subject: "a query",
        internal_context: "for an API request",
    };
    const API_STATEMENT: Self = Self {
        subject: "a SQL statement",
        internal_context: "for an API request",
    };
}

impl SqlPolicy<'_> {
    pub(super) fn steps(&self) -> &'static [Step] {
        use Step::*;
        match self {
            SqlPolicy::ReadOnlyStdioQuery => &[ReadOnly, ProtectedTables],
            SqlPolicy::ReadOnlyApiQuery { hidden: None, .. } => {
                &[ReadOnly, ProtectedTables, InternalTables, ServerFunctions]
            }
            SqlPolicy::ReadOnlyApiQuery { .. } => &[
                ReadOnly,
                ProtectedTables,
                InternalTables,
                ServerFunctions,
                ConfigReference,
                HiddenTables,
            ],
            SqlPolicy::ReadOnlyHostQuery { .. } => &[
                ReadOnly,
                InternalTables,
                ServerFunctions,
                ConfigReference,
                HiddenTables,
            ],
            SqlPolicy::PipeDefinition { .. } => &[
                ConfigReference,
                Lexing,
                Enclosed,
                ServerFunctions,
                InternalTables,
                HiddenTables,
            ],
            SqlPolicy::SourceBrokerQuery { .. } => &[
                ReadOnly,
                ConfigReference,
                InternalTables,
                HiddenTables,
                SourceBroker,
            ],
            SqlPolicy::RawExec { .. } => &[Lexing, InternalTables, ConfigReference, HiddenTables],
        }
    }

    pub(super) fn hidden(&self) -> Option<&HiddenTables> {
        match *self {
            SqlPolicy::ReadOnlyStdioQuery => None,
            SqlPolicy::ReadOnlyApiQuery { hidden, .. } => hidden,
            SqlPolicy::ReadOnlyHostQuery { hidden }
            | SqlPolicy::PipeDefinition { hidden }
            | SqlPolicy::SourceBrokerQuery { hidden }
            | SqlPolicy::RawExec { hidden } => Some(hidden),
        }
    }

    /// The SQL flavor of the database, if it is known.
    pub(super) fn flavor(&self) -> Option<&str> {
        match self {
            SqlPolicy::ReadOnlyApiQuery { flavor, .. } => *flavor,
            _ => self.hidden().and_then(|hidden| hidden.flavor.as_deref()),
        }
    }

    pub(super) fn phrasing(&self) -> Phrasing {
        match self {
            SqlPolicy::PipeDefinition { .. } | SqlPolicy::SourceBrokerQuery { .. } => {
                Phrasing::DEFINITION
            }
            SqlPolicy::RawExec { .. } => Phrasing::API_STATEMENT,
            SqlPolicy::ReadOnlyApiQuery { .. }
            | SqlPolicy::ReadOnlyHostQuery { .. }
            | SqlPolicy::ReadOnlyStdioQuery => Phrasing::API_QUERY,
        }
    }
}

/// One identifier part of a bare table name: bare, `"..."`, `` `...` `` or `[...]`.
fn identifier_part(s: &str) -> Option<&str> {
    let first = s.chars().next()?;
    let end = match first {
        '"' | '`' => 1 + s[1..].find(first)? + 1,
        '[' => 1 + s[1..].find(']')? + 1,
        c if c.is_ascii_alphabetic() || c == '_' => s
            .char_indices()
            .find(|(_, c)| !(c.is_ascii_alphanumeric() || *c == '_' || *c == '$'))
            .map(|(i, _)| i)
            .unwrap_or(s.len()),
        _ => return None,
    };
    // Quoted parts need at least one character inside.
    if matches!(first, '"' | '`' | '[') && end <= 2 {
        return None;
    }
    Some(&s[end..])
}

/// v4's `_BARE_IDENTIFIER_PATTERN`: a table name, optionally schema- and database-qualified.
fn is_bare_identifier(sql: &str) -> bool {
    let mut rest = sql.trim().trim_end_matches(';').trim();
    for part in 0..3 {
        let Some(after) = identifier_part(rest) else {
            return false;
        };
        if after.is_empty() {
            return true;
        }
        if part == 2 {
            return false;
        }
        let Some(next) = after.strip_prefix('.') else {
            return false;
        };
        rest = next;
    }
    false
}

/// The non-empty statements of one reading.
fn statements(tokens: &[Token]) -> impl Iterator<Item = &[Token]> {
    tokens
        .split(|t| *t == Token::Punct(';'))
        .filter(|stmt| !stmt.is_empty())
}

/// Whether a statement of one reading inserts, updates, deletes, merges, truncates, copies or
/// runs a job, which PostgreSQL, CockroachDB and DuckDB 2 also do inside a `WITH` query. Columns and tables may have the
/// names of those statements, so only the places where a statement can start count.
fn writes(tokens: &[Token]) -> bool {
    let word = |i: Option<usize>| match i.and_then(|i| tokens.get(i)) {
        Some(Token::Ident {
            name,
            quoted: false,
        }) => name.to_ascii_lowercase(),
        _ => String::new(),
    };
    let last = |keyword| (0..tokens.len()).rev().find(|&i| word(Some(i)) == keyword);
    let (last_set, last_to) = (last("set"), last("to"));
    let mut open = Vec::new();
    // At the start, after `(`, and after the queries of a `WITH`: `x AS (...) DELETE`, or on
    // PostgreSQL `x AS (...) SEARCH ... SET y DELETE` and `CYCLE ... USING y DELETE`.
    let mut starts = true;
    for (i, token) in tokens.iter().enumerate() {
        let next = word(Some(i + 1));
        let names_a_table = matches!(tokens.get(i + 1), Some(Token::Ident { .. } | Token::Str(_)))
            && !matches!(
                next.as_str(),
                "and" | "as" | "from" | "in" | "is" | "not" | "or"
            );
        let statement = match word(Some(i)).as_str() {
            "insert" => {
                next == "into"
                    || next == "or" && matches!(word(Some(i + 2)).as_str(), "replace" | "ignore")
            }
            "merge" | "upsert" => next == "into",
            "delete" => next == "from",
            "truncate" => names_a_table,
            "update" => names_a_table && last_set > Some(i + 1),
            "copy" => {
                (names_a_table || tokens.get(i + 1) == Some(&Token::Punct('(')))
                    && last_to > Some(i + 1)
            }
            _ => cockroach::is_job(tokens, i),
        };
        if starts && statement {
            return true;
        }
        starts = match token {
            Token::Punct('(') => {
                open.push(word(i.checked_sub(1)));
                true
            }
            Token::Punct(')') => {
                matches!(open.pop().as_deref(), Some("as" | "materialized"))
            }
            Token::Punct(c) => *c == ';',
            Token::Ident { .. } => matches!(word(i.checked_sub(1)).as_str(), "set" | "using"),
            Token::Str(_) => false,
        };
    }
    false
}

/// At most one statement (a trailing `;` is fine), which does not write and has no unmatched `)`,
/// under every reading.
pub(super) fn check_enclosed(
    readings: &Readings,
    flavor: Option<&str>,
    phrasing: Phrasing,
) -> Result<(), SqlError> {
    if readings
        .tokens()
        .any(|tokens| statements(tokens).count() > 1)
    {
        return Err(SqlError::forbidden(format!(
            "Refusing {} with more than one statement.",
            phrasing.subject
        )));
    }
    // A sync puts more SQL after a definition.
    if readings.unterminated(flavor) {
        return Err(SqlError::forbidden(format!(
            "Refusing {} that ends inside a string, a quoted name or a comment.",
            phrasing.subject
        )));
    }
    let leaves = |tokens: &[Token]| {
        let mut depth = 0i64;
        tokens.iter().any(|token| {
            depth += match token {
                Token::Punct('(') => 1,
                Token::Punct(')') => -1,
                _ => 0,
            };
            depth < 0
        })
    };
    if readings.tokens_for(flavor).any(leaves) {
        return Err(SqlError::forbidden(format!(
            "Refusing {} with a `)` that closes nothing.",
            phrasing.subject
        )));
    }
    if readings.tokens().any(writes) {
        return Err(SqlError::forbidden(format!(
            "Refusing {} that writes to the database.",
            phrasing.subject
        )));
    }
    Ok(())
}

/// Whether every reading that takes [`super::TABLE_MARK`] for a name takes it for a whole, quoted
/// one. It may also be in a string or a comment.
pub(super) fn keeps_table_whole(readings: &Readings) -> bool {
    readings.tokens().flatten().all(|token| match token {
        Token::Ident { name, quoted } => {
            !name.contains(super::TABLE_MARK) || *quoted && name == super::TABLE_MARK
        }
        _ => true,
    })
}

/// v4's read-only statement check, applied to every reading.
pub(super) fn check_read_only(sql: &str, readings: &Readings) -> Result<(), SqlError> {
    if sql.trim().is_empty() {
        return Err(SqlError::invalid_query(
            "Refusing to execute an empty query.",
        ));
    }
    if is_bare_identifier(sql) {
        return Ok(());
    }
    if let Some(reason) = readings.lexing_error(true) {
        return Err(SqlError::invalid_query(format!(
            "Refusing to execute the query: {reason}"
        )));
    }
    readings.tokens().try_for_each(check_statement)
}

/// One reading of a query must be one read-only statement.
fn check_statement(tokens: &[Token]) -> Result<(), SqlError> {
    let statements: Vec<&[Token]> = statements(tokens).collect();
    if statements.len() > 1 {
        return Err(SqlError::invalid_query(
            "Refusing to execute multiple statements. \
             Submit one read-only query at a time.",
        ));
    }
    let Some(statement) = statements.first() else {
        return Err(SqlError::invalid_query(
            "Refusing to execute an empty query.",
        ));
    };
    let words: Vec<String> = unquoted_words(statement)
        .map(str::to_ascii_lowercase)
        .collect();
    let Some(first) = words.first() else {
        return Err(SqlError::invalid_query(
            "Could not parse a statement from the query.",
        ));
    };
    if !READ_ONLY_STARTS.contains(&first.as_str()) {
        return Err(SqlError::invalid_query(format!(
            "Refusing to execute a '{}' statement. `read_sql` only accepts read-only queries ({}).",
            first.to_uppercase(),
            READ_ONLY_STARTS.join(", ")
        )));
    }
    for word in &words {
        if MUTATING_KEYWORDS.contains(&word.as_str()) || MUTATING_FUNCTIONS.contains(&word.as_str())
        {
            return Err(SqlError::invalid_query(format!(
                "Refusing to execute a query containing '{}'. `read_sql` only accepts read-only \
                 queries; use a dedicated write tool or the `execute_action` tool instead.",
                word.to_uppercase()
            )));
        }
        if MUTATING_WORD_PREFIXES.iter().any(|p| word.starts_with(p)) {
            return Err(SqlError::invalid_query(format!(
                "Refusing to execute a query containing '{word}': procedural packages are not \
                 reachable from `read_sql`."
            )));
        }
    }
    if writes(tokens) {
        return Err(SqlError::invalid_query(
            "Refusing to execute a query that writes or runs a job. `read_sql` only accepts \
             read-only queries.",
        ));
    }
    Ok(())
}

/// v4's protected-table check on the unquoted words of every reading.
pub(super) fn check_protected_tables(readings: &Readings) -> Result<(), SqlError> {
    for tokens in readings.tokens() {
        if let Some(word) = unquoted_words(tokens)
            .find(|w| PROTECTED_TABLES.contains(&w.to_ascii_lowercase().as_str()))
        {
            return Err(SqlError::forbidden(format!(
                "Refusing to query protected table '{word}'."
            )));
        }
    }
    Ok(())
}

/// The refusal of a name of Meerschaum's internal tables (`mrsm_*`, `_mrsm_*`,
/// `sqlite_dbpage`, the protected instance tables) or of a function that runs query text,
/// phrased for `context`.
fn check_internal_word(raw: &str, called: bool, context: &str) -> Result<(), SqlError> {
    let lower = raw.to_ascii_lowercase();
    if lower.starts_with("mrsm_")
        || lower.starts_with("_mrsm_")
        || lower == "sqlite_dbpage"
        || PROTECTED_TABLES.contains(&lower.as_str())
    {
        return Err(SqlError::forbidden(format!(
            "Refusing SQL that names Meerschaum's internal table '{raw}' {context}."
        )));
    }
    if is_row_catalog(&lower) {
        return Err(SqlError::forbidden(format!(
            "Refusing SQL that names '{raw}' {context}: it can show rows of tables that the SQL \
             does not name."
        )));
    }
    if TEXT_QUERY_FUNCTIONS.contains(&lower.as_str()) && (lower != "query" || called) {
        return Err(SqlError::forbidden(format!(
            "Refusing SQL that calls `{lower}()` {context}: it reads tables it does not name."
        )));
    }
    if called && DUCKDB_FUNCTIONS.contains(&lower.as_str()) {
        return Err(SqlError::forbidden(format!(
            "Refusing SQL that calls `{lower}()` {context}: it reads files, runs other SQL or \
             changes the database."
        )));
    }
    Ok(())
}

/// DuckDB's `histogram('name', column)` in `FROM` or `PIVOT` reads the table that computed text
/// names. The aggregates of that name (DuckDB, TimescaleDB) take one value and then only numbers,
/// with which the table form shows nothing but a number of rows.
fn check_histogram(tokens: &[Token], context: &str) -> Result<(), SqlError> {
    if reads_a_histogram_table(tokens) {
        return Err(SqlError::forbidden(format!(
            "Refusing SQL that calls `histogram()` {context} with an argument after the first that \
             is not a plain number: it can read tables it does not name."
        )));
    }
    Ok(())
}

fn reads_a_histogram_table(tokens: &[Token]) -> bool {
    // The open brackets: whether each opens a `histogram(...)`, and is past its first argument.
    let mut open: Vec<(bool, bool)> = Vec::new();
    for (idx, token) in tokens.iter().enumerate() {
        if open.last() == Some(&(true, true)) {
            match token {
                Token::Punct(')') => {
                    open.pop();
                }
                Token::Punct(c) if c.is_ascii_digit() || matches!(c, '.' | '-' | '+' | ',') => {}
                _ => return true,
            }
            continue;
        }
        match token {
            Token::Punct('(') => {
                let histogram = idx > 0
                    && matches!(&tokens[idx - 1], Token::Ident { name, .. }
                        if name.eq_ignore_ascii_case("histogram"));
                open.push((histogram, false));
            }
            Token::Punct('[' | '{') => open.push((false, false)),
            Token::Punct(')') => {
                open.pop();
            }
            Token::Punct(']' | '}') => {
                // Not the end of a `histogram(`, whatever this reading makes of the text.
                if open.last().is_some_and(|(histogram, _)| *histogram) {
                    return true;
                }
                open.pop();
            }
            Token::Punct(',') => {
                if let Some(last) = open.last_mut() {
                    last.1 = true;
                }
            }
            _ => {}
        }
    }
    open.iter().any(|(histogram, _)| *histogram)
}

/// DuckDB's `glob('/etc/*')` lists files. It has one argument, unlike SQLite's `glob(a, b)`.
fn check_glob(tokens: &[Token], context: &str) -> Result<(), SqlError> {
    for (index, token) in tokens.iter().enumerate() {
        if !matches!(token, Token::Ident { name, .. } if name.eq_ignore_ascii_case("glob"))
            || tokens.get(index + 1) != Some(&Token::Punct('('))
        {
            continue;
        }
        let arguments = &tokens[index + 2..];
        let mut depth = 1;
        let second = arguments.iter().enumerate().find_map(|(i, token)| {
            match token {
                Token::Punct('(' | '[' | '{') => depth += 1,
                Token::Punct(')' | ']' | '}') => depth -= 1,
                Token::Punct(',') if depth == 1 => {
                    return Some(arguments.get(i + 1) != Some(&Token::Punct(')')));
                }
                _ => {}
            }
            (depth == 0).then_some(false)
        });
        if second != Some(true) {
            return Err(SqlError::forbidden(format!(
                "Refusing SQL that calls `glob()` {context} with one argument: it lists files."
            )));
        }
    }
    Ok(())
}

/// Meerschaum's internal tables and the functions that run query text: anywhere in the raw text
/// (comments, strings and quoted names included), then calls under every reading.
pub(super) fn check_internal_tables(
    sql: &str,
    readings: &Readings,
    flavor: Option<&str>,
    context: &str,
) -> Result<(), SqlError> {
    let lower = sql.to_ascii_lowercase();
    if lower.contains("u&\"") || lower.contains("u&'") {
        return Err(SqlError::forbidden(format!(
            "Refusing SQL with Unicode-escaped names (`U&\"...\"`) {context}."
        )));
    }
    for (start, end) in ascii_word_spans(sql) {
        check_internal_word(&sql[start..end], opens_call(&lower[end..]), context)?;
    }
    for tokens in readings.tokens() {
        check_glob(tokens, context)?;
        check_histogram(tokens, context)?;
        let full = usize::from(is_word(tokens, Some(1), &["full"]));
        if is_word(tokens, Some(0), &["show"]) && is_word(tokens, Some(1 + full), SHOW_ROWS)
            || is_word(tokens, Some(0), &["desc", "describe", "explain"])
                && (1..tokens.len()).any(|index| {
                    is_word(tokens, Some(index), &["for"])
                        && is_word(tokens, Some(index + 1), &["connection"])
                })
        {
            return Err(SqlError::forbidden(format!(
                "Refusing a statement that shows accounts or other sessions' SQL {context}."
            )));
        }
        if cockroach::is_possible(flavor) && cockroach::reads_unnamed_rows(tokens) {
            return Err(SqlError::forbidden(format!(
                "Refusing SQL that reads a table by its number or shows other sessions' SQL \
                 {context}."
            )));
        }
        for (idx, token) in tokens.iter().enumerate() {
            // DuckDB 1 reads the table a string names, which an escape can hide from the text.
            if let Token::Str(text) = token {
                for (start, end) in ascii_word_spans(text) {
                    check_internal_word(&text[start..end], false, context)?;
                }
            }
            if let Token::Ident { name, .. } = token
                && let Some(&(start, end)) = ascii_word_spans(name).last()
            {
                let called = matches!(tokens.get(idx + 1), Some(Token::Punct('(')));
                check_internal_word(&name[start..end], called, context)?;
                // MySQL's accounts and logs, and the statements of its sessions.
                let member = match tokens.get(idx + 1..idx + 3) {
                    Some([Token::Punct('.'), Token::Ident { name, .. }]) => Some(name),
                    _ => None,
                };
                let lower = name.to_ascii_lowercase();
                if lower.contains('$') && is_row_catalog(&lower)
                    || member.is_some_and(|member| is_row_view(&lower, member, flavor))
                    || lower == "msdb" && tokens.get(idx + 1) == Some(&Token::Punct('.'))
                {
                    return Err(SqlError::forbidden(format!(
                        "Refusing SQL that names '{name}' {context}: it can show rows of tables \
                         that the SQL does not name."
                    )));
                }
            }
        }
    }
    Ok(())
}

/// The [`SERVER_FUNCTIONS`] and their like, under every reading.
pub(super) fn check_server_functions(
    readings: &Readings,
    phrasing: Phrasing,
) -> Result<(), SqlError> {
    for tokens in readings.tokens() {
        for (index, token) in tokens.iter().enumerate() {
            let Token::Ident { name, .. } = token else {
                continue;
            };
            let lower = name.to_ascii_lowercase();
            // Oracle's packages: `utl_file.fopen(...)`. `dbms_lob` only reads values.
            let package = ["dbms_", "utl_"].iter().any(|p| lower.starts_with(p));
            let refused = match tokens.get(index + 1) {
                Some(Token::Punct('(')) => {
                    // Sequences are ordinary in definitions.
                    lower != "nextval" && MUTATING_FUNCTIONS.contains(&lower.as_str())
                        || SERVER_FUNCTIONS.contains(&lower.as_str())
                        || lower.starts_with("pg_")
                            && !lower.ends_with("_is_visible")
                            && !PG_FUNCTIONS.contains(&lower.as_str())
                        || EXTENSION_FUNCTIONS.contains(&lower.as_str())
                        || EXTENSION_FUNCTION_PREFIXES
                            .iter()
                            .any(|p| lower.starts_with(p))
                        || lower.contains("topo")
                        || lower.ends_with("_distributed_table")
                }
                Some(Token::Punct('.')) => {
                    package && lower != "dbms_lob"
                        || EXTENSION_SCHEMAS.contains(&lower.as_str())
                            && tokens.get(index + 3) == Some(&Token::Punct('('))
                }
                _ => false,
            };
            if refused {
                return Err(SqlError::forbidden(format!(
                    "Refusing {} that calls `{lower}`: it can run other SQL, change the database \
                     or reach files, other servers and settings.",
                    phrasing.subject
                )));
            }
        }
    }
    Ok(())
}

/// Whether a statement or subquery lists tables or columns without naming a catalog table:
/// `SHOW TABLES`, `FROM (SHOW ALL TABLES)` or DuckDB's bare `DESCRIBE`.
fn shows_the_catalog(tokens: &[Token], flavor: Option<&str>) -> bool {
    if flavor == Some("duckdb") {
        return (0..tokens.len()).any(|index| shows_the_duckdb_catalog(tokens, index));
    }
    (0..tokens.len()).any(|index| {
        let before = index.checked_sub(1).map(|i| &tokens[i]);
        matches!(before, None | Some(Token::Punct(';' | '(')))
            && is_word(tokens, Some(index), &["show", "describe", "desc"])
            && match tokens.get(index + 1) {
                None | Some(Token::Punct(';')) => true,
                // `(show)` may be a column.
                Some(Token::Punct(')')) => is_word(tokens, index.checked_sub(2), &["from", "join"]),
                _ => is_word(tokens, Some(index + 1), SHOW_CATALOG),
            }
    })
}

/// Whether the token at `index` is one of these unquoted words.
pub(super) fn is_word(tokens: &[Token], index: Option<usize>, words: &[&str]) -> bool {
    matches!(
        index.and_then(|i| tokens.get(i)),
        Some(Token::Ident { name, quoted: false })
            if words.iter().any(|word| name.eq_ignore_ascii_case(word))
    )
}

/// `PRAGMA show_tables`, and DuckDB takes the other statements wherever it takes a query (`INSERT INTO t SHOW`,
/// `(DESC) UNION ALL SHOW`). It reserves the words, so anything but a field, an alias and the
/// `DESC` of an `ORDER BY` is one.
fn shows_the_duckdb_catalog(tokens: &[Token], index: usize) -> bool {
    if index == 0 && is_word(tokens, Some(0), &["pragma"]) {
        return true;
    }
    let desc = is_word(tokens, Some(index), &["desc"]);
    if !desc && !is_word(tokens, Some(index), &["show", "describe", "summarize"]) {
        return false;
    }
    match tokens.get(index + 1) {
        // The database takes quoted names and strings here too.
        Some(Token::Ident { name, .. } | Token::Str(name))
            if SHOW_CATALOG
                .iter()
                .chain(&["variables"])
                .any(|word| name.eq_ignore_ascii_case(word)) =>
        {
            return true;
        }
        None | Some(Token::Punct(')' | ';')) => {}
        Some(_) if is_word(tokens, Some(index + 1), SET_OPERATORS) => {}
        // The statement on a table or a query, or the next word after an alias or `DESC`.
        Some(_) => return false,
    }
    let before = index.checked_sub(1);
    if before.is_some_and(|i| tokens[i] == Token::Punct('.')) {
        return false;
    }
    if is_word(tokens, before, &["as"]) {
        // `CREATE TABLE t AS SHOW`, unlike `SELECT 1 AS show`.
        let start = tokens[..index]
            .iter()
            .rposition(|t| *t == Token::Punct(';'))
            .map_or(0, |i| i + 1);
        let has = |words: &[&str]| (start..index).any(|i| is_word(tokens, Some(i), words));
        return has(&["create", "prepare"]) && !has(&["from", "select"]);
    }
    !(desc && is_ordered(tokens, index))
}

/// Whether the token at `index` follows an `ORDER BY` in its own query.
fn is_ordered(tokens: &[Token], index: usize) -> bool {
    let mut depth = 0;
    for i in (0..index).rev() {
        match tokens[i] {
            Token::Punct(')' | ']' | '}') => depth += 1,
            Token::Punct('(' | '[' | '{') if depth == 0 => return false,
            Token::Punct('(' | '[' | '{') => depth -= 1,
            Token::Punct(';') => return false,
            _ if depth > 0 => {}
            _ if is_word(tokens, Some(i), SET_OPERATORS) => return false,
            _ if is_word(tokens, Some(i), &["order"]) && is_word(tokens, Some(i + 1), &["by"]) => {
                return true;
            }
            _ => {}
        }
    }
    false
}

/// `MRSM{...}` config references.
pub(super) fn check_config_reference(sql: &str, phrasing: Phrasing) -> Result<(), SqlError> {
    if sql.contains("MRSM{") {
        return Err(SqlError::forbidden(format!(
            "Refusing {} with an `MRSM{{...}}` config reference: it would read the \
             server's configuration (connector credentials included) when the pipe syncs. Ask an \
             administrator to set it.",
            phrasing.subject
        )));
    }
    Ok(())
}

/// The tables of hidden pipes (identifier chains and string literals) and, while there are any,
/// the catalog, under every reading.
pub(super) fn check_hidden_tables(
    readings: &Readings,
    hidden: &HiddenTables,
    phrasing: Phrasing,
) -> Result<(), SqlError> {
    for tokens in readings.tokens() {
        let chains = identifier_chains(tokens, |name| hidden.normalize_identifier(name));
        for part in chains.iter().flatten() {
            if hidden.table(part).is_some() {
                return Err(SqlError::forbidden(format!(
                    "Refusing {} that names '{part}': it is the table of a pipe \
                     you cannot see.",
                    phrasing.subject
                )));
            }
        }
        for token in tokens {
            if let Token::Str(raw) = token {
                let literal = plain_spaces(&raw.to_lowercase());
                let word = || hidden.names.iter().find(|h| contains_word(&literal, h));
                if let Some(name) = hidden.table(&literal).or_else(word) {
                    return Err(SqlError::forbidden(format!(
                        "Refusing {} that names '{name}' in a string: it is the table of \
                         a pipe you cannot see.",
                        phrasing.subject
                    )));
                }
            }
        }
        if hidden.is_empty() {
            continue;
        }
        if shows_the_catalog(tokens, hidden.flavor.as_deref()) {
            return Err(SqlError::forbidden(format!(
                "Refusing {} that lists the database's tables or columns while this instance has \
                 pipes you cannot see.",
                phrasing.subject
            )));
        }
        // SQLite and DuckDB read the table that a string names.
        let strings = tokens.iter().filter_map(|token| match token {
            Token::Str(text) => Some(vec![text.trim().to_ascii_lowercase()]),
            _ => None,
        });
        for chain in chains.iter().cloned().chain(strings) {
            // The schema may follow its database: `postgres.information_schema.tables`.
            let schemas = &chain[..chain.len() - 1];
            if let Some(name) = chain
                .iter()
                .find(|part| is_catalog_name(part, hidden.flavor.as_deref()))
                .or_else(|| schemas.iter().find(|part| is_catalog_schema(part)))
            {
                return Err(SqlError::forbidden(format!(
                    "Refusing {} that reads the database's catalog ('{name}') \
                     while this instance has pipes you cannot see.",
                    phrasing.subject
                )));
            }
        }
    }
    Ok(())
}

/// The source broker's pure-function allowlist and `FROM 'file'` / `JOIN 'file'` refusal, under
/// every reading.
pub(super) fn check_source_broker(readings: &Readings) -> Result<(), SqlError> {
    for tokens in readings.tokens() {
        for (index, token) in tokens.iter().enumerate() {
            let Token::Ident { name, .. } = token else {
                continue;
            };
            let lower = name.to_ascii_lowercase();
            if matches!(tokens.get(index + 1), Some(Token::Punct('(')))
                && (!SOURCE_BROKER_PURE_FUNCTIONS.contains(&lower.as_str())
                    || matches!(
                        index.checked_sub(1).and_then(|i| tokens.get(i)),
                        Some(Token::Punct('.'))
                    ))
            {
                return Err(SqlError::forbidden(
                    "The source broker does not allow this SQL function or table function.",
                ));
            }
            if matches!(lower.as_str(), "from" | "join")
                && matches!(tokens.get(index + 1), Some(Token::Str(_)))
            {
                return Err(SqlError::forbidden(
                    "The source broker does not read file paths as SQL tables.",
                ));
            }
        }
    }
    Ok(())
}
