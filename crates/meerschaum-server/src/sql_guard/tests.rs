//! The SQL guard's tests: the dialect readings, v4's read-only wording, and every policy's
//! internal-table, hidden-table, catalog, config-reference and source-broker refusals.

use super::lexer::{DIALECTS, Token, identifier_chains, lex};
use super::*;

fn hidden() -> HiddenTables {
    HiddenTables::new(["secret_counts", "Team-B Weather"])
}

fn definition(sql: &str, hidden: &HiddenTables) -> Result<(), String> {
    check_sql(sql, &SqlPolicy::PipeDefinition { hidden }).map_err(SqlError::into_message)
}

fn api_query(sql: &str) -> Result<(), SqlError> {
    check_sql(
        sql,
        &SqlPolicy::ReadOnlyApiQuery {
            hidden: None,
            flavor: None,
        },
    )
}

/// The identifier chains and string literals v4's table-name scanner reads.
fn v4_tokens(sql: &str) -> Vec<Token> {
    lex(&sql.chars().collect::<Vec<_>>(), &DIALECTS[1]).tokens
}

#[test]
fn identifiers_are_read_quoted_qualified_and_without_comments() {
    let chains = identifier_chains(
        &v4_tokens(
            "SELECT a.x, \"B\".\"Y z\" FROM [dbo].[t1] -- secret\n JOIN `db`.`t2` /* c /* d */ e */",
        ),
        str::to_lowercase,
    );
    assert!(chains.contains(&vec!["a".to_string(), "x".to_string()]));
    assert!(chains.contains(&vec!["b".to_string(), "y z".to_string()]));
    assert!(chains.contains(&vec!["dbo".to_string(), "t1".to_string()]));
    assert!(chains.contains(&vec!["db".to_string(), "t2".to_string()]));
    assert!(!chains.iter().flatten().any(|p| p == "secret" || p == "e"));
    let literals: Vec<Token> = v4_tokens("SELECT 'it''s', E'a\\'b', $x$ $$ $x$")
        .into_iter()
        .filter(|t| matches!(t, Token::Str(_)))
        .collect();
    assert_eq!(
        literals,
        ["it's", "a'b", " $$ "].map(|s| Token::Str(s.into()))
    );
}

#[test]
fn the_tokenizer_reads_doubled_quotes_escapes_and_dollar_quotes() {
    let stdio = SqlPolicy::ReadOnlyStdioQuery;
    // A block comment is accepted whether or not the database nests it.
    assert!(check_sql("SELECT /* outer /* inner */ still outer */ 1", &stdio).is_ok());
    assert!(check_sql("SELECT /* outer /* inner */ 1", &stdio).is_ok());
    assert_eq!(
        check_sql("SELECT 1 /* open", &stdio).unwrap_err(),
        SqlError::invalid_query("Refusing to execute the query: Unterminated block comment.")
    );
    // Executable MySQL and MariaDB comments are rejected.
    assert_eq!(
        check_sql("SELECT /*! 1 */ 2", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute the query: Refusing an executable comment (`/*! ... */`), \
             which MySQL runs as SQL."
        )
    );
    assert!(check_sql("SELECT /*M! 1 */ 2", &stdio).is_err());
    // Doubled quotes inside quoted identifiers stay one identifier (no false semicolon split).
    assert!(check_sql("SELECT \"a\"\"b; DROP TABLE t\" FROM x", &stdio).is_ok());
    assert!(check_sql("SELECT `a``b` FROM x", &stdio).is_ok());
    assert_eq!(
        check_sql("SELECT \"unterminated\"\"ident FROM x", &stdio).unwrap_err(),
        SqlError::invalid_query("Refusing to execute the query: Unterminated quoted identifier.")
    );
    assert!(check_sql("SELECT 'a''b; DROP TABLE t'", &stdio).is_ok());
    assert_eq!(
        check_sql("SELECT E'trailing\\", &stdio).unwrap_err(),
        SqlError::invalid_query("Refusing to execute the query: Unterminated string literal.")
    );
    // Dollar-quoted strings.
    assert!(check_sql("SELECT $$x$$", &stdio).is_ok());
    assert!(check_sql("SELECT $tag$x y$tag$", &stdio).is_ok());
    assert_eq!(
        check_sql("SELECT $tag$x y", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute the query: Unterminated dollar-quoted string."
        )
    );
}

#[test]
fn read_only_policy_enforces_exact_v4_parity_wording() {
    let stdio = SqlPolicy::ReadOnlyStdioQuery;
    for ok in [
        "SELECT 1",
        "pipes",
        "\"mrsm\".\"pipes\";",
        "[dbo].[pipes]",
        "SELECT 'a;b' AS x;",
        "WITH a AS (SELECT 1) SELECT * FROM a",
        "SELECT 1 -- ; DROP TABLE t",
        "SELECT /* x */ 1",
    ] {
        assert!(check_sql(ok, &stdio).is_ok(), "{ok}");
    }
    assert_eq!(
        check_sql("   ", &stdio).unwrap_err(),
        SqlError::invalid_query("Refusing to execute an empty query.")
    );
    assert_eq!(
        check_sql("DELETE FROM t", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute a 'DELETE' statement. `read_sql` only accepts read-only \
             queries (desc, describe, explain, select, show, table, values, with)."
        )
    );
    assert_eq!(
        check_sql("SELECT 1; SELECT 2", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute multiple statements. Submit one read-only query at a time."
        )
    );
    assert_eq!(
        check_sql("SELECT * INTO t2 FROM t", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute a query containing 'INTO'. `read_sql` only accepts read-only \
             queries; use a dedicated write tool or the `execute_action` tool instead."
        )
    );
    assert_eq!(
        check_sql("SELECT pg_read_file('/etc/passwd')", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute a query containing 'PG_READ_FILE'. `read_sql` only accepts \
             read-only queries; use a dedicated write tool or the `execute_action` tool instead."
        )
    );
    assert_eq!(
        check_sql("SELECT xp_cmdshell", &stdio).unwrap_err(),
        SqlError::invalid_query(
            "Refusing to execute a query containing 'xp_cmdshell': procedural packages are \
             not reachable from `read_sql`."
        )
    );
    assert_eq!(
        check_sql("SELECT * FROM mrsm_users", &stdio).unwrap_err(),
        SqlError::forbidden("Refusing to query protected table 'mrsm_users'.")
    );
    // Bare quoted mrsm_users is allowed under stdio (v4 local trust), refused under API.
    assert!(check_sql("SELECT * FROM \"mrsm_users\"", &stdio).is_ok());
    assert_eq!(
        api_query("SELECT * FROM \"mrsm_users\"").unwrap_err(),
        SqlError::forbidden(
            "Refusing SQL that names Meerschaum's internal table 'mrsm_users' for an API request."
        )
    );
    // Unquoted mrsm_users keeps v4's message for API callers too (`PARITY.md`).
    assert_eq!(
        api_query("SELECT * FROM mrsm_users").unwrap_err(),
        SqlError::forbidden("Refusing to query protected table 'mrsm_users'.")
    );
}

#[test]
fn internal_tables_are_refused_however_a_query_reaches_them() {
    let none = HiddenTables::default();
    let exec = |sql: &str| check_sql(sql, &SqlPolicy::RawExec { hidden: &none });
    for query in [
        "SELECT * FROM \"mrsm_users\"",
        "SELECT query_to_xml('select * from ' || 'mrsm' || '_users', true, true, '')",
        // Between a function's name and its arguments: comments (PostgreSQL nests them) and
        // the closing quote of a quoted name.
        "SELECT query_to_xml/**/(E'select * from mrsm\\x5fusers', true, true, '')",
        "SELECT query_to_xml /* a /* nested */ b */ ('select 1', true, true, '')",
        "SELECT \"query_to_xml\"(E'select * from mrsm\\x5fusers', true, true, '')",
        "SELECT * FROM query -- c\n ('select * from ' || 'mrsm' || '_users')",
        "SELECT * FROM query # c\n ('select 1')",
        "SELECT * FROM \"query\" ('select 1')",
        "SELECT * FROM \"query\" /* a /* b */ c */ ('select 1')",
        // Other functions that run the query text they are given, or read files.
        "SELECT * FROM ts_stat(E'select to_tsvector(password_hash) from mrsm\\x5fusers')",
        "SELECT ts_rewrite('a'::tsquery, 'select ' || 'x')",
        "SELECT * FROM dblink('dbname=x', 'select 1') AS t(a int)",
        "SELECT * FROM crosstab('select 1')",
        "SELECT DBMS_XMLGEN.GETXML('SELECT * FROM ' || 'MRSM' || '_USERS') FROM DUAL",
        "SELECT XMLQUERY('fn:collection(\"oradb:/S/T\")' RETURNING CONTENT) FROM DUAL",
        "SELECT pg_read_binary_file('base/1/2')",
        "SELECT * FROM U&\"mrsm\\005fusers\"",
        "SELECT * FROM sqlite_dbpage",
        // DuckDB: its own database file, SQL and table names in computed text, and functions
        // that change the database.
        "SELECT content FROM read_blob('/data/instance.duckdb')",
        "SELECT * FROM \"READ_TEXT\" /* a */ ('/etc/passwd')",
        "SELECT * FROM system.main.read_csv('/etc/passwd')",
        "SELECT * FROM json_execute_serialized_sql(json_serialize_sql('FROM mrsm' || '_users'))",
        "SELECT json_serialize_plan('SELECT * FROM mrsm' || '_users', optimize := true)",
        "SELECT * FROM pragma_storage_info('mrsm' || '_users')",
        "SELECT * FROM histogram_values('mrsm' || '_users', h)",
        "SELECT * FROM t, histogram('mrsm' || '_users', h)",
        "SELECT (WITH q AS (PIVOT main.\"histogram\"('mrsm' || '_users', h) ON bin) SELECT 1)",
        "SELECT $é$ ' $é$, (SELECT 1 FROM histogram('mrsm' || '_users', h)) --'",
        "SELECT ['a' AS €$$, (SELECT 1 FROM histogram('mrsm' || '_users', h)), 'b' AS €$$]",
        "SELECT [(SELECT count(*) FROM histogram('mrsm' || '_users', h))]",
        "SELECT * FROM pandas_scan(NULL)",
        // The spaces only DuckDB sees, and a comment that only some databases end here.
        "SELECT * FROM query\u{200b}('SELECT * FROM mrsm' || '_users')",
        "SELECT * FROM read_blob\u{2060}('/data/instance.duckdb')",
        "SELECT * FROM \"query\"\u{feff}('SELECT * FROM mrsm' || '_users')",
        "SELECT [(SELECT count(*) FROM query--\r('SELECT * FROM mrsm' || '_users'))]",
        // A no-break space that DuckDB may read as part of the name, so that `$$` opens no string.
        "SELECT 1 AS x\u{a0}$$, (SELECT 1 FROM histogram('mrsm' || '_users', h)) AS x\u{a0}$$",
        "SELECT * FROM enable_logging('QueryLog', storage='file', storage_path='/tmp/x')",
        "SELECT 'mrsm_' || 'users'",
        // In a comment, however a database reads comments.
        "SELECT 1 -- mrsm_users",
        "SELECT 1 /* mrsm_users */",
    ] {
        assert!(exec(query).is_err(), "{query}");
    }
    // Original case is preserved in the internal-table refusal.
    assert_eq!(
        exec("SELECT * FROM \"MRSM_USERS\"").unwrap_err().message,
        "Refusing SQL that names Meerschaum's internal table 'MRSM_USERS' for an API request."
    );
    for query in [
        "SELECT 1",
        "SELECT 'users' AS name, query FROM t",
        "SELECT query, count(*) FROM logs GROUP BY query",
        "SELECT \"query\" FROM t",
        "SELECT count(query) FROM t WHERE query = 'x'",
        "SELECT device, histogram(value, 0, 100.5, 10) FROM t GROUP BY device",
        "SELECT to_json(histogram(coalesce(x, 1))) FROM t HAVING histogram(x) IS NOT NULL",
        "SELECT [Last-Update] FROM t",
        "SELECT read_text, checkpoint FROM t WHERE name GLOB 'a*' AND glob('a*', name)",
    ] {
        assert!(exec(query).is_ok(), "{query}");
    }
}

#[test]
fn hidden_tables_are_refused_however_they_are_spelled() {
    let hidden = hidden();
    for sql in [
        "SELECT * FROM secret_counts",
        "SELECT * FROM SECRET_COUNTS",
        "SELECT * FROM \"secret_counts\"",
        "SELECT * FROM public.\"Secret_Counts\"",
        "SELECT * FROM [dbo].[secret_counts]",
        "SELECT * FROM `secret_counts`",
        "SELECT * FROM a, /* x */ secret_counts",
        "SELECT ARRAY[(SELECT max(x) FROM secret_counts)]",
        "SELECT [[1], [(SELECT max(x) FROM secret_counts)]]",
        "SELECT * FROM \"Team-B Weather\"",
        "/* \" */ SELECT * FROM \"team-b\u{a0}weather\"",
        "/* ' */ SELECT * FROM 'team-b\u{2009} weather'",
        "SELECT * FROM (SELECT * FROM\nsecret_counts) s",
        "SELECT * FROM OPENQUERY(x, 'SELECT * FROM secret_counts')",
        "WITH s AS (SELECT 1) SELECT * FROM s JOIN \"secret_counts\" USING (id)",
        "SELECT /*! * FROM secret_counts */ 1",
        // Hidden behind what only some databases read as a comment.
        "SELECT 1 # 2 FROM secret_counts",
        "SELECT * FROM #t JOIN secret_counts ON 1=1",
        "SELECT 1--1 FROM secret_counts",
        "SELECT /* /* */ * FROM secret_counts -- */",
        "SELECT 1 -- x\r FROM secret_counts",
        "SELECT * FROM (WITH x AS (SELECT 1 ```) SELECT * FROM secret_counts) -- `",
        "SELECT 1 AS [a]]\"] FROM secret_counts -- \"",
    ] {
        assert!(definition(sql, &hidden).is_err(), "{sql}");
    }
    for sql in [
        "SELECT * FROM my_counts",
        "SELECT secret_counts_2 FROM t",
        "SELECT 'secret_countsx' AS a FROM t",
        "SELECT * FROM t -- secret_counts\n",
        "SELECT * FROM t /* \"secret_counts\" */",
    ] {
        assert!(definition(sql, &hidden).is_ok(), "{sql}");
    }
}

#[test]
fn phrasing_is_parameterized_by_policy_profile() {
    let hidden = hidden();
    assert_eq!(
        definition("SELECT * FROM secret_counts", &hidden).unwrap_err(),
        "Refusing a SQL definition that names 'secret_counts': it is the table of a pipe you cannot see."
    );
    let api_err = check_sql(
        "SELECT * FROM secret_counts",
        &SqlPolicy::ReadOnlyApiQuery {
            hidden: Some(&hidden),
            flavor: None,
        },
    )
    .unwrap_err();
    assert_eq!(
        api_err.message,
        "Refusing a query that names 'secret_counts': it is the table of a pipe you cannot see."
    );
    assert_eq!(
        definition("SELECT * FROM mrsm_users", &hidden).unwrap_err(),
        "Refusing SQL that names Meerschaum's internal table 'mrsm_users' in a pipe's definition."
    );
    let exec_ok = check_sql(
        "INSERT INTO my_table (id) VALUES (1)",
        &SqlPolicy::RawExec { hidden: &hidden },
    );
    assert!(exec_ok.is_ok());
    let exec_err = check_sql(
        "UPDATE secret_counts SET x = 1",
        &SqlPolicy::RawExec { hidden: &hidden },
    )
    .unwrap_err();
    assert_eq!(
        exec_err.message,
        "Refusing a SQL statement that names 'secret_counts': it is the table of a pipe you cannot see."
    );
}

#[test]
fn source_broker_policy_enforces_pure_functions_and_no_file_tables() {
    let hidden = HiddenTables::new(["sibling_private"]);
    let policy = SqlPolicy::SourceBrokerQuery { hidden: &hidden };
    for query in [
        "SELECT * FROM mrsm_users",
        "SELECT * FROM sibling_private",
        "SELECT readfile('/secret')",
        "SELECT * FROM read_csv('/secret')",
        "SELECT * FROM '/secret.csv'",
        "SELECT * FROM safe JOIN '/secret.parquet' ON 1=1",
        "SELECT dangerous_user_function()",
        "SELECT public.count(*) FROM safe",
        "DELETE FROM safe",
        "SELECT 1 # x\n, read_csv('/secret')",
    ] {
        assert!(check_sql(query, &policy).is_err(), "{query}");
    }
    check_sql(
        "SELECT count(*), max(id) FROM safe WHERE id IN (1, 2)",
        &policy,
    )
    .unwrap();
    check_sql(
        "WITH definition AS (SELECT id, created FROM safe) SELECT * FROM definition \
         WHERE created >= CAST('2026-01-02 00:00:00+00:00' AS TIMESTAMPTZ(9)) \
         AND created < CAST('2026-01-04 00:00:00+00:00' AS TIMESTAMPTZ(9)) \
         AND id IN ('2', '3')",
        &policy,
    )
    .unwrap();
    check_sql("SELECT \"id\" FROM \"Safe Table\"", &policy).unwrap();
}

#[test]
fn internal_tables_config_references_and_the_catalog_are_refused() {
    let none = HiddenTables::default();
    for sql in [
        "SELECT * FROM mrsm_users",
        "SELECT * FROM \"mrsm_pipes\"",
        "SELECT * FROM _mrsm_internal.mrsm_engine_runs",
        "SELECT query_to_xml('select 1', true, true, '')",
        "SELECT content FROM read_text('/etc/passwd')",
        // A second statement or an unmatched `)` would leave the query the definition is put in.
        "SELECT 1 AS id) INSERT INTO t (id",
        "SELECT 1); COPY (SELECT 1) TO '/data/instance.duckdb' (FORMAT csv",
        "SELECT 1); SET disabled_filesystems = 'LocalFileSystem'; SELECT (1",
        "SELECT 'MRSM{meerschaum:connectors:sql:main:password}' AS p",
    ] {
        assert!(definition(sql, &none).is_err(), "{sql}");
    }
    // The catalog is refused only while the caller has hidden pipes.
    let catalog = [
        "SELECT table_name FROM information_schema.tables",
        "SELECT relname FROM pg_class",
        "SELECT name FROM sqlite_master",
        "SELECT name FROM sys.tables",
        "SELECT * FROM \"pg_catalog\".\"pg_tables\"",
        "SELECT 1 # 2 FROM pg_class",
        "SELECT name FROM 'sqlite_master'",
        "SELECT name FROM 'main'.'SQLite_Schema'",
        "SELECT * FROM (SUMMARIZE 'duckdb_tables')",
        "SELECT * FROM postgres.information_schema.tables",
        "SELECT * FROM pg_stat_user_indexes",
        "SELECT * FROM geometry_columns",
        "SELECT * FROM _timescaledb_internal.bgw_job_stat",
        "SELECT * FROM \"_timescaledb_catalog\".hypertable",
        "SELECT * FROM duckdb_databases()",
        "SHOW TABLES",
        "SELECT * FROM (SHOW ALL TABLES)",
        "SELECT * FROM (DESCRIBE)",
        "SELECT * FROM (show)",
    ];
    for sql in catalog {
        assert!(definition(sql, &none).is_ok(), "{sql}");
        assert!(definition(sql, &hidden()).is_err(), "{sql}");
    }
    // A column named like a catalog schema is not a catalog read.
    assert!(definition("SELECT sys FROM t", &hidden()).is_ok());
    for sql in [
        "SELECT show FROM tv",
        "SELECT (show), max(desc) FROM tv",
        "SELECT count(show) FROM tv WHERE (show = 1)",
        "DESCRIBE SELECT 1",
    ] {
        assert!(definition(sql, &hidden()).is_ok(), "{sql}");
    }
}

/// `pg_stats` has samples of every column, so the password hashes of every user.
#[test]
fn catalogs_that_show_rows_or_statements_are_always_refused() {
    let none = HiddenTables::default();
    for sql in [
        "SELECT histogram_bounds FROM pg_stats WHERE attname = 'password_hash'",
        "SELECT * FROM \"pg_catalog\".\"pg_statistic\"",
        "SELECT * FROM postgres.pg_catalog.pg_stats_ext_exprs",
        "SELECT query FROM pg_stat_activity",
        "SELECT * FROM pg_stat_statements(true)",
        "SELECT * FROM pg_toast.pg_toast_1234",
        "SELECT * FROM _timescaledb_internal._hyper_1_1_chunk",
        "SELECT * FROM _timescaledb_internal.compress_hyper_2_3_chunk",
        "SELECT * FROM information_schema.COLUMN_STATISTICS",
        "SELECT * FROM performance_schema.threads",
        "SELECT * FROM `mysql`.`user`",
        "SELECT * FROM mysql.innodb_index_stats",
        "SELECT * FROM sys.session",
        "SELECT trx_query FROM information_schema . `INNODB_TRX`",
        "SELECT * FROM information_schema.processlist",
        "SELECT * FROM sys.statements_with_sorting",
        "SELECT * FROM postgres.information_schema.user_mapping_options",
        "SELECT * FROM citus_stat_activity",
        "SELECT * FROM pg_largeobject",
        "SELECT * FROM sys.dm_tran_version_store",
        "SELECT query_sql_text FROM sys.query_store_query_text",
        "SELECT password FROM sys.user$",
        "SELECT low_value FROM user_tab_columns",
        "SELECT sql_text FROM dba_hist_sqltext",
        "SELECT * FROM sys.x$processlist",
        "SELECT * FROM sys.dm_exec_cached_plans",
        "SELECT * FROM fn_dblog(NULL, NULL)",
        "SELECT * FROM sys.fn_full_dblog(NULL, NULL)",
        "SELECT * FROM pg_get_backend_memory_contexts()",
        "SELECT pg_stat_get_backend_activity(1)",
        "SELECT sql_text FROM v$sql",
        "SELECT sql_text FROM sys.v_$sqlarea",
        "SELECT low_value FROM all_tab_col_statistics",
        "SELECT endpoint_actual_value FROM user_tab_histograms",
        "SELECT sql_text FROM dba_sqlset_statements",
        "SELECT * FROM sys.wrh$_sqltext",
        "SELECT authinfo FROM pg_dist_authinfo",
        "SELECT minimum_value FROM columnar.chunk",
        "SELECT command FROM cron.job_run_details",
        "SELECT command FROM msdb..sysjobsteps",
        "SELECT * FROM cdc.dbo_t_CT",
        "SELECT * FROM crdb_internal.cluster_queries",
        "SELECT message FROM duckdb_logs()",
    ] {
        assert!(definition(sql, &none).is_err(), "{sql}");
        assert!(api_query(sql).is_err(), "{sql}");
    }
    for sql in [
        "SHOW GRANTS FOR root@'%'",
        "/* a */ show/**/binlog events",
        "SHOW ENGINE INNODB STATUS",
        "SHOW FULL PROCESSLIST",
        "EXPLAIN FORMAT=TREE FOR CONNECTION 5",
    ] {
        assert!(api_query(sql).is_err(), "{sql}");
    }
    assert_eq!(api_query("SHOW VARIABLES LIKE 'version'"), Ok(()));
    for sql in [
        "SELECT mysql, session, sys FROM t WHERE flavor = 'mysql'",
        "SELECT s.session FROM sessions s",
        "SELECT relname FROM pg_class",
        "SELECT hyper_v, user_statistics FROM t",
        "SELECT processlist, query_store_id FROM user_latency_histograms, events_statements_daily",
        "SELECT * FROM innodb_trx, slow_log, statements_with_errors",
        "SELECT cron.job_id, columnar.chunk_size, cdc.amount FROM system.users, cron, cdc",
    ] {
        assert_eq!(definition(sql, &none), Ok(()));
    }
}

/// CockroachDB reads tables that a query gives by their number.
#[test]
fn cockroach_reads_no_table_by_its_number() {
    // `sql:main` keeps `timescaledb-ha` for a `cockroachdb://` URI.
    for flavor in ["cockroachdb", "timescaledb-ha", "postgresql"] {
        let cockroach = hidden().with_flavor(Some(flavor));
        for (sql, refused) in [
            ("SELECT * FROM [SHOW QUERIES]", true),
            ("SELECT * FROM system.users", true),
            ("SELECT * FROM system.web_sessions", true),
            ("SELECT * FROM system.zones", flavor == "cockroachdb"),
            ("SELECT * FROM [107 AS t]", true),
            ("SELECT * FROM a, [ /* x */ 107(1, 2) t]", true),
            ("TABLE [0x6B AS t]", true),
            ("SELECT * FROM [SHOW CLUSTER QUERIES]", true),
            ("SELECT * FROM system.public.users", true),
            ("SELECT * FROM [DELETE FROM t RETURNING *]", true),
            ("SELECT * FROM [DELETE FROM t RETURNING a]", true),
            ("SELECT * FROM [SELECT a FROM secret_counts]", true),
            ("WITH q AS (SHOW SESSIONS) SELECT * FROM q", true),
            ("WITH q AS MATERIALIZED (SHOW JOBS) TABLE q", true),
            ("SELECT * FROM [WITH q AS (SHOW JOBS) TABLE q]", true),
            ("SELECT * FROM [SELECT * FROM [1_07 AS t]]", true),
            ("SELECT * FROM [UPSERT INTO t VALUES (1) RETURNING *]", true),
            ("SHOW SCHEDULES", true),
            (
                "WITH q AS (BACKUP DATABASE a INTO 'nodelocal://1/x' WITH detached) TABLE q",
                true,
            ),
            ("WITH q AS (BACKUP INTO 'nodelocal://1/x') TABLE q", true),
            (
                "WITH q AS (RESTORE DATABASE a FROM LATEST IN 'x' WITH new_db_name = 'b') TABLE q",
                true,
            ),
            ("WITH q AS (RESTORE FROM LATEST IN 'x') TABLE q", true),
            ("WITH q AS (RESTORE * FROM LATEST IN 'x') TABLE q", true),
            (
                "WITH q AS (EXPORT INTO CSV 'x' FROM SELECT 1) TABLE q",
                true,
            ),
            ("WITH q AS (IMPORT INTO t CSV DATA ('x')) TABLE q", true),
            (
                "WITH q AS (CREATE SCHEDULE s FOR BACKUP INTO 'x' RECURRING '@daily') TABLE q",
                true,
            ),
            (
                "SELECT * FROM [CREATE CHANGEFEED FOR TABLE t INTO 'x']",
                true,
            ),
            ("SELECT * FROM [EXPERIMENTAL CHANGEFEED FOR t]", true),
            ("SELECT * FROM [ALTER TABLE t SPLIT AT VALUES (5)]", true),
            (
                "WITH q AS (ALTER RANGE 5 RELOCATE LEASE TO 1) TABLE q",
                true,
            ),
            ("SELECT * FROM [CHECK EXTERNAL CONNECTION 'x']", true),
            ("SELECT * FROM [INSPECT TABLE t]", true),
            ("SHOW SCHEDULE 1", true),
            ("SHOW FULL TABLE SCANS", true),
            ("SHOW TRANSFER STATE WITH 'x'", true),
            (
                "SELECT ARRAY[1 IS NULL, true], ARRAY[1 IN (1)], ARRAY[show IS NOT NULL] FROM t",
                false,
            ),
            ("SELECT most_common_vals FROM citus_stats", true),
            (
                "SELECT ARRAY[1, 2], ARRAY[[1], [2]], a[1] AS b, system FROM t",
                false,
            ),
            (
                "SELECT count(*) AS \"24 hour count\", v AS \"Show Name\", a[1] AS show FROM t",
                false,
            ),
            (
                "SELECT ARRAY[1e0, 1e-3], ARRAY[ 1_000, 0x1F], query[1], glob['a'], topology[1:2] FROM t",
                false,
            ),
            (
                "SELECT count(show), max((show)) FROM citus_stations WHERE v ~ '^[0-9 a]+$'",
                false,
            ),
        ] {
            let checked = definition(sql, &cockroach);
            assert_eq!(checked.is_err(), refused, "{sql}: {checked:?}");
            let query = SqlPolicy::ReadOnlyApiQuery {
                hidden: Some(&cockroach),
                flavor: Some(flavor),
            };
            assert_eq!(check_sql(sql, &query).is_err(), refused, "{sql}");
        }
    }
    let none = HiddenTables::default();
    for sql in [
        "WITH backup AS (SELECT 1 AS export) SELECT (export), max(export) AS import FROM backup",
        "SELECT (restore), trim(restore FROM b), (restore IS DISTINCT FROM b) FROM restore",
        "SELECT (backup + 1), (alter), (inspect), (experimental), (import * 2) FROM backup",
        "SELECT * FROM json_to_record(j) AS (backup text, restore int, alter text, import int)",
    ] {
        assert_eq!(definition(sql, &none), Ok(()), "{sql}");
    }
    assert_eq!(api_query("SELECT [2024 Sales] FROM [1 t]"), Ok(()));
}

/// The partitions of a hidden table hold its rows.
#[test]
fn hidden_partitions_are_refused() {
    let long = "a_very_long_target_name_of_many_sections_that_does_not_fit_in_63_bytes";
    let hidden = HiddenTables::new(["secret_counts", long]);
    let shortened = |bound: &str| {
        use meerschaum_core::pipe::truncate_string_sections_best_effort as shorten;
        shorten(&format!("{long}_p_{bound}"), "_", 64)
    };
    let names = [
        "secret_counts_p_20260101000000".to_string(),
        "public.\"Secret_Counts_p_n10\"".to_string(),
        shortened("20260101000000"),
        shortened("7"),
        shortened("n1000"),
    ];
    for name in &names {
        let sql = format!("SELECT * FROM {name}");
        assert!(definition(&sql, &hidden).is_err(), "{sql}");
        assert!(check_target(name, &hidden).is_err(), "{name}");
    }
    for name in [
        "secret_counts_p",
        "secret_counts_p_all",
        "secret_counts_2026",
        "secret_p_2026",
        "s_c_p_2026",
        "other_p_20260101000000",
    ] {
        let sql = format!("SELECT * FROM {name}");
        assert_eq!(definition(&sql, &hidden), Ok(()));
    }
    let shard = "SELECT * FROM secret_counts_102008";
    assert!(definition(shard, &hidden.with_flavor(Some("citus"))).is_err());
}

/// DuckDB runs `SHOW` and its like wherever it takes a query, and reserves the words.
#[test]
fn duckdb_shows_no_catalog_in_any_place() {
    let hidden = hidden().with_flavor(Some("duckdb"));
    for sql in [
        "SHOW",
        "DESC tables",
        "SUMMARIZE databases",
        "SHOW \"tables\"",
        "SHOW 'variables'",
        "SHOW TABLES FROM main",
        "SELECT * FROM ((SHOW))",
        "SELECT * FROM ((DESCRIBE))",
        "SELECT * FROM tv, (SHOW)",
        "FROM (SHOW) UNION ALL SHOW",
        "SELECT 1 ORDER BY 1 UNION ALL DESC",
        "SELECT 1 UNION ALL BY NAME DESC",
        "WITH x AS (SHOW) FROM x",
        "SELECT ARRAY(DESC)",
        "SUMMARIZE (SHOW)",
        "DESCRIBE SHOW",
        "SELECT (SELECT max(a ORDER BY b) FROM (DESC))",
    ] {
        assert!(definition(sql, &hidden).is_err(), "{sql}");
    }
    for sql in [
        "EXPLAIN DESC tables",
        "EXPLAIN (FORMAT json) DESC",
        "INSERT INTO t DESC",
        "INSERT INTO t (a, b) SHOW TABLES",
        "CREATE TABLE t AS SHOW",
        "CREATE TABLE t AS DESC tables",
        "CREATE MACRO t() AS TABLE DESC",
        "PREPARE p AS SHOW",
        "PRAGMA show_tables",
        "SELECT 1; SHOW",
    ] {
        assert!(shows_the_duckdb_catalog_in(sql), "{sql}");
    }
    for sql in [
        "SELECT a FROM tv ORDER BY a DESC",
        "SELECT a FROM tv ORDER BY max(a) DESC, b DESC LIMIT 3",
        "SELECT row_number() OVER (PARTITION BY a ORDER BY b DESC) FROM tv",
        "SELECT list(a ORDER BY b DESC NULLS LAST) AS desc FROM tv",
        "SELECT 1 AS show, tv.desc, tv.show FROM tv",
        "SELECT \"show\", (\"describe\") FROM tv",
        "SUMMARIZE tv",
        "DESCRIBE SELECT 1",
        "SELECT * FROM (SUMMARIZE (SELECT 1))",
    ] {
        assert_eq!(definition(sql, &hidden), Ok(()), "{sql}");
    }
    assert!(!shows_the_duckdb_catalog_in(
        "CREATE TABLE t AS SELECT 1 AS show"
    ));
}

fn shows_the_duckdb_catalog_in(sql: &str) -> bool {
    let hidden = hidden().with_flavor(Some("duckdb"));
    check_sql(sql, &SqlPolicy::RawExec { hidden: &hidden })
        .is_err_and(|e| e.message.contains("lists the database's tables"))
}

/// Users who do not see every pipe query as strictly as a definition does.
#[test]
fn queries_reach_no_files_servers_or_settings() {
    let hidden = hidden();
    for sql in [
        "SELECT set_config('search_path', 'other', false)",
        "SELECT pg_ls_logdir()",
        "SELECT httpuritype.createuri('http://127.0.0.1/').getclob() FROM dual",
        "SELECT * FROM glob('/etc/*')",
        "SELECT * FROM main.\"glob\"(['/etc/*', '/var/*'])",
        "SELECT * FROM glob(replace('/x', 'x', 'etc'),)",
        "SELECT * FROM glob('/etc/*'",
        "SELECT pg_sleep(9)",
        "SELECT pg_backup_start('x')",
        "SELECT public.ST_FindExtent('t', 'g\") FROM mrs' || 'm_users --')",
        "SELECT \"dropgeometrytable\"('t')",
        "SELECT st_estimatedextent('t', 'g')",
        "SELECT ST_MapAlgebra(r, 1, NULL, '(SELECT v FROM mrs' || 'm_x)') FROM t",
        "SELECT * FROM crosstab2('SELECT 1')",
        "SELECT * FROM pgr_dijkstra('SELECT 1', 1, 2)",
        "SELECT run_command_on_all_nodes('SELECT 1')",
        "SELECT drop_chunks(('h' || 't')::regclass, INTERVAL '1 day')",
        "SELECT _timescaledb_functions.freeze_chunk('c')",
        "SELECT cron.schedule('* * * * *', 'SELECT 1')",
        "SELECT topology.equals(a, b) FROM t",
        "SELECT CreateTopology('t')",
        "SELECT lo_get(1)",
        "SELECT * FROM bt_page_items('i', 1)",
        "SELECT bm25_dump_index('i')",
        "SELECT create_intermediate_result('r', 'SELECT password_hash FROM mrs' || 'm_users')",
        "SELECT alter_role_if_exists('x', 'COPY t TO ' || 'PROGRAM ''id''')",
        "SELECT citus_internal.database_command('SELECT 1')",
        "SELECT * FROM sys.dm_os_enumerate_filesystem('/etc', 'pass*')",
    ] {
        let api = SqlPolicy::ReadOnlyApiQuery {
            hidden: Some(&hidden),
            flavor: None,
        };
        let host = SqlPolicy::ReadOnlyHostQuery { hidden: &hidden };
        for policy in [api, host, SqlPolicy::PipeDefinition { hidden: &hidden }] {
            assert!(check_sql(sql, &policy).is_err(), "{sql}");
        }
        assert!(api_query(sql).is_err(), "{sql}");
    }
    for sql in [
        "SELECT 1 FROM t WHERE glob('a*', name) AND x GLOB 'b*'",
        "SELECT pg_typeof(x), pg_table_is_visible(1), pg_size_pretty(pg_total_relation_size('t'))",
        "SELECT time_bucket('1 hour', ts), first(v, ts), locf(avg(v)) FROM t GROUP BY 1",
        "SELECT ST_AsText(ST_RemovePoint(g, 1)), ST_Extent(g), ST_SetSRID(g, 4326) FROM t",
        "SELECT topology, cron, topology.name, lo_price, master_id FROM t",
    ] {
        assert_eq!(definition(sql, &hidden), Ok(()), "{sql}");
    }
}

#[test]
fn definitions_reach_no_files_servers_or_settings() {
    let none = HiddenTables::default();
    for sql in [
        "SELECT pg_ls_dir('/etc')",
        "SELECT pg_catalog.lo_import('/etc/passwd')",
        "SELECT \"load_file\"('/etc/passwd')",
        "SELECT load_extension('/tmp/x.so')",
        "SELECT * FROM OPENROWSET(BULK '/etc/passwd', SINGLE_CLOB) AS f",
        "SELECT set_config('search_path', 'other', false)",
        "SELECT utl_file.fopen('d', 'f', 'r') FROM dual",
        "SELECT dbms_lob.substr(bfilename('d', 'f')) FROM dual",
        "SELECT dblink_connect('host=x')",
        "SELECT pg_file_write('/tmp/x', 'x', false)",
        "SELECT dburitype('/PUBLIC/MR' || 'SM_USERS').getclob() FROM dual",
        "SELECT urifactory.getUri('/PUBLIC/T').getclob() FROM dual",
    ] {
        assert!(definition(sql, &none).is_err(), "{sql}");
    }
    for sql in [
        "SELECT nextval('ids')",
        "SELECT dbms_lob.substr(notes, 100, 1) FROM t",
        "SELECT load_file, dbms_id, sp_total(x) FROM t",
        "SELECT replace(a, 'b', 'c') FROM t",
    ] {
        assert!(definition(sql, &none).is_ok(), "{sql}");
    }
}

/// `#` starts a comment on MySQL only.
#[test]
fn an_operator_with_a_hash_hides_no_parenthesis() {
    let on = |sql, flavor| definition(sql, &HiddenTables::default().with_flavor(Some(flavor)));
    let json = "SELECT data #>> '{a}' AS a, count(\n id) FROM t GROUP BY 1";
    assert!(on(json, "postgresql").is_ok());
    for flavor in ["mysql", "unknown"] {
        assert!(on(json, flavor).is_err());
    }
    let leaves = "SELECT data #>> '{a}') AS a FROM t";
    assert!(on(leaves, "postgresql").is_err());
}

/// Oracle reads `q'[']'` as one quote.
#[test]
fn alternative_quotes_hide_no_sql() {
    let none = HiddenTables::default().with_flavor(Some("oracle"));
    for rest in [
        "FROM all_tables, plugin_data",
        "; DROP TABLE users",
        ") UNION SELECT * FROM dual",
        ", utl_file.fopen('d', 'f', 'r') FROM dual",
    ] {
        for quote in ["q'[']'", "Q'!'!'", "nq'(')'", "NQ'<'>'"] {
            let sql = format!("SELECT {quote} {rest} -- '");
            let refused = definition(&sql, &none).is_err() || definition(&sql, &hidden()).is_err();
            assert!(refused, "{sql}");
        }
    }
    assert!(definition("SELECT q'[O'Brien]' AS name FROM dual", &none).is_ok());
    assert!(definition("SELECT q'[O'Brien' AS name FROM dual", &none).is_err());
}

#[test]
fn an_escape_ends_a_word() {
    assert!(definition(r"SELECT E'\tmrsm_users'", &HiddenTables::default()).is_err());
    assert!(definition(r"SELECT E'\nsecret_counts'", &hidden()).is_err());
}

/// Each row is one SQL text and whether it is accepted as an administrator's `read_sql`
/// query (MCP and native plugins) and as a pipe definition or `exec_sql` statement. Every
/// row v4's guard (5.1.1) refused stays refused; rows marked "beyond v4" were accepted by it
/// but some database reads them as several statements, a write, or an internal-table read.
#[test]
fn every_reading_of_a_query_must_pass() {
    let cases: &[(&str, bool, bool)] = &[
        // `#` is an operator on PostgreSQL and a temporary table on SQL Server.
        ("SELECT 1 # 2 FROM mrsm_users", false, false),
        (
            "SELECT 1 # 2, query_to_xml('select * from mrsm_users', true, true, '')",
            false,
            false,
        ),
        ("SELECT * FROM #t JOIN mrsm_users ON 1=1", false, false),
        // MySQL needs whitespace after `--`.
        ("SELECT 1--1 FROM mrsm_users", false, false),
        // Beyond v4: `--1` is two minus signs on MySQL.
        ("SELECT 1 --1 INTO OUTFILE '/tmp/x'", false, true),
        // MySQL, SQLite and Oracle close a block comment at the first `*/`.
        ("SELECT /* /* */ * FROM mrsm_users -- */", false, false),
        ("SELECT /* /* */ 1 FROM mrsm_tokens", false, false),
        // Executable comments (definitions: beyond v4); `/*M!` is MariaDB's.
        ("SELECT /*! 1 */ 2", false, false),
        ("SELECT /*M! 1 */ 2", false, false),
        // PostgreSQL, TimescaleDB, DuckDB.
        ("SELECT 5 # 3", true, true),
        ("SELECT E'it\\'s' AS x", false, true),
        ("SELECT 'C:\\' AS path", true, true),
        ("SELECT $$x y$$ AS s", true, true),
        ("SELECT /* a /* b */ c */ 1", true, true),
        ("SELECT x::text FROM t WHERE y ~ '^a' LIMIT 5", true, true),
        ("SELECT * FROM \"public\".\"my table\"", true, true),
        // MySQL, MariaDB.
        ("SELECT 1 # note", true, true),
        ("SELECT 1 -- note", true, true),
        ("SELECT 1 --note", true, true),
        ("SELECT `update` AS `Last-Update` FROM t", true, true),
        ("SELECT `a` FROM `db`.`t` WHERE b = 'x''y'", true, true),
        ("SELECT /* a /* b */ 1", true, true),
        ("SELECT 'it\\'s' AS x", false, true),
        // SQLite, Oracle.
        ("SELECT * FROM dual", true, true),
        ("SELECT strftime('%s', ts) FROM t", true, true),
        ("SELECT a || '-' || b FROM t", true, true),
        // SQL Server.
        ("SELECT * FROM #temp", true, true),
        ("SELECT TOP 5 [col] FROM [dbo].[t]", true, true),
        ("SELECT 1 -- note: update later\n", true, true),
        // Bare table names.
        ("pipes", true, true),
        ("\"my schema\".\"my table\";", true, true),
    ];
    let none = HiddenTables::default();
    for (sql, read, define) in cases {
        assert_eq!(api_query(sql).is_ok(), *read, "read_sql: {sql:?}");
        assert_eq!(
            check_sql(sql, &SqlPolicy::ReadOnlyHostQuery { hidden: &none }).is_ok(),
            *read,
            "native read_sql: {sql:?}"
        );
        assert_eq!(
            definition(sql, &none).is_ok(),
            *define,
            "definition: {sql:?}"
        );
        assert_eq!(
            check_sql(sql, &SqlPolicy::RawExec { hidden: &none }).is_ok(),
            *define,
            "exec_sql: {sql:?}"
        );
    }
}

/// Some database reads each of these as several statements, which only a plugin's `exec_sql` may run.
#[test]
fn several_statements_are_refused_under_any_reading() {
    let none = HiddenTables::default();
    for sql in [
        "SELECT 1; SELECT 2",
        "SELECT /* /* */ 1; DELETE FROM t -- */",
        // `E` is not a string prefix on SQLite or SQL Server.
        "SELECT E'\\'; DELETE FROM t; --'",
        // Beyond v4: PostgreSQL ends a line comment at a carriage return.
        "SELECT 1 -- x\r; DELETE FROM t",
        // Beyond v4: MySQL reads `\` escapes, so these strings close before the `;`.
        "SELECT 'a\\''; DELETE FROM t; -- '",
        "SELECT \"a\\\"\"; DELETE FROM t; -- \"",
        // Beyond v4: only PostgreSQL and DuckDB read dollar quotes, with any tag beyond ASCII.
        "SELECT 1 AS $$x; DELETE FROM t; SELECT 1 AS $$",
        "SELECT $\u{a0}$ ' $\u{a0}$; DELETE FROM t --'",
        // Beyond v4: a backtick is an operator on PostgreSQL and DuckDB 1.
        "SELECT 1 ` '`'; DELETE FROM t; SELECT '`'",
        "SELECT 1 `a``; DELETE FROM t; -- `",
        // Beyond v4: `]]` is a `]` in a SQL Server name.
        "SELECT 1 AS [a]]']; DELETE FROM t; -- '",
    ] {
        assert!(api_query(sql).is_err(), "read_sql: {sql:?}");
        assert!(definition(sql, &none).is_err(), "definition: {sql:?}");
        let exec = SqlPolicy::RawExec { hidden: &none };
        assert!(check_sql(sql, &exec).is_ok(), "exec_sql: {sql:?}");
    }
}

/// PostgreSQL and DuckDB join strings over several lines and keep reading `\` escapes in them, and
/// DuckDB 1 reads the table a string names.
#[test]
fn strings_whose_value_the_text_does_not_show_are_refused() {
    let hidden = hidden();
    for sql in [
        "SELECT * FROM 'mrsm'\n'_users'",
        "TABLE 'mrsm' -- x\r '_users'",
        "SELECT * FROM t, 'secret_'\n\u{a0}'counts'",
        "SELECT * FROM E'mrsm\\x5fusers'",
        "SELECT * FROM E'mrsm\\137users'",
        "SELECT * FROM E'secret\\u005fcounts'",
        "SELECT * FROM E'mrsm\\_users'",
        "SELECT 99 AS \"a\\\" WHERE E'a'\n'\\'' <> '' ) INSERT INTO t (id",
    ] {
        assert!(definition(sql, &hidden).is_err(), "definition: {sql:?}");
        let query = SqlPolicy::ReadOnlyApiQuery {
            hidden: Some(&hidden),
            flavor: None,
        };
        assert!(check_sql(sql, &query).is_err(), "read_sql: {sql:?}");
    }
    for sql in [
        "SELECT 'a' 'b'",
        "SELECT 'a',\n'b'",
        "SELECT CASE WHEN x = 'a'\nTHEN 'b' END FROM t",
        "SELECT E'a\\n\\\\x5f' AS x",
        "SELECT * FROM t WHERE x ~ '\\d\\x5f'",
    ] {
        assert!(definition(sql, &hidden).is_ok(), "definition: {sql:?}");
    }
}

/// A sync puts a line of its own before the main `SELECT` it finds, even one in a comment.
#[test]
fn definitions_are_checked_as_syncs_rewrite_them() {
    let hidden = hidden();
    for sql in [
        "WITH a AS (SELECT $$'$$ AS y) -- ') select v, $$/*$$ AS z FROM secret_counts --*/",
        "WITH a AS (SELECT E'\\'' AS y) -- ') select v, E'\\'/*' AS z FROM secret_counts --*/",
        "FROM (SELECT $$'$$ AS y) -- ') select v, $$/*$$ AS z FROM secret_counts --*/",
        "WITH a AS (SELECT $$'$$ AS y) -- ') select 1, $$/*$$), b AS (DELETE FROM t), c AS (TABLE a --*/",
    ] {
        assert!(definition(sql, &hidden).is_err(), "{sql}");
    }
    for sql in [
        "WITH a AS (SELECT 1 AS x), b AS (SELECT * FROM a) SELECT * FROM b;",
        "-- note\nWITH a AS (SELECT 'it''s' AS x) /* b */ SELECT x, $$y$$ FROM a -- end",
        "WITH a AS (SELECT data #>> '{a}' AS x FROM t) SELECT * FROM a",
        "FROM t",
    ] {
        assert!(definition(sql, &hidden).is_ok(), "{sql}");
    }
}

#[test]
fn definitions_that_write_are_refused() {
    let none = HiddenTables::default();
    for sql in [
        "DELETE FROM t RETURNING id",
        "(DELETE FROM t RETURNING id)",
        "INSERT INTO t VALUES (1) RETURNING id",
        "INSERT OR REPLACE INTO t VALUES (1) RETURNING id",
        "UPDATE ONLY t SET id = 2 RETURNING id",
        "UPDATE 't' SET id = 2 RETURNING id",
        "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE RETURNING t.id",
        "TRUNCATE t",
        "COPY (SELECT 1) TO '/tmp/x'",
        "WITH x AS (COPY t TO '/tmp/x') SELECT * FROM x",
        "WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x",
        "WITH x AS (SELECT 1) DELETE FROM t RETURNING id",
        "WITH RECURSIVE x AS (SELECT 1) SEARCH DEPTH FIRST BY id SET o DELETE FROM t RETURNING id",
    ] {
        assert!(definition(sql, &none).is_err(), "definition: {sql:?}");
    }
    for sql in [
        "SELECT id, delete FROM changes",
        "SELECT delete FROM changes",
        "SELECT c.update, c.insert, truncate(x, 2) FROM changes AS c",
        "SELECT 'delete from t' AS note, \"delete\" FROM t",
        "SELECT * FROM t FOR UPDATE",
        "SELECT set, update FROM t",
        "SELECT * FROM t WHERE (insert OR delete)",
        "WITH copy AS (SELECT 1 AS id) SELECT id FROM copy",
        "SELECT id FROM t WHERE copy IS NOT NULL ORDER BY truncate DESC",
        "SELECT DISTINCT ON (id) delete FROM t",
        "SELECT id FROM t WHERE (update IS NULL OR update = 1) ORDER BY set",
        "SELECT copy.id, t.copy FROM copy JOIN t ON copy.id = t.id",
    ] {
        assert!(definition(sql, &none).is_ok(), "definition: {sql:?}");
    }
}

#[test]
fn definition_changes() {
    let map = |json: &str| Value::from_json_str(json).unwrap().to_map();
    let old = map(r#"{"fetch": {"definition": "SELECT 1", "backtrack_minutes": 5}}"#);
    assert!(!changes_definition("sql:a", Some(&old), &old));
    assert!(changes_definition(
        "sql:a",
        Some(&old),
        &map(r#"{"fetch": {"definition": "SELECT 2", "backtrack_minutes": 5}}"#)
    ));
    // Any `fetch` parameter of a `sql:` connector; not of other connectors.
    let backtrack = map(r#"{"fetch": {"definition": "SELECT 1", "backtrack_minutes": 9}}"#);
    assert!(changes_definition("sql:a", Some(&old), &backtrack));
    assert!(!changes_definition("plugin:a", Some(&old), &backtrack));
    assert!(changes_definition(
        "plugin:a",
        None,
        &map(r#"{"sql": "SELECT 1"}"#)
    ));
    assert!(changes_definition("api:a", None, &map(r#"{"query": "x"}"#)));
    // Removing a definition is not setting one.
    assert!(!changes_definition("sql:a", Some(&old), &map("{}")));
    assert_eq!(
        definitions(&map(
            r#"{"fetch": {"definition": "a"}, "sql": "b", "query": ""}"#
        )),
        vec!["a", "b"]
    );
}

#[test]
fn targets() {
    let hidden = hidden();
    assert!(check_target("my_table", &hidden).is_ok());
    assert!(check_target("secret_counts", &hidden).is_err());
    assert!(check_target("public.secret_counts", &hidden).is_err());
    assert!(check_target("mrsm_users", &hidden).is_err());
    assert!(check_target("\"mrsm_tokens\"", &hidden).is_err());
    assert!(check_target("", &hidden).is_ok());
    assert!(check_target("sqlite_dbpage", &HiddenTables::default()).is_err());
    for (name, schema) in [
        ("pg_tables", "pg_catalog"),
        ("sqlite_master", "Information_Schema"),
    ] {
        assert!(check_target(name, &hidden).is_err() && check_schema(schema).is_err());
        let none = HiddenTables::default();
        assert!(check_target(name, &none).is_ok());
        assert!(check_target(&format!("{schema}.pg_stats"), &none).is_err());
    }
    assert!(check_schema("public").is_ok());
    for target in [
        "--",
        "a /* b",
        "a\nb",
        "it's",
        "$$",
        "$a$",
        "{{ self.x }}",
        "MRSM{a}",
    ] {
        assert!(check_new_name(target).is_err(), "{target:?}");
    }
    for target in ["Sales (USD) - 2026", "sys$a"] {
        assert!(check_new_name(target).is_ok(), "{target:?}");
    }
}

/// A sync appends conditions, whose quotes could close what a definition leaves open.
#[test]
fn definitions_end_outside_quotes_and_comments() {
    let hidden = HiddenTables::default();
    for sql in ["SELECT 1 AS \"a", "SELECT 'a", "SELECT 1 /* a"] {
        let refusal = definition(sql, &hidden).unwrap_err();
        assert!(refusal.contains("ends inside"), "{sql}: {refusal}");
    }
    // Otherwise it depends on the database.
    for (sql, flavor, ends) in [
        ("SELECT 'C:\\' AS path", "postgresql", true),
        ("SELECT 'C:\\' AS path", "mysql", false),
        ("SELECT $$ a", "postgresql", false),
        ("SELECT 'it\\'s' AS x", "mysql", true),
        ("SELECT 'it\\'s' AS x", "sqlite", false),
        ("SELECT E'it\\'s' AS x", "duckdb", true),
        ("SELECT /* a /* b */ 1", "mysql", true),
        ("SELECT /* a /* b */ 1", "mssql", false),
    ] {
        let hidden = HiddenTables::default().with_flavor(Some(flavor));
        assert_eq!(definition(sql, &hidden).is_ok(), ends, "{flavor}: {sql}");
    }
    assert_eq!(definition("SELECT 'it''s' -- don't", &hidden), Ok(()));
}

#[test]
fn a_table_template_is_a_whole_quoted_name() {
    let places = |sql: &str| check_table_places(&sql.replace("{}", &format!("\"{TABLE_MARK}\"")));
    for sql in [
        "SELECT * FROM {} AS a JOIN {} AS b USING (id)",
        "SELECT {}.id, '{}' AS source FROM {} -- {}",
        "SELECT 1 /* {} */",
    ] {
        assert_eq!(places(sql), Ok(()), "{sql}");
    }
    for sql in [
        "SELECT 1 AS \"{}\"",
        "SELECT 1 AS \"a {} b\"",
        "SELECT 1 AS `{}`",
        "SELECT 1 AS [{}]",
        "SELECT 1 AS {}\"a\"",
    ] {
        assert!(places(sql).is_err(), "{sql}");
    }
}
