//! End-to-end CLI tests for `mrsm rename pipe` (and plural alias `mrsm rename pipes`):
//! - SQLite rename with `--to-metric`, `--to-location None`, `--target`, and `--nopretty` JSON
//!   followed by `mrsm compose explain --force --fail-on-flush` (forward diff, zero clears) and
//!   incremental sync.
//! - `--dry` / `--dry-run`, `--to-location ""`, plural alias `rename pipes`, zero-match and
//!   multi-match refusals, and protected connector `--allow-protected`.
//! - `MRSM_TEST_TIMESCALE_URI`-gated TimescaleDB compressed hypertable CLI end-to-end test
//!   verifying OID, chunks, compressed chunks, indices, compression policy, engine state,
//!   precondition refusal atomicity, `compose explain --force --fail-on-flush`, and incremental
//!   sync.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use meerschaum_connector::{RenamePipeReport, SyncOptions, pipe_ops::frame_to_docs};
use meerschaum_connector_sql::{
    SqlConnector,
    flavor::Flavor,
    uri::{ConnectionSpec, ConnectorAttributes},
};
use meerschaum_core::{Pipe, Value};

struct Sandbox {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    plugins: PathBuf,
    project: PathBuf,
}

impl Sandbox {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let plugins = tmp.path().join("plugins");
        let project = tmp.path().join("project");
        std::fs::create_dir_all(root.join("sqlite")).unwrap();
        std::fs::create_dir_all(&plugins).unwrap();
        std::fs::create_dir_all(&project).unwrap();
        Self {
            _tmp: tmp,
            root,
            plugins,
            project,
        }
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("sqlite/mrsm_local.db")
    }

    fn connector(&self) -> (tokio::runtime::Runtime, SqlConnector) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let attrs = ConnectorAttributes {
            flavor: Some(Flavor::Sqlite),
            database: Some(self.db_path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        let conn = rt
            .block_on(SqlConnector::connect(
                "local",
                ConnectionSpec::from_attributes(&attrs).unwrap(),
            ))
            .unwrap();
        (rt, conn)
    }

    fn exec_sql(&self, queries: &[&str]) {
        let (rt, conn) = self.connector();
        let owned: Vec<String> = queries.iter().map(|q| (*q).to_string()).collect();
        assert!(
            rt.block_on(conn.exec_queries(&owned, true, true))
                .iter()
                .all(Option::is_some),
            "SQL failed: {queries:?}"
        );
    }

    fn register_pipe(&self, ck: &str, mk: &str, lk: Option<&str>, params: serde_json::Value) {
        let (rt, conn) = self.connector();
        let mut p = Pipe::builder(ck, mk)
            .location(lk)
            .instance("sql:local")
            .build()
            .unwrap();
        p.set_parameters(Value::from_json_str(&params.to_string()).unwrap().to_map());
        let res = rt.block_on(conn.register_pipe(&p));
        assert!(res.success, "register {mk}: {}", res.message);
    }

    fn run_with(
        &self,
        cwd: &Path,
        args: &[&str],
        extra_env: &[(&str, &str)],
        config: &str,
    ) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mrsm-cli"));
        for (key, _) in std::env::vars() {
            if key.starts_with("MRSM_") || matches!(key.as_str(), "RUST_LOG" | "NO_COLOR" | "TERM")
            {
                command.env_remove(key);
            }
        }
        command
            .current_dir(cwd)
            .env("MRSM_ROOT_DIR", &self.root)
            .env("MRSM_PLUGINS_DIR", &self.plugins)
            .env("MRSM_NO_UPDATE_CHECK", "1")
            .env("MRSM_CONFIG", config);
        for (k, v) in extra_env {
            command.env(k, v);
        }
        command.args(args).output().unwrap()
    }

    fn default_config() -> &'static str {
        r#"{"meerschaum":{"instance":"sql:local"},"shell":{"updates":{"check":false}},"formatting":{"ansi":false,"unicode":false}}"#
    }

    fn run(&self, args: &[&str]) -> Output {
        self.run_with(&self.project, args, &[], Self::default_config())
    }
}

fn combined(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn parse_single_json_report(out: &Output) -> RenamePipeReport {
    let stdout = String::from_utf8_lossy(&out.stdout);
    let trimmed = stdout.trim();
    serde_json::from_str::<RenamePipeReport>(trimmed).unwrap_or_else(|err| {
        panic!(
            "stdout must be strictly ONE valid RenamePipeReport JSON document ({err}):\nSTDOUT:\n{stdout}\nSTDERR:\n{}",
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

#[test]
fn rename_pipe_sqlite_end_to_end_compose_explain_and_incremental_sync() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_readings (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_readings VALUES ('2025-01-01 00:00:00', 1, 10), ('2025-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_pipe(
        "sql:local",
        "orig_readings",
        Some("zone_a"),
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_readings",
            "upsert": true
        }),
    );

    // Initial sync populates rows and stores the v3 definition hash in mrsm_engine_state.
    let sync1 = sb.run(&[
        "sync",
        "pipes",
        "-c",
        "sql:local",
        "-m",
        "orig_readings",
        "-l",
        "zone_a",
        "-i",
        "sql:local",
    ]);
    assert!(
        sync1.status.success(),
        "initial sync failed:\n{}",
        combined(&sync1)
    );

    // Rename metric, clear location to None, and rename target table with --nopretty JSON output.
    let ren = sb.run(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "orig_readings",
        "-l",
        "zone_a",
        "-i",
        "sql:local",
        "--to-metric",
        "moved_readings",
        "--to-location",
        "None",
        "--target",
        "moved_readings_tbl",
        "--nopretty",
    ]);
    assert!(
        ren.status.success(),
        "rename pipe failed:\n{}",
        combined(&ren)
    );
    let report = parse_single_json_report(&ren);
    assert!(report.success, "{report:?}");
    assert!(!report.dry_run);
    assert_eq!(report.new_ref, "sql:local|sql:local|moved_readings|None");
    assert_eq!(report.new_target, "moved_readings_tbl");
    assert!(!report.ddl.is_empty(), "expected ALTER TABLE DDL");

    // Compose explain with an updated SQL definition and --force --fail-on-flush:
    // because the stored definition hash moved with the pipe, this is a forward definition change
    // with zero clears!
    let compose_yaml = r#"
project_name: rename_preflight
config:
  meerschaum:
    instance: sql:local
sync:
  pipes:
    - connector: sql:local
      metric: moved_readings
      target: moved_readings_tbl
      parameters:
        columns:
          datetime: ts
          id: id
        dtypes:
          ts: datetime
        sql: "SELECT ts, id, val + 1 AS val FROM src_readings"
        upsert: true
"#;
    std::fs::write(sb.project.join("mrsm-compose.yaml"), compose_yaml).unwrap();
    let explain = sb.run(&["compose", "explain", "--force", "--fail-on-flush"]);
    assert!(
        explain.status.success(),
        "compose explain --force --fail-on-flush should exit 0 (forward change, zero clears):\n{}",
        combined(&explain)
    );
    let explain_text = combined(&explain);
    assert!(
        explain_text.contains("moved_readings"),
        "expected moved_readings in compose explain:\n{explain_text}"
    );

    // Insert a new row and verify incremental sync works seamlessly on the renamed pipe.
    sb.exec_sql(&["INSERT INTO src_readings VALUES ('2025-01-03 00:00:00', 3, 30)"]);
    let sync2 = sb.run(&[
        "sync",
        "pipes",
        "-c",
        "sql:local",
        "-m",
        "moved_readings",
        "-i",
        "sql:local",
    ]);
    assert!(
        sync2.status.success(),
        "post-rename sync failed:\n{}",
        combined(&sync2)
    );

    let (rt, conn) = sb.connector();
    let frame = rt
        .block_on(conn.read("SELECT COUNT(*) AS n FROM moved_readings_tbl"))
        .expect("read renamed table");
    let docs = frame_to_docs(&frame);
    let count = match docs[0].get("n") {
        Some(meerschaum_kernel::value::Value::Int(n)) => *n,
        other => panic!("unexpected count {other:?}"),
    };
    assert_eq!(count, 3, "renamed table must retain 2 old rows + 1 new row");
}

#[test]
fn rename_pipe_dry_run_aliases_location_clear_selection_and_protected() {
    let sb = Sandbox::new();
    sb.register_pipe(
        "sql:local",
        "alpha",
        Some("east"),
        serde_json::json!({"columns": {"datetime": "ts", "id": "id"}}),
    );
    sb.register_pipe(
        "sql:local",
        "beta",
        Some("west"),
        serde_json::json!({"columns": {"datetime": "ts", "id": "id"}}),
    );

    // 1. Multi-match refusal (2 pipes match `-c sql:local`).
    let multi = sb.run(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-i",
        "sql:local",
        "--to-metric",
        "gamma",
        "--nopretty",
    ]);
    assert!(!multi.status.success(), "multi-match must exit non-zero");
    let multi_report = parse_single_json_report(&multi);
    assert!(!multi_report.success);
    assert!(
        multi_report.message.to_lowercase().contains("exactly one")
            || multi_report.message.to_lowercase().contains("matched"),
        "unexpected multi-match message: {}",
        multi_report.message
    );

    // 2. Zero-match refusal.
    let none = sb.run(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "does_not_exist",
        "-i",
        "sql:local",
        "--to-metric",
        "gamma",
        "--nopretty",
    ]);
    assert!(!none.status.success(), "zero-match must exit non-zero");
    let none_report = parse_single_json_report(&none);
    assert!(!none_report.success);

    // 3. `--dry` with plural alias `rename pipes` previews without mutating.
    let dry1 = sb.run(&[
        "rename",
        "pipes",
        "-c",
        "sql:local",
        "-m",
        "alpha",
        "-l",
        "east",
        "-i",
        "sql:local",
        "--to-metric",
        "alpha_v2",
        "--dry",
        "--nopretty",
    ]);
    assert!(dry1.status.success(), "--dry failed:\n{}", combined(&dry1));
    let dry1_report = parse_single_json_report(&dry1);
    assert!(dry1_report.success);
    assert!(dry1_report.dry_run);
    assert_eq!(dry1_report.new_ref, "sql:local|sql:local|alpha_v2|east");

    // 4. `--dry-run` alias also previews without mutating.
    let dry2 = sb.run(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "alpha",
        "-l",
        "east",
        "-i",
        "sql:local",
        "--to-location",
        "",
        "--dry-run",
        "--nopretty",
    ]);
    assert!(
        dry2.status.success(),
        "--dry-run failed:\n{}",
        combined(&dry2)
    );
    let dry2_report = parse_single_json_report(&dry2);
    assert!(dry2_report.success);
    assert!(dry2_report.dry_run);
    assert_eq!(dry2_report.new_ref, "sql:local|sql:local|alpha|None");

    // 5. Protected instance refuses without `--allow-protected` and succeeds with it.
    let protected_cfg = serde_json::json!({
        "meerschaum": {
            "instance": "sql:local",
            "connectors": {
                "sql": {
                    "local": {
                        "flavor": "sqlite",
                        "database": sb.db_path().to_string_lossy(),
                        "protected": true
                    }
                }
            }
        },
        "shell": {"updates": {"check": false}},
        "formatting": {"ansi": false, "unicode": false}
    })
    .to_string();

    let refused = sb.run_with(
        &sb.project,
        &[
            "rename",
            "pipe",
            "-c",
            "sql:local",
            "-m",
            "alpha",
            "-l",
            "east",
            "-i",
            "sql:local",
            "--to-location",
            "",
            "--nopretty",
        ],
        &[],
        &protected_cfg,
    );
    assert!(!refused.status.success(), "protected instance must refuse");
    let refused_report = parse_single_json_report(&refused);
    assert!(!refused_report.success);
    assert!(
        refused_report.message.to_lowercase().contains("protected"),
        "expected protected refusal: {}",
        refused_report.message
    );

    let allowed = sb.run_with(
        &sb.project,
        &[
            "rename",
            "pipe",
            "-c",
            "sql:local",
            "-m",
            "alpha",
            "-l",
            "east",
            "-i",
            "sql:local",
            "--to-location",
            "",
            "--allow-protected",
            "--nopretty",
        ],
        &[],
        &protected_cfg,
    );
    assert!(
        allowed.status.success(),
        "--allow-protected should succeed:\n{}",
        combined(&allowed)
    );
    let allowed_report = parse_single_json_report(&allowed);
    assert!(allowed_report.success);
    assert_eq!(allowed_report.new_ref, "sql:local|sql:local|alpha|None");
}

#[test]
fn rename_pipe_timescaledb_compressed_hypertable_cli_end_to_end() {
    let Ok(uri) = std::env::var("MRSM_TEST_TIMESCALE_URI") else {
        eprintln!("SKIPPED: MRSM_TEST_TIMESCALE_URI not set");
        return;
    };
    if uri.trim().is_empty() {
        eprintln!("SKIPPED: MRSM_TEST_TIMESCALE_URI is empty");
        return;
    }

    let sb = Sandbox::new();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ts_label = "ts_cli_ren";
    let ts_instance = format!("sql:{ts_label}");
    let ts_attrs = ConnectorAttributes {
        flavor: Some(Flavor::Timescaledb),
        uri: Some(uri.clone()),
        ..Default::default()
    };
    let conn = rt
        .block_on(SqlConnector::connect(
            ts_label,
            ConnectionSpec::from_attributes(&ts_attrs).unwrap(),
        ))
        .expect("connect to MRSM_TEST_TIMESCALE_URI");
    let schema = conn.schema().unwrap_or("public").to_string();

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        % 1_000_000;
    let src_tbl = format!("_mrsm_rs_test_cli_ts_src_{suffix}");
    let old_metric = format!("ts_cli_old_{suffix}");
    let new_metric = format!("ts_cli_new_{suffix}");
    let old_target = format!("_mrsm_rs_test_cli_ts_old_{suffix}");
    let new_target = format!("_mrsm_rs_test_cli_ts_new_{suffix}");
    let blocker_metric = format!("ts_cli_blk_{suffix}");
    let child_metric = format!("ts_cli_child_{suffix}");

    let env_key = format!("MRSM_SQL_{}", ts_label.to_uppercase());
    let env_val = serde_json::json!({
        "uri": uri,
        "flavor": "timescaledb"
    })
    .to_string();
    let ts_env = [(env_key.as_str(), env_val.as_str())];

    let config = serde_json::json!({
        "meerschaum": {
            "instance": ts_instance,
            "connectors": {
                "sql": {
                    ts_label: {
                        "uri": uri,
                        "flavor": "timescaledb"
                    }
                }
            }
        },
        "shell": {"updates": {"check": false}},
        "formatting": {"ansi": false, "unicode": false}
    })
    .to_string();

    // Seed synthetic source table with multiple time chunks so compression creates real compressed chunks.
    rt.block_on(async {
        let setup_sql = vec![
            format!("DROP TABLE IF EXISTS \"{schema}\".\"{src_tbl}\""),
            format!(
                "CREATE TABLE \"{schema}\".\"{src_tbl}\" \
                 (ts TIMESTAMPTZ NOT NULL, sensor_id BIGINT NOT NULL, reading DOUBLE PRECISION)"
            ),
            format!(
                "INSERT INTO \"{schema}\".\"{src_tbl}\" VALUES \
                 ('2024-01-01 00:00:00+00', 1, 10.5), \
                 ('2024-01-02 00:00:00+00', 2, 20.5), \
                 ('2024-02-01 00:00:00+00', 1, 30.5), \
                 ('2024-02-02 00:00:00+00', 2, 40.5)"
            ),
        ];
        assert!(
            conn.exec_queries(&setup_sql, true, true)
                .await
                .iter()
                .all(Option::is_some),
            "failed to create synthetic source table"
        );
    });

    // Register compressed hypertable pipe with upsert + custom/default indices.
    let old_pipe = Pipe::builder(&ts_instance, &old_metric)
        .instance(&ts_instance)
        .parameters(
            Value::from_json_str(
                &serde_json::json!({
                    "target": old_target,
                    "columns": {"datetime": "ts", "id": "sensor_id"},
                    "indices": {"datetime": "ts", "id": "sensor_id", "reading_idx": "reading"},
                    "dtypes": {"ts": "datetime64[us, UTC]", "sensor_id": "Int64", "reading": "float64"},
                    "upsert": true,
                    "hypertable": true,
                    "compress": {"after": "7 days", "segmentby": ["sensor_id"], "orderby": ["ts DESC"]},
                    "sql": format!("SELECT ts, sensor_id, reading FROM \"{schema}\".\"{src_tbl}\"")
                })
                .to_string(),
            )
            .unwrap()
            .to_map(),
        )
        .build()
        .unwrap();

    let blocker_pipe = Pipe::builder(&ts_instance, &blocker_metric)
        .instance(&ts_instance)
        .parameters(
            Value::from_json_str(r#"{"columns":{"datetime":"ts"}}"#)
                .unwrap()
                .to_map(),
        )
        .build()
        .unwrap();

    let child_pipe = Pipe::builder(&ts_instance, &child_metric)
        .instance(&ts_instance)
        .parameters(
            Value::from_json_str(
                &serde_json::json!({
                    "columns": {"datetime": "ts", "id": "sensor_id"},
                    "parents": [old_pipe.pipe_ref()],
                    "sql": format!("SELECT ts, sensor_id, reading FROM \"{schema}\".\"{old_target}\"")
                })
                .to_string(),
            )
            .unwrap()
            .to_map(),
        )
        .build()
        .unwrap();

    let query_i64 = |sql: &str| -> i64 {
        let f = rt
            .block_on(conn.read(sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let docs = frame_to_docs(&f);
        match docs[0].values().next() {
            Some(meerschaum_kernel::value::Value::Int(i)) => *i,
            Some(meerschaum_kernel::value::Value::Str(s)) => s.parse().unwrap(),
            other => panic!("unexpected i64 result for `{sql}`: {other:?}"),
        }
    };

    rt.block_on(async {
        assert!(conn.register_pipe(&old_pipe).await.success);
        assert!(conn.register_pipe(&blocker_pipe).await.success);
        assert!(conn.register_pipe(&child_pipe).await.success);
    });

    // Initial sync via CLI so rows, hypertable, indices, compression policy, and engine state exist.
    let sync_init = sb.run_with(
        &sb.project,
        &[
            "sync",
            "pipes",
            "-c",
            &ts_instance,
            "-m",
            &old_metric,
            "-i",
            &ts_instance,
        ],
        &[],
        &config,
    );
    assert!(
        sync_init.status.success(),
        "initial TimescaleDB sync failed:\n{}",
        combined(&sync_init)
    );

    // Explicitly compress chunks and seed non-empty engine state (ledger, cursor, sync status)
    // alongside the definition hash written by sync.
    let old_ref = old_pipe.pipe_ref();
    let child_ref = child_pipe.pipe_ref();
    let pipe_id_before = rt.block_on(async {
        let comp = conn.compress_pipe(&old_pipe, false).await;
        assert!(comp.success, "compress_pipe failed: {}", comp.message);

        // Seed definition hash, dirty ledger, edge cursor, and sync status under old_ref in the
        // connector's real internal engine-state tables (`_mrsm_internal.mrsm_engine_*`).
        let state_pipe = conn
            .engine_state_pipe(&ts_instance, "engine_state")
            .unwrap();
        let ledger_pipe = conn
            .engine_state_pipe(&ts_instance, "engine_ledger")
            .unwrap();
        let cursor_pipe = conn
            .engine_state_pipe(&ts_instance, "engine_cursors")
            .unwrap();
        let status_pipe = conn
            .engine_state_pipe(&ts_instance, "engine_sync_status")
            .unwrap();
        let state_df = meerschaum_kernel::docs::frame_from_docs(&[indexmap::indexmap! {
            "pipe_ref".to_string() => meerschaum_kernel::value::Value::Str(old_ref.clone()),
            "definition_hash".to_string() => meerschaum_kernel::value::Value::Str("v3:seed_hash".into()),
            "updated".to_string() => meerschaum_kernel::value::Value::Datetime(
                meerschaum_kernel::value::DateTimeValue::naive(
                    chrono::NaiveDate::from_ymd_opt(2025, 1, 1)
                        .unwrap()
                        .and_hms_opt(0, 0, 0)
                        .unwrap(),
                )
            ),
        }])
        .unwrap();
        let state_res = conn
            .sync_pipe(&state_pipe, state_df, &SyncOptions::default())
            .await;
        assert!(state_res.success, "state sync failed: {}", state_res.message);
        let _ = conn.register_pipe(&ledger_pipe).await;
        let _ = conn.register_pipe(&cursor_pipe).await;
        let _ = conn.register_pipe(&status_pipe).await;

        let ledger_df = meerschaum_kernel::docs::frame_from_docs(&[indexmap::indexmap! {
            "created".to_string() => meerschaum_kernel::value::Value::Datetime(
                meerschaum_kernel::value::DateTimeValue::naive(
                    chrono::NaiveDate::from_ymd_opt(2025, 1, 1)
                        .unwrap()
                        .and_hms_opt(0, 0, 0)
                        .unwrap(),
                )
            ),
            "pipe_ref".to_string() => meerschaum_kernel::value::Value::Str(old_ref.clone()),
            "seq".to_string() => meerschaum_kernel::value::Value::Int(1),
            "begin".to_string() => meerschaum_kernel::value::Value::Str(r#""2024-01-01T00:00:00Z""#.into()),
            "end".to_string() => meerschaum_kernel::value::Value::Str(r#""2024-01-02T00:00:00Z""#.into()),
        }])
        .unwrap();
        let ledger_res = conn
            .sync_pipe(&ledger_pipe, ledger_df, &SyncOptions::default())
            .await;
        assert!(ledger_res.success, "ledger sync failed: {}", ledger_res.message);

        let cursor_df = meerschaum_kernel::docs::frame_from_docs(&[indexmap::indexmap! {
            "parent_ref".to_string() => meerschaum_kernel::value::Value::Str(old_ref.clone()),
            "child_ref".to_string() => meerschaum_kernel::value::Value::Str(child_ref.clone()),
            "seq".to_string() => meerschaum_kernel::value::Value::Int(1),
            "role".to_string() => meerschaum_kernel::value::Value::Str("parent".into()),
        }])
        .unwrap();
        assert!(
            conn.sync_pipe(&cursor_pipe, cursor_df, &SyncOptions::default())
                .await
                .success
        );

        let status_df = meerschaum_kernel::docs::frame_from_docs(&[indexmap::indexmap! {
            "pipe_ref".to_string() => meerschaum_kernel::value::Value::Str(old_ref.clone()),
            "instance_keys".to_string() => meerschaum_kernel::value::Value::Str(ts_instance.clone()),
            "connector_keys".to_string() => meerschaum_kernel::value::Value::Str(ts_instance.clone()),
            "metric_key".to_string() => meerschaum_kernel::value::Value::Str(old_metric.clone()),
            "location_key".to_string() => meerschaum_kernel::value::Value::Null,
            "success".to_string() => meerschaum_kernel::value::Value::Bool(true),
            "message".to_string() => meerschaum_kernel::value::Value::Str("ok".into()),
        }])
        .unwrap();
        assert!(
            conn.sync_pipe(&status_pipe, status_df, &SyncOptions::default())
                .await
                .success
        );

        conn.get_pipe_id(&old_pipe)
            .await
            .unwrap()
            .expect("old pipe must have pipe_id")
            .to_string()
    });

    // Capture pre-rename hypertable catalog state.
    let oid_before = query_i64(&format!(
        "SELECT c.oid::bigint FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{old_target}'"
    ));
    let rows_before = query_i64(&format!(
        "SELECT COUNT(*) FROM \"{schema}\".\"{old_target}\""
    ));
    let chunks_before = query_i64(&format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{old_target}'"
    ));
    let compressed_before = query_i64(&format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{old_target}' AND is_compressed"
    ));
    let policy_before = query_i64(&format!(
        "SELECT COUNT(*) FROM timescaledb_information.jobs \
         WHERE proc_name = 'policy_compression' \
           AND hypertable_schema = '{schema}' AND hypertable_name = '{old_target}'"
    ));
    let indices_before = query_i64(&format!(
        "SELECT COUNT(*) FROM pg_indexes \
         WHERE schemaname = '{schema}' AND tablename = '{old_target}'"
    ));
    assert!(oid_before > 0);
    assert_eq!(rows_before, 4);
    assert!(chunks_before >= 2, "expected multiple hypertable chunks");
    assert!(
        compressed_before >= 1,
        "expected at least one compressed chunk"
    );
    assert!(policy_before >= 1, "expected compression policy job");
    assert!(indices_before >= 1, "expected indices on hypertable");

    // 1. Precondition refusal (destination keys already exist) leaves old pipe completely intact.
    let blocked = sb.run_with(
        &sb.project,
        &[
            "rename",
            "pipe",
            "-c",
            &ts_instance,
            "-m",
            &old_metric,
            "-i",
            &ts_instance,
            "--to-metric",
            &blocker_metric,
            "--target",
            &new_target,
            "--nopretty",
        ],
        &[],
        &config,
    );
    assert!(
        !blocked.status.success(),
        "conflicting destination must fail"
    );
    let blocked_report = parse_single_json_report(&blocked);
    assert!(!blocked_report.success);
    assert_eq!(
        query_i64(&format!(
            "SELECT COUNT(*) FROM \"{schema}\".\"{old_target}\""
        )),
        4
    );

    // 2. Real atomic rename via CLI with `--target`.
    let renamed = sb.run_with(
        &sb.project,
        &[
            "rename",
            "pipe",
            "-c",
            &ts_instance,
            "-m",
            &old_metric,
            "-i",
            &ts_instance,
            "--to-metric",
            &new_metric,
            "--target",
            &new_target,
            "--nopretty",
        ],
        &[],
        &config,
    );
    assert!(
        renamed.status.success(),
        "TimescaleDB CLI rename failed:\n{}",
        combined(&renamed)
    );
    let report = parse_single_json_report(&renamed);
    assert!(report.success, "{report:?}");
    assert_eq!(report.pipe_id.as_deref(), Some(pipe_id_before.as_str()));
    assert_eq!(report.new_target, new_target);
    assert!(
        report.references.iter().any(|r| r.reference == child_ref),
        "child reference should be reported: {:?}",
        report.references
    );

    // Verify OID, rows, chunks, compressed chunks, indices, and compression policy are identical.
    let oid_after = query_i64(&format!(
        "SELECT c.oid::bigint FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{new_target}'"
    ));
    let rows_after = query_i64(&format!(
        "SELECT COUNT(*) FROM \"{schema}\".\"{new_target}\""
    ));
    let chunks_after = query_i64(&format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{new_target}'"
    ));
    let compressed_after = query_i64(&format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{new_target}' AND is_compressed"
    ));
    let policy_after = query_i64(&format!(
        "SELECT COUNT(*) FROM timescaledb_information.jobs \
         WHERE proc_name = 'policy_compression' \
           AND hypertable_schema = '{schema}' AND hypertable_name = '{new_target}'"
    ));
    let indices_after = query_i64(&format!(
        "SELECT COUNT(*) FROM pg_indexes \
         WHERE schemaname = '{schema}' AND tablename = '{new_target}'"
    ));

    assert_eq!(oid_after, oid_before, "hypertable OID must not change");
    assert_eq!(rows_after, rows_before, "row count must not change");
    assert_eq!(chunks_after, chunks_before, "chunk count must not change");
    assert_eq!(
        compressed_after, compressed_before,
        "compressed chunk count must not change"
    );
    assert_eq!(
        policy_after, policy_before,
        "compression policy must remain attached"
    );
    assert_eq!(indices_after, indices_before, "indices must be preserved");

    // Verify zero leftover old_ref rows in operational engine state tables.
    let new_pipe = Pipe::builder(&ts_instance, &new_metric)
        .instance(&ts_instance)
        .build()
        .unwrap();
    let new_ref = new_pipe.pipe_ref();
    let new_pipe_id = rt
        .block_on(conn.get_pipe_id(&new_pipe))
        .unwrap()
        .expect("renamed pipe must exist")
        .to_string();
    assert_eq!(new_pipe_id, pipe_id_before);

    rt.block_on(async {
        for (metric, col) in [
            ("engine_state", "pipe_ref"),
            ("engine_ledger", "pipe_ref"),
            ("engine_cursors", "parent_ref"),
            ("engine_sync_status", "pipe_ref"),
        ] {
            let sp = conn.engine_state_pipe(&ts_instance, metric).unwrap();
            let frame = conn
                .get_pipe_data(&sp, &meerschaum_connector::DataQuery::default())
                .await
                .unwrap()
                .expect("engine state table must exist");
            let docs = frame_to_docs(&frame);
            let old_count = docs
                .iter()
                .filter(|d| {
                    matches!(
                        d.get(col),
                        Some(meerschaum_kernel::value::Value::Str(s)) if s == &old_ref
                    )
                })
                .count();
            let new_count = docs
                .iter()
                .filter(|d| {
                    matches!(
                        d.get(col),
                        Some(meerschaum_kernel::value::Value::Str(s)) if s == &new_ref
                    )
                })
                .count();
            assert_eq!(
                old_count, 0,
                "zero leftover {col}='{old_ref}' rows allowed in {metric}"
            );
            assert!(
                new_count >= 1,
                "expected moved {col}='{new_ref}' row(s) in {metric}"
            );
        }
    });

    // 3. Compose explain --force --fail-on-flush with updated SQL shows forward change, zero clears.
    let compose_yaml = format!(
        r#"
project_name: ts_rename_preflight
config:
  meerschaum:
    instance: {ts_instance}
pipes:
  - connector: {ts_instance}
    metric: {new_metric}
    target: {new_target}
    parameters:
      columns:
        datetime: ts
        id: sensor_id
      indices:
        datetime: ts
        id: sensor_id
        reading_idx: reading
      dtypes:
        ts: "datetime64[us, UTC]"
        sensor_id: Int64
        reading: float64
      upsert: true
      hypertable: true
      compress:
        after: "7 days"
        segmentby: [sensor_id]
        orderby: ["ts DESC"]
      sql: 'SELECT ts, sensor_id, reading + 0.5 AS reading FROM "{schema}"."{src_tbl}"'
"#
    );
    std::fs::write(sb.project.join("mrsm-compose.yaml"), compose_yaml).unwrap();
    let explain = sb.run_with(
        &sb.project,
        &["compose", "explain", "--force", "--fail-on-flush"],
        &ts_env,
        &config,
    );
    assert!(
        explain.status.success(),
        "TimescaleDB compose explain --force --fail-on-flush failed:\n{}",
        combined(&explain)
    );

    // 4. Incremental sync succeeds after rename.
    rt.block_on(async {
        let _ = conn
            .exec_queries(
                &[format!(
                    "INSERT INTO \"{schema}\".\"{src_tbl}\" VALUES ('2025-03-01 00:00:00+00', 3, 50.5)"
                )],
                true,
                true,
            )
            .await;
    });
    let sync_after = sb.run_with(
        &sb.project,
        &[
            "sync",
            "pipes",
            "-c",
            &ts_instance,
            "-m",
            &new_metric,
            "-i",
            &ts_instance,
        ],
        &[],
        &config,
    );
    assert!(
        sync_after.status.success(),
        "post-rename TimescaleDB incremental sync failed:\n{}",
        combined(&sync_after)
    );
    assert_eq!(
        query_i64(&format!(
            "SELECT COUNT(*) FROM \"{schema}\".\"{new_target}\""
        )),
        5
    );

    // Clean up all synthetic test objects.
    rt.block_on(async {
        let _ = conn.drop_pipe(&new_pipe).await;
        let _ = conn.delete_pipe(&new_pipe).await;
        let _ = conn.delete_pipe(&blocker_pipe).await;
        let _ = conn.delete_pipe(&child_pipe).await;
        let _ = conn
            .exec_queries(
                &[format!("DROP TABLE IF EXISTS \"{schema}\".\"{src_tbl}\"")],
                true,
                true,
            )
            .await;
    });
}
