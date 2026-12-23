//! End-to-end CLI and Compose tests for ADR 0013:
//! - Compose jobs (with implicit `-f`, `MRSM_DAEMON_ID`, `MRSM_NONINTERACTIVE`) sync changed SQL
//!   pipes forward without clearing unless `flush: { mode: "clear" }` or `system.engine.flush.auto`
//!   is explicitly configured.
//! - `compose explain` runs a read-only engine plan against proposed definitions, prints prominent
//!   preflight warnings, keeps default exit code 0, and fails non-zero under `--fail-on-flush` /
//!   `--fail-on-rebuild` only on planned clearing flushes or `flush_pending`.
//! - `--skip-flush`, `verify pipes`, and bounded `sync pipes --begin` each dismiss `FlushPending`.
//! - Unbounded `flush pipes` checks `LockOp::Flush` upfront (refusing `sync`-locked pipes without
//!   dropping them) and swaps atomically via a shadow table (preserving live rows on sync failure).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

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

    fn query_ids(&self, table: &str) -> Vec<i64> {
        let (rt, conn) = self.connector();
        let frame = rt
            .block_on(conn.read(&format!("SELECT id FROM {table} ORDER BY id")))
            .expect("query_ids read");
        let docs = meerschaum_connector::pipe_ops::frame_to_docs(&frame);
        docs.iter()
            .filter_map(|doc| match doc.get("id") {
                Some(meerschaum_kernel::value::Value::Int(i)) => Some(*i),
                Some(meerschaum_kernel::value::Value::Str(s)) => s.parse().ok(),
                _ => None,
            })
            .collect()
    }

    fn table_names(&self) -> Vec<String> {
        let (rt, conn) = self.connector();
        let frame = rt
            .block_on(
                conn.read("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"),
            )
            .expect("table_names read");
        meerschaum_connector::pipe_ops::frame_to_docs(&frame)
            .iter()
            .filter_map(|doc| match doc.get("name") {
                Some(meerschaum_kernel::value::Value::Str(s)) => Some(s.clone()),
                _ => None,
            })
            .collect()
    }

    fn register_sql_pipe(&self, metric: &str, params: serde_json::Value) {
        let (rt, conn) = self.connector();
        let mut p = Pipe::builder("sql:local", metric)
            .instance("sql:local")
            .build()
            .unwrap();
        p.set_parameters(Value::from_json_str(&params.to_string()).unwrap().to_map());
        let res = rt.block_on(conn.register_pipe(&p));
        assert!(res.success, "register {metric}: {}", res.message);
    }

    fn edit_sql_pipe(&self, metric: &str, params: serde_json::Value) {
        let (rt, conn) = self.connector();
        let mut p = Pipe::builder("sql:local", metric)
            .instance("sql:local")
            .build()
            .unwrap();
        p.set_parameters(Value::from_json_str(&params.to_string()).unwrap().to_map());
        let res = rt.block_on(conn.edit_pipe(&p, false));
        assert!(res.success, "edit {metric}: {}", res.message);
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

    fn run_env(&self, args: &[&str], extra_env: &[(&str, &str)]) -> Output {
        self.run_with(&self.project, args, extra_env, Self::default_config())
    }

    fn run_config(&self, args: &[&str], extra_env: &[(&str, &str)], config: &str) -> Output {
        self.run_with(&self.project, args, extra_env, config)
    }
}

fn combined(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

#[test]
fn compose_job_with_force_syncs_changed_pipes_forward_and_clears_only_when_opted_in() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_events (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_events VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_sql_pipe(
        "p_no_upsert",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_events",
            "upsert": false,
            "tags": ["proj"]
        }),
    );
    sb.register_sql_pipe(
        "p_upsert",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_events",
            "upsert": true,
            "tags": ["proj"]
        }),
    );

    // Initial graph sync populates both tables and records their v3 definition hashes.
    let init = sb.run(&["sync", "pipes", "-t", "proj", "--parents"]);
    assert!(init.status.success(), "{}", combined(&init));
    assert_eq!(sb.query_ids("sql_local_p_no_upsert"), vec![1, 2]);
    assert_eq!(sb.query_ids("sql_local_p_upsert"), vec![1, 2]);

    // Historical row id=1 ages out of the source and id=3 arrives; both SQL definitions change.
    sb.exec_sql(&[
        "DELETE FROM src_events WHERE id = 1",
        "INSERT INTO src_events VALUES ('2024-01-03 00:00:00', 3, 30)",
    ]);
    for (metric, upsert) in [("p_no_upsert", false), ("p_upsert", true)] {
        sb.edit_sql_pipe(
            metric,
            serde_json::json!({
                "columns": {"datetime": "ts", "id": "id"},
                "dtypes": {"ts": "datetime"},
                "sql": "SELECT ts, id, val * 2 AS val FROM src_events",
                "upsert": upsert,
                "tags": ["proj"]
            }),
        );
    }

    // Compose-job invocation: implicit `-f`, MRSM_DAEMON_ID, MRSM_NONINTERACTIVE.
    let job_env = &[
        ("MRSM_DAEMON_ID", "proj-sync"),
        ("MRSM_NONINTERACTIVE", "true"),
    ];
    let forward = sb.run_env(&["sync", "pipes", "-t", "proj", "--parents", "-f"], job_env);
    let forward_text = combined(&forward);
    assert!(forward.status.success(), "{forward_text}");
    assert!(
        forward_text.contains("syncing forward"),
        "expected forward-sync warning:\n{forward_text}"
    );
    // Aged-out historical row 1 was NEVER cleared; new row 3 synced forward.
    assert_eq!(sb.query_ids("sql_local_p_no_upsert"), vec![1, 2, 3]);
    assert_eq!(sb.query_ids("sql_local_p_upsert"), vec![1, 2, 3]);

    // Stored hash advanced: a second sync emits no definition-changed warning.
    let second = sb.run_env(&["sync", "pipes", "-t", "proj", "--parents", "-f"], job_env);
    let second_text = combined(&second);
    assert!(second.status.success(), "{second_text}");
    assert!(
        !second_text.contains("syncing forward"),
        "stored hash should have advanced:\n{second_text}"
    );

    // Explicit opt-in `flush: { mode: "clear" }` + `-f` clears/swaps and drops aged-out row 1.
    sb.edit_sql_pipe(
        "p_no_upsert",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val * 3 AS val FROM src_events",
            "upsert": false,
            "flush": {"mode": "clear"},
            "tags": ["proj"]
        }),
    );
    let cleared = sb.run_env(
        &["sync", "pipes", "-m", "p_no_upsert", "--parents", "-f"],
        job_env,
    );
    assert!(cleared.status.success(), "{}", combined(&cleared));
    assert_eq!(sb.query_ids("sql_local_p_no_upsert"), vec![2, 3]);

    // `system.engine.flush.auto: true` also triggers clearing on definition change.
    sb.edit_sql_pipe(
        "p_upsert",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val * 4 AS val FROM src_events",
            "upsert": true,
            "tags": ["proj"]
        }),
    );
    let auto_cfg = r#"{"meerschaum":{"instance":"sql:local"},"system":{"engine":{"flush":{"auto":true}}},"shell":{"updates":{"check":false}},"formatting":{"ansi":false,"unicode":false}}"#;
    let auto_cleared = sb.run_config(
        &["sync", "pipes", "-m", "p_upsert", "--parents", "-f"],
        job_env,
        auto_cfg,
    );
    assert!(auto_cleared.status.success(), "{}", combined(&auto_cleared));
    assert_eq!(sb.query_ids("sql_local_p_upsert"), vec![2, 3]);
}

#[test]
fn compose_explain_and_plan_pipes_preflight_and_fail_on_flush_gate() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_metrics (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_metrics VALUES ('2024-01-01 00:00:00', 1, 10)",
    ]);

    let db = sb.db_path().to_string_lossy().into_owned();
    let compose_v1 = format!(
        r#"project_name: preflight_demo
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
sync:
  pipes:
    - connector: sql:local
      metric: alpha
      parameters:
        columns:
          datetime: ts
          id: id
        dtypes:
          ts: datetime
        sql: "SELECT ts, id, val FROM src_metrics"
"#
    );
    let compose_path = sb.project.join("mrsm-compose.yaml");
    std::fs::write(&compose_path, &compose_v1).unwrap();

    // Register via `compose up --dry`, then graph-sync once so `mrsm:engine_state` stores the v3 hash.
    let up_dry = sb.run(&["compose", "up", "--dry"]);
    assert!(up_dry.status.success(), "{}", combined(&up_dry));
    let sync = sb.run(&["sync", "pipes", "-m", "alpha", "--parents"]);
    assert!(sync.status.success(), "{}", combined(&sync));

    // 1. Change SQL in compose file WITHOUT `flush` configured (do NOT apply to `mrsm_pipes`).
    let compose_forward = compose_v1.replace(
        "SELECT ts, id, val FROM src_metrics",
        "SELECT ts, id, val + 1 AS val FROM src_metrics",
    );
    std::fs::write(&compose_path, &compose_forward).unwrap();

    let explain_fwd = sb.run(&["compose", "explain"]);
    let explain_fwd_text = combined(&explain_fwd);
    assert!(explain_fwd.status.success(), "{explain_fwd_text}");
    assert!(
        explain_fwd_text.contains("Syncing Engine Preflight")
            && explain_fwd_text.contains("DEFINITION CHANGED")
            && explain_fwd_text.contains("alpha"),
        "expected forward-sync preflight banner:\n{explain_fwd_text}"
    );
    // Forward-sync definition change exits 0 even under --fail-on-flush and --fail-on-rebuild.
    let explain_fwd_gate = sb.run(&["compose", "explain", "--fail-on-flush"]);
    assert!(
        explain_fwd_gate.status.success(),
        "{}",
        combined(&explain_fwd_gate)
    );
    let explain_fwd_alias = sb.run(&["compose", "explain", "--fail-on-rebuild"]);
    assert!(
        explain_fwd_alias.status.success(),
        "{}",
        combined(&explain_fwd_alias)
    );

    // Confirm `compose explain` did NOT mutate registered parameters in `mrsm_pipes`.
    let (rt, conn) = sb.connector();
    let live_pipe = Pipe::builder("sql:local", "alpha")
        .instance("sql:local")
        .build()
        .unwrap();
    let live_params = rt
        .block_on(conn.get_pipe_parameters(&live_pipe))
        .unwrap()
        .unwrap();
    assert_eq!(
        live_params.get("sql").and_then(Value::as_str),
        Some("SELECT ts, id, val FROM src_metrics"),
        "compose explain must be read-only"
    );

    // 2. Opt into `flush: { mode: "clear" }` in the compose file.
    let compose_clear = format!(
        r#"project_name: preflight_demo
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
sync:
  pipes:
    - connector: sql:local
      metric: alpha
      parameters:
        columns:
          datetime: ts
          id: id
        dtypes:
          ts: datetime
        sql: "SELECT ts, id, val + 1 AS val FROM src_metrics"
        flush:
          mode: clear
"#
    );
    std::fs::write(&compose_path, &compose_clear).unwrap();

    // Default exit code remains 0, with prominent FLUSH PENDING banner.
    let explain_clear = sb.run(&["compose", "explain"]);
    let explain_clear_text = combined(&explain_clear);
    assert!(explain_clear.status.success(), "{explain_clear_text}");
    assert!(
        explain_clear_text.contains("FLUSH PENDING") && explain_clear_text.contains("alpha"),
        "{explain_clear_text}"
    );

    // `--fail-on-flush` and `--fail-on-rebuild` both exit non-zero naming `alpha`.
    for flag in ["--fail-on-flush", "--fail-on-rebuild"] {
        let gated = sb.run(&["compose", "explain", flag]);
        let text = combined(&gated);
        assert!(
            !gated.status.success(),
            "expected non-zero for compose explain {flag}:\n{text}"
        );
        assert!(text.contains("alpha"), "{text}");
    }
    // Even with `--yes` (which turns FlushPending into planned clearing Action::Flush),
    // `--fail-on-flush` still exits non-zero.
    let gated_yes = sb.run(&["compose", "explain", "--yes", "--fail-on-flush"]);
    let gated_yes_text = combined(&gated_yes);
    assert!(!gated_yes.status.success(), "{gated_yes_text}");
    assert!(
        gated_yes_text.contains("[FLUSH]") && gated_yes_text.contains("alpha"),
        "{gated_yes_text}"
    );

    // Apply definition to `mrsm_pipes` (`compose up --dry`), then verify `plan pipes` too.
    let apply = sb.run(&["compose", "up", "--dry"]);
    assert!(apply.status.success(), "{}", combined(&apply));

    let plan_default = sb.run(&["plan", "pipes", "-m", "alpha", "--parents"]);
    assert!(plan_default.status.success(), "{}", combined(&plan_default));

    for flag in ["--fail-on-flush", "--fail-on-rebuild"] {
        let plan_gated = sb.run(&["plan", "pipes", "-m", "alpha", "--parents", flag]);
        let text = combined(&plan_gated);
        assert!(
            !plan_gated.status.success(),
            "expected non-zero for plan pipes {flag}:\n{text}"
        );
        assert!(text.contains("alpha"), "{text}");
    }
}

#[test]
fn skip_flush_verify_pipes_and_bounded_sync_dismiss_flush_pending() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_repair (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_repair VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);

    for metric in ["dismiss_skip", "dismiss_verify", "dismiss_bounded"] {
        sb.register_sql_pipe(
            metric,
            serde_json::json!({
                "columns": {"datetime": "ts", "id": "id"},
                "dtypes": {"ts": "datetime"},
                "sql": "SELECT ts, id, val FROM src_repair",
                "flush": {"mode": "clear"},
                "tags": ["repair"]
            }),
        );
    }
    let init = sb.run(&["sync", "pipes", "-t", "repair", "--parents"]);
    assert!(init.status.success(), "{}", combined(&init));

    // Age out row 1, add row 3, and change SQL on all three opted-in pipes -> all become FlushPending.
    sb.exec_sql(&[
        "DELETE FROM src_repair WHERE id = 1",
        "INSERT INTO src_repair VALUES ('2024-01-03 00:00:00', 3, 30)",
    ]);
    for metric in ["dismiss_skip", "dismiss_verify", "dismiss_bounded"] {
        sb.edit_sql_pipe(
            metric,
            serde_json::json!({
                "columns": {"datetime": "ts", "id": "id"},
                "dtypes": {"ts": "datetime"},
                "sql": "SELECT ts, id, val + 5 AS val FROM src_repair",
                "flush": {"mode": "clear"},
                "tags": ["repair"]
            }),
        );
        let pending = sb.run(&[
            "plan",
            "pipes",
            "-m",
            metric,
            "--parents",
            "--fail-on-flush",
        ]);
        assert!(
            !pending.status.success(),
            "{metric} should start in FlushPending:\n{}",
            combined(&pending)
        );
    }

    // 1. `--skip-flush` accepts the new definition, keeps aged-out row 1, and clears FlushPending.
    let skip = sb.run(&[
        "sync",
        "pipes",
        "-m",
        "dismiss_skip",
        "--parents",
        "--skip-flush",
    ]);
    assert!(skip.status.success(), "{}", combined(&skip));
    assert_eq!(sb.query_ids("sql_local_dismiss_skip"), vec![1, 2, 3]);
    let after_skip = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "dismiss_skip",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after_skip.status.success(), "{}", combined(&after_skip));

    // 2. `verify pipes` advances the stored v3 definition hash and clears FlushPending.
    let verify = sb.run(&["verify", "pipes", "-m", "dismiss_verify"]);
    assert!(verify.status.success(), "{}", combined(&verify));
    let after_verify = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "dismiss_verify",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after_verify.status.success(), "{}", combined(&after_verify));

    // 3. Explicit bounded bare `sync pipes --begin` advances the stored hash and clears FlushPending.
    let bounded = sb.run(&[
        "sync",
        "pipes",
        "-m",
        "dismiss_bounded",
        "--begin",
        "2024-01-01",
    ]);
    assert!(bounded.status.success(), "{}", combined(&bounded));
    let after_bounded = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "dismiss_bounded",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(
        after_bounded.status.success(),
        "{}",
        combined(&after_bounded)
    );
}

#[test]
fn flush_pipes_checks_locks_upfront_and_swaps_atomically_via_shadow_table() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_flush (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_flush VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_sql_pipe(
        "target_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_flush"
        }),
    );
    let init = sb.run(&["sync", "pipes", "-m", "target_pipe"]);
    assert!(init.status.success(), "{}", combined(&init));
    assert_eq!(sb.query_ids("sql_local_target_pipe"), vec![1, 2]);

    // 1. `locks: { sync: true }` must refuse `flush pipes` upfront WITHOUT dropping the table.
    let lock = sb.run(&["lock", "pipes", "-m", "target_pipe", "--locks", "sync"]);
    assert!(lock.status.success(), "{}", combined(&lock));

    let refused = sb.run(&["flush", "pipes", "-m", "target_pipe", "--yes"]);
    let refused_text = combined(&refused);
    assert!(
        !refused.status.success(),
        "sync-locked pipe must refuse flush:\n{refused_text}"
    );
    assert_eq!(
        sb.query_ids("sql_local_target_pipe"),
        vec![1, 2],
        "live table must remain untouched when LockOp::Flush refuses"
    );

    // 2. Unlock, change source data, and flush -> atomic shadow-table swap replaces rows cleanly.
    let unlock = sb.run(&["unlock", "pipes", "-m", "target_pipe", "--locks", "sync"]);
    assert!(unlock.status.success(), "{}", combined(&unlock));
    sb.exec_sql(&[
        "DELETE FROM src_flush WHERE id = 1",
        "INSERT INTO src_flush VALUES ('2024-01-03 00:00:00', 4, 40)",
    ]);

    let flushed = sb.run(&["flush", "pipes", "-m", "target_pipe", "--yes"]);
    assert!(flushed.status.success(), "{}", combined(&flushed));
    assert_eq!(sb.query_ids("sql_local_target_pipe"), vec![2, 4]);
    let tables_after_swap = sb.table_names();
    assert!(
        tables_after_swap
            .iter()
            .all(|name| !name.starts_with("_mf_") && !name.contains("_mrsm_flush_")),
        "no shadow tables should remain after swap: {tables_after_swap:?}"
    );

    // 3. Break the pipe's SQL and flush -> sync fails, shadow table is cleaned up, and live rows
    //    stay completely intact!
    sb.edit_sql_pipe(
        "target_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM table_that_does_not_exist"
        }),
    );
    let failed = sb.run(&["flush", "pipes", "-m", "target_pipe", "--yes"]);
    assert!(
        !failed.status.success(),
        "broken SQL flush must fail:\n{}",
        combined(&failed)
    );
    assert_eq!(
        sb.query_ids("sql_local_target_pipe"),
        vec![2, 4],
        "failed shadow flush must preserve live table and rows"
    );
    let tables_after_fail = sb.table_names();
    assert!(
        tables_after_fail
            .iter()
            .all(|name| !name.starts_with("_mf_") && !name.contains("_mrsm_flush_")),
        "failed shadow flush must clean up shadow tables: {tables_after_fail:?}"
    );
}

#[test]
fn plan_pipelines_fail_on_flush_and_rebuild_alias() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_pipe (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_pipe VALUES ('2024-01-01 00:00:00', 1, 10)",
    ]);
    sb.register_sql_pipe(
        "pipe_a",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_pipe",
            "flush": {"mode": "clear"}
        }),
    );
    let init = sb.run(&["sync", "pipes", "-m", "pipe_a", "--parents"]);
    assert!(init.status.success(), "{}", combined(&init));

    let reg = sb.run(&[
        "register",
        "pipelines",
        "daily_gate",
        "-i",
        "sql:local",
        "-c",
        "sql:local",
        "-m",
        "pipe_a",
    ]);
    assert!(reg.status.success(), "{}", combined(&reg));

    // Unchanged pipeline passes `--fail-on-flush`.
    let clean = sb.run(&[
        "plan",
        "pipelines",
        "daily_gate",
        "-i",
        "sql:local",
        "--fail-on-flush",
    ]);
    assert!(clean.status.success(), "{}", combined(&clean));

    // Changing SQL on the opted-in pipe puts it in FlushPending.
    sb.edit_sql_pipe(
        "pipe_a",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val + 1 AS val FROM src_pipe",
            "flush": {"mode": "clear"}
        }),
    );

    // Default `plan pipelines` stays exit 0.
    let default_plan = sb.run(&["plan", "pipelines", "daily_gate", "-i", "sql:local"]);
    assert!(default_plan.status.success(), "{}", combined(&default_plan));

    // Both `--fail-on-flush` and `--fail-on-rebuild` exit non-zero naming `pipe_a`.
    for flag in ["--fail-on-flush", "--fail-on-rebuild"] {
        let gated = sb.run(&["plan", "pipelines", "daily_gate", "-i", "sql:local", flag]);
        let text = combined(&gated);
        assert!(
            !gated.status.success(),
            "expected non-zero for plan pipelines {flag}:\n{text}"
        );
        assert!(text.contains("pipe_a"), "{text}");
    }
}

#[test]
fn bounded_graph_sync_dismisses_flush_pending() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_bg (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_bg VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_sql_pipe(
        "bg_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_bg",
            "flush": {"mode": "clear"}
        }),
    );
    let init = sb.run(&["sync", "pipes", "-m", "bg_pipe", "--parents"]);
    assert!(init.status.success(), "{}", combined(&init));
    assert_eq!(sb.query_ids("sql_local_bg_pipe"), vec![1, 2]);

    // Age out row 1, add row 3, and change SQL -> FlushPending.
    sb.exec_sql(&[
        "DELETE FROM src_bg WHERE id = 1",
        "INSERT INTO src_bg VALUES ('2024-01-03 00:00:00', 3, 30)",
    ]);
    sb.edit_sql_pipe(
        "bg_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val * 2 AS val FROM src_bg",
            "flush": {"mode": "clear"}
        }),
    );
    let pending = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "bg_pipe",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(!pending.status.success(), "{}", combined(&pending));

    // Bounded graph sync (`--parents --begin`) repairs the window without clearing and dismisses
    // FlushPending by advancing the stored definition hash.
    let bounded = sb.run(&[
        "sync",
        "pipes",
        "-m",
        "bg_pipe",
        "--parents",
        "--begin",
        "2024-01-02",
    ]);
    let bounded_text = combined(&bounded);
    assert!(bounded.status.success(), "{bounded_text}");
    assert_eq!(
        sb.query_ids("sql_local_bg_pipe"),
        vec![1, 2, 3],
        "bounded graph sync must not clear aged-out row 1"
    );

    let after = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "bg_pipe",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after.status.success(), "{}", combined(&after));
}

struct ScriptedTtyHost {
    answers: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
    prompts: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl ScriptedTtyHost {
    fn new(answer: &str) -> Self {
        let mut q = std::collections::VecDeque::new();
        q.push_back(answer.to_string());
        Self {
            answers: std::sync::Arc::new(std::sync::Mutex::new(q)),
            prompts: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }
}

impl meerschaum_cli::dispatch::Host for ScriptedTtyHost {
    fn run(&mut self, _spec: &meerschaum_cli::dispatch::CommandSpec) -> std::io::Result<i32> {
        Ok(0)
    }

    fn read_line(&mut self, prompt: &str) -> Option<String> {
        self.prompts.lock().unwrap().push(prompt.to_string());
        self.answers.lock().unwrap().pop_front()
    }

    fn is_stdin_tty(&self) -> bool {
        true
    }

    fn line_reader(&self) -> Option<meerschaum_cli::dispatch::LineReader> {
        let answers = self.answers.clone();
        let prompts = self.prompts.clone();
        Some(std::sync::Arc::new(move |prompt: &str| {
            prompts.lock().unwrap().push(prompt.to_string());
            answers.lock().unwrap().pop_front()
        }))
    }
}

impl Sandbox {
    fn run_interactive_tty(
        &self,
        args: &[&str],
        answer: &str,
    ) -> (meerschaum_core::SuccessTuple, Vec<String>) {
        use meerschaum_cli::dispatch::{Runtime, entry};
        use meerschaum_cli::types::DateContext;
        use meerschaum_core::config::{Config, ConfigOptions};

        let host = ScriptedTtyHost::new(answer);
        let prompts = host.prompts.clone();
        let mut out = Vec::new();
        let mut rt = Runtime::new(DateContext::system(), 120, &mut out, |_| None);
        rt.host = Box::new(host);
        let env = vec![
            (
                "MRSM_ROOT_DIR".to_string(),
                self.root.to_string_lossy().into_owned(),
            ),
            (
                "MRSM_PLUGINS_DIR".to_string(),
                self.plugins.to_string_lossy().into_owned(),
            ),
            ("MRSM_NO_UPDATE_CHECK".to_string(), "1".to_string()),
            (
                "MRSM_CONFIG".to_string(),
                Self::default_config().to_string(),
            ),
        ];
        rt.config = Some(Config::new(ConfigOptions::with_env(env)).unwrap());
        let sysargs: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
        let result = entry(&sysargs, &mut rt);
        if let Some(sess) = rt.native.take() {
            sess.shutdown();
        }
        let seen_prompts = prompts.lock().unwrap().clone();
        (result, seen_prompts)
    }
}

#[test]
fn interactive_foreground_flush_prompt_handles_no_accept_and_yes() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_tty (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_tty VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_sql_pipe(
        "tty_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_tty",
            "flush": {"mode": "clear"}
        }),
    );
    let init = sb.run(&["sync", "pipes", "-m", "tty_pipe", "--parents"]);
    assert!(init.status.success(), "{}", combined(&init));
    assert_eq!(sb.query_ids("sql_local_tty_pipe"), vec![1, 2]);

    // Age out row 1, add row 3, and change SQL.
    sb.exec_sql(&[
        "DELETE FROM src_tty WHERE id = 1",
        "INSERT INTO src_tty VALUES ('2024-01-03 00:00:00', 3, 30)",
    ]);
    sb.edit_sql_pipe(
        "tty_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val + 1 AS val FROM src_tty",
            "flush": {"mode": "clear"}
        }),
    );

    // 1. Answer 'n' -> keep pending, live data untouched.
    let (res_n, prompts_n) =
        sb.run_interactive_tty(&["sync", "pipes", "-m", "tty_pipe", "--parents"], "n");
    assert_eq!(
        prompts_n.len(),
        1,
        "expected one flush prompt: {prompts_n:?}"
    );
    assert!(
        prompts_n[0].contains("[y]es") && prompts_n[0].contains("[a]ccept"),
        "{}",
        prompts_n[0]
    );
    assert!(
        res_n.message.contains("flush_pending"),
        "expected flush_pending after 'n': {}",
        res_n.message
    );
    assert_eq!(sb.query_ids("sql_local_tty_pipe"), vec![1, 2]);
    let still_pending = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "tty_pipe",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(
        !still_pending.status.success(),
        "{}",
        combined(&still_pending)
    );

    // 2. Answer 'a' -> accept definition, keep aged-out row 1, sync new row 3, clear FlushPending.
    let (res_a, prompts_a) =
        sb.run_interactive_tty(&["sync", "pipes", "-m", "tty_pipe", "--parents"], "a");
    assert_eq!(
        prompts_a.len(),
        1,
        "expected one flush prompt: {prompts_a:?}"
    );
    assert!(res_a.success, "{}", res_a.message);
    assert_eq!(sb.query_ids("sql_local_tty_pipe"), vec![1, 2, 3]);
    let after_a = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "tty_pipe",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after_a.status.success(), "{}", combined(&after_a));

    // 3. Edit SQL again and answer 'y' -> atomic shadow flush drops aged-out row 1.
    sb.edit_sql_pipe(
        "tty_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val + 2 AS val FROM src_tty",
            "flush": {"mode": "clear"}
        }),
    );
    let (res_y, prompts_y) =
        sb.run_interactive_tty(&["sync", "pipes", "-m", "tty_pipe", "--parents"], "y");
    assert_eq!(
        prompts_y.len(),
        1,
        "expected one flush prompt: {prompts_y:?}"
    );
    assert!(res_y.success, "{}", res_y.message);
    assert_eq!(sb.query_ids("sql_local_tty_pipe"), vec![2, 3]);
    let tables = sb.table_names();
    assert!(
        tables
            .iter()
            .all(|name| !name.starts_with("_mf_") && !name.contains("_mrsm_flush_")),
        "no shadow tables should remain after interactive flush: {tables:?}"
    );
    let after_y = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "tty_pipe",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after_y.status.success(), "{}", combined(&after_y));
}

#[test]
fn flush_pipes_waits_for_active_pipe_lease_before_swapping() {
    use std::time::Duration;

    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_leased (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_leased VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_sql_pipe(
        "leased_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_leased"
        }),
    );
    let init = sb.run(&["sync", "pipes", "-m", "leased_pipe"]);
    assert!(init.status.success(), "{}", combined(&init));
    assert_eq!(sb.query_ids("sql_local_leased_pipe"), vec![1, 2]);

    sb.exec_sql(&[
        "DELETE FROM src_leased WHERE id = 1",
        "INSERT INTO src_leased VALUES ('2024-01-03 00:00:00', 3, 30)",
    ]);

    // Acquire an external lease on `leased_pipe` before launching `flush pipes -y`.
    let (rt, conn) = sb.connector();
    let pipe = Pipe::builder("sql:local", "leased_pipe")
        .instance("sql:local")
        .build()
        .unwrap();
    assert!(
        rt.block_on(conn.acquire_pipe_lease(&pipe, "other-holder", Duration::from_secs(60)))
            .unwrap()
    );

    let root = sb.root.clone();
    let plugins = sb.plugins.clone();
    let project = sb.project.clone();
    let flush_thread = std::thread::spawn(move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mrsm-cli"));
        for (key, _) in std::env::vars() {
            if key.starts_with("MRSM_") || matches!(key.as_str(), "RUST_LOG" | "NO_COLOR" | "TERM")
            {
                command.env_remove(key);
            }
        }
        command
            .current_dir(&project)
            .env("MRSM_ROOT_DIR", &root)
            .env("MRSM_PLUGINS_DIR", &plugins)
            .env("MRSM_NO_UPDATE_CHECK", "1")
            .env("MRSM_CONFIG", Sandbox::default_config())
            .args(["flush", "pipes", "-m", "leased_pipe", "-y"])
            .output()
            .unwrap()
    });

    // While the external lease is held, `flush pipes` must wait without creating shadow tables
    // or altering live rows.
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(sb.query_ids("sql_local_leased_pipe"), vec![1, 2]);
    let tables_while_held = sb.table_names();
    assert!(
        tables_while_held
            .iter()
            .all(|name| !name.starts_with("_mf_") && !name.contains("_mrsm_flush_")),
        "flush must wait on lease before creating shadow table: {tables_while_held:?}"
    );

    // Release the lease -> waiting `flush pipes -y` proceeds and swaps cleanly.
    assert!(
        rt.block_on(conn.release_pipe_lease(&pipe, "other-holder"))
            .unwrap()
    );
    let flushed = flush_thread.join().unwrap();
    assert!(flushed.status.success(), "{}", combined(&flushed));
    assert_eq!(sb.query_ids("sql_local_leased_pipe"), vec![2, 3]);
    let tables_after = sb.table_names();
    assert!(
        tables_after
            .iter()
            .all(|name| !name.starts_with("_mf_") && !name.contains("_mrsm_flush_")),
        "no shadow tables should remain after swap: {tables_after:?}"
    );
}

#[test]
fn console_flush_and_accept_sysargs_execute_graph_planner_end_to_end() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_parent (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_parent VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);
    sb.register_sql_pipe(
        "upstream_parent",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_parent"
        }),
    );
    for metric in [
        "dash_flush_target",
        "dash_accept_target",
        "bare_skip_target",
    ] {
        sb.register_sql_pipe(
            metric,
            serde_json::json!({
                "columns": {"datetime": "ts", "id": "id"},
                "dtypes": {"ts": "datetime"},
                "sql": "SELECT ts, id, val FROM sql_local_upstream_parent",
                "parents": ["Pipe('sql:local', 'upstream_parent')"],
                "flush": {"mode": "clear"}
            }),
        );
    }

    // Initial graph sync populates parent and all three children and writes v3 hashes.
    let init = sb.run(&[
        "sync",
        "pipes",
        "-m",
        "dash_flush_target",
        "dash_accept_target",
        "bare_skip_target",
        "--parents",
    ]);
    assert!(init.status.success(), "{}", combined(&init));
    assert_eq!(sb.query_ids("sql_local_upstream_parent"), vec![1, 2]);
    assert_eq!(sb.query_ids("sql_local_dash_flush_target"), vec![1, 2]);
    assert_eq!(sb.query_ids("sql_local_dash_accept_target"), vec![1, 2]);
    assert_eq!(sb.query_ids("sql_local_bare_skip_target"), vec![1, 2]);

    // Mutate `src_parent` (without syncing `upstream_parent`!) and update `sql_local_upstream_parent`
    // directly so we can confirm `--parents=0` does NOT re-sync `upstream_parent` (which would pull
    // id=99 from `src_parent`).
    sb.exec_sql(&[
        "INSERT INTO src_parent VALUES ('2024-01-09 00:00:00', 99, 990)",
        "DELETE FROM sql_local_upstream_parent WHERE id = 1",
        "INSERT INTO sql_local_upstream_parent VALUES ('2024-01-03 00:00:00', 3, 30)",
    ]);

    for metric in [
        "dash_flush_target",
        "dash_accept_target",
        "bare_skip_target",
    ] {
        sb.edit_sql_pipe(
            metric,
            serde_json::json!({
                "columns": {"datetime": "ts", "id": "id"},
                "dtypes": {"ts": "datetime"},
                "sql": "SELECT ts, id, val * 2 AS val FROM sql_local_upstream_parent",
                "parents": ["Pipe('sql:local', 'upstream_parent')"],
                "flush": {"mode": "clear"}
            }),
        );
        let pending = sb.run(&[
            "plan",
            "pipes",
            "-m",
            metric,
            "--parents=0",
            "--fail-on-flush",
        ]);
        assert!(
            !pending.status.success(),
            "{metric} should be in FlushPending:\n{}",
            combined(&pending)
        );
    }

    // 1. Exact Dash Console `Flush` sysargs (`build_flush_sysargs(..., 'flush', run_id)`):
    //    flushes ONLY `dash_flush_target` (drops aged-out id=1, writes id=2,3), clears FlushPending,
    //    and never re-syncs `upstream_parent` (no id=99).
    let job_env = &[("MRSM_NONINTERACTIVE", "true")];
    let flush_out = sb.run_env(
        &[
            "sync",
            "pipes",
            "-i",
            "sql:local",
            "-c",
            "sql:local",
            "-m",
            "dash_flush_target",
            "-l",
            "None",
            "--parents=0",
            "--yes",
            "--run-id",
            "2026-11-29T18-00-00Z-flush-0123456789ab",
        ],
        job_env,
    );
    assert!(flush_out.status.success(), "{}", combined(&flush_out));
    assert_eq!(sb.query_ids("sql_local_dash_flush_target"), vec![2, 3]);
    assert_eq!(sb.query_ids("sql_local_upstream_parent"), vec![2, 3]);
    let after_flush = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "dash_flush_target",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after_flush.status.success(), "{}", combined(&after_flush));

    // 2. Exact Dash Console `Accept definition` sysargs (`build_flush_sysargs(..., 'accept', run_id)`):
    //    keeps aged-out id=1, syncs forward id=3, clears FlushPending, and never re-syncs parent.
    let accept_out = sb.run_env(
        &[
            "sync",
            "pipes",
            "-i",
            "sql:local",
            "-c",
            "sql:local",
            "-m",
            "dash_accept_target",
            "-l",
            "None",
            "--parents=0",
            "--skip-flush",
            "--run-id",
            "2026-11-29T18-00-01Z-accept-0123456789ab",
        ],
        job_env,
    );
    assert!(accept_out.status.success(), "{}", combined(&accept_out));
    assert_eq!(sb.query_ids("sql_local_dash_accept_target"), vec![1, 2, 3]);
    assert_eq!(sb.query_ids("sql_local_upstream_parent"), vec![2, 3]);
    let after_accept = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "dash_accept_target",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(after_accept.status.success(), "{}", combined(&after_accept));

    // 3. Bare `sync pipes --skip-flush` (without `--parents`) also runs through the graph planner
    //    for the selected pipe and dismisses FlushPending without re-syncing its parent.
    let bare_skip = sb.run_env(
        &["sync", "pipes", "-m", "bare_skip_target", "--skip-flush"],
        job_env,
    );
    assert!(bare_skip.status.success(), "{}", combined(&bare_skip));
    assert_eq!(sb.query_ids("sql_local_bare_skip_target"), vec![1, 2, 3]);
    assert_eq!(sb.query_ids("sql_local_upstream_parent"), vec![2, 3]);
    let after_bare_skip = sb.run(&[
        "plan",
        "pipes",
        "-m",
        "bare_skip_target",
        "--parents",
        "--fail-on-flush",
    ]);
    assert!(
        after_bare_skip.status.success(),
        "{}",
        combined(&after_bare_skip)
    );
}

mod fail_closed;

/// The deletion prompt counts with the query it deletes with, and never calls a failed count 0.
#[test]
fn deletion_prompts_count_the_filtered_rows_and_admit_what_they_cannot_count() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE kept (id INTEGER, v INTEGER)",
        "INSERT INTO kept VALUES (1, 1), (2, 1), (3, 2)",
        "CREATE TABLE other (id INTEGER)",
        "INSERT INTO other VALUES (1)",
        "CREATE TABLE timed (id INTEGER, created TIMESTAMP, updated TIMESTAMP)",
        "INSERT INTO timed VALUES (1, '2024-01-01 00:00:00', '2024-01-03 00:00:00'), \
         (2, '2024-01-03 00:00:00', '2024-01-03 00:00:00')",
        "CREATE TABLE gone (id INTEGER)",
        "CREATE VIEW broken AS SELECT id FROM gone",
        "DROP TABLE gone",
    ]);
    for metric in ["kept", "other", "broken", "absent"] {
        sb.register_sql_pipe(
            metric,
            serde_json::json!({"columns": {"id": "id"}, "target": metric, "sql": "SELECT 1 AS id"}),
        );
    }
    sb.register_sql_pipe(
        "timed",
        serde_json::json!({
            "columns": {"id": "id"},
            "dtypes": {"updated": "datetime"},
            "target": "timed",
            "sql": "SELECT 1 AS id",
        }),
    );
    // The deletion finds these columns through a reference and through a role's dtype.
    for (name, columns) in [
        ("timed", serde_json::json!({"datetime": "updated"})),
        ("seq", serde_json::json!({"datetime": "id"})),
    ] {
        sb.register_sql_pipe(
            &format!("base_{name}"),
            serde_json::json!({"columns": columns, "target": "timed"}),
        );
        sb.register_sql_pipe(
            &format!("child_{name}"),
            serde_json::json!({
                "reference": {"connector": "sql:local", "metric": format!("base_{name}")},
                "target": "timed",
            }),
        );
    }
    sb.register_sql_pipe(
        "text_role",
        serde_json::json!({
            "columns": {"value": "created", "other": "updated"},
            "dtypes": {"value": "string", "other": "string"},
            "target": "timed",
        }),
    );
    let prompt = |args: &[&str]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mrsm-cli"))
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &sb.root)
            .env("MRSM_ROOT_DIR", &sb.root)
            .env("MRSM_PLUGINS_DIR", &sb.plugins)
            .env("MRSM_CONFIG", Sandbox::default_config())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"n\n").unwrap();
        let out = combined(&child.wait_with_output().unwrap());
        assert!(out.contains("No rows were deleted."), "{args:?}\n{out}");
        out
    };
    for action in ["clear", "flush"] {
        let out = prompt(&[action, "pipes", "-m", "kept", "--params", r#"{"v":1}"#]);
        assert!(out.contains("delete 2 rows across 1 pipe "), "{out}");
        assert!(out.contains(r#"Matching params: {"v": 1}"#), "{out}");
        assert!(!out.contains("Unbounded"), "{out}");
    }
    // The deletion ignores a filter on a column which the pipe does not have, so the prompt does too.
    let entire = "THIS WILL DELETE THE ENTIRE TABLE!";
    for action in ["clear", "flush"] {
        let out = prompt(&[action, "pipes", "-m", "kept", "--params", r#"{"vv":1}"#]);
        assert!(out.contains("does not have: 'vv'."), "{out}");
        assert!(out.contains(entire), "{out}");
        assert!(out.contains("delete 3 rows across 1 pipe "), "{out}");
        assert!(!out.contains("Matching params"), "{out}");
    }
    let out = prompt(&[
        "clear",
        "pipes",
        "-m",
        "kept",
        "other",
        "--params",
        r#"{"v":1}"#,
        "--begin",
        "2024-01-01",
    ]);
    assert!(out.contains("delete 3 rows across 2 pipes "), "{out}");
    assert_eq!(out.matches(entire).count(), 1, "{out}");
    assert_eq!(
        out.matches("Ignoring datetime bounds...").count(),
        2,
        "{out}"
    );
    assert!(!out.contains("Newer than"), "{out}");
    // A pipe without a table has no rows to filter.
    let out = prompt(&[
        "clear",
        "pipes",
        "-m",
        "kept",
        "absent",
        "--params",
        r#"{"vv":1}"#,
    ]);
    assert!(out.contains("Unbounded (delete all rows)!"), "{out}");
    // The bounds use the table's first datetime column, not the configured one.
    let out = prompt(&["clear", "pipes", "-m", "timed", "--end", "2024-01-02"]);
    assert!(out.contains("Using column \"created\""), "{out}");
    assert!(out.contains("delete 1 rows across 1 pipe "), "{out}");
    assert!(out.contains("Older than (<)"), "{out}");
    assert!(!out.contains(entire), "{out}");
    for (metric, end, rows) in [("child_timed", "2024-01-02", 0), ("child_seq", "2", 1)] {
        let out = prompt(&["clear", "pipes", "-m", metric, "--end", end]);
        assert!(!out.contains("datetime"), "{out}");
        assert!(
            out.contains(&format!("delete {rows} rows across 1 pipe ")),
            "{out}"
        );
        assert!(out.contains("Older than (<)"), "{out}");
    }
    let out = prompt(&["clear", "pipes", "-m", "text_role", "--end", "2024-01-02"]);
    assert!(out.contains("delete 2 rows across 1 pipe "), "{out}");
    assert!(out.contains(entire), "{out}");
    // A pipe without a table adds nothing to the range.
    let out = prompt(&[
        "clear",
        "pipes",
        "-m",
        "kept",
        "absent",
        "--begin",
        "2024-01-01",
    ]);
    assert_eq!(out.matches(entire).count(), 1, "{out}");
    assert!(out.contains("Unbounded (delete all rows)!"), "{out}");
    let huge = ["--begin", "9223372036854775808"];
    for action in ["clear", "flush"] {
        let out = sb.run(&[&[action, "pipes", "-m", "kept", "--yes"], &huge[..]].concat());
        assert!(!out.status.success());
        assert!(
            combined(&out).contains("is not a usable bound"),
            "{}",
            combined(&out)
        );
    }
    assert_eq!(sb.query_ids("kept"), vec![1, 2, 3]);
    let out = prompt(&["clear", "pipes", "-m", "kept", "absent"]);
    assert!(out.contains("delete 3 rows across 2 pipes "), "{out}");
    assert!(out.contains("Unbounded (delete all rows)!"), "{out}");
    assert!(!out.contains("unknown"), "{out}");
    let out = prompt(&["clear", "pipes", "-m", "kept", "broken"]);
    assert!(
        out.contains("delete at least 3 rows (1 pipe not counted) across 2 pipes "),
        "{out}"
    );
    assert!(out.contains("Could not count the rows of"), "{out}");
    let out = prompt(&["clear", "pipes", "-m", "broken"]);
    assert!(out.contains("delete an unknown number of rows"), "{out}");
    assert_eq!(sb.query_ids("kept"), vec![1, 2, 3]);
}
