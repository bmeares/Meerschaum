//! Fail-closed preflight, coverage accounting, absent SQLite handling, multi-project trees,
//! and structured `--nopretty` JSON tests for `compose explain`, `plan pipes`, and
//! `plan pipelines`.

use std::process::Output;

use super::{Sandbox, combined};

#[test]
fn plan_pipes_and_plan_pipelines_fail_closed_on_unplannable_state() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_state_err (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_state_err VALUES ('2024-01-01 00:00:00', 1, 10)",
    ]);
    sb.register_sql_pipe(
        "state_err_pipe",
        serde_json::json!({
            "columns": {"datetime": "ts", "id": "id"},
            "dtypes": {"ts": "datetime"},
            "sql": "SELECT ts, id, val FROM src_state_err"
        }),
    );
    let init = sb.run(&["sync", "pipes", "-m", "state_err_pipe", "--parents"]);
    assert!(init.status.success(), "{}", combined(&init));

    let reg = sb.run(&[
        "register",
        "pipelines",
        "unreadable_state_gate",
        "-i",
        "sql:local",
        "-c",
        "sql:local",
        "-m",
        "state_err_pipe",
    ]);
    assert!(reg.status.success(), "{}", combined(&reg));

    // Corrupt `mrsm_engine_state` into a broken view so reading the stored definition hash fails.
    sb.exec_sql(&[
        "DROP TABLE mrsm_engine_state",
        "CREATE VIEW mrsm_engine_state AS SELECT pipe_ref, definition_hash FROM missing_engine_state_backing",
    ]);

    // Default `plan pipes` and `plan pipelines` without `--fail-on-flush` stay diagnostic-only (exit 0).
    let plain_pipes = sb.run(&["plan", "pipes", "-m", "state_err_pipe", "--parents"]);
    assert!(plain_pipes.status.success(), "{}", combined(&plain_pipes));
    let plain_pipeline = sb.run(&[
        "plan",
        "pipelines",
        "unreadable_state_gate",
        "-i",
        "sql:local",
    ]);
    assert!(
        plain_pipeline.status.success(),
        "{}",
        combined(&plain_pipeline)
    );

    // `--fail-on-flush` and `--fail-on-rebuild` must both fail closed on unreadable state
    // for both `plan pipes` and `plan pipelines`, naming the affected pipe and cause.
    for flag in ["--fail-on-flush", "--fail-on-rebuild"] {
        let gated_pipes = sb.run(&["plan", "pipes", "-m", "state_err_pipe", "--parents", flag]);
        let pipes_text = combined(&gated_pipes);
        assert!(
            !gated_pipes.status.success(),
            "expected non-zero for plan pipes {flag} with unreadable engine state:\n{pipes_text}"
        );
        assert!(
            pipes_text.contains("state_err_pipe")
                && pipes_text.contains("cannot read its stored definition"),
            "expected pipe name and state-read cause in failure:\n{pipes_text}"
        );

        let gated_pipeline = sb.run(&[
            "plan",
            "pipelines",
            "unreadable_state_gate",
            "-i",
            "sql:local",
            flag,
        ]);
        let pipeline_text = combined(&gated_pipeline);
        assert!(
            !gated_pipeline.status.success(),
            "expected non-zero for plan pipelines {flag} with unreadable engine state:\n{pipeline_text}"
        );
        assert!(
            pipeline_text.contains("state_err_pipe")
                && pipeline_text.contains("cannot read its stored definition"),
            "expected pipe name and state-read cause in failure:\n{pipeline_text}"
        );
    }

    // `compose explain --nopretty --fail-on-flush` also fails closed with `state_read_error`.
    std::fs::write(
        sb.project.join("mrsm-compose.yaml"),
        format!(
            r#"project_name: state_err_proj
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{}"
pipes:
  - connector: sql:local
    metric: state_err_pipe
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val FROM src_state_err"
"#,
            sb.db_path().display()
        ),
    )
    .unwrap();
    let compose_state_err = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(
        !compose_state_err.status.success(),
        "{}",
        combined(&compose_state_err)
    );
    let compose_json = parse_nopretty_json(&compose_state_err);
    assert_eq!(compose_json["ok"], false);
    assert_eq!(compose_json["projects"][0]["status"], "failed");
    assert_eq!(
        compose_json["projects"][0]["errors"][0]["kind"],
        "state_read_error"
    );
    assert_eq!(
        compose_json["projects"][0]["errors"][0]["instance"],
        "sql:local"
    );
}

fn query_rows_json(sb: &Sandbox, sql: &str) -> Vec<String> {
    let (rt, conn) = sb.connector();
    let frame = rt.block_on(conn.read(sql)).expect(sql);
    meerschaum_connector::pipe_ops::frame_to_docs(&frame)
        .into_iter()
        .map(|doc| {
            let mut keys: Vec<_> = doc.keys().cloned().collect();
            keys.sort();
            keys.into_iter()
                .map(|k| format!("{k}={:?}", doc.get(&k)))
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
struct DbSnapshot {
    alpha_rows: Vec<String>,
    beta_rows: Vec<String>,
    mrsm_pipes: Vec<String>,
    engine_state: Vec<String>,
}

fn snapshot_populated_db(sb: &Sandbox) -> DbSnapshot {
    DbSnapshot {
        alpha_rows: query_rows_json(sb, "SELECT ts, id, val FROM sql_local_alpha ORDER BY id"),
        beta_rows: query_rows_json(sb, "SELECT ts, id, val FROM sql_local_beta ORDER BY id"),
        mrsm_pipes: query_rows_json(
            sb,
            "SELECT connector_keys, metric_key, location_key, parameters FROM mrsm_pipes ORDER BY connector_keys, metric_key, location_key",
        ),
        engine_state: query_rows_json(
            sb,
            "SELECT pipe_ref, definition_hash FROM mrsm_engine_state ORDER BY pipe_ref",
        ),
    }
}

#[test]
fn compose_explain_fails_closed_on_cycles_and_unreachable_instances_while_staying_read_only() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_cycle (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_cycle VALUES ('2024-01-01 00:00:00', 1, 10), ('2024-01-02 00:00:00', 2, 20)",
    ]);

    let db = sb.db_path().to_string_lossy().into_owned();
    let base_header = format!(
        r#"project_name: preflight_cycle_demo
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
        remote_down:
          flavor: postgresql
          host: 127.0.0.1
          port: 1
          username: u
          password: p
          database: d
"#
    );

    let compose_v1 = format!(
        r#"{base_header}pipes:
  - connector: sql:local
    metric: alpha
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val FROM src_cycle"
  - connector: sql:local
    metric: beta
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val FROM {{{{ Pipe('sql:local', 'alpha') }}}}"
"#
    );
    let compose_path = sb.project.join("mrsm-compose.yaml");
    std::fs::write(&compose_path, &compose_v1).unwrap();

    // Populate `mrsm_pipes`, destination tables, and `mrsm_engine_state`.
    let up_dry = sb.run(&["compose", "up", "--dry"]);
    assert!(up_dry.status.success(), "{}", combined(&up_dry));
    // The pipes are registered as written, so a second `up` has nothing to update, and beta's
    // `{{ Pipe() }}` reference makes it wait for alpha.
    let again = sb.run(&["compose", "up", "--dry"]);
    assert!(again.status.success(), "{}", combined(&again));
    assert!(
        !combined(&again).contains("Updating parameters"),
        "{}",
        combined(&again)
    );
    let sync = sb.run(&["sync", "pipes", "-t", "preflight_cycle_demo", "--parents"]);
    assert!(sync.status.success(), "{}", combined(&sync));

    let before = snapshot_populated_db(&sb);
    assert_eq!(before.alpha_rows.len(), 2);
    assert_eq!(before.beta_rows.len(), 2);
    assert!(!before.engine_state.is_empty());

    // 1. Material SQL edit under default forward policy -> exit 0, coverage reported.
    let compose_forward = compose_v1.replace(
        "SELECT ts, id, val FROM src_cycle",
        "SELECT ts, id, val + 1 AS val FROM src_cycle",
    );
    std::fs::write(&compose_path, &compose_forward).unwrap();
    let fwd = sb.run(&["compose", "explain", "--force", "--fail-on-flush"]);
    let fwd_text = combined(&fwd);
    assert!(fwd.status.success(), "{fwd_text}");
    assert!(
        fwd_text.contains("preflight_cycle_demo") && fwd_text.contains("2/2"),
        "expected per-project coverage summary in --fail-on-flush banner:\n{fwd_text}"
    );
    assert_eq!(snapshot_populated_db(&sb), before);

    // 2. Same edit with `flush.mode: clear` + `--force --fail-on-flush` -> nonzero + [FLUSH].
    let compose_clear = format!(
        r#"{base_header}pipes:
  - connector: sql:local
    metric: alpha
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val + 1 AS val FROM src_cycle"
      flush:
        mode: clear
  - connector: sql:local
    metric: beta
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val FROM {{{{ Pipe('sql:local', 'alpha') }}}}"
"#
    );
    std::fs::write(&compose_path, &compose_clear).unwrap();
    let clearing = sb.run(&["compose", "explain", "--force", "--fail-on-flush"]);
    let clearing_text = combined(&clearing);
    assert!(!clearing.status.success(), "{clearing_text}");
    assert!(
        clearing_text.contains("[FLUSH]") && clearing_text.contains("alpha"),
        "{clearing_text}"
    );
    assert_eq!(snapshot_populated_db(&sb), before);

    // 3. Same clearing edit with a two-pipe dependency cycle (alpha <-> beta).
    let compose_cycle = format!(
        r#"{base_header}pipes:
  - connector: sql:local
    metric: alpha
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val + 1 AS val FROM {{{{ Pipe('sql:local', 'beta') }}}}"
      flush:
        mode: clear
  - connector: sql:local
    metric: beta
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val FROM {{{{ Pipe('sql:local', 'alpha') }}}}"
"#
    );
    std::fs::write(&compose_path, &compose_cycle).unwrap();
    for flag in ["--fail-on-flush", "--fail-on-rebuild"] {
        let cyclic = sb.run(&["compose", "explain", "--force", flag]);
        let cyclic_text = combined(&cyclic);
        assert!(
            !cyclic.status.success(),
            "expected non-zero for cyclic compose graph under {flag}:\n{cyclic_text}"
        );
        assert!(
            cyclic_text.contains("preflight_cycle_demo")
                && cyclic_text.contains("sql:local")
                && cyclic_text.to_lowercase().contains("cycle"),
            "expected project, instance, and cycle cause:\n{cyclic_text}"
        );
    }
    // Plain `compose explain` without `--fail-on-flush` stays exit 0 with [PREFLIGHT ERROR].
    let cyclic_plain = sb.run(&["compose", "explain"]);
    let cyclic_plain_text = combined(&cyclic_plain);
    assert!(cyclic_plain.status.success(), "{cyclic_plain_text}");
    assert!(
        cyclic_plain_text.contains("[PREFLIGHT ERROR]")
            && cyclic_plain_text.contains("preflight_cycle_demo")
            && cyclic_plain_text.contains("sql:local")
            && cyclic_plain_text.to_lowercase().contains("cycle"),
        "expected [PREFLIGHT ERROR] banner for plain compose explain:\n{cyclic_plain_text}"
    );
    assert_eq!(snapshot_populated_db(&sb), before);

    // 4. Unreachable instance (`sql:remote_down`): fail closed under `--fail-on-flush`,
    //    diagnostic-only exit 0 under plain `compose explain`.
    let compose_unreachable = format!(
        r#"{base_header}pipes:
  - connector: sql:remote_down
    metric: remote_metric
    instance: sql:remote_down
    parameters:
      columns:
        datetime: ts
        id: id
      sql: "SELECT 1 AS ts, 1 AS id"
"#
    );
    std::fs::write(&compose_path, &compose_unreachable).unwrap();
    let down_gated = sb.run(&["compose", "explain", "--fail-on-flush"]);
    let down_gated_text = combined(&down_gated);
    assert!(
        !down_gated.status.success(),
        "expected non-zero for unreachable instance under --fail-on-flush:\n{down_gated_text}"
    );
    assert!(
        down_gated_text.contains("preflight_cycle_demo")
            && down_gated_text.contains("sql:remote_down"),
        "expected project and unreachable instance:\n{down_gated_text}"
    );

    let down_plain = sb.run(&["compose", "explain"]);
    let down_plain_text = combined(&down_plain);
    assert!(down_plain.status.success(), "{down_plain_text}");
    assert!(
        down_plain_text.contains("[PREFLIGHT ERROR]")
            && down_plain_text.contains("sql:remote_down"),
        "expected [PREFLIGHT ERROR] for unreachable instance:\n{down_plain_text}"
    );
    assert_eq!(snapshot_populated_db(&sb), before);
}

fn parse_nopretty_json(out: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(stdout.trim()).unwrap_or_else(|e| {
        panic!(
            "expected strictly one valid JSON document on stdout (parse error: {e}):\n--- stdout ---\n{stdout}\n--- stderr ---\n{}",
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

#[test]
fn compose_explain_empty_temporary_and_absent_sqlite_projects() {
    let sb = Sandbox::new();
    let compose_path = sb.project.join("mrsm-compose.yaml");

    // 1. Intentionally empty project.
    std::fs::write(
        &compose_path,
        "project_name: empty_proj\nconfig:\n  meerschaum:\n    instance: sql:local\n",
    )
    .unwrap();
    let empty_out = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(empty_out.status.success(), "{}", combined(&empty_out));
    let empty_json = parse_nopretty_json(&empty_out);
    assert_eq!(empty_json["ok"], true);
    assert_eq!(empty_json["fail_on_flush"], true);
    assert_eq!(empty_json["eligible_count"], 0);
    assert_eq!(empty_json["planned_count"], 0);
    assert_eq!(empty_json["unplanned_count"], 0);
    assert_eq!(empty_json["projects"][0]["project"], "empty_proj");
    assert_eq!(empty_json["projects"][0]["status"], "empty");
    assert_eq!(empty_json["projects"][0]["eligible_count"], 0);
    assert_eq!(empty_json["projects"][0]["temporary_count"], 0);
    assert!(empty_json["projects"][0]["plan"].is_null());

    // 2. Jobs-only project.
    std::fs::write(
        &compose_path,
        "project_name: jobs_only\nconfig:\n  meerschaum:\n    instance: sql:local\njobs:\n  heartbeat: show version\n",
    )
    .unwrap();
    let jobs_out = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(jobs_out.status.success(), "{}", combined(&jobs_out));
    let jobs_json = parse_nopretty_json(&jobs_out);
    assert_eq!(jobs_json["ok"], true);
    assert_eq!(jobs_json["projects"][0]["project"], "jobs_only");
    assert_eq!(jobs_json["projects"][0]["status"], "empty");
    assert_eq!(jobs_json["projects"][0]["eligible_count"], 0);

    // 3. All-temporary pipes project.
    std::fs::write(
        &compose_path,
        r#"project_name: temp_only
config:
  meerschaum:
    instance: sql:local
pipes:
  - connector: sql:local
    metric: scratch_one
    temporary: true
  - connector: sql:local
    metric: scratch_two
    temporary: true
"#,
    )
    .unwrap();
    let temp_out = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(temp_out.status.success(), "{}", combined(&temp_out));
    let temp_json = parse_nopretty_json(&temp_out);
    assert_eq!(temp_json["ok"], true);
    assert_eq!(temp_json["eligible_count"], 0);
    assert_eq!(temp_json["projects"][0]["status"], "empty");
    assert_eq!(temp_json["projects"][0]["eligible_count"], 0);
    assert_eq!(temp_json["projects"][0]["temporary_count"], 2);

    // 4. Absent local SQLite file (acyclic): passes without creating the SQLite file on disk.
    let absent_db = sb.project.join("never_created_acyclic.db");
    assert!(!absent_db.exists());
    std::fs::write(
        &compose_path,
        format!(
            r#"project_name: absent_acyclic
config:
  meerschaum:
    instance: sql:new_db
    connectors:
      sql:
        new_db:
          flavor: sqlite
          database: "{}"
pipes:
  - connector: sql:new_db
    metric: raw_a
    parameters:
      columns:
        datetime: ts
  - connector: sql:new_db
    metric: derived_b
    parameters:
      columns:
        datetime: ts
      sql: "SELECT * FROM {{{{ Pipe('sql:new_db', 'raw_a') }}}}"
"#,
            absent_db.display()
        ),
    )
    .unwrap();
    let absent_ok = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(absent_ok.status.success(), "{}", combined(&absent_ok));
    assert!(
        !absent_db.exists(),
        "compose explain must NEVER create absent SQLite files"
    );
    let absent_ok_json = parse_nopretty_json(&absent_ok);
    assert_eq!(absent_ok_json["ok"], true);
    assert_eq!(absent_ok_json["eligible_count"], 2);
    assert_eq!(absent_ok_json["planned_count"], 2);
    assert_eq!(absent_ok_json["unplanned_count"], 0);
    assert_eq!(absent_ok_json["blocking_flush_count"], 0);
    assert_eq!(absent_ok_json["projects"][0]["status"], "planned");
    assert_eq!(
        absent_ok_json["projects"][0]["planned_pipes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(absent_ok_json["projects"][0]["plan"].is_object());

    // 5. Absent local SQLite file with a dependency cycle: fails closed AND never creates the file.
    let absent_cyclic_db = sb.project.join("never_created_cyclic.db");
    assert!(!absent_cyclic_db.exists());
    std::fs::write(
        &compose_path,
        format!(
            r#"project_name: absent_cyclic
config:
  meerschaum:
    instance: sql:new_db
    connectors:
      sql:
        new_db:
          flavor: sqlite
          database: "{}"
pipes:
  - connector: sql:new_db
    metric: cyc_a
    parameters:
      columns:
        datetime: ts
      sql: "SELECT * FROM {{{{ Pipe('sql:new_db', 'cyc_b') }}}}"
  - connector: sql:new_db
    metric: cyc_b
    parameters:
      columns:
        datetime: ts
      sql: "SELECT * FROM {{{{ Pipe('sql:new_db', 'cyc_a') }}}}"
"#,
            absent_cyclic_db.display()
        ),
    )
    .unwrap();
    let absent_cyc = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(
        !absent_cyc.status.success(),
        "cyclic absent SQLite project must fail --fail-on-flush:\n{}",
        combined(&absent_cyc)
    );
    assert!(
        !absent_cyclic_db.exists(),
        "cyclic compose explain must STILL never create absent SQLite files"
    );
    let absent_cyc_json = parse_nopretty_json(&absent_cyc);
    assert_eq!(absent_cyc_json["ok"], false);
    assert_eq!(absent_cyc_json["fail_on_flush"], true);
    assert_eq!(absent_cyc_json["eligible_count"], 2);
    assert_eq!(absent_cyc_json["planned_count"], 0);
    assert_eq!(absent_cyc_json["unplanned_count"], 2);
    assert_eq!(absent_cyc_json["projects"][0]["status"], "failed");
    assert_eq!(
        absent_cyc_json["projects"][0]["errors"][0]["kind"],
        "dependency_cycle"
    );
    assert_eq!(
        absent_cyc_json["projects"][0]["errors"][0]["project"],
        "absent_cyclic"
    );
    assert_eq!(
        absent_cyc_json["projects"][0]["errors"][0]["instance"],
        "sql:new_db"
    );
    assert!(absent_cyc_json["projects"][0]["plan"].is_null());

    // Without `--fail-on-flush`, `--nopretty` emits the exact same structured error JSON and exits 0.
    let absent_cyc_plain = sb.run(&["compose", "explain", "--nopretty"]);
    assert!(
        absent_cyc_plain.status.success(),
        "{}",
        combined(&absent_cyc_plain)
    );
    let absent_cyc_plain_json = parse_nopretty_json(&absent_cyc_plain);
    assert_eq!(absent_cyc_plain_json["ok"], false);
    assert_eq!(absent_cyc_plain_json["fail_on_flush"], false);
    assert_eq!(
        absent_cyc_plain_json["projects"][0]["errors"][0]["kind"],
        "dependency_cycle"
    );
    assert!(!absent_cyclic_db.exists());

    // 6. Mixed live SQLite + absent SQLite in one project: both plan cleanly without creating absent file.
    sb.exec_sql(&[
        "CREATE TABLE src_mix (ts TEXT, id INTEGER)",
        "INSERT INTO src_mix VALUES ('2024-01-01 00:00:00', 1)",
    ]);
    let mixed_absent_db = sb.project.join("mixed_absent.db");
    std::fs::write(
        &compose_path,
        format!(
            r#"project_name: mixed_proj
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{}"
        brand_new:
          flavor: sqlite
          database: "{}"
pipes:
  - connector: sql:local
    metric: live_pipe
    instance: sql:local
    parameters:
      columns:
        datetime: ts
        id: id
      sql: "SELECT ts, id FROM src_mix"
  - connector: sql:brand_new
    metric: new_pipe
    instance: sql:brand_new
    parameters:
      columns:
        datetime: ts
"#,
            sb.db_path().display(),
            mixed_absent_db.display()
        ),
    )
    .unwrap();
    let mixed_out = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(mixed_out.status.success(), "{}", combined(&mixed_out));
    assert!(
        !mixed_absent_db.exists(),
        "mixed project must not create absent SQLite file"
    );
    let mixed_json = parse_nopretty_json(&mixed_out);
    assert_eq!(mixed_json["ok"], true);
    assert_eq!(mixed_json["eligible_count"], 2);
    assert_eq!(mixed_json["planned_count"], 2);
    assert_eq!(mixed_json["unplanned_count"], 0);
    assert_eq!(mixed_json["projects"][0]["status"], "planned");
}

#[test]
fn compose_explain_multi_project_tree_and_nopretty_json_contract() {
    let sb = Sandbox::new();
    sb.exec_sql(&[
        "CREATE TABLE src_tree (ts TEXT, id INTEGER, val INTEGER)",
        "INSERT INTO src_tree VALUES ('2024-01-01 00:00:00', 1, 10)",
    ]);
    let db = sb.db_path().to_string_lossy().into_owned();
    let proj_dir = sb.project.join("projects");
    std::fs::create_dir_all(&proj_dir).unwrap();

    // Write valid first project and populate live DB + engine ledger for it.
    let ok_yaml = format!(
        r#"project_name: proj_ok
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
pipes:
  - connector: sql:local
    metric: ok_metric
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val FROM src_tree"
"#
    );
    std::fs::write(proj_dir.join("ok.yaml"), &ok_yaml).unwrap();
    let up_ok = sb.run(&["compose", "up", "--dry", "--file", "projects/ok.yaml"]);
    assert!(up_ok.status.success(), "{}", combined(&up_ok));
    let sync_ok = sb.run(&["sync", "pipes", "-m", "ok_metric", "--parents"]);
    assert!(sync_ok.status.success(), "{}", combined(&sync_ok));

    let snapshot_ok = || {
        (
            query_rows_json(
                &sb,
                "SELECT ts, id, val FROM sql_local_ok_metric ORDER BY id",
            ),
            query_rows_json(
                &sb,
                "SELECT connector_keys, metric_key, location_key, parameters FROM mrsm_pipes ORDER BY connector_keys, metric_key, location_key",
            ),
            query_rows_json(
                &sb,
                "SELECT pipe_ref, definition_hash FROM mrsm_engine_state ORDER BY pipe_ref",
            ),
        )
    };
    let before = snapshot_ok();

    // 0. Plain `compose explain` (without `--fail-on-flush`) on a clean up-to-date project
    //    prints the explain table and omits the `Syncing Engine Preflight` banner (preserving
    //    v4 stdout parity).
    let clean_plain = sb.run(&["compose", "explain", "--file", "projects/ok.yaml"]);
    let clean_plain_text = combined(&clean_plain);
    assert!(clean_plain.status.success(), "{clean_plain_text}");
    assert!(
        clean_plain_text.contains("Up-to-date"),
        "expected clean up-to-date table in plain compose explain:\n{clean_plain_text}"
    );
    assert!(
        !clean_plain_text.contains("Syncing Engine Preflight"),
        "clean up-to-date plain compose explain must omit Syncing Engine Preflight banner:\n{clean_plain_text}"
    );
    assert_eq!(snapshot_ok(), before);

    // 1. Multi-project tree: valid `proj_ok` + cyclic `proj_cycle` + unreachable `proj_down`.
    std::fs::write(
        proj_dir.join("cycle.yaml"),
        r#"project_name: proj_cycle
pipes:
  - connector: sql:local
    metric: loop_a
    parameters:
      columns:
        datetime: ts
      sql: "SELECT * FROM {{ Pipe('sql:local', 'loop_b') }}"
  - connector: sql:local
    metric: loop_b
    parameters:
      columns:
        datetime: ts
      sql: "SELECT * FROM {{ Pipe('sql:local', 'loop_a') }}"
"#,
    )
    .unwrap();
    std::fs::write(
        proj_dir.join("down.yaml"),
        r#"project_name: proj_down
pipes:
  - connector: sql:remote_down
    metric: down_metric
    instance: sql:remote_down
    parameters:
      columns:
        datetime: ts
"#,
    )
    .unwrap();
    let root_compose = sb.project.join("mrsm-compose.yaml");
    std::fs::write(
        &root_compose,
        format!(
            r#"project_name: tree_root
include:
  - projects/ok.yaml
  - projects/cycle.yaml
  - projects/down.yaml
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
        remote_down:
          flavor: postgresql
          host: 127.0.0.1
          port: 1
          username: u
          password: p
          database: d
"#
        ),
    )
    .unwrap();

    let tree_out = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(
        !tree_out.status.success(),
        "multi-project tree with failing later projects must exit non-zero:\n{}",
        combined(&tree_out)
    );
    let tree_json = parse_nopretty_json(&tree_out);
    assert_eq!(tree_json["ok"], false);
    assert_eq!(tree_json["fail_on_flush"], true);
    assert_eq!(tree_json["eligible_count"], 4);
    assert_eq!(tree_json["planned_count"], 1);
    assert_eq!(tree_json["unplanned_count"], 3);
    assert_eq!(tree_json["blocking_flush_count"], 0);
    assert_eq!(tree_json["definition_changed_count"], 0);

    let projects = tree_json["projects"].as_array().unwrap();
    assert_eq!(
        projects.len(),
        4,
        "all projects must be evaluated: {tree_json}"
    );
    let by_name = |name: &str| {
        projects
            .iter()
            .find(|p| p["project"] == name)
            .unwrap_or_else(|| panic!("missing project {name} in {tree_json}"))
    };
    let p_ok = by_name("proj_ok");
    assert_eq!(p_ok["status"], "planned");
    assert_eq!(p_ok["eligible_count"], 1);
    assert_eq!(p_ok["planned_count"], 1);
    assert_eq!(p_ok["unplanned_count"], 0);
    assert!(p_ok["errors"].as_array().unwrap().is_empty());
    assert!(p_ok["plan"].is_object());

    let p_cyc = by_name("proj_cycle");
    assert_eq!(p_cyc["status"], "failed");
    assert_eq!(p_cyc["eligible_count"], 2);
    assert_eq!(p_cyc["planned_count"], 0);
    assert_eq!(p_cyc["unplanned_count"], 2);
    assert_eq!(p_cyc["errors"][0]["kind"], "dependency_cycle");
    assert_eq!(p_cyc["errors"][0]["project"], "proj_cycle");
    assert_eq!(p_cyc["errors"][0]["instance"], "sql:local");

    let p_down = by_name("proj_down");
    assert_eq!(p_down["status"], "failed");
    assert_eq!(p_down["eligible_count"], 1);
    assert_eq!(p_down["planned_count"], 0);
    assert_eq!(p_down["unplanned_count"], 1);
    assert_eq!(p_down["errors"][0]["kind"], "unreachable_instance");
    assert_eq!(p_down["errors"][0]["project"], "proj_down");
    assert_eq!(p_down["errors"][0]["instance"], "sql:remote_down");

    let p_root = by_name("tree_root");
    assert_eq!(p_root["status"], "empty");
    assert_eq!(p_root["eligible_count"], 0);
    assert!(
        tree_json["lint"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["code"] == "unreachable-instance"),
        "expected unreachable-instance in JSON lint: {}",
        tree_json["lint"]
    );
    assert_eq!(snapshot_ok(), before);

    // 2. Broken `include:` file (`include-load-failed`): fails closed under `--fail-on-flush`,
    //    diagnostic-only exit 0 under plain `compose explain`.
    std::fs::write(
        proj_dir.join("broken.yaml"),
        "project_name: [unclosed\n  bad: : :\n",
    )
    .unwrap();
    std::fs::write(
        &root_compose,
        format!(
            r#"project_name: tree_root
include:
  - projects/ok.yaml
  - projects/broken.yaml
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
"#
        ),
    )
    .unwrap();
    let broken_gated = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(
        !broken_gated.status.success(),
        "broken include must fail --fail-on-flush:\n{}",
        combined(&broken_gated)
    );
    let broken_json = parse_nopretty_json(&broken_gated);
    assert_eq!(broken_json["ok"], false);
    assert!(
        broken_json["tree_errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["code"] == "include-load-failed"
                && e["message"].as_str().unwrap_or("").contains("broken.yaml")),
        "expected include-load-failed in tree_errors: {broken_json}"
    );
    assert!(
        broken_json["projects"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["project"] == "proj_ok" && p["status"] == "planned"),
        "valid project should still be evaluated alongside broken include: {broken_json}"
    );
    let broken_plain = sb.run(&["compose", "explain"]);
    let broken_plain_text = combined(&broken_plain);
    assert!(broken_plain.status.success(), "{broken_plain_text}");
    assert!(
        broken_plain_text.contains("[PREFLIGHT ERROR]")
            && broken_plain_text.contains("include-load-failed"),
        "expected tree error in plain explain banner:\n{broken_plain_text}"
    );
    assert_eq!(snapshot_ok(), before);

    // 3. Duplicate project names (`duplicate-project-name`): fails closed AND evaluates both
    //    projects by positional index without shadowing!
    std::fs::create_dir_all(proj_dir.join("dup_a")).unwrap();
    std::fs::create_dir_all(proj_dir.join("dup_b")).unwrap();
    std::fs::write(
        proj_dir.join("dup_a/mrsm-compose.yaml"),
        r#"project_name: dup_proj
pipes:
  - connector: sql:local
    metric: pipe_from_a
    parameters:
      columns:
        datetime: ts
"#,
    )
    .unwrap();
    std::fs::write(
        proj_dir.join("dup_b/mrsm-compose.yaml"),
        r#"project_name: dup_proj
pipes:
  - connector: sql:local
    metric: pipe_from_b
    parameters:
      columns:
        datetime: ts
"#,
    )
    .unwrap();
    std::fs::write(
        &root_compose,
        format!(
            r#"project_name: tree_root
include:
  - projects/dup_a/mrsm-compose.yaml
  - projects/dup_b/mrsm-compose.yaml
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
"#
        ),
    )
    .unwrap();
    let dup_gated = sb.run(&["compose", "explain", "--nopretty", "--fail-on-flush"]);
    assert!(
        !dup_gated.status.success(),
        "duplicate project names must fail --fail-on-flush:\n{}",
        combined(&dup_gated)
    );
    let dup_json = parse_nopretty_json(&dup_gated);
    assert_eq!(dup_json["ok"], false);
    assert!(
        dup_json["tree_errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["code"] == "duplicate-project-name"
                && e["message"].as_str().unwrap_or("").contains("dup_proj")),
        "expected duplicate-project-name in tree_errors: {dup_json}"
    );
    let dup_projects: Vec<_> = dup_json["projects"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["project"] == "dup_proj")
        .collect();
    assert_eq!(
        dup_projects.len(),
        2,
        "both duplicate-named projects must be evaluated by index: {dup_json}"
    );
    let all_dup_pipes: Vec<String> = dup_projects
        .iter()
        .flat_map(|p| p["eligible_pipes"].as_array().unwrap().iter())
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    assert!(
        all_dup_pipes.iter().any(|p| p.contains("pipe_from_a"))
            && all_dup_pipes.iter().any(|p| p.contains("pipe_from_b")),
        "positional pairing must not shadow duplicate project names: {all_dup_pipes:?}"
    );
    let dup_plain = sb.run(&["compose", "explain"]);
    assert!(dup_plain.status.success(), "{}", combined(&dup_plain));
    assert_eq!(snapshot_ok(), before);

    // 4. Clearing flush under `--nopretty --force --fail-on-flush` reports blocking_flushes & definition_changes.
    let clearing_yaml = format!(
        r#"project_name: proj_ok
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
pipes:
  - connector: sql:local
    metric: ok_metric
    parameters:
      columns:
        datetime: ts
        id: id
      dtypes:
        ts: datetime
      sql: "SELECT ts, id, val + 99 AS val FROM src_tree"
      flush:
        mode: clear
"#
    );
    std::fs::write(proj_dir.join("ok_clear.yaml"), &clearing_yaml).unwrap();
    let clear_json_out = sb.run(&[
        "compose",
        "explain",
        "--file",
        "projects/ok_clear.yaml",
        "--nopretty",
        "--force",
        "--fail-on-flush",
    ]);
    assert!(
        !clear_json_out.status.success(),
        "{}",
        combined(&clear_json_out)
    );
    let clear_json = parse_nopretty_json(&clear_json_out);
    assert_eq!(clear_json["ok"], false);
    assert_eq!(clear_json["blocking_flush_count"], 1);
    assert_eq!(clear_json["definition_changed_count"], 1);
    assert_eq!(clear_json["projects"][0]["status"], "planned");
    assert_eq!(
        clear_json["projects"][0]["blocking_flushes"],
        serde_json::json!(["sql:local|sql:local|ok_metric|None"])
    );
    assert_eq!(
        clear_json["projects"][0]["definition_changes"],
        serde_json::json!(["sql:local|sql:local|ok_metric|None"])
    );
    assert_eq!(snapshot_ok(), before);

    // 5. `compose explain --nopretty` when `compose_native` errors in a later project of a
    //    multi-project tree (after an earlier project succeeded into `explain_models`):
    //    must emit strictly one valid JSON document with `ok: false`, record `compose-error`
    //    without a spurious `project-model-mismatch`, never leak Rich tables or info lines
    //    to stdout, and exit non-zero.
    std::fs::write(
        proj_dir.join("malformed_pipe.yaml"),
        r#"project_name: proj_malformed
pipes:
  - connector: sql:local
    metric: broken_metric
    bogus_pipe_kw: 123
"#,
    )
    .unwrap();
    std::fs::write(
        &root_compose,
        format!(
            r#"project_name: tree_root
include:
  - projects/ok.yaml
  - projects/malformed_pipe.yaml
config:
  meerschaum:
    instance: sql:local
    connectors:
      sql:
        local:
          flavor: sqlite
          database: "{db}"
"#
        ),
    )
    .unwrap();
    for args in [
        &["compose", "explain", "--nopretty"][..],
        &["compose", "explain", "--nopretty", "--fail-on-flush"][..],
    ] {
        let malformed_out = sb.run(args);
        assert!(
            !malformed_out.status.success(),
            "expected non-zero exit for {args:?} on malformed pipe definition:\n{}",
            combined(&malformed_out)
        );
        let malformed_json = parse_nopretty_json(&malformed_out);
        assert_eq!(malformed_json["ok"], false, "{malformed_json}");
        let tree_errors = malformed_json["tree_errors"].as_array().unwrap();
        assert!(
            tree_errors.iter().any(|e| e["code"] == "compose-error"),
            "expected compose-error in tree_errors: {malformed_json}"
        );
        assert!(
            !tree_errors
                .iter()
                .any(|e| e["code"] == "project-model-mismatch"),
            "must not emit spurious project-model-mismatch on compose_native error: {malformed_json}"
        );
        assert!(
            malformed_json["projects"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["project"] == "proj_ok" && p["status"] == "planned"),
            "already-explained project should still appear in projects: {malformed_json}"
        );
    }
    assert_eq!(snapshot_ok(), before);
}
