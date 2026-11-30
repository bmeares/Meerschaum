//! End-to-end CLI tests for `mrsm reconcile runs` and `mrsm abandon run <id>`:
//! - Live subprocess killed via `SIGKILL` mid-run: live run is refused, killed run is flagged as
//!   detached in `rename pipe` refusal, `--dry` previews without mutating, `abandon run` finalizes
//!   the run and releases dead-holder leases, and `rename pipe` then succeeds.
//! - Non-local / remote-host runs: live pipe lease, live admission lease, and recent activity are
//!   all refused; stale detached runs (such as a production restore on another host) finalize.
//! - Normal `sync pipelines` subprocess finishes with non-null `finished`, zero lingering leases,
//!   and zero Tokio teardown panic on stderr.
//! - `MRSM_TEST_TIMESCALE_URI`-gated TimescaleDB test verifying compressed `mrsm_engine_runs` /
//!   `mrsm_engine_nodes` chunks and compressed user hypertable rename after abandoning a detached
//!   run.

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use meerschaum_connector::pipe_ops::engine_state_pipe;
use meerschaum_connector::{DataQuery, SyncOptions};
use meerschaum_connector_sql::{
    SqlConnector,
    flavor::Flavor,
    uri::{ConnectionSpec, ConnectorAttributes},
};
use meerschaum_core::{Pipe, Value};
use meerschaum_engine::{
    ADMISSION_LEASE_METRIC, Action, NodeRow, PipeRef, ReconcileAction, ReconcileReport, RunRecord,
    RunRow,
};
use meerschaum_kernel::docs::frame_from_docs;
use meerschaum_kernel::value::Value as KValue;

struct Sandbox {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    plugins: PathBuf,
}

impl Sandbox {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let plugins = tmp.path().join("plugins");
        std::fs::create_dir_all(root.join("sqlite")).unwrap();
        std::fs::create_dir_all(&plugins).unwrap();
        Self {
            _tmp: tmp,
            root,
            plugins,
        }
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("sqlite/mrsm_local.db")
    }

    fn connector(&self) -> (tokio::runtime::Runtime, Arc<SqlConnector>) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let attrs = ConnectorAttributes {
            flavor: Some(Flavor::Sqlite),
            database: Some(self.db_path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        let conn = Arc::new(
            rt.block_on(SqlConnector::connect(
                "local",
                ConnectionSpec::from_attributes(&attrs).unwrap(),
            ))
            .unwrap(),
        );
        (rt, conn)
    }

    fn config_json(&self) -> String {
        serde_json::json!({
            "meerschaum": {
                "instance": "sql:local",
                "connectors": {
                    "sql": {
                        "local": {
                            "flavor": "sqlite",
                            "database": self.db_path().to_string_lossy(),
                        }
                    }
                }
            }
        })
        .to_string()
    }

    fn run_cli(&self, args: &[&str]) -> Output {
        self.run_cli_with_config(args, &self.config_json(), &[])
    }

    fn run_cli_with_config(
        &self,
        args: &[&str],
        config: &str,
        extra_env: &[(&str, &str)],
    ) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mrsm-cli"));
        for (key, _) in std::env::vars() {
            if key.starts_with("MRSM_") || matches!(key.as_str(), "RUST_LOG" | "NO_COLOR" | "TERM")
            {
                command.env_remove(key);
            }
        }
        command
            .current_dir(&self.root)
            .env("MRSM_ROOT_DIR", &self.root)
            .env("MRSM_PLUGINS_DIR", &self.plugins)
            .env("MRSM_CONFIG", config)
            .env("NO_COLOR", "1")
            .args(args);
        for (k, v) in extra_env {
            command.env(k, v);
        }
        command.output().unwrap()
    }

    fn register_and_seed_pipe(&self, ck: &str, mk: &str, lk: Option<&str>) -> Pipe {
        let (rt, conn) = self.connector();
        let mut pipe = Pipe::builder(ck, mk)
            .location(lk)
            .instance("sql:local")
            .build()
            .unwrap();
        pipe.set_parameters(
            Value::from_json_str(
                r#"{"columns": {"datetime": "dt", "id": "id"}, "dtypes": {"dt": "datetime", "id": "int", "val": "float"}}"#,
            )
            .unwrap()
            .to_map(),
        );
        let reg = rt.block_on(conn.register_pipe(&pipe));
        assert!(reg.success, "register: {}", reg.message);
        let docs: Vec<meerschaum_connector::pipe_ops::Doc> = (0..3)
            .map(|i| {
                let mut d = meerschaum_connector::pipe_ops::Doc::new();
                d.insert(
                    "dt".into(),
                    KValue::Str(format!("2026-11-20T0{i}:00:00+00:00")),
                );
                d.insert("id".into(), KValue::Int(i + 1));
                d.insert("val".into(), KValue::Float((i + 1) as f64 * 10.0));
                d
            })
            .collect();
        let frame = frame_from_docs(&docs).unwrap();
        let sync = rt.block_on(conn.sync_pipe(&pipe, frame, &SyncOptions::default()));
        assert!(sync.success, "seed sync: {}", sync.message);
        pipe
    }
}

fn parse_reconcile_json(output: &Output) -> (bool, String, ReconcileReport) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let line = stdout
        .lines()
        .find(|l| l.trim_start().starts_with('{'))
        .unwrap_or_else(|| panic!("expected JSON output; stdout={stdout}\nstderr={stderr}"));
    let value: serde_json::Value = serde_json::from_str(line)
        .unwrap_or_else(|e| panic!("invalid JSON ({e}): {line}\nstderr={stderr}"));
    let success = value["success"].as_bool().unwrap();
    let message = value["message"].as_str().unwrap_or("").to_string();
    let report: ReconcileReport = serde_json::from_value(value["report"].clone()).unwrap();
    (success, message, report)
}

async fn write_open_run(
    conn: Arc<SqlConnector>,
    instance_keys: &str,
    run_id: &str,
    pipe: &Pipe,
    holder: &str,
    started: chrono::DateTime<Utc>,
) {
    let pipe_ref = PipeRef::from_pipe(pipe);
    let mut node = NodeRow::new(run_id, &pipe_ref, Action::Root, "root");
    node.started = Some(started);
    node.attempts = 1;
    let record = RunRecord {
        run: RunRow {
            run_id: run_id.to_string(),
            started,
            finished: None,
            success: None,
            message: None,
            targets: vec![pipe_ref],
            workers: 1,
            num_nodes: 1,
            resumed_from: None,
            holder: holder.to_string(),
            selection: None,
        },
        nodes: vec![node],
    };
    let registry =
        Arc::new(meerschaum_engine::StaticRegistry::new().with_instance(instance_keys, conn));
    let state = meerschaum_engine::InstanceState::new(registry, instance_keys);
    use meerschaum_engine::StateWriter as _;
    state.record_run(&record).await.unwrap();
}

#[cfg(unix)]
#[test]
fn killed_pipeline_subprocess_reconciles_and_unblocks_rename() {
    let sb = Sandbox::new();
    let pipe = sb.register_and_seed_pipe("sql:local", "sessions", None);

    // Spawn a real subprocess to own the unfinished run and pipe lease.
    let mut child = Command::new("sleep").arg("60").spawn().unwrap();
    let child_pid = child.id();
    let host = meerschaum_core::holder::host_name().expect("unix hostname");
    let holder = format!("mrsm:{host}:{child_pid}");
    let run_id = "demo-pipeline-2026-11-29T13-10-57.281613Z-a9fbbb8a";

    {
        let (rt, conn) = sb.connector();
        rt.block_on(async {
            write_open_run(
                conn.clone(),
                "sql:local",
                run_id,
                &pipe,
                &holder,
                Utc::now(),
            )
            .await;
            let acquired = conn
                .acquire_pipe_lease(&pipe, &holder, Duration::from_secs(60))
                .await
                .unwrap();
            assert!(acquired);
        });
    }

    // 1. While the owning process is LIVE:
    //    - `abandon run` refuses (non-zero exit) and leaves the run unfinished.
    //    - `reconcile runs --dry` reports `refused_live`.
    //    - `rename pipe` refuses and explains it is an active run.
    let abandon_live = sb.run_cli(&["abandon", "run", run_id, "-i", "sql:local", "--nopretty"]);
    assert!(
        !abandon_live.status.success(),
        "abandon run must refuse live owner: stdout={} stderr={}",
        String::from_utf8_lossy(&abandon_live.stdout),
        String::from_utf8_lossy(&abandon_live.stderr)
    );
    let (ok, _, report) = parse_reconcile_json(&abandon_live);
    assert!(!ok);
    assert_eq!(report.runs.len(), 1);
    assert_eq!(report.runs[0].action, ReconcileAction::RefusedLive);

    let dry_live = sb.run_cli(&[
        "reconcile",
        "runs",
        "--dry",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(dry_live.status.success());
    let (_, _, dry_report) = parse_reconcile_json(&dry_live);
    assert_eq!(dry_report.runs.len(), 1);
    assert_eq!(dry_report.runs[0].action, ReconcileAction::RefusedLive);

    // 2. Kill the owning process mid-run with SIGKILL (simulating OOM / hard crash).
    child.kill().unwrap();
    let _ = child.wait();

    // Release the pipe lease? NO — keep it held by the dead PID! `abandon run` must prove the
    // local PID is dead, finalize the run, and release the dead holder's lingering lease itself.
    // First, verify `rename pipe` refuses while the lease/run are still open.
    let rename_blocked = sb.run_cli(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "sessions",
        "--to-metric",
        "unclassified",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(!rename_blocked.status.success());

    // Also test rename refusal when only the detached run blocks (lease already expired):
    // verify the refusal message explicitly points to `mrsm abandon run` / `reconcile runs`.
    {
        let (rt, conn) = sb.connector();
        // Temporarily test the refusal message with a separate pipe whose lease is absent.
        let pipe_no_lease = sb.register_and_seed_pipe("sql:local", "detached_only", None);
        let run_hint = "hint-run-2026-11-25T00-45-36.509816Z-33b3aa83";
        rt.block_on(write_open_run(
            conn.clone(),
            "sql:local",
            run_hint,
            &pipe_no_lease,
            &holder,
            Utc::now() - TimeDelta::hours(2),
        ));
        let rename_hint = sb.run_cli(&[
            "rename",
            "pipe",
            "-c",
            "sql:local",
            "-m",
            "detached_only",
            "--to-metric",
            "detached_renamed",
            "-i",
            "sql:local",
            "--nopretty",
        ]);
        assert!(!rename_hint.status.success());
        let hint_out = String::from_utf8_lossy(&rename_hint.stdout);
        assert!(
            hint_out.contains("detached unfinished engine run")
                && hint_out.contains(&format!("mrsm abandon run {run_hint}"))
                && hint_out.contains("mrsm reconcile runs"),
            "rename refusal should explain how to finalize detached run: {hint_out}"
        );
    }

    // 3. `--dry` lists what would change without mutating `mrsm_engine_runs`.
    let dry_dead = sb.run_cli(&[
        "abandon",
        "run",
        run_id,
        "--dry",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(
        dry_dead.status.success(),
        "dry abandon failed: stdout={} stderr={}",
        String::from_utf8_lossy(&dry_dead.stdout),
        String::from_utf8_lossy(&dry_dead.stderr)
    );
    let (ok, _, dry_report) = parse_reconcile_json(&dry_dead);
    assert!(ok);
    assert!(dry_report.dry_run);
    assert_eq!(dry_report.runs.len(), 1);
    assert_eq!(dry_report.runs[0].action, ReconcileAction::WouldFinalize);
    assert_eq!(dry_report.runs[0].nodes_updated, 1);

    // Confirm `--dry` wrote nothing.
    {
        let (rt, conn) = sb.connector();
        let runs_pipe = engine_state_pipe("sql:local", "engine_runs").unwrap();
        let df = rt
            .block_on(conn.get_pipe_data(&runs_pipe, &DataQuery::default()))
            .unwrap()
            .unwrap();
        let docs = meerschaum_connector::pipe_ops::frame_to_docs(&df);
        let row = docs
            .iter()
            .find(|d| matches!(d.get("run_id"), Some(KValue::Str(s)) if s == run_id))
            .unwrap();
        assert!(
            row.get("finished").is_none_or(KValue::is_na),
            "dry run must not set finished: {row:?}"
        );
    }

    // 4. Finalize the killed run via `mrsm abandon run <id>` (releases dead holder's pipe lease too).
    let abandon_dead = sb.run_cli(&["abandon", "run", run_id, "-i", "sql:local", "--nopretty"]);
    assert!(
        abandon_dead.status.success(),
        "abandon dead run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&abandon_dead.stdout),
        String::from_utf8_lossy(&abandon_dead.stderr)
    );
    let (ok, _, report) = parse_reconcile_json(&abandon_dead);
    assert!(ok);
    assert_eq!(report.runs.len(), 1);
    assert_eq!(report.runs[0].action, ReconcileAction::Finalized);
    assert_eq!(report.runs[0].nodes_updated, 1);
    assert_eq!(report.runs[0].leases_released, 1);
    assert!(report.runs[0].finished.is_some());
    assert!(report.runs[0].message.starts_with("Abandoned:"));

    // 5. `mrsm rename pipe` now proceeds cleanly and preserves all rows!
    let rename_ok = sb.run_cli(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "sessions",
        "--to-metric",
        "unclassified",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(
        rename_ok.status.success(),
        "rename after abandon failed: stdout={} stderr={}",
        String::from_utf8_lossy(&rename_ok.stdout),
        String::from_utf8_lossy(&rename_ok.stderr)
    );
    let (rt, conn) = sb.connector();
    let mut renamed = Pipe::builder("sql:local", "unclassified")
        .instance("sql:local")
        .build()
        .unwrap();
    let attrs = rt.block_on(conn.get_pipe_attributes(&renamed)).unwrap();
    renamed.set_parameters(attrs.get("parameters").unwrap().to_map());
    let count = rt
        .block_on(conn.get_pipe_rowcount(&renamed, &DataQuery::default()))
        .unwrap();
    assert_eq!(count, Some(3));
}

#[test]
fn reconcile_runs_refuses_live_lease_and_recent_remote_and_finalizes_stale_remote() {
    let sb = Sandbox::new();
    let pipe_leased = sb.register_and_seed_pipe("sql:local", "p_leased", None);
    let pipe_admitted = sb.register_and_seed_pipe("sql:local", "p_admitted", None);
    let pipe_recent = sb.register_and_seed_pipe("sql:local", "p_recent", None);
    let pipe_stale = sb.register_and_seed_pipe("sql:local", "p_stale", None);

    let remote_holder = "mrsm:other-host-xyz:4242";
    let run_leased = "remote-leased-2026-11-25T00-00-00.000000Z-11111111";
    let run_admitted = "remote-admitted-2026-11-25T00-00-00.000000Z-22222222";
    let run_recent = "remote-recent-2026-11-30T00-00-00.000000Z-33333333";
    let run_stale = "remote-stale-2026-11-25T00-45-36.509816Z-33b3aa83";

    {
        let (rt, conn) = sb.connector();
        rt.block_on(async {
            let old = Utc::now() - TimeDelta::days(3);
            write_open_run(
                conn.clone(),
                "sql:local",
                run_leased,
                &pipe_leased,
                remote_holder,
                old,
            )
            .await;
            assert!(
                conn.acquire_pipe_lease(&pipe_leased, remote_holder, Duration::from_secs(60))
                    .await
                    .unwrap()
            );

            write_open_run(
                conn.clone(),
                "sql:local",
                run_admitted,
                &pipe_admitted,
                remote_holder,
                old,
            )
            .await;
            let admit_pipe = Pipe::builder("mrsm", ADMISSION_LEASE_METRIC)
                .location(Some(run_admitted))
                .instance("sql:local")
                .build()
                .unwrap();
            assert!(
                conn.acquire_pipe_lease(
                    &admit_pipe,
                    "some-admission-holder",
                    Duration::from_secs(300)
                )
                .await
                .unwrap()
            );

            write_open_run(
                conn.clone(),
                "sql:local",
                run_recent,
                &pipe_recent,
                remote_holder,
                Utc::now() - TimeDelta::seconds(10),
            )
            .await;

            write_open_run(
                conn.clone(),
                "sql:local",
                run_stale,
                &pipe_stale,
                remote_holder,
                old,
            )
            .await;
        });
    }

    // Dry run sees all 4 unfinished runs: only `run_stale` is eligible (`would_finalize`).
    let dry = sb.run_cli(&[
        "reconcile",
        "runs",
        "--dry",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(dry.status.success());
    let (ok, _, report) = parse_reconcile_json(&dry);
    assert!(ok);
    assert_eq!(report.runs.len(), 4);
    let action_of = |id: &str| {
        report
            .runs
            .iter()
            .find(|r| r.run_id == id)
            .map(|r| r.action)
            .unwrap()
    };
    assert_eq!(action_of(run_leased), ReconcileAction::RefusedLive);
    assert_eq!(action_of(run_admitted), ReconcileAction::RefusedLive);
    assert_eq!(action_of(run_recent), ReconcileAction::RefusedLive);
    assert_eq!(action_of(run_stale), ReconcileAction::WouldFinalize);

    // Apply `reconcile runs`: finalizes ONLY `run_stale`, leaving the 3 live/recent runs untouched.
    let applied = sb.run_cli(&["reconcile", "runs", "-i", "sql:local", "--nopretty"]);
    assert!(applied.status.success());
    let (ok, _, report) = parse_reconcile_json(&applied);
    assert!(ok);
    assert_eq!(report.finalized_count(), 1);
    assert_eq!(report.refused_count(), 3);
    assert_eq!(
        report
            .runs
            .iter()
            .find(|r| r.run_id == run_stale)
            .unwrap()
            .action,
        ReconcileAction::Finalized
    );

    // Second run finds only the 3 still-open runs (none finalized).
    let again = sb.run_cli(&[
        "reconcile",
        "runs",
        "--dry",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(again.status.success());
    let (_, _, report2) = parse_reconcile_json(&again);
    assert_eq!(report2.runs.len(), 3);
    assert_eq!(report2.would_finalize_count(), 0);

    // Aliased-restore check: open the exact same SQLite DB under a different connector label
    // (`sql:restore`) while the recorded run carries `sql:prod|...`, verifying reconciliation
    // checks leases on `sql:restore` itself without needing `sql:prod` configured.
    let restored_run = "prod-restore-2026-11-25T00-45-36.509816Z-44444444";
    {
        let (rt, conn) = sb.connector();
        let prod_pipe = Pipe::builder("tracks", "sessions")
            .instance("sql:prod")
            .build()
            .unwrap();
        rt.block_on(write_open_run(
            conn,
            "sql:local",
            restored_run,
            &prod_pipe,
            "mrsm:prod-box:12345",
            Utc::now() - TimeDelta::days(4),
        ));
    }
    let restore_cfg = serde_json::json!({
        "meerschaum": {
            "instance": "sql:restore",
            "connectors": {
                "sql": {
                    "restore": {
                        "flavor": "sqlite",
                        "database": sb.db_path().to_string_lossy(),
                    }
                }
            }
        }
    })
    .to_string();
    let restore_out = sb.run_cli_with_config(
        &[
            "abandon",
            "run",
            restored_run,
            "-i",
            "sql:restore",
            "--nopretty",
        ],
        &restore_cfg,
        &[],
    );
    assert!(
        restore_out.status.success(),
        "aliased restore abandon failed: stdout={} stderr={}",
        String::from_utf8_lossy(&restore_out.stdout),
        String::from_utf8_lossy(&restore_out.stderr)
    );
    let (ok, _, restore_report) = parse_reconcile_json(&restore_out);
    assert!(ok);
    assert_eq!(restore_report.runs[0].action, ReconcileAction::Finalized);
}

#[cfg(unix)]
#[test]
fn killed_real_pipeline_subprocess_reconciles_and_unblocks_rename() {
    let sb = Sandbox::new();
    {
        let (rt, conn) = sb.connector();
        let mut pipe = Pipe::builder("sql:local", "slow_sessions")
            .instance("sql:local")
            .build()
            .unwrap();
        pipe.set_parameters(
            Value::from_json_str(
                r#"{
                    "columns": {"datetime": "dt", "id": "id"},
                    "dtypes": {"dt": "datetime", "id": "int", "val": "float"},
                    "fetch": {
                        "definition": "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 200000000) SELECT '2026-11-20T00:00:00+00:00' AS dt, MAX(x) AS id, 1.0 AS val FROM cnt"
                    }
                }"#,
            )
            .unwrap()
            .to_map(),
        );
        let reg = rt.block_on(conn.register_pipe(&pipe));
        assert!(reg.success, "register slow_sessions: {}", reg.message);
    }

    let reg_pl = sb.run_cli(&[
        "register",
        "pipeline",
        "slow_pl",
        "-c",
        "sql:local",
        "-m",
        "slow_sessions",
        "-i",
        "sql:local",
        "-y",
    ]);
    assert!(reg_pl.status.success(), "register slow_pl failed");

    // Spawn a real `mrsm-cli sync pipelines slow_pl` subprocess so it writes a genuine open run
    // row, admission lease, and pipe lease.
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_mrsm-cli"));
    for (key, _) in std::env::vars() {
        if key.starts_with("MRSM_") || matches!(key.as_str(), "RUST_LOG" | "NO_COLOR" | "TERM") {
            cmd.env_remove(key);
        }
    }
    let mut child = cmd
        .current_dir(&sb.root)
        .env("MRSM_ROOT_DIR", &sb.root)
        .env("MRSM_PLUGINS_DIR", &sb.plugins)
        .env("MRSM_CONFIG", sb.config_json())
        .env("NO_COLOR", "1")
        .args(["sync", "pipelines", "slow_pl", "-i", "sql:local"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    // Poll until the real subprocess has persisted its open run row in `mrsm_engine_runs`.
    let mut live_run_id: Option<String> = None;
    for _ in 0..100 {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        let dry = sb.run_cli(&[
            "reconcile",
            "runs",
            "--dry",
            "-i",
            "sql:local",
            "--nopretty",
        ]);
        if dry.status.success() {
            let (_, _, report) = parse_reconcile_json(&dry);
            if let Some(run) = report.runs.first() {
                live_run_id = Some(run.run_id.clone());
                assert_eq!(
                    run.action,
                    ReconcileAction::RefusedLive,
                    "live pipeline subprocess must never be marked finalizable: {run:?}"
                );
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    let run_id = match live_run_id {
        Some(id) => id,
        None => {
            let _ = child.kill();
            let _ = child.wait();
            panic!("real `sync pipelines` subprocess never recorded an open run before exiting");
        }
    };

    // Explicit `abandon run` refuses while the real subprocess is alive.
    let refused = sb.run_cli(&["abandon", "run", &run_id, "-i", "sql:local", "--nopretty"]);
    assert!(
        !refused.status.success(),
        "live pipeline run must be refused"
    );

    // SIGKILL the real pipeline subprocess mid-run.
    child.kill().unwrap();
    let _ = child.wait();

    // Immediately after SIGKILL (before pipe or admission leases expire), `rename pipe` refuses
    // with the detached-run hint naming `mrsm abandon run <id>`.
    let rename_blocked = sb.run_cli(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "slow_sessions",
        "--to-metric",
        "slow_renamed",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(!rename_blocked.status.success());
    let blocked_out = String::from_utf8_lossy(&rename_blocked.stdout);
    assert!(
        blocked_out.contains("detached unfinished engine run")
            && blocked_out.contains(&format!("mrsm abandon run {run_id}")),
        "expected detached-run hint right after SIGKILL: {blocked_out}"
    );

    // `abandon run` finalizes the killed run and releases both its admission and pipe leases.
    let abandoned = sb.run_cli(&["abandon", "run", &run_id, "-i", "sql:local", "--nopretty"]);
    assert!(
        abandoned.status.success(),
        "abandon killed pipeline run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&abandoned.stdout),
        String::from_utf8_lossy(&abandoned.stderr)
    );
    let (ok, _, report) = parse_reconcile_json(&abandoned);
    assert!(ok);
    assert_eq!(report.runs[0].action, ReconcileAction::Finalized);
    assert!(
        report.runs[0].leases_released >= 1,
        "expected dead holder leases to be released: {:?}",
        report.runs[0]
    );

    // `rename pipe` now proceeds immediately!
    let rename_ok = sb.run_cli(&[
        "rename",
        "pipe",
        "-c",
        "sql:local",
        "-m",
        "slow_sessions",
        "--to-metric",
        "slow_renamed",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(
        rename_ok.status.success(),
        "rename after abandoning real killed pipeline run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&rename_ok.stdout),
        String::from_utf8_lossy(&rename_ok.stderr)
    );
}

#[test]
fn sync_pipelines_subprocess_finishes_cleanly_without_tokio_teardown_panic() {
    let sb = Sandbox::new();
    {
        let (rt, conn) = sb.connector();
        let mut pipe = Pipe::builder("sql:local", "clean_pipe")
            .instance("sql:local")
            .build()
            .unwrap();
        pipe.set_parameters(
            Value::from_json_str(
                r#"{
                    "columns": {"datetime": "dt", "id": "id"},
                    "dtypes": {"dt": "datetime", "id": "int", "val": "float"},
                    "fetch": {"definition": "SELECT '2026-11-20T00:00:00+00:00' AS dt, 1 AS id, 10.0 AS val"}
                }"#,
            )
            .unwrap()
            .to_map(),
        );
        let reg = rt.block_on(conn.register_pipe(&pipe));
        assert!(reg.success, "register: {}", reg.message);
    }

    // Register a saved Pipeline targeting `sql:local|sql:local|clean_pipe|None`.
    let reg = sb.run_cli(&[
        "register",
        "pipeline",
        "clean_pl",
        "-c",
        "sql:local",
        "-m",
        "clean_pipe",
        "-i",
        "sql:local",
        "-y",
    ]);
    assert!(
        reg.status.success(),
        "register pipeline failed: stdout={} stderr={}",
        String::from_utf8_lossy(&reg.stdout),
        String::from_utf8_lossy(&reg.stderr)
    );

    // Run `sync pipelines clean_pl`: exercises `RunAdmission` + `NativeRegistry` + `Session::shutdown`.
    let sync = sb.run_cli(&["sync", "pipelines", "clean_pl", "-i", "sql:local"]);
    let stdout = String::from_utf8_lossy(&sync.stdout);
    let stderr = String::from_utf8_lossy(&sync.stderr);
    assert!(
        sync.status.success(),
        "sync pipelines failed: stdout={stdout}\nstderr={stderr}"
    );
    assert!(
        !stderr.contains("Cannot drop a runtime") && !stderr.contains("panicked at"),
        "unexpected panic during teardown:\nstderr={stderr}"
    );

    // Confirm zero unfinished runs remain.
    let check = sb.run_cli(&[
        "reconcile",
        "runs",
        "--dry",
        "-i",
        "sql:local",
        "--nopretty",
    ]);
    assert!(check.status.success());
    let (_, _, report) = parse_reconcile_json(&check);
    assert!(
        report.runs.is_empty(),
        "expected all runs to be finalized: {report:?}"
    );
}

#[test]
fn reconcile_runs_timescaledb_compressed_hypertable_and_rename() {
    let Ok(uri) = std::env::var("MRSM_TEST_TIMESCALE_URI") else {
        eprintln!("skipping TimescaleDB reconcile test: MRSM_TEST_TIMESCALE_URI unset");
        return;
    };

    let sb = Sandbox::new();
    let schema = format!(
        "mrsm_rec_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..10]
    );
    let spec = ConnectionSpec::from_uri(&uri, Some("ts_admin"), Some(Flavor::Timescaledb)).unwrap();
    let mut attrs = ConnectorAttributes {
        flavor: Some(Flavor::Timescaledb),
        schema: Some(schema.clone()),
        ..Default::default()
    };
    attrs.uri = Some(uri.clone());
    let ts_spec = ConnectionSpec::from_attributes(&attrs).unwrap();

    let config = serde_json::json!({
        "meerschaum": {
            "instance": "sql:ts",
            "connectors": {
                "sql": {
                    "ts": {
                        "uri": uri,
                        "flavor": "timescaledb",
                        "schema": schema,
                    }
                }
            }
        }
    })
    .to_string();

    let rt = tokio::runtime::Runtime::new().unwrap();
    let conn = Arc::new(rt.block_on(SqlConnector::connect("ts", ts_spec)).unwrap());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async {
            conn.exec_queries(
                &[format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"")],
                true,
                true,
            )
            .await;
        });

        // 1. Create and compress a TimescaleDB user hypertable (`tracks:sessions`) + second pipe.
        let mut sessions = Pipe::builder("tracks", "sessions")
            .instance("sql:ts")
            .build()
            .unwrap();
        sessions.set_parameters(
            Value::from_json_str(
                r#"{
                    "columns": {"datetime": "dt", "id": "id"},
                    "dtypes": {"dt": "datetime", "id": "int", "val": "float"},
                    "hypertable": true,
                    "compress": {"after": "7 days", "segmentby": ["id"]}
                }"#,
            )
            .unwrap()
            .to_map(),
        );
        let mut other = Pipe::builder("tracks", "other")
            .instance("sql:ts")
            .build()
            .unwrap();
        other.set_parameters(
            Value::from_json_str(
                r#"{"columns": {"datetime": "dt", "id": "id"}, "dtypes": {"dt": "datetime", "id": "int"}}"#,
            )
            .unwrap()
            .to_map(),
        );

        rt.block_on(async {
            assert!(conn.register_pipe(&sessions).await.success);
            assert!(conn.register_pipe(&other).await.success);
            let old_docs: Vec<meerschaum_connector::pipe_ops::Doc> = (0..5)
                .map(|i| {
                    let mut d = meerschaum_connector::pipe_ops::Doc::new();
                    d.insert(
                        "dt".into(),
                        KValue::Str(format!("2026-10-01T0{i}:00:00+00:00")),
                    );
                    d.insert("id".into(), KValue::Int(i + 1));
                    d.insert("val".into(), KValue::Float(i as f64 + 1.5));
                    d
                })
                .collect();
            assert!(
                conn.sync_pipe(
                    &sessions,
                    frame_from_docs(&old_docs).unwrap(),
                    &SyncOptions::default()
                )
                .await
                .success
            );
            assert!(conn.compress_pipe(&sessions, false).await.success);
        });

        // 2. Write two unfinished runs:
        //    - `detached_run` (> 10 days old, referencing `tracks:sessions`, in a COMPRESSED
        //      `_mrsm_internal.mrsm_engine_runs` / `mrsm_engine_nodes` hypertable chunk!)
        //    - `live_run` (held by THIS live test process PID, referencing `tracks:other`)
        let detached_run = "metadata-2026-10-15T00-45-36.509816Z-33b3aa83";
        let live_run = "metadata-2026-11-30T03-00-00.000000Z-a9fbbb8a";
        let live_holder = meerschaum_core::holder::process_holder();
        rt.block_on(async {
            write_open_run(
                conn.clone(),
                "sql:ts",
                detached_run,
                &sessions,
                "mrsm:restored-prod-host:999999",
                Utc::now() - TimeDelta::days(15),
            )
            .await;
            write_open_run(
                conn.clone(),
                "sql:ts",
                live_run,
                &other,
                &live_holder,
                Utc::now(),
            )
            .await;

            // Compress the older engine_runs & engine_nodes chunks on TimescaleDB and assert
            // they are genuinely compressed before running `abandon run`.
            for metric in ["engine_runs", "engine_nodes"] {
                let p = conn.engine_state_pipe("sql:ts", metric).unwrap();
                let sp = conn.sql_pipe(&p).unwrap();
                let tbl = conn.pipe_table_name(&sp);
                let res = conn
                    .exec_queries(
                        &[format!(
                            "SELECT compress_chunk(c, if_not_compressed => true) \
                             FROM show_chunks('{tbl}', older_than => INTERVAL '7 days') c"
                        )],
                        true,
                        true,
                    )
                    .await;
                assert!(
                    res.iter().all(Option::is_some),
                    "compress_chunk failed for {tbl}"
                );
                let compressed = conn
                    .read(&format!(
                        "SELECT COUNT(*) AS n FROM timescaledb_information.chunks \
                         WHERE hypertable_name = '{}' AND is_compressed = true",
                        sp.target
                    ))
                    .await
                    .unwrap();
                let docs = meerschaum_connector::pipe_ops::frame_to_docs(&compressed);
                let n = match docs.first().and_then(|d| d.get("n")) {
                    Some(KValue::Int(i)) => *i,
                    other => panic!("unexpected compressed chunk count for {tbl}: {other:?}"),
                };
                assert!(n >= 1, "expected >= 1 compressed chunk for {tbl}, got {n}");
            }
        });

        // 3. Rename refuses with an actionable hint naming `mrsm abandon run` and `reconcile runs`.
        let blocked = sb.run_cli_with_config(
            &[
                "rename",
                "pipe",
                "-c",
                "tracks",
                "-m",
                "sessions",
                "--to-metric",
                "unclassified",
                "-i",
                "sql:ts",
                "--nopretty",
            ],
            &config,
            &[],
        );
        assert!(!blocked.status.success());
        let blocked_out = String::from_utf8_lossy(&blocked.stdout);
        assert!(
            blocked_out.contains("unfinished engine run")
                && blocked_out.contains(&format!("mrsm abandon run {detached_run}"))
                && blocked_out.contains("mrsm reconcile runs"),
            "expected actionable reconcile/abandon hint: {blocked_out}"
        );

        // 4. `reconcile runs --dry` marks `detached_run` as `would_finalize` and `live_run` as `refused_live`.
        let dry = sb.run_cli_with_config(
            &["reconcile", "runs", "--dry", "-i", "sql:ts", "--nopretty"],
            &config,
            &[],
        );
        assert!(
            dry.status.success(),
            "dry reconcile failed: stdout={} stderr={}",
            String::from_utf8_lossy(&dry.stdout),
            String::from_utf8_lossy(&dry.stderr)
        );
        let (_, _, dry_report) = parse_reconcile_json(&dry);
        assert_eq!(
            dry_report
                .runs
                .iter()
                .find(|r| r.run_id == detached_run)
                .unwrap()
                .action,
            ReconcileAction::WouldFinalize
        );
        assert_eq!(
            dry_report
                .runs
                .iter()
                .find(|r| r.run_id == live_run)
                .unwrap()
                .action,
            ReconcileAction::RefusedLive
        );

        // 5. `abandon run <live_run>` refuses (live owner).
        let live_refused = sb.run_cli_with_config(
            &["abandon", "run", live_run, "-i", "sql:ts", "--nopretty"],
            &config,
            &[],
        );
        assert!(!live_refused.status.success());

        // 6. `abandon run <detached_run>` succeeds even on a compressed engine_runs chunk.
        let finalized = sb.run_cli_with_config(
            &["abandon", "run", detached_run, "-i", "sql:ts", "--nopretty"],
            &config,
            &[],
        );
        assert!(
            finalized.status.success(),
            "abandon on compressed TimescaleDB chunk failed: stdout={} stderr={}",
            String::from_utf8_lossy(&finalized.stdout),
            String::from_utf8_lossy(&finalized.stderr)
        );
        let (ok, _, report) = parse_reconcile_json(&finalized);
        assert!(ok);
        assert_eq!(report.runs[0].action, ReconcileAction::Finalized);
        assert_eq!(report.runs[0].nodes_updated, 1);

        // 7. `rename pipe` of the compressed user hypertable `tracks:sessions` -> `tracks:unclassified`
        //    now succeeds atomically and keeps all 5 rows!
        let rename_ok = sb.run_cli_with_config(
            &[
                "rename",
                "pipe",
                "-c",
                "tracks",
                "-m",
                "sessions",
                "--to-metric",
                "unclassified",
                "-i",
                "sql:ts",
                "--nopretty",
            ],
            &config,
            &[],
        );
        assert!(
            rename_ok.status.success(),
            "TimescaleDB rename after abandon failed: stdout={} stderr={}",
            String::from_utf8_lossy(&rename_ok.stdout),
            String::from_utf8_lossy(&rename_ok.stderr)
        );
        let mut renamed = Pipe::builder("tracks", "unclassified")
            .instance("sql:ts")
            .build()
            .unwrap();
        let attrs = rt.block_on(conn.get_pipe_attributes(&renamed)).unwrap();
        renamed.set_parameters(attrs.get("parameters").unwrap().to_map());
        let rowcount = rt
            .block_on(conn.get_pipe_rowcount(&renamed, &DataQuery::default()))
            .unwrap();
        assert_eq!(rowcount, Some(5));
    }));

    // Always clean up the test schema and its namespaced internal engine tables.
    rt.block_on(async {
        let admin = SqlConnector::connect("ts_admin", spec).await.unwrap();
        let mut drops = vec![format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE")];
        for metric in [
            "engine_state",
            "engine_ledger",
            "engine_cursors",
            "engine_runs",
            "engine_nodes",
            "engine_events",
            "engine_sync_status",
            "engine_metrics",
        ] {
            drops.push(format!(
                "DROP TABLE IF EXISTS \"_mrsm_internal\".\"mrsm_{metric}_{schema}\" CASCADE"
            ));
        }
        let _ = admin.exec_queries(&drops, true, true).await;
    });

    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}
