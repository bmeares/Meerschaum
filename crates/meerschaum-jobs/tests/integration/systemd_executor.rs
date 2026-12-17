//! The `systemd` executor against the released `SystemdExecutor` (`systemd_executor.json`, from
//! `tests/fixtures/gen_systemd_units.py`) with a fake `systemctl`: command traces, files, status,
//! PID, timestamps, results, plus the behavior v4 has no fixture for (listing, ownership, logs).
//!
//! Nothing here runs `systemctl`: the context's process runner is [`FakeSystemctl`]. The one real
//! smoke test is `real_systemctl_smoke`, ignored unless `MRSM_TEST_SYSTEMD_SMOKE` is set; it only
//! asks `systemctl --user` for the state of a unit that does not exist.

use crate::common;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use meerschaum_core::value::{Map, Value};
use meerschaum_jobs::config::Seconds;
use meerschaum_jobs::executor::{get_jobs, get_jobs_for, make_executor};
use meerschaum_jobs::runner::FakeService;
use meerschaum_jobs::systemd::SystemdExecutor;
use meerschaum_jobs::{FakeSystemctl, Job, JobExecutor, JobOptions, JobsContext, Launcher};

struct Fixture {
    _dir: tempfile::TempDir,
    tmp: String,
    fake: Arc<FakeSystemctl>,
    ctx: JobsContext,
    process_env: Vec<(String, String)>,
}

impl Fixture {
    fn new() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir
            .path()
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string();
        let fake = Arc::new(FakeSystemctl::new());
        let mut ctx = JobsContext::for_root(Path::new(&tmp).join("root"));
        ctx.paths.systemd_user_dir = Path::new(&tmp).join("userhome/.config/systemd/user");
        // The reference units come from v4, which had one naming scheme: the one the default
        // root keeps (`mrsm-<job>.service`). The files stay under `root/`; only the identity of
        // the root is the default one. Other roots are covered by `units_of_other_roots_*`.
        ctx.paths.root = Path::new(&tmp).join("userhome/.config/meerschaum");
        ctx.config.timeout_seconds = Seconds::Float(0.3);
        ctx.config.check_timeout_interval_seconds = Seconds::Float(0.05);
        let ctx = ctx
            .with_launcher(Launcher {
                supervisor: vec!["unused".into()],
                program: vec!["{PYTHON}".into()],
            })
            .with_process_runner(fake.clone());
        // What the reference generator's child process exported.
        let config =
            r#"{"jobs": {"timeout_seconds": 0.3, "check_timeout_interval_seconds": 0.05}}"#;
        let process_env = vec![
            ("PATH".to_string(), "/usr/bin:/bin".to_string()),
            ("HOME".to_string(), format!("{tmp}/userhome")),
            ("MRSM_ROOT_DIR".to_string(), format!("{tmp}/root")),
            ("MRSM_PLUGINS_DIR".to_string(), format!("{tmp}/plugins")),
            ("MRSM_VENVS_DIR".to_string(), format!("{tmp}/venvs")),
            ("MRSM_NO_AUTO_INSTALL".to_string(), "1".to_string()),
            ("MRSM_CONFIG".to_string(), config.to_string()),
            ("PYTHONHASHSEED".to_string(), "0".to_string()),
            ("TZ".to_string(), "UTC".to_string()),
        ];
        Fixture {
            _dir: dir,
            tmp,
            fake,
            ctx,
            process_env,
        }
    }

    fn executor(&self) -> SystemdExecutor {
        SystemdExecutor::new(self.ctx.clone()).with_process_env(self.process_env.clone())
    }

    fn norm(&self, s: &str) -> String {
        // `ExecStart=` quotes the program like `shlex.join` does (the placeholder has braces).
        // `Environment=MRSM_PYTHON=...` is v5's addition to the unit (it pins the workers'
        // interpreter, see `the_unit_pins_the_workers_interpreter`); v4 has no such line.
        let without_pin: Vec<&str> = s
            .split('\n')
            .filter(|l| !l.starts_with("Environment=MRSM_PYTHON="))
            .collect();
        without_pin
            .join("\n")
            .replace(&self.tmp, "{TMP}")
            .replace("ExecStart='{PYTHON}'", "ExecStart={PYTHON}")
    }

    /// The files under the executor's directories, like the generator's `render_tree`.
    fn tree(&self) -> BTreeMap<String, Value> {
        let mut files = BTreeMap::new();
        let home = Path::new(&self.tmp).join("userhome/.config/systemd/user");
        let roots = [
            (Path::new(&self.tmp).join("root/systemd"), "root/systemd"),
            (Path::new(&self.tmp).join("root/jobs"), "root/jobs"),
            (home, "home/systemd/user"),
        ];
        for (base, label) in roots {
            self.walk(&base, &base, label, &mut files);
        }
        files
    }

    fn walk(&self, base: &Path, dir: &Path, label: &str, out: &mut BTreeMap<String, Value>) {
        use std::os::unix::fs::FileTypeExt;
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            let rel = format!(
                "{label}/{}",
                path.strip_prefix(base).unwrap().to_string_lossy()
            );
            let mut desc = Map::new();
            let ft = meta.file_type();
            if ft.is_symlink() {
                desc.insert("type".into(), Value::Str("symlink".into()));
                let target = std::fs::read_link(&path).unwrap();
                desc.insert(
                    "target".into(),
                    Value::Str(self.norm(&target.to_string_lossy())),
                );
                desc.insert("dangling".into(), Value::Bool(!path.exists()));
            } else if ft.is_dir() {
                self.walk(base, &path, label, out);
                continue;
            } else if ft.is_fifo() {
                desc.insert("type".into(), Value::Str("fifo".into()));
            } else {
                let text = std::fs::read_to_string(&path).unwrap_or_default();
                if path.file_name().is_some_and(|n| n == "properties.json") {
                    desc.insert("type".into(), Value::Str("json".into()));
                    desc.insert("text".into(), Value::Str(text));
                } else {
                    desc.insert("type".into(), Value::Str("text".into()));
                    desc.insert("text".into(), Value::Str(self.norm(&text)));
                }
            }
            out.insert(rel, Value::Map(desc));
        }
    }
}

fn fixture() -> Value {
    common::load_fixture("systemd_executor.json")
}

fn strings(v: &Value) -> Vec<String> {
    v.as_list()
        .unwrap()
        .iter()
        .map(Value::py_str)
        .collect::<Vec<_>>()
}

fn tuple(v: &Value) -> (bool, String) {
    let l = v.as_list().unwrap();
    (l[0].truthy(), l[1].py_str())
}

fn props_without_target(text: &str) -> Value {
    let mut v = Value::from_json_str(text).unwrap();
    if let Some(m) = v.as_map_mut() {
        m.shift_remove("target");
        // v5's additive Job identity metadata is outside the v4 comparison.
        if let Some(execution) = m.shift_remove("mrsm_execution") {
            assert_eq!(
                execution.get("kind").and_then(Value::as_str),
                Some("persistent_job")
            );
        }
    }
    v
}

/// A unit's `Environment=MRSM_CONFIG_FILE=<path>` line as v4 wrote it: `MRSM_CONFIG=` with
/// the file's contents, quoted the same way (the path is under the fixture's directory).
fn v4_config_line(f: &Fixture, text: &str) -> String {
    text.split('\n')
        .map(
            |line| match line.strip_prefix("Environment=MRSM_CONFIG_FILE=") {
                Some(path) => {
                    let path = meerschaum_jobs::shlex::split(&path.replace("{TMP}", &f.tmp))
                        .unwrap()
                        .concat();
                    let contents =
                        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
                    format!(
                        "Environment=MRSM_CONFIG={}",
                        meerschaum_jobs::shlex::quote(&contents)
                    )
                }
                None => line.to_string(),
            },
        )
        .collect::<Vec<_>>()
        .join("\n")
}

/// 5.1: a unit carries no credentials: the launching process's `MRSM_CONFIG` / `MRSM_PATCH`
/// go to owner-only files next to it, named by `MRSM_CONFIG_FILE` / `MRSM_PATCH_FILE`, and the
/// files go with the job.
#[test]
fn a_unit_names_its_configuration_in_files() {
    let mut f = Fixture::new();
    let secret = r#"{"meerschaum": {"connectors": {"sql": {"x": {"password": "unit-s3cret"}}}}}"#;
    f.process_env.retain(|(k, _)| k != "MRSM_CONFIG");
    f.process_env.push(("MRSM_CONFIG".into(), secret.into()));
    f.process_env.push(("MRSM_PATCH".into(), "{}".into()));
    let ex = f.executor();
    let created = ex.create_job("secretive", &["show".into(), "version".into()], None);
    assert!(created.success, "{}", created.message);
    let unit = std::fs::read_to_string(ex.get_service_file_path("secretive")).unwrap();
    assert!(!unit.contains("unit-s3cret"), "{unit}");
    assert!(!unit.contains("Environment=MRSM_CONFIG="), "{unit}");
    let dir = ex.get_service_job_path("secretive");
    let file = dir.join(meerschaum_jobs::config_files::CONFIG_FILENAME);
    assert!(
        unit.contains(&format!("Environment=MRSM_CONFIG_FILE={}", file.display())),
        "{unit}"
    );
    assert!(unit.contains("Environment=MRSM_PATCH_FILE="), "{unit}");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), secret);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&file), 0o600);
        assert_eq!(mode(&ex.get_service_file_path("secretive")), 0o600);
    }
    f.fake.stop_on_sigint(true);
    assert!(ex.delete_job("secretive").success);
    assert!(!file.exists());
}

#[test]
fn create_matches_the_reference() {
    let fx = fixture();
    for case in fx.get("create").and_then(Value::as_list).unwrap() {
        let f = Fixture::new();
        let ex = f.executor();
        let name = case.get("name").and_then(Value::as_str).unwrap();
        let sysargs = strings(case.get("sysargs").unwrap());
        let props = case.get("properties").and_then(Value::as_map).cloned();
        let result = ex.create_job(name, &sysargs, props.as_ref());
        let (ok, msg) = tuple(case.get("result").unwrap());
        assert_eq!(
            (result.success, result.message.clone()),
            (ok, msg),
            "{name}"
        );
        assert_eq!(
            f.fake.rendered_calls(),
            strings(case.get("commands").unwrap()),
            "{name}"
        );

        let expected = case.get("files").and_then(Value::as_map).unwrap();
        let actual = f.tree();
        for (path, want) in expected {
            let want_type = want.get("type").and_then(Value::as_str).unwrap();
            if want_type == "pickle" {
                // Python's `pickle.pkl` is never written or read by Rust.
                continue;
            }
            let got = actual
                .get(path)
                .unwrap_or_else(|| panic!("{name}: missing {path}; have {:?}", actual.keys()));
            assert_eq!(got.get("type"), want.get("type"), "{name}: {path}");
            match want_type {
                "symlink" => {
                    assert_eq!(got.get("target"), want.get("target"), "{name}: {path}");
                    assert_eq!(got.get("dangling"), want.get("dangling"), "{name}: {path}");
                }
                "json" => {
                    // Rust also records the job's `target` (see `Daemon::setup`).
                    let got_props =
                        props_without_target(got.get("text").and_then(Value::as_str).unwrap());
                    let want_props =
                        props_without_target(want.get("text").and_then(Value::as_str).unwrap());
                    assert_eq!(got_props, want_props, "{name}: {path}");
                }
                "text" => {
                    // v5 adds `RestartSec=5` to units (D23, PARITY.md W18-JB-001); v4 has none.
                    // 5.1 names `MRSM_CONFIG_FILE` (an owner-only file next to the unit)
                    // where v4 wrote `MRSM_CONFIG` itself (PARITY.md 51-SEC-005): the file
                    // holds exactly v4's value.
                    let got_text = got
                        .get("text")
                        .and_then(Value::as_str)
                        .map(|t| t.replace("\nRestartSec=5\n", "\n"))
                        .map(|t| v4_config_line(&f, &t));
                    assert_eq!(
                        got_text.as_deref(),
                        want.get("text").and_then(Value::as_str),
                        "{name}: {path}"
                    );
                }
                _ => {}
            }
        }
        // No file the reference did not write (but the pickle, which Rust cannot, and 5.1's
        // copy of `MRSM_CONFIG`).
        for path in actual.keys() {
            if path.ends_with(&format!(
                "/{}",
                meerschaum_jobs::config_files::CONFIG_FILENAME
            )) {
                continue;
            }
            assert!(expected.contains_key(path), "{name}: extra file {path}");
        }
    }
}

#[test]
fn create_failure_accounting_matches() {
    let fx = fixture();
    for case in fx.get("create_failures").and_then(Value::as_list).unwrap() {
        let f = Fixture::new();
        for sub in strings(case.get("fail").unwrap()) {
            f.fake.fail_on(&sub);
        }
        let result = f.executor().create_job(
            "failing",
            &["show".to_string(), "version".to_string()],
            None,
        );
        let (ok, msg) = tuple(case.get("result").unwrap());
        assert_eq!((result.success, result.message), (ok, msg));
        assert_eq!(
            f.fake.rendered_calls(),
            strings(case.get("commands").unwrap())
        );
    }
}

fn setup_lifecycle(f: &Fixture, name: &str, props: Option<&Map>) {
    let r = f.executor().create_job(
        name,
        &["sync".into(), "pipes".into(), "--loop".into()],
        props,
    );
    assert!(r.success, "{}", r.message);
    f.fake.clear_calls();
}

fn service(state: &str, pid: i32, stopped: bool) -> FakeService {
    FakeService {
        active_state: state.into(),
        main_pid: pid,
        stopped,
        enabled: true,
        ..FakeService::default()
    }
}

/// Only the commands which change a service (the status polling around them varies).
fn mutating(calls: &[String]) -> Vec<String> {
    calls
        .iter()
        .filter(|c| !c.starts_with("is-active") && !c.starts_with("show"))
        .cloned()
        .collect()
}

#[test]
fn lifecycle_commands_match_the_reference() {
    let fx = fixture();
    for case in fx.get("lifecycle").and_then(Value::as_list).unwrap() {
        let scenario = case.get("scenario").and_then(Value::as_str).unwrap();
        let f = Fixture::new();
        let ex = f.executor();
        let (name, delete_props) = match scenario {
            "delete_after_completion" => {
                let mut m = Map::new();
                m.insert("delete_after_completion".into(), Value::Bool(true));
                ("cleanup", Some(m))
            }
            _ => ("lifecycle", None),
        };
        setup_lifecycle(&f, name, delete_props.as_ref());
        let svc = format!("mrsm-{name}.service");
        f.fake.stop_on_sigint(false);
        let result = match scenario {
            "start_inactive" => {
                f.fake.set_service(&svc, service("inactive", 0, false));
                ex.start_job(name)
            }
            "start_paused" => {
                f.fake.set_service(&svc, service("active", 4242, true));
                ex.start_job(name)
            }
            "stop_graceful" => {
                f.fake.set_service(&svc, service("active", 4242, false));
                f.fake.script_is_active(&svc, &["active", "inactive"]);
                ex.stop_job(name)
            }
            "stop_already_stopped" => {
                f.fake.set_service(&svc, service("inactive", 0, false));
                ex.stop_job(name)
            }
            "stop_timeout" => {
                f.fake.set_service(&svc, service("active", 4242, false));
                ex.stop_job(name)
            }
            "pause" => {
                f.fake.set_service(&svc, service("active", 4242, false));
                ex.pause_job(name)
            }
            "delete" | "delete_after_completion" => {
                f.fake.set_service(&svc, service("inactive", 0, false));
                ex.delete_job(name)
            }
            other => panic!("unknown scenario {other}"),
        };
        let (ok, msg) = tuple(case.get("result").unwrap());
        assert_eq!(
            (result.success, result.message.clone()),
            (ok, msg),
            "{scenario}"
        );
        let want = strings(case.get("commands").unwrap());
        let got = f.fake.rendered_calls();
        if scenario == "stop_timeout" {
            assert_eq!(mutating(&got), mutating(&want), "{scenario}");
            assert!(got.last().unwrap().starts_with("stop "), "{scenario}");
        } else {
            assert_eq!(got, want, "{scenario}");
        }
        if let Some(files) = case.get("files").and_then(Value::as_map) {
            // The reference leaves a dangling `mrsm-<name>.service` link behind (a v4 bug: its
            // `exists()` check is false for a dangling link, and a later create fails with
            // `FileExistsError`); Rust removes it. Everything else is identical.
            let actual = f.tree();
            let ref_paths: Vec<&String> = files
                .keys()
                .filter(|p| {
                    !(p.starts_with("home/systemd/user/")
                        && files[*p].get("dangling") == Some(&Value::Bool(true)))
                })
                .collect();
            let got_paths: Vec<&String> = actual.keys().collect();
            assert_eq!(got_paths, ref_paths, "{scenario}");
            assert!(
                !actual.keys().any(|p| p.starts_with("home/systemd/user/")),
                "{scenario}: the unit link must be removed"
            );
        }
    }
}

#[test]
fn a_deleted_job_can_be_created_again() {
    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "again", None);
    f.fake.stop_on_sigint(true);
    assert!(ex.delete_job("again").success);
    assert!(!ex.get_job_exists("again"));
    // v4 fails here: the dangling link makes `symlink_to` raise `FileExistsError`.
    let again = ex.create_job("again", &["show".into(), "version".into()], None);
    assert!(again.success, "{}", again.message);
    assert!(ex.get_job_exists("again"));
}

#[test]
fn status_pid_timestamps_results_match() {
    let fx = fixture();
    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "meta", None);
    let svc = "mrsm-meta.service";

    for row in fx.get("status").and_then(Value::as_list).unwrap() {
        let pid: i32 = row
            .get("pid")
            .and_then(Value::as_str)
            .unwrap()
            .parse()
            .unwrap();
        let is_active = row.get("is_active").and_then(Value::as_str).unwrap();
        let process = row.get("process").and_then(Value::as_str);
        let mut s = service(is_active, pid, process == Some("stopped"));
        s.process_gone = process == Some("gone");
        f.fake.set_service(svc, s);
        assert_eq!(
            ex.get_job_status("meta"),
            row.get("status").and_then(Value::as_str).unwrap(),
            "{row:?}"
        );
    }

    for row in fx.get("timestamps").and_then(Value::as_list).unwrap() {
        let output = row.get("output").and_then(Value::as_str).unwrap();
        let (prop, value) = output.split_once('=').unwrap();
        let mut s = service("active", 0, false);
        if prop.starts_with("Active") {
            s.active_enter = value.into();
        } else {
            s.inactive_enter = value.into();
        }
        f.fake.set_service(svc, s);
        let got = if prop.starts_with("Active") {
            ex.get_job_began("meta")
        } else {
            ex.get_job_ended("meta")
        };
        let want = row.get("value").and_then(Value::as_str).map(str::to_string);
        assert_eq!(got, want, "{output}");
    }

    f.fake.set_service(svc, service("active", 4242, false));
    assert_eq!(ex.get_job_pid("meta"), Some(4242));
    f.fake.set_service(svc, service("inactive", 0, false));
    assert_eq!(ex.get_job_pid("meta"), None);

    // Metadata of a stopped restart job.
    let mut meta = ex.get_job_metadata("meta");
    let want = fx.get("metadata").and_then(Value::as_map).unwrap();
    let daemon = meta.get_mut("daemon").and_then(Value::as_map_mut).unwrap();
    let props = daemon
        .get_mut("properties")
        .and_then(Value::as_map_mut)
        .unwrap();
    props.shift_remove("label");
    props.shift_remove("target");
    // v5 adds explicit kind metadata to new Jobs; v4 has no such field.
    assert_eq!(
        props["mrsm_execution"].get("kind").and_then(Value::as_str),
        Some("persistent_job")
    );
    props.shift_remove("mrsm_execution");
    assert_eq!(&Value::Map(meta.clone()), &Value::Map(want.clone()));
    assert_eq!(
        strings(fx.get("sysargs").unwrap()),
        ex.get_job_metadata("meta")
            .get("sysargs")
            .and_then(Value::as_list)
            .unwrap()
            .iter()
            .map(Value::py_str)
            .collect::<Vec<_>>()
    );
    assert_eq!(fx.get("restart"), Some(&Value::Bool(true)));
    assert!(ex.get_job_names().contains(&"meta".to_string()));
    assert!(ex.get_job_exists("meta") && !ex.get_job_exists("missing"));

    // Result file.
    let result = fx.get("result").unwrap();
    let path = ex.get_result_path("meta");
    let r = ex.read_job_result("meta");
    assert_eq!(
        (r.success, r.message),
        tuple(result.get("missing").unwrap())
    );
    std::fs::write(&path, r#"[true, "done"]"#).unwrap();
    let r = ex.read_job_result("meta");
    assert_eq!(
        (r.success, r.message),
        tuple(result.get("present").unwrap())
    );
    std::fs::write(&path, "not json").unwrap();
    let r = ex.read_job_result("meta");
    assert_eq!((r.success, r.message), tuple(result.get("broken").unwrap()));
}

#[test]
fn sister_jobs_are_externally_managed_and_listed_through_the_executor() {
    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "worker one", None);
    assert!(ex.get_job_names().contains(&"worker one".to_string()));
    assert!(
        ex.get_service_symlink_file_path("worker one")
            .to_string_lossy()
            .ends_with("mrsm-worker-one.service")
    );

    // The sister job lives under `jobs/` but is hidden from local listings.
    assert!(!get_jobs(&f.ctx, true).contains_key("worker one"));
    let listing = get_jobs_for(&f.ctx, Some("systemd"), false, false).unwrap();
    let job = &listing.jobs["worker one"];
    assert_eq!(job.executor_keys, "systemd");

    // A local job of the same name is reported once, the systemd job wins.
    let mut ctx = f.ctx.clone();
    ctx.config.executor = Some("systemd".into());
    let mut local = Job::new(
        "worker one",
        Some(vec!["show".into(), "version".into()]),
        JobOptions {
            executor_keys: Some("local".into()),
            ..Default::default()
        },
        &ctx,
    )
    .unwrap();
    // `Job::start` of a local job would spawn a process; write the properties instead.
    assert!(local.daemon().setup(true).success);
    let combined = get_jobs_for(&ctx, None, false, true).unwrap();
    // The externally managed sister and the local job share a directory: the sister's marker
    // keeps it out of the local half, so there is nothing to warn about.
    assert!(combined.jobs.contains_key("worker one"));
    assert_eq!(combined.jobs["worker one"].executor_keys, "systemd");
    assert!(combined.warnings.is_empty());
}

#[test]
fn jobs_start_stop_and_report_through_the_job_api() {
    let f = Fixture::new();
    let mut ctx = f.ctx.clone();
    ctx.config.executor = Some("systemd".into());
    let mut job = Job::new(
        "api job",
        Some(vec!["sync".into(), "pipes".into(), "--loop".into()]),
        JobOptions::default(),
        &ctx,
    )
    .unwrap();
    assert_eq!(job.executor_keys, "systemd");
    // Creates the unit (the job does not exist yet).
    let started = job.start();
    assert!(started.success, "{}", started.message);
    assert_eq!(started.message, "Started job 'api job' via systemd.");
    let calls = f.fake.rendered_calls();
    assert!(calls.contains(&"enable mrsm-api-job.service".to_string()));
    assert!(job.exists());
    assert_eq!(job.status().as_str(), "running");
    assert!(job.pid().is_some());
    assert!(job.restarts());
    assert!(job.began().is_some());

    f.fake.stop_on_sigint(false);
    let paused = job.pause(None);
    assert!(paused.success, "{}", paused.message);
    assert_eq!(job.status().as_str(), "paused");
    assert!(job.paused().is_some() || job.stop_time().is_some());
    // Resume: `start` on an existing, paused job continues it.
    f.fake.clear_calls();
    assert!(job.start().success);
    assert_eq!(
        f.fake.rendered_calls().last().unwrap(),
        "kill -s SIGCONT mrsm-api-job.service"
    );

    f.fake.stop_on_sigint(true);
    assert!(job.stop(None).success);
    assert_eq!(job.status().as_str(), "stopped");
    assert!(job.ended().is_some());
    assert!(job.delete().success);
    assert!(!job.exists());
}

#[test]
fn unavailable_systemctl_is_an_error() {
    let f = Fixture::new();
    f.fake.set_unavailable(true);
    let ex = f.executor();
    let created = ex.create_job("down", &["show".into(), "version".into()], None);
    assert!(!created.success);
    assert_eq!(created.message, "Failed to reload systemd.");
    let started = ex.start_job("down");
    assert!(!started.success);
    assert!(
        started
            .message
            .contains("systemctl --user start mrsm-down.service")
    );
    assert!(started.message.contains("No such file"));
    assert_eq!(ex.get_job_status("down"), "stopped");
}

#[test]
fn logs_and_monitoring_read_the_service_log() {
    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "logger", None);
    let svc = "mrsm-logger.service";
    f.fake.set_service(svc, service("active", 4242, false));
    let mut log = ex.get_job_rotating_file("logger").unwrap();
    log.write("first line\nsecond line\n").unwrap();
    assert_eq!(ex.get_logs("logger").unwrap(), "first line\nsecond line\n");

    // The job stops with a result: the monitor drains the log, reports it and ends.
    let result_path = ex.get_result_path("logger");
    std::fs::write(&result_path, r#"[true, "all done"]"#).unwrap();
    f.fake.set_service(svc, service("inactive", 0, false));
    let mut lines: Vec<String> = Vec::new();
    let stop = std::cell::RefCell::new(None);
    let outcome = ex.monitor_logs(
        "logger",
        &mut |line: &str| {
            lines.push(line.to_string());
            meerschaum_jobs::MonitorControl::Continue
        },
        meerschaum_jobs::MonitorOptions {
            stop_on_exit: true,
            accept_input: false,
            poll_interval: Some(std::time::Duration::from_millis(20)),
            on_stop: Some(Box::new(|r| {
                *stop.borrow_mut() = Some(r.clone());
            })),
            ..Default::default()
        },
    );
    assert!(outcome.success);
    assert_eq!(lines.concat(), "first line\nsecond line\n");
    let stopped = stop.borrow().clone().unwrap();
    assert_eq!(
        (stopped.success, stopped.message.as_str()),
        (true, "all done")
    );
}

/// Attaching wakes the job's stdin watch at once (an `IN_OPEN` on the FIFO), as for local jobs.
#[cfg(target_os = "linux")]
#[test]
fn attaching_wakes_the_stdin_watch() {
    use nix::sys::inotify::{AddWatchFlags, InitFlags, Inotify};
    use std::os::unix::fs::OpenOptionsExt;

    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "silent", None);
    std::fs::write(ex.get_result_path("silent"), r#"[true, "done"]"#).unwrap();
    f.fake
        .set_service("mrsm-silent.service", service("inactive", 0, false));
    let fifo = ex.get_socket_path("silent");
    let _ = std::fs::remove_file(&fifo);
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let _reader = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    let inotify = Inotify::init(InitFlags::IN_NONBLOCK).unwrap();
    inotify.add_watch(&fifo, AddWatchFlags::IN_OPEN).unwrap();
    let outcome = ex.monitor_logs(
        "silent",
        &mut |_| meerschaum_jobs::MonitorControl::Continue,
        meerschaum_jobs::MonitorOptions {
            stop_on_exit: true,
            accept_input: true,
            poll_interval: Some(std::time::Duration::from_millis(20)),
            ..Default::default()
        },
    );
    assert!(outcome.success, "{}", outcome.message);
    let events = inotify.read_events().unwrap_or_default();
    assert!(
        events
            .iter()
            .any(|e| e.mask.contains(AddWatchFlags::IN_OPEN)),
        "{events:?}"
    );
}

#[test]
fn stdin_blocking_marker_is_the_socket_block_file() {
    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "asker", None);
    assert!(!ex.get_job_is_blocking_on_stdin("asker"));
    let socket = ex.get_socket_path("asker");
    let mut block = socket.into_os_string();
    block.push(".block");
    std::fs::write(&block, "").unwrap();
    assert!(ex.get_job_is_blocking_on_stdin("asker"));
}

#[test]
fn make_executor_builds_the_systemd_executor_over_the_context_runner() {
    let f = Fixture::new();
    let ex = make_executor("systemd", &f.ctx);
    assert_eq!(ex.executor_keys(), "systemd");
    assert_eq!(ex.get_job_status("nothing"), "stopped");
    assert_eq!(
        f.fake.rendered_calls(),
        vec!["is-active mrsm-nothing.service".to_string()]
    );
}

#[test]
#[ignore = "talks to the host's `systemctl --user`; set MRSM_TEST_SYSTEMD_SMOKE=1 and pass --ignored"]
fn real_systemctl_smoke() {
    if std::env::var("MRSM_TEST_SYSTEMD_SMOKE").is_err() {
        return;
    }
    // Read-only: ask for the state of a unit which does not exist.
    let dir = tempfile::tempdir().unwrap();
    let ctx = JobsContext::for_root(dir.path());
    let ex = SystemdExecutor::new(ctx);
    assert_eq!(ex.get_job_status("mrsm-v5-smoke-does-not-exist"), "stopped");
}

#[test]
fn the_unit_pins_the_workers_interpreter() {
    let f = Fixture::new();
    let bin = Path::new(&f.tmp).join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let python = bin.join("python3");
    std::fs::write(&python, "#!/bin/sh\n").unwrap();
    let other = bin.join("my-python");
    std::fs::write(&other, "#!/bin/sh\n").unwrap();
    let unit = |env: Vec<(&str, String)>| {
        let ex = SystemdExecutor::new(f.ctx.clone());
        let env: Vec<(String, String)> = env.into_iter().map(|(k, v)| (k.into(), v)).collect();
        ex.get_service_file_text("pinned", &["show".into(), "version".into()], "mrsm", &env)
    };
    let line = |text: &str| {
        text.lines()
            .find(|l| l.starts_with("Environment=MRSM_PYTHON="))
            .map(str::to_string)
    };

    // `python3` on the creating process's PATH.
    let text = unit(vec![("PATH", format!("{}:/nonexistent", bin.display()))]);
    assert_eq!(
        line(&text),
        Some(format!("Environment=MRSM_PYTHON={}", python.display()))
    );
    // `MRSM_PYTHON`, absolute.
    let text = unit(vec![("MRSM_PYTHON", other.display().to_string())]);
    assert_eq!(
        line(&text),
        Some(format!("Environment=MRSM_PYTHON={}", other.display()))
    );
    // `MRSM_PYTHON` as a bare command is resolved against PATH.
    let text = unit(vec![
        ("MRSM_PYTHON", "my-python".into()),
        ("PATH", bin.display().to_string()),
    ]);
    assert_eq!(
        line(&text),
        Some(format!("Environment=MRSM_PYTHON={}", other.display()))
    );
    // Nothing resolves: nothing is pinned (and nothing is invented).
    assert_eq!(line(&unit(vec![("PATH", "/nonexistent".into())])), None);
    assert_eq!(
        line(&unit(vec![("MRSM_PYTHON", "/nonexistent/python".into())])),
        None
    );
    // `create_job` hands the warning to the caller (nothing is printed by the library), and only
    // when no interpreter resolves.
    let silent = SystemdExecutor::new(f.ctx.clone())
        .with_process_env(vec![("MRSM_PYTHON".into(), other.display().to_string())]);
    assert!(
        silent
            .create_job("quiet", &["show".into(), "version".into()], None)
            .success
    );
    assert!(silent.take_warnings().is_empty());
    let bare = SystemdExecutor::new(f.ctx.clone())
        .with_process_env(vec![("PATH".into(), "/nonexistent".into())]);
    assert!(
        bare.create_job("bare", &["show".into(), "version".into()], None)
            .success
    );
    let warnings = bare.take_warnings();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("'bare'") && warnings[0].contains("MRSM_PYTHON"));
    assert!(bare.take_warnings().is_empty(), "drained");
    // The warning names the job and the variable.
    let warning = meerschaum_jobs::systemd::unpinned_python_warning("pinned");
    assert!(
        warning.contains("'pinned'") && warning.contains("MRSM_PYTHON"),
        "{warning}"
    );
    // `create_job` writes it into the unit file.
    let ex = SystemdExecutor::new(f.ctx.clone())
        .with_process_env(vec![("MRSM_PYTHON".into(), other.display().to_string())]);
    assert!(
        ex.create_job("pinned", &["show".into(), "version".into()], None)
            .success
    );
    let written = std::fs::read_to_string(ex.get_service_file_path("pinned")).unwrap();
    assert_eq!(
        line(&written),
        Some(format!("Environment=MRSM_PYTHON={}", other.display()))
    );
}

#[test]
fn starting_a_systemd_job_hands_the_unpinned_interpreter_warning_to_the_caller() {
    let f = Fixture::new();
    let sysargs = || Some(vec!["show".to_string(), "version".to_string()]);
    let options = || JobOptions {
        executor_keys: Some("systemd".into()),
        ..Default::default()
    };
    // Nothing resolves: the unit pins no interpreter, and `Job::start` says so.
    let bare = f
        .ctx
        .clone()
        .with_process_env(vec![("PATH".into(), "/nonexistent".into())]);
    let mut job = Job::new("unpinned", sysargs(), options(), &bare).unwrap();
    let started = job.start();
    assert!(started.success, "{started}");
    assert_eq!(job.warnings.len(), 1, "{:?}", job.warnings);
    assert!(job.warnings[0].contains("'unpinned'"), "{:?}", job.warnings);
    // An interpreter which resolves: no warning.
    let bin = Path::new(&f.tmp).join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::write(bin.join("python3"), "#!/bin/sh\n").unwrap();
    let pinned = f
        .ctx
        .clone()
        .with_process_env(vec![("PATH".into(), bin.display().to_string())]);
    let mut job = Job::new("pinned-job", sysargs(), options(), &pinned).unwrap();
    assert!(job.start().success);
    assert!(job.warnings.is_empty(), "{:?}", job.warnings);
}

#[test]
fn a_python_launcher_writes_v4s_exec_start_and_pins_its_interpreter() {
    // Inside the Python extension the job program is `<python> -m meerschaum`: the unit is v4's
    // `ExecStart=<python> -m meerschaum <sysargs>` (the interpreter consumes `-m meerschaum`), and
    // its workers use that interpreter unless `MRSM_PYTHON` says otherwise.
    let f = Fixture::new();
    let python = "/opt/venv/bin/python3".to_string();
    let mut supervisor = meerschaum_core::self_exe::python_command(&python);
    supervisor.push("__mrsm_job_supervisor__".into());
    let ctx = f.ctx.clone().with_launcher(Launcher {
        supervisor,
        program: meerschaum_core::self_exe::python_command(&python),
    });
    let ex = SystemdExecutor::new(ctx);
    // `-P`: the unit's working directory stays off `sys.path`.
    assert_eq!(ex.exec_program(), format!("{python} -P"));
    let sysargs: Vec<String> = ["show", "version"].map(String::from).to_vec();
    let text = ex.get_service_file_text("pyjob", &sysargs, &ex.exec_program(), &[]);
    assert!(
        text.contains(&format!(
            "ExecStart={python} -P -m meerschaum show version\n"
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!("Environment=MRSM_PYTHON={python}\n")),
        "{text}"
    );
    // The sysargs read back from the unit are the same ones for both shapes of the line.
    assert_eq!(
        meerschaum_jobs::systemd::parse_exec_start_sysargs(&text),
        sysargs
    );
    // An explicit `MRSM_PYTHON` of the creating process wins.
    let text = ex.get_service_file_text(
        "pyjob",
        &sysargs,
        &ex.exec_program(),
        &[("MRSM_PYTHON".to_string(), "/elsewhere/python".to_string())],
    );
    assert!(
        !text.contains("Environment=MRSM_PYTHON=/opt/venv"),
        "{text}"
    );
}

/// One user's systemd shared by several roots: the default root, a Compose project's root and a
/// scratch root, with one fake `systemctl`.
struct Roots {
    _dir: tempfile::TempDir,
    tmp: std::path::PathBuf,
    fake: Arc<FakeSystemctl>,
}

impl Roots {
    fn new() -> Roots {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().canonicalize().unwrap();
        Roots {
            _dir: dir,
            tmp,
            fake: Arc::new(FakeSystemctl::new()),
        }
    }

    fn user_dir(&self) -> std::path::PathBuf {
        self.tmp.join("home/.config/systemd/user")
    }

    fn root(&self, rel: &str) -> std::path::PathBuf {
        self.tmp.join(rel)
    }

    fn ctx(&self, root: &str) -> JobsContext {
        let root = self.root(root);
        std::fs::create_dir_all(&root).unwrap();
        let mut ctx = JobsContext::for_root(&root);
        ctx.paths.systemd_user_dir = self.user_dir();
        ctx.with_launcher(Launcher {
            supervisor: vec!["unused".into()],
            program: vec!["/usr/bin/mrsm".into()],
        })
        .with_process_runner(self.fake.clone())
    }

    /// The executor of a root, writing units from an environment without `MRSM_ROOT_DIR` (the
    /// unit must still name its root).
    fn executor(&self, root: &str) -> SystemdExecutor {
        SystemdExecutor::new(self.ctx(root)).with_process_env(vec![
            ("PATH".to_string(), "/usr/bin:/bin".to_string()),
            (
                "HOME".to_string(),
                self.tmp.join("home").to_string_lossy().into(),
            ),
        ])
    }
}

fn compose_properties(project: &str) -> Map {
    let mut env = Map::new();
    env.insert("MRSM__COMPOSE_PROJECT".into(), Value::Str(project.into()));
    let mut props = Map::new();
    props.insert("env".into(), Value::Map(env));
    props
}

#[test]
fn units_of_other_roots_are_scoped_listed_and_exported() {
    let r = Roots::new();
    let sysargs: Vec<String> = vec!["sync".into(), "pipes".into(), "--loop".into()];

    // The default root keeps v4's unit names.
    let default_ex = r.executor("home/.config/meerschaum");
    assert!(default_ex.is_default_root());
    assert!(default_ex.create_job("sync", &sysargs, None).success);
    assert!(r.user_dir().join("mrsm-sync.service").exists());

    // A Compose project in its own root: `mrsm-<project>.<job>.service`, with the characters a
    // unit name cannot hold replaced.
    let project_ex = r.executor("weather/root");
    assert!(!project_ex.is_default_root());
    let job = "weather sync (sql:main)";
    let created = project_ex.create_job(job, &sysargs, Some(&compose_properties("weather")));
    assert!(created.success, "{}", created.message);
    let service = project_ex.get_service_name(job);
    assert_eq!(service, "mrsm-weather.weather-sync-_sql:main_.service");
    assert!(r.user_dir().join(&service).exists());
    // The unit finds its root after a reboot, and only its owner can read it.
    let unit_path = project_ex.get_service_file_path(job);
    let text = std::fs::read_to_string(&unit_path).unwrap();
    let root_line = format!(
        "Environment=MRSM_ROOT_DIR={}",
        r.root("weather/root").display()
    );
    assert!(text.contains(&root_line), "{text}");
    assert!(
        text.contains(&format!("SyslogIdentifier={service}")),
        "{text}"
    );
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&unit_path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{mode:o}");
    }
    // The default root's unit does not name a root: it is the default one (v4's text).
    let default_text = std::fs::read_to_string(default_ex.get_service_file_path("sync")).unwrap();
    assert!(!default_text.contains("MRSM_ROOT_DIR"), "{default_text}");

    // A job started without Compose: a short hash of the root.
    let scratch_ex = r.executor("scratch/root");
    assert!(scratch_ex.create_job("sync", &sysargs, None).success);
    let scope = meerschaum_jobs::systemd::root_scope(&r.root("scratch/root"));
    assert_eq!(scope.len(), 8);
    assert_eq!(
        scratch_ex.get_service_name("sync"),
        format!("mrsm-{scope}.sync.service")
    );

    // Each root lists only its own units: the default root never sees the others.
    assert_eq!(default_ex.get_job_names(), vec!["sync".to_string()]);
    assert_eq!(project_ex.get_job_names(), vec![job.to_string()]);
    assert_eq!(scratch_ex.get_job_names(), vec!["sync".to_string()]);
    assert!(!default_ex.get_job_exists(job));
    let listing = get_jobs_for(
        &r.ctx("home/.config/meerschaum"),
        Some("systemd"),
        false,
        false,
    )
    .unwrap();
    assert_eq!(listing.jobs.keys().collect::<Vec<_>>(), ["sync"]);

    // A root's operations address its own unit.
    r.fake.clear_calls();
    let _ = scratch_ex.stop_job("sync");
    assert_eq!(
        r.fake.rendered_calls().first().cloned(),
        Some(format!("kill -s SIGINT mrsm-{scope}.sync.service"))
    );

    // A second copy of the project (another root, the same project name) gets its own unit
    // and leaves the first one's alone.
    let copy_ex = r.executor("weather-copy/root");
    assert!(
        copy_ex
            .create_job(job, &sysargs, Some(&compose_properties("weather")))
            .success
    );
    let copy_service = copy_ex.get_service_name(job);
    let copy_scope = meerschaum_jobs::systemd::root_scope(&r.root("weather-copy/root"));
    assert_eq!(
        copy_service,
        format!("mrsm-weather-{copy_scope}.weather-sync-_sql:main_.service")
    );
    assert_eq!(project_ex.get_job_names(), vec![job.to_string()]);
    assert_eq!(copy_ex.get_job_names(), vec![job.to_string()]);
    assert_eq!(
        std::fs::read_link(r.user_dir().join(&service))
            .unwrap()
            .canonicalize()
            .unwrap(),
        unit_path.canonicalize().unwrap()
    );

    // Deleting removes this root's unit only.
    assert!(copy_ex.delete_job(job).success || !copy_ex.get_job_exists(job));
    assert!(!r.user_dir().join(&copy_service).exists());
    assert!(r.user_dir().join(&service).exists());
}

#[test]
fn a_local_job_moves_to_systemd_and_keeps_its_logs() {
    let r = Roots::new();
    let ctx = r.ctx("weather/root");
    // A local job from before 5.0.0rc15 (its properties and a log; no process).
    let mut local = Job::new(
        "weather sync",
        Some(vec!["sync".into(), "pipes".into(), "--loop".into()]),
        JobOptions {
            executor_keys: Some("local".into()),
            ..Default::default()
        },
        &ctx,
    )
    .unwrap();
    assert!(local.daemon().setup(true).success);
    let logs = ctx.paths.logs_dir.clone();
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(
        logs.join("weather sync.log.0"),
        "2026-01-01 00:00 | earlier lap\n",
    )
    .unwrap();
    assert!(get_jobs(&ctx, false).contains_key("weather sync"));

    let ex = r.executor("weather/root");
    let created = ex.create_job(
        "weather sync",
        &["sync".into(), "pipes".into(), "--loop".into()],
        Some(&compose_properties("weather")),
    );
    assert!(created.success, "{}", created.message);
    assert!(
        ex.take_warnings()
            .iter()
            .any(|w| w.contains("Moved the local job 'weather sync' to systemd")),
    );
    // The directory now belongs to the hidden sister job; the local listing no longer has it.
    assert!(!get_jobs(&ctx, false).contains_key("weather sync"));
    assert_eq!(ex.get_job_names(), vec!["weather sync".to_string()]);
    // The history continues in the unit's log.
    let moved = std::path::PathBuf::from(format!(
        "{}.0",
        ex.get_service_logs_path("weather sync").display()
    ));
    assert_eq!(
        std::fs::read_to_string(&moved).unwrap(),
        "2026-01-01 00:00 | earlier lap\n"
    );
    assert!(!logs.join("weather sync.log.0").exists());
    assert!(
        ex.get_logs("weather sync")
            .is_some_and(|text| text.contains("earlier lap"))
    );
}

/// A unit whose run recorded no result (its wrapper was killed: `TimeoutStopSec=`, the OOM
/// killer) reports systemd's account of the run: the signal that ended it, never a success.
#[test]
fn a_run_without_a_result_reports_how_systemd_saw_it_end() {
    let f = Fixture::new();
    let ex = f.executor();
    setup_lifecycle(&f, "gone", None);
    let svc = "mrsm-gone.service";
    let mut killed = service("failed", 0, false);
    killed.result = "signal".into();
    killed.exec_main_code = "2".into();
    killed.exec_main_status = "9".into();
    f.fake.set_service(svc, killed);
    let r = ex.read_job_result("gone");
    assert_eq!(
        (r.success, r.message.as_str()),
        (false, "Daemon 'gone' was killed by signal 9 (SIGKILL).")
    );
    let mut oom = service("failed", 0, false);
    oom.result = "oom-kill".into();
    oom.exec_main_code = "1".into();
    oom.exec_main_status = "1".into();
    f.fake.set_service(svc, oom);
    let r = ex.read_job_result("gone");
    assert_eq!(
        (r.success, r.message.as_str()),
        (false, "The service of job 'gone' failed (oom-kill).")
    );
    // A clean run without a result file (v4's layout) keeps v4's answer.
    let mut clean = service("inactive", 0, false);
    clean.result = "success".into();
    f.fake.set_service(svc, clean);
    let r = ex.read_job_result("gone");
    assert_eq!(
        (r.success, r.message.as_str()),
        (false, "No result available.")
    );
}

/// 5.1: the unit of an isolated team's job carries the team's configuration and an allowlisted
/// environment: neither the launching process's variables of its own nor those the job's `env`
/// property recorded (an API server records its whole environment), except the names an
/// administrator passes on; never Meerschaum's patches or connector variables.
#[test]
fn a_team_jobs_unit_holds_an_allowlisted_environment() {
    use meerschaum_core::team_scope::{TeamScope, write_scope_record};
    // This fixture renders the unit without starting the launcher.
    meerschaum_core::self_exe::register_native_current_executable().unwrap();
    let native = meerschaum_core::self_exe::native_executable()
        .unwrap()
        .display()
        .to_string();
    let r = Roots::new();
    let root = r.root("teams/root");
    std::fs::create_dir_all(root.join("config")).unwrap();
    std::fs::write(
        root.join("config/meerschaum.yaml"),
        "connectors:\n  sql:\n    wetlands:\n      flavor: sqlite\n      database: /tmp/w.db\n      password: w-pw\n      teams: [wetlands]\n",
    )
    .unwrap();
    std::fs::write(
        root.join("config/system.yaml"),
        "engine:\n  python_team_env_passthrough: [TPR_PASSED, MRSM_SQL_MAIN]\n",
    )
    .unwrap();
    write_scope_record(
        &root,
        &TeamScope {
            team: "wetlands".into(),
            team_id: Some("id-w".into()),
            connectors: ["sql:wetlands".to_string()].into_iter().collect(),
            ..TeamScope::default()
        },
    )
    .unwrap();
    let ctx = r.ctx("teams/root").with_launcher(Launcher {
        supervisor: vec![
            native.clone(),
            meerschaum_jobs::supervisor::SUPERVISOR_ARG.into(),
        ],
        program: vec![native],
    });
    let ex = SystemdExecutor::new(ctx).with_process_env(vec![
        ("PATH".to_string(), "/usr/bin:/bin".to_string()),
        ("MRSM_ROOT_DIR".to_string(), root.to_string_lossy().into()),
        (
            "MRSM_SQL_MAIN".to_string(),
            "postgresql://u:server-pw@db/m".into(),
        ),
        ("TPR_SENTINEL_CLOUD_KEY".to_string(), "cloud-secret".into()),
        ("TPR_PASSED".to_string(), "passed".into()),
    ]);
    let mut env = Map::new();
    for (k, v) in [
        ("TPR_SENTINEL_CLOUD_KEY", "recorded-secret"),
        ("TPR_PASSED", "passed"),
        ("MRSM_SQL_MAIN", "postgresql://u:server-pw@db/m"),
        ("LANG", "C"),
    ] {
        env.insert(k.into(), Value::Str(v.into()));
    }
    let mut props = Map::new();
    props.insert("team".into(), Value::Str("wetlands".into()));
    props.insert("env".into(), Value::Map(env));
    let sysargs: Vec<String> = vec!["sync".into(), "pipes".into()];
    let created = ex.create_job("team-sync", &sysargs, Some(&props));
    assert!(created.success, "{}", created.message);
    let text = std::fs::read_to_string(ex.get_service_file_path("team-sync")).unwrap();
    for absent in [
        "TPR_SENTINEL_CLOUD_KEY",
        "secret",
        "MRSM_SQL_MAIN",
        "server-pw",
    ] {
        assert!(!text.contains(absent), "{absent}: {text}");
    }
    for present in [
        "Environment=MRSM_TEAM_SCOPE=wetlands",
        "Environment=MRSM_CONFIG_FILE=",
        "Environment=TPR_PASSED=passed",
        "Environment=LANG=C",
    ] {
        assert!(text.contains(present), "{present}: {text}");
    }
    // The recorded properties keep the allowlist only (a later unit or launch reads them).
    let mut hidden = ex.get_hidden_job("team-sync", None, None).unwrap();
    let recorded = hidden.properties();
    let env = recorded["env"].to_map();
    let mut names: Vec<&String> = env.keys().collect();
    names.sort();
    assert_eq!(names, vec!["LANG", "TPR_PASSED"], "{recorded:?}");
    // 5.1: the team's temporary directory is under the system's: leave nothing behind.
    if let Ok(tmp) = meerschaum_core::team_scope::sandbox::team_tmp_dir(&root, "id-w") {
        let _ = std::fs::remove_dir_all(tmp);
    }
}

#[test]
fn deleting_a_scoped_job_reaps_its_disabled_predecessor_only() {
    let r = Roots::new();
    let ex = r.executor("project/root");
    let name = "sample";
    assert!(
        ex.create_job(name, &["show".into(), "version".into()], None)
            .success
    );
    let job_dir = ex.get_service_job_path(name);
    let old = "mrsm-legacy.sample.service";
    let stale = r.user_dir().join(old);
    std::fs::write(job_dir.join(old), "previous unit").unwrap();
    std::os::unix::fs::symlink(job_dir.join(old), &stale).unwrap();

    let foreign = r.user_dir().join("mrsm-other.sample.service");
    let other_file = r.root("other.service");
    std::fs::write(&other_file, "another root").unwrap();
    std::os::unix::fs::symlink(other_file, &foreign).unwrap();
    let result = ex.delete_job(name);
    assert!(result.success, "{result}");
    assert!(stale.symlink_metadata().is_err());
    assert!(foreign.exists());
}
