//! A job process (`MRSM_DAEMON_ID` set) records its schedule per root and resumes it after a
//! restart; a second root and a foreground run (no job name) are independent.

use std::sync::atomic::Ordering;

use meerschaum_cli::dispatch::Runtime;
use meerschaum_cli::native::jobs::{run_schedule, stop_requested_flag};
use meerschaum_cli::types::DateContext;
use meerschaum_core::SuccessTuple;
use meerschaum_core::config::{Config, ConfigOptions};
use meerschaum_jobs::scheduler::RootScheduler;

fn job_env(key: &str) -> Option<String> {
    (key == "MRSM_DAEMON_ID").then(|| "resumable".to_string())
}

fn no_env(_: &str) -> Option<String> {
    None
}

/// The tests share the process's stop flag: they take turns.
static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Run the schedule once (the action raises the stop flag) in a runtime rooted at `root`.
fn run_once(root: &std::path::Path, env: fn(&str) -> Option<String>, schedule: &str) -> usize {
    let mut out = Vec::new();
    let mut rt = Runtime::new(DateContext::system(), 80, &mut out, env);
    let mut opts = ConfigOptions::with_env(vec![
        ("MRSM_ROOT_DIR".into(), root.to_string_lossy().into_owned()),
        (
            "MRSM_PLUGINS_DIR".into(),
            root.join("plugins").to_string_lossy().into_owned(),
        ),
    ]);
    opts.allow_writes = true;
    opts.home = root.to_path_buf();
    rt.config = Some(Config::new(opts).unwrap());
    let stop = stop_requested_flag();
    stop.store(false, Ordering::SeqCst);
    let mut runs = 0;
    let result = run_schedule(&mut rt, schedule, |_| {
        runs += 1;
        stop_requested_flag().store(true, Ordering::SeqCst);
        SuccessTuple::success()
    });
    assert!(result.success, "{result:?}");
    stop.store(false, Ordering::SeqCst);
    runs
}

#[test]
fn schedules_resume_per_root() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    for dir in [&a, &b] {
        std::fs::create_dir_all(dir.path().join("plugins")).unwrap();
    }
    assert_eq!(run_once(a.path(), job_env, "every 1 second"), 1);
    let state = RootScheduler::for_root(a.path())
        .state("resumable")
        .unwrap();
    assert_eq!(state.schedule, "every 1 second");
    let first_next = state.next_fire.expect("the next fire is recorded");
    assert!(state.last_fire.is_some());
    // The other root never saw it.
    assert!(
        RootScheduler::for_root(b.path())
            .state("resumable")
            .is_none()
    );

    // A "restart" 1+ seconds later: the recorded next fire is in the past, so it is not resumed
    // but replaced after the next fire; with a long interval it is resumed unchanged.
    assert_eq!(run_once(b.path(), job_env, "every 1 hour"), 1);
    let hour = RootScheduler::for_root(b.path())
        .state("resumable")
        .unwrap();
    let recorded = hour.next_fire.unwrap();
    let started = std::time::Instant::now();
    // Second run resumes `recorded` (about an hour away), so it must wait; stop it quickly.
    let handle = std::thread::spawn(|| {
        std::thread::sleep(std::time::Duration::from_millis(600));
        stop_requested_flag().store(true, Ordering::SeqCst);
    });
    let runs = run_once_without_reset(b.path());
    handle.join().unwrap();
    assert_eq!(runs, 0, "a resumed far-future fire must not run early");
    assert!(started.elapsed().as_secs() < 30);
    assert_eq!(
        RootScheduler::for_root(b.path())
            .state("resumable")
            .unwrap()
            .next_fire,
        Some(recorded)
    );
    assert!(first_next > state.last_fire.unwrap());

    // A foreground run (no job name) records nothing.
    let c = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(c.path().join("plugins")).unwrap();
    assert_eq!(run_once(c.path(), no_env, "every 1 second"), 1);
    assert!(
        RootScheduler::for_root(c.path())
            .state("resumable")
            .is_none()
    );
}

fn run_once_without_reset(root: &std::path::Path) -> usize {
    let mut out = Vec::new();
    let mut rt = Runtime::new(DateContext::system(), 80, &mut out, job_env);
    let mut opts = ConfigOptions::with_env(vec![
        ("MRSM_ROOT_DIR".into(), root.to_string_lossy().into_owned()),
        (
            "MRSM_PLUGINS_DIR".into(),
            root.join("plugins").to_string_lossy().into_owned(),
        ),
    ]);
    opts.allow_writes = true;
    opts.home = root.to_path_buf();
    rt.config = Some(Config::new(opts).unwrap());
    stop_requested_flag().store(false, Ordering::SeqCst);
    let mut runs = 0;
    let _ = run_schedule(&mut rt, "every 1 hour", |_| {
        runs += 1;
        SuccessTuple::success()
    });
    stop_requested_flag().store(false, Ordering::SeqCst);
    runs
}

/// A job restarted between two fires resumes the recorded next fire and runs it once: the fire
/// after it is the schedule's next one, not the occurrence the restarted trigger began with
/// (a nightly backup once ran twice in a row after an upgrade restart), one interval
/// after the resumed fire (a `daily` job's next run was once counted from the restart).
#[test]
fn a_resumed_fire_runs_once_and_the_next_one_follows_it() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    use chrono::{SubsecRound, TimeDelta, Utc};
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("plugins")).unwrap();
    let schedule = "every 1 hour";
    let scheduler = RootScheduler::for_root(root.path());
    // Schedule state keeps microseconds.
    let now = Utc::now().fixed_offset().trunc_subsecs(6);
    // The previous process fired an hour ago and recorded the next fire, two seconds from now.
    let resumed = now + TimeDelta::seconds(2);
    scheduler
        .record_fire(
            "resumable",
            schedule,
            now - TimeDelta::hours(1),
            Some(resumed),
        )
        .unwrap();

    let mut out = Vec::new();
    let mut rt = Runtime::new(DateContext::system(), 80, &mut out, job_env);
    let mut opts = ConfigOptions::with_env(vec![
        (
            "MRSM_ROOT_DIR".into(),
            root.path().to_string_lossy().into_owned(),
        ),
        (
            "MRSM_PLUGINS_DIR".into(),
            root.path().join("plugins").to_string_lossy().into_owned(),
        ),
    ]);
    opts.allow_writes = true;
    opts.home = root.path().to_path_buf();
    rt.config = Some(Config::new(opts).unwrap());
    stop_requested_flag().store(false, Ordering::SeqCst);
    let stopper = std::thread::spawn(|| {
        std::thread::sleep(std::time::Duration::from_secs(6));
        stop_requested_flag().store(true, Ordering::SeqCst);
    });
    let mut fires = Vec::new();
    let result = run_schedule(&mut rt, schedule, |_| {
        fires.push(Utc::now());
        SuccessTuple::success()
    });
    stopper.join().unwrap();
    stop_requested_flag().store(false, Ordering::SeqCst);
    assert!(result.success, "{result:?}");
    assert_eq!(
        fires.len(),
        1,
        "the resumed fire ran {} times: {fires:?}",
        fires.len()
    );
    let state = scheduler.state("resumable").unwrap();
    let next = state.next_fire.expect("the next fire is recorded");
    assert_eq!(
        next,
        resumed + TimeDelta::hours(1),
        "the fire after a resumed one keeps its cadence, not the restart's"
    );
}

#[cfg(target_os = "linux")]
struct TeamJobFixture {
    _tmp: tempfile::TempDir,
    root: std::path::PathBuf,
    name: &'static str,
    team_id: &'static str,
}

#[cfg(target_os = "linux")]
impl TeamJobFixture {
    fn new(name: &'static str, team_id: &'static str, schedule: &str) -> Self {
        use meerschaum_core::team_scope::{TeamScope, write_scope_record};
        use meerschaum_core::value::{Map, Value};
        use meerschaum_jobs::{Job, JobOptions, JobsContext};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        for dir in ["config", "plugins"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        let cfg = format!(
            "connectors:\n  sql:\n    wetlands:\n      flavor: sqlite\n      database: {}\n      teams: [wetlands]\n",
            root.join("wetlands.db").display()
        );
        std::fs::write(root.join("config/meerschaum.yaml"), cfg).unwrap();
        std::fs::write(
            root.join("config/system.yaml"),
            "engine:\n  python_team_sandbox: require\njobs:\n  startup:\n    enabled: false\n",
        )
        .unwrap();
        write_scope_record(
            &root,
            &TeamScope {
                team: "wetlands".into(),
                team_id: Some(team_id.into()),
                connectors: ["sql:wetlands".into()].into_iter().collect(),
                ..Default::default()
            },
        )
        .unwrap();
        let props = Map::from_iter([
            ("team".into(), Value::Str("wetlands".into())),
            ("team_execution".into(), Value::Bool(true)),
        ]);
        let sysargs = ["show", "version", "-s", schedule, "--nopretty"]
            .map(String::from)
            .to_vec();
        let opts = JobOptions {
            properties: Some(props),
            ..Default::default()
        };
        let mut job = Job::new(name, Some(sysargs), opts, &JobsContext::for_root(&root)).unwrap();
        assert!(job.daemon().write_properties().success);
        Self {
            _tmp: tmp,
            root,
            name,
            team_id,
        }
    }

    fn cli(&self, args: &[&str], checked: bool) -> String {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_mrsm-cli"));
        cmd.args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.root)
            .env("MRSM_ROOT_DIR", &self.root)
            .env("MRSM_PLUGINS_DIR", self.root.join("plugins"))
            .env("MRSM_NO_UPDATE_CHECK", "1")
            .env("MRSM_NO_AUTO_INSTALL", "1")
            .env("MRSM_CONFIG", r#"{"formatting":{"ansi":false},"jobs":{"startup":{"enabled":false}},"system":{"engine":{"python_team_sandbox":"require"}}}"#)
            .stdin(std::process::Stdio::null());
        for var in ["MRSM_PYTHON", "PYTHONPATH", "LANG"] {
            if let Some(val) = std::env::var_os(var) {
                cmd.env(var, val);
            }
        }
        let out = cmd.output().unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        if checked {
            assert!(out.status.success(), "{args:?}: {text}");
        }
        text
    }

    fn work_dir(&self) -> std::path::PathBuf {
        self.root
            .join("jobs")
            .join(self.name)
            .join(meerschaum_core::team_scope::sandbox::JOB_WORK_DIR)
    }

    fn wait<T>(&self, label: &str, secs: u64, mut f: impl FnMut() -> Option<T>) -> T {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
        loop {
            if let Some(v) = f() {
                return v;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {label}"
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for TeamJobFixture {
    fn drop(&mut self) {
        let _ = self.cli(&["stop", "jobs", self.name, "-y"], false);
        let _ = self.cli(&["delete", "jobs", self.name, "-f"], false);
        if let Ok(tmp) =
            meerschaum_core::team_scope::sandbox::team_tmp_dir(&self.root, self.team_id)
        {
            let _ = std::fs::remove_dir_all(tmp);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_sandboxed_team_job_keeps_its_schedule_across_restarts() {
    use chrono::{SubsecRound, TimeDelta, Utc};
    use meerschaum_jobs::health;
    if !meerschaum_core::team_scope::sandbox::kernel_support().available() {
        return;
    }

    // 1) Restart after first run: resumes `next_fire` from `.mrsm_team_work/schedule.json`.
    let fx = TeamJobFixture::new("team-sched", "id-team-sched", "every 1 hour");
    fx.cli(&["start", "jobs", fx.name, "-y"], true);
    let laps = fx.work_dir().join(health::LAPS_FILE_NAME);
    let sched = RootScheduler::for_job_work_dir(&fx.root, fx.work_dir());
    let first = fx.wait("first lap", 20, || {
        health::read_record(&laps).filter(|r| r.laps >= 1 && r.next_lap.is_some())
    });
    assert!(RootScheduler::for_root(&fx.root).state(fx.name).is_none());
    let before = sched.state(fx.name).expect("schedule in work dir");
    fx.cli(&["stop", "jobs", fx.name, "-y"], true);
    fx.cli(&["start", "jobs", fx.name, "-y"], true);
    fx.wait("restarted heartbeat", 20, || {
        health::read_record(&laps)
            .filter(|r| r.pid.is_some() && r.pid != first.pid && r.next_lap.is_some())
    });
    std::thread::sleep(std::time::Duration::from_secs(1));
    let suffix = format!("| {}", env!("CARGO_PKG_VERSION"));
    let logs = fx.cli(&["show", "logs", fx.name, "--nopretty"], false);
    assert_eq!(
        logs.lines()
            .filter(|l| l.trim_end().ends_with(&suffix))
            .count(),
        1
    );
    assert_eq!(health::read_record(&laps).unwrap().laps, 1);
    assert_eq!(
        sched.state(fx.name).and_then(|s| s.next_fire),
        before.next_fire
    );
    drop(fx);

    // 2) Restart before first run (`daily starting 11:00 tomorrow`): keeps planned fire.
    let schedule = "daily starting 11:00 tomorrow";
    let fx = TeamJobFixture::new("team-first", "id-team-first", schedule);
    fx.cli(&["start", "jobs", fx.name, "-y"], true);
    let laps = fx.work_dir().join(health::LAPS_FILE_NAME);
    let sched = RootScheduler::for_job_work_dir(&fx.root, fx.work_dir());
    let planned = fx.wait("planned schedule", 20, || {
        health::read_record(&laps).filter(|r| r.next_lap.is_some())?;
        sched.state(fx.name)
    });
    assert_eq!(
        (planned.last_fire, health::read_record(&laps).unwrap().laps),
        (None, 0)
    );
    assert!(planned.next_fire.is_some());
    fx.cli(&["stop", "jobs", fx.name, "-y"], true);
    let imminent = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::seconds(2);
    sched.record_planned(fx.name, schedule, imminent).unwrap();
    fx.cli(&["start", "jobs", fx.name, "-y"], true);
    let after = fx.wait("resumed planned first run", 15, || {
        let rec = health::read_record(&laps).filter(|r| r.laps >= 1)?;
        sched.state(fx.name).filter(|s| s.last_fire.is_some())?;
        Some(rec)
    });
    assert_eq!(after.laps, 1);
    assert_eq!(
        sched.state(fx.name).and_then(|s| s.next_fire),
        Some(imminent + TimeDelta::days(1))
    );
}

#[test]
fn ordinary_planned_first_run_legacy_record_hostile_warn_once_and_source_namespace() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    use chrono::{SubsecRound, TimeDelta, Utc};
    use meerschaum_core::team_scope::{sandbox, source_namespace};
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    static ENV: Mutex<(Option<String>, Option<String>)> = Mutex::new((None, None));
    fn team_env(key: &str) -> Option<String> {
        let s = ENV.lock().unwrap();
        match key {
            "MRSM_DAEMON_ID" => Some("team-check".into()),
            k if k == sandbox::SPEC_VAR => s.0.clone(),
            k if k == source_namespace::ENV => s.1.clone(),
            _ => None,
        }
    }
    let stop_in = |ms: u64| {
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(ms));
            stop_requested_flag().store(true, Ordering::SeqCst);
        })
    };

    // Planned first run on ordinary job + legacy `.internal/schedules/<hex>.json` resume.
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("plugins")).unwrap();
    let schedule = "daily starting 11:00 tomorrow";
    let h = stop_in(300);
    assert_eq!(run_once(root.path(), job_env, schedule), 0);
    h.join().unwrap();
    let sched = RootScheduler::for_root(root.path());
    assert_eq!(sched.state("resumable").expect("planned").last_fire, None);
    let imminent = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::seconds(2);
    sched
        .record_planned("resumable", schedule, imminent)
        .unwrap();
    let h = stop_in(5000);
    assert_eq!(run_once(root.path(), job_env, schedule), 1);
    h.join().unwrap();
    assert_eq!(
        sched.state("resumable").and_then(|s| s.next_fire),
        Some(imminent + TimeDelta::days(1))
    );

    let legacy = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(legacy.path().join(".internal/schedules")).unwrap();
    std::fs::create_dir_all(legacy.path().join("plugins")).unwrap();
    let hex: String = "resumable".bytes().map(|b| format!("{b:02x}")).collect();
    let future = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::hours(1);
    std::fs::write(
        legacy.path().join(format!(".internal/schedules/{hex}.json")),
        serde_json::json!({"schedule": "every 1 hour", "last_fire": meerschaum_jobs::schedule::isoformat(&(future - TimeDelta::hours(1))), "next_fire": meerschaum_jobs::schedule::isoformat(&future)}).to_string(),
    ).unwrap();
    let h = stop_in(400);
    assert_eq!(run_once_without_reset(legacy.path()), 0);
    h.join().unwrap();
    assert_eq!(
        RootScheduler::for_root(legacy.path())
            .state("resumable")
            .and_then(|s| s.next_fire),
        Some(future)
    );

    // Team work dir: oversized record replaced, unwritable path warns once, source-namespace uses root.
    let job_dir = root.path().join("jobs/team-check");
    let work_dir = job_dir.join(sandbox::JOB_WORK_DIR);
    std::fs::create_dir_all(&work_dir).unwrap();
    let spec_file = job_dir.join(sandbox::JOB_SPEC_FILE);
    std::fs::write(&spec_file, "{}").unwrap();
    let record_path = work_dir.join("schedule.json");
    let run_team = |sched_str: &str, max_runs: usize| -> (usize, String) {
        let (mut out, err_buf) = (Vec::new(), Arc::new(Mutex::new(Vec::new())));
        let mut rt = Runtime::new(DateContext::system(), 80, &mut out, team_env);
        rt.err = Box::new(Buf(err_buf.clone()));
        let mut opts = ConfigOptions::with_env(vec![
            (
                "MRSM_ROOT_DIR".into(),
                root.path().to_string_lossy().into_owned(),
            ),
            (
                "MRSM_PLUGINS_DIR".into(),
                root.path().join("plugins").to_string_lossy().into_owned(),
            ),
        ]);
        opts.allow_writes = true;
        opts.home = root.path().to_path_buf();
        rt.config = Some(Config::new(opts).unwrap());
        stop_requested_flag().store(false, Ordering::SeqCst);
        let mut runs = 0usize;
        let res = run_schedule(&mut rt, sched_str, |_| {
            runs += 1;
            if runs >= max_runs {
                stop_requested_flag().store(true, Ordering::SeqCst);
            }
            SuccessTuple::success()
        });
        stop_requested_flag().store(false, Ordering::SeqCst);
        assert!(res.success, "{res:?}");
        (
            runs,
            String::from_utf8_lossy(&err_buf.lock().unwrap()).into_owned(),
        )
    };

    *ENV.lock().unwrap() = (Some(spec_file.to_string_lossy().into_owned()), None);
    std::fs::write(&record_path, vec![b'x'; 128 * 1024]).unwrap();
    assert_eq!(run_team("every 1 hour", 1), (1, String::new()));
    assert!(
        RootScheduler::for_job_work_dir(root.path(), &work_dir)
            .state("team-check")
            .is_some()
    );

    std::fs::remove_file(&record_path).unwrap();
    std::fs::create_dir(&record_path).unwrap();
    let (runs, err) = run_team("every 1 second", 2);
    assert_eq!(runs, 2);
    assert_eq!(
        err.matches("Could not save this job's schedule state")
            .count(),
        1,
        "{err}"
    );
    std::fs::remove_dir(&record_path).unwrap();

    *ENV.lock().unwrap() = (
        Some(spec_file.to_string_lossy().into_owned()),
        Some(
            job_dir
                .join("source_namespace.json")
                .to_string_lossy()
                .into_owned(),
        ),
    );
    assert_eq!(run_team("every 1 hour", 1), (1, String::new()));
    assert!(
        RootScheduler::for_root(root.path())
            .state("team-check")
            .is_some()
    );
    assert!(!record_path.exists());
}
