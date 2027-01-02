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
            anchor_at(resumed - TimeDelta::hours(1)),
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
    let anchor = anchor_at(Utc::now().fixed_offset().trunc_subsecs(6) - TimeDelta::days(1));
    let imminent = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::seconds(2);
    sched
        .record_planned(fx.name, schedule, imminent, anchor)
        .unwrap();
    fx.cli(&["start", "jobs", fx.name, "-y"], true);
    let after = fx.wait("resumed planned first run", 15, || {
        let rec = health::read_record(&laps).filter(|r| r.laps >= 1)?;
        sched.state(fx.name).filter(|s| s.last_fire.is_some())?;
        Some(rec)
    });
    assert_eq!(after.laps, 1);
    let final_state = sched.state(fx.name).unwrap();
    assert_eq!(final_state.anchor, Some(anchor));
    assert!(final_state.next_fire.is_some_and(|n| n > imminent));
}

fn stop_in(ms: u64) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(ms));
        stop_requested_flag().store(true, Ordering::SeqCst);
    })
}

fn run_with_opts(
    root: &std::path::Path,
    env: fn(&str) -> Option<String>,
    schedule: &str,
    jitter: Option<f64>,
    max_runs: usize,
    err_sink: Option<std::sync::Arc<std::sync::Mutex<Vec<u8>>>>,
) -> usize {
    struct Buf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut out = Vec::new();
    let mut rt = Runtime::new(DateContext::system(), 80, &mut out, env);
    if let Some(buf) = err_sink {
        rt.err = Box::new(Buf(buf));
    }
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
    let mut runs = 0usize;
    let res = meerschaum_cli::native::jobs::run_schedule_jittered(
        &mut rt,
        schedule,
        jitter,
        "run",
        |_| {
            runs += 1;
            if runs >= max_runs {
                stop_requested_flag().store(true, Ordering::SeqCst);
            }
            SuccessTuple::success()
        },
    );
    stop_requested_flag().store(false, Ordering::SeqCst);
    assert!(res.success, "{res:?}");
    runs
}

static TEAM_ENV: std::sync::Mutex<(Option<String>, Option<String>)> =
    std::sync::Mutex::new((None, None));

fn team_env(key: &str) -> Option<String> {
    use meerschaum_core::team_scope::{sandbox, source_namespace};
    let s = TEAM_ENV.lock().unwrap();
    match key {
        "MRSM_DAEMON_ID" => Some("team-check".into()),
        k if k == sandbox::SPEC_VAR => s.0.clone(),
        k if k == source_namespace::ENV => s.1.clone(),
        _ => None,
    }
}

fn setup_team_work(root: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    use meerschaum_core::team_scope::sandbox;
    std::fs::create_dir_all(root.join("plugins")).unwrap();
    let job_dir = root.join("jobs/team-check");
    let work_dir = job_dir.join(sandbox::JOB_WORK_DIR);
    std::fs::create_dir_all(&work_dir).unwrap();
    let spec_file = job_dir.join(sandbox::JOB_SPEC_FILE);
    std::fs::write(&spec_file, "{}").unwrap();
    (work_dir, spec_file)
}

#[test]
fn ordinary_job_records_and_resumes_planned_first_run() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    use chrono::{SubsecRound, TimeDelta, Utc};

    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("plugins")).unwrap();
    let schedule = "daily starting 11:00 tomorrow";
    let h = stop_in(300);
    assert_eq!(run_once(root.path(), job_env, schedule), 0);
    h.join().unwrap();

    let sched = RootScheduler::for_root(root.path());
    let state = sched.state("resumable").expect("planned first run");
    assert_eq!(state.last_fire, None);
    assert!(state.anchor.is_some() && state.next_fire.is_some());

    // Simulate restarting on day 2 just before the planned first run.
    let anchor = anchor_at(Utc::now().fixed_offset().trunc_subsecs(6) - TimeDelta::hours(12));
    let imminent = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::seconds(2);
    sched
        .record_planned("resumable", schedule, imminent, anchor)
        .unwrap();
    let h = stop_in(5000);
    assert_eq!(run_once(root.path(), job_env, schedule), 1);
    h.join().unwrap();
    let after = sched.state("resumable").unwrap();
    assert_eq!(after.anchor, Some(anchor));
    assert!(after.last_fire.is_some());
    assert!(after.next_fire.is_some_and(|n| n > imminent));
}

#[test]
fn legacy_v532_record_resumes_and_writes_anchor_for_later_restarts() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    use chrono::{SubsecRound, TimeDelta, Utc};

    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join(".internal/schedules")).unwrap();
    std::fs::create_dir_all(root.path().join("plugins")).unwrap();
    let hex: String = "resumable".bytes().map(|b| format!("{b:02x}")).collect();
    let schedule = "every 1 hour";
    let imminent = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::seconds(2);
    let past = imminent - TimeDelta::hours(1);
    // Exact 5.3.2 JSON shape (no `anchor` key).
    let legacy_json = format!(
        r#"{{"schedule":"{schedule}","last_fire":"{}","next_fire":"{}"}}"#,
        meerschaum_jobs::schedule::isoformat(&past),
        meerschaum_jobs::schedule::isoformat(&imminent),
    );
    std::fs::write(
        root.path().join(format!(".internal/schedules/{hex}.json")),
        legacy_json,
    )
    .unwrap();

    let sched = RootScheduler::for_root(root.path());
    assert_eq!(sched.state("resumable").unwrap().anchor, None);

    // First restart resumes as in 5.3.2, fires at `imminent`, and saves it as the anchor.
    let h = stop_in(5000);
    assert_eq!(run_once(root.path(), job_env, schedule), 1);
    h.join().unwrap();
    let upgraded = sched.state("resumable").unwrap();
    let anchor = upgraded.anchor.unwrap();
    assert_eq!((anchor.now, anchor.jitter_us), (imminent, 0));
    assert_eq!(upgraded.next_fire, Some(imminent + TimeDelta::hours(1)));

    // Second restart reads `anchor` and waits without firing early.
    let h = stop_in(400);
    assert_eq!(run_once_without_reset(root.path()), 0);
    h.join().unwrap();
    assert_eq!(sched.state("resumable").unwrap(), upgraded);
}

/// The anchor of a job that first read its schedule at `now` on this host, without jitter.
fn anchor_at(now: meerschaum_jobs::schedule::Fire) -> meerschaum_jobs::ScheduleAnchor {
    meerschaum_jobs::ScheduleAnchor {
        now,
        today: now.date_naive(),
        host: meerschaum_jobs::local_zone::host_tz(),
        jitter_us: 0,
    }
}

#[test]
fn a_changed_default_jitter_applies_to_the_following_run() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    use chrono::{SubsecRound, TimeDelta, Utc};

    let schedule = "every 1 hour";
    let offset = meerschaum_jobs::startup::fixed_offset("resumable", 600.0);
    let offset = TimeDelta::microseconds(offset.as_micros() as i64);
    assert!(offset > TimeDelta::zero());
    for (recorded, now_default, now_offset) in [
        (offset, 0.0, TimeDelta::zero()),
        (TimeDelta::zero(), 600.0, offset),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("plugins")).unwrap();
        // The recorded run is in 2 seconds, with the recorded jitter.
        let saved_fire = Utc::now().fixed_offset().trunc_subsecs(6) + TimeDelta::seconds(2);
        let start = saved_fire - recorded;
        let sched = RootScheduler::for_root(root.path());
        let anchor = meerschaum_jobs::ScheduleAnchor {
            jitter_us: recorded.num_microseconds().unwrap(),
            ..anchor_at(start)
        };
        sched
            .record_planned("resumable", schedule, saved_fire, anchor)
            .unwrap();

        let h = stop_in(5000);
        assert_eq!(
            run_with_opts(root.path(), job_env, schedule, Some(now_default), 1, None),
            1
        );
        h.join().unwrap();
        let state = sched.state("resumable").unwrap();
        assert_eq!(
            state.next_fire,
            Some(start + TimeDelta::hours(1) + now_offset),
            "default jitter {now_default}"
        );
        assert_eq!(
            state.anchor.map(|a| a.jitter_us),
            now_offset.num_microseconds()
        );
    }
}

#[test]
fn hostile_work_dir_record_is_ignored_and_replaced() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let root = tempfile::tempdir().unwrap();
    let (work_dir, spec_file) = setup_team_work(root.path());
    *TEAM_ENV.lock().unwrap() = (Some(spec_file.to_string_lossy().into_owned()), None);
    std::fs::write(work_dir.join("schedule.json"), vec![b'x'; 128 * 1024]).unwrap();

    let err = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    assert_eq!(
        run_with_opts(
            root.path(),
            team_env,
            "every 1 hour",
            None,
            1,
            Some(err.clone())
        ),
        1
    );
    assert!(err.lock().unwrap().is_empty());
    assert!(
        RootScheduler::for_job_work_dir(root.path(), &work_dir)
            .state("team-check")
            .is_some()
    );
}

#[test]
fn unwritable_schedule_record_warns_once() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let root = tempfile::tempdir().unwrap();
    let (work_dir, spec_file) = setup_team_work(root.path());
    *TEAM_ENV.lock().unwrap() = (Some(spec_file.to_string_lossy().into_owned()), None);
    std::fs::create_dir(work_dir.join("schedule.json")).unwrap();

    let err = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    assert_eq!(
        run_with_opts(
            root.path(),
            team_env,
            "every 1 second",
            None,
            2,
            Some(err.clone())
        ),
        2
    );
    let text = String::from_utf8_lossy(&err.lock().unwrap()).into_owned();
    assert_eq!(
        text.matches("Could not save this job's schedule state")
            .count(),
        1,
        "{text}"
    );
}

#[test]
fn remote_team_executor_source_namespace_keeps_schedule_in_root() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let root = tempfile::tempdir().unwrap();
    let (work_dir, spec_file) = setup_team_work(root.path());
    *TEAM_ENV.lock().unwrap() = (
        Some(spec_file.to_string_lossy().into_owned()),
        Some(
            spec_file
                .parent()
                .unwrap()
                .join("source_namespace.json")
                .to_string_lossy()
                .into_owned(),
        ),
    );
    assert_eq!(
        run_with_opts(root.path(), team_env, "every 1 hour", None, 1, None),
        1
    );
    assert!(
        RootScheduler::for_root(root.path())
            .state("team-check")
            .is_some()
    );
    assert!(!work_dir.join("schedule.json").exists());
}
