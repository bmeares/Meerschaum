//! Per-root schedule and debounce state: two roots on one host never share either.

use crate::common;
use std::time::Duration;

use chrono::{DateTime, Utc};
use meerschaum_jobs::scheduler::RootScheduler;
use meerschaum_jobs::{JobsContext, ScheduleAnchor, schedule::Fire};

fn fire(s: &str) -> Fire {
    DateTime::parse_from_rfc3339(s).unwrap()
}

#[test]
fn two_roots_do_not_share_schedule_state() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let sa = RootScheduler::for_context(&common::sh_context(a.path()));
    let sb = RootScheduler::for_context(&common::sh_context(b.path()));
    assert_ne!(sa.root(), sb.root());

    // The same job name and schedule on both roots, recorded on one.
    let now = fire("2026-03-01T00:00:00+00:00");
    let next = sa
        .next_fire("nightly", "every 6 hours", now)
        .unwrap()
        .unwrap();
    sa.record_fire("nightly", "every 6 hours", now, Some(next), anchor_at(now))
        .unwrap();
    assert_eq!(sa.state("nightly").unwrap().next_fire, Some(next));
    assert!(sb.state("nightly").is_none(), "root b saw root a's state");

    // Root a resumes the recorded fire; root b computes its own from its own clock.
    let later = fire("2026-03-01T01:00:00+00:00");
    assert_eq!(
        sa.next_fire("nightly", "every 6 hours", later).unwrap(),
        Some(next)
    );
    let own = sb
        .next_fire("nightly", "every 6 hours", later)
        .unwrap()
        .unwrap();
    assert_ne!(own, next, "root b was anchored to root a's cadence");

    // Clearing one root leaves the other alone.
    sb.record_fire(
        "nightly",
        "every 6 hours",
        later,
        Some(own),
        anchor_at(later),
    )
    .unwrap();
    sa.clear("nightly");
    assert!(sa.state("nightly").is_none());
    assert!(sb.state("nightly").is_some());
}

#[test]
fn two_roots_do_not_share_debounce_windows() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let sa = RootScheduler::for_root(a.path());
    let sb = RootScheduler::for_root(b.path());
    let t0 = "2026-03-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
    let window = Duration::from_secs(60);

    assert!(sa.debounce("stream:children", window, t0));
    // Inside root a's window, root b's window for the same key is untouched.
    assert!(!sa.debounce(
        "stream:children",
        window,
        t0 + chrono::TimeDelta::seconds(5)
    ));
    assert!(sb.debounce(
        "stream:children",
        window,
        t0 + chrono::TimeDelta::seconds(5)
    ));
    assert!(!sb.debounce(
        "stream:children",
        window,
        t0 + chrono::TimeDelta::seconds(6)
    ));
}

#[test]
fn one_root_debounces_across_handles_and_threads() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = "2026-03-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
    let granted: usize = (0..8)
        .map(|_| {
            let root = dir.path().to_path_buf();
            std::thread::spawn(move || {
                RootScheduler::for_root(&root).debounce("shared", Duration::from_secs(3600), t0)
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| usize::from(h.join().unwrap()))
        .sum();
    assert_eq!(granted, 1, "exactly one handle may fire inside the window");
}

#[test]
fn two_roots_list_their_own_jobs() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let ca: JobsContext = common::sh_context(a.path());
    let cb: JobsContext = common::sh_context(b.path());
    assert_ne!(ca.paths.jobs_dir, cb.paths.jobs_dir);
    let ea = meerschaum_jobs::executor::make_executor("local", &ca);
    let eb = meerschaum_jobs::executor::make_executor("local", &cb);
    let res = ea.create_job("only-on-a", &["echo".to_string()], None);
    assert!(res.success, "{}", res.message);
    assert!(ea.get_job_exists("only-on-a"));
    assert!(!eb.get_job_exists("only-on-a"));
    assert!(eb.get_job_names().is_empty());
    // The job (a supervisor and its `echo`) writes its logs and error log under the root until
    // it exits: wait for that before the temporary directories are removed.
    assert!(
        common::wait_for(30.0, || {
            meerschaum_jobs::detached::find_pids(
                "only-on-a",
                &ca.paths.jobs_dir,
                &Default::default(),
                None,
                true,
            )
            .is_empty()
        }),
        "the job's supervisor did not exit"
    );
}

/// The anchor of a job that first read its schedule at `now`, in UTC and without jitter.
pub(crate) fn anchor_at(now: Fire) -> ScheduleAnchor {
    ScheduleAnchor {
        now,
        today: now.date_naive(),
        host: None,
        jitter_us: 0,
    }
}

#[test]
fn an_unreadable_anchor_is_read_as_a_record_without_one() {
    let dir = tempfile::tempdir().unwrap();
    let schedules = dir.path().join(".internal/schedules");
    std::fs::create_dir_all(&schedules).unwrap();
    let hex: String = "job".bytes().map(|b| format!("{b:02x}")).collect();
    let scheduler = RootScheduler::for_root(dir.path());
    for anchor in [
        r#""2026-01-15T10:00:00+00:00""#,
        "5",
        "{}",
        r#"{"now":"2026-01-15T10:00:00+00:00","today":"garbage","host_zone":"UTC","jitter_us":0}"#,
        r#"{"now":"2026-01-15T10:00:00+00:00","today":"+262142-12-31","host_zone":"UTC","jitter_us":0}"#,
        r#"{"now":"2026-01-15T10:00:00+00:00","today":"2026-01-15","host_zone":"Not/A_Zone","jitter_us":0}"#,
        r#"{"now":"2026-01-15T10:00:00+00:00","today":"2026-01-15","jitter_us":0}"#,
        r#"{"now":"2026-01-15T10:00:00+00:00","today":"2026-01-15","host_zone":"UTC","jitter_us":-1}"#,
        r#"{"now":"2026-01-15T10:00:00+00:00","today":"2026-01-15","host_zone":"UTC"}"#,
    ] {
        let record = format!(
            r#"{{"schedule":"every 1 hour","last_fire":null,"next_fire":"2026-01-15T11:00:00+00:00","anchor":{anchor}}}"#
        );
        std::fs::write(schedules.join(format!("{hex}.json")), record).unwrap();
        let state = scheduler.state("job").expect(anchor);
        assert_eq!(state.anchor, None, "{anchor}");
        assert!(state.next_fire.is_some(), "{anchor}");
    }
}

#[test]
fn planned_first_run_survives_restart_before_first_fire_for_root_and_work_dir() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("jobs/daily-team/.mrsm_team_work");
    std::fs::create_dir_all(&work).unwrap();
    let schedule = "daily starting 11:00 tomorrow";
    let day1 = fire("2027-01-01T20:00:00+00:00");
    let day2_early = fire("2027-01-02T02:00:00+00:00");
    let day2_run = fire("2027-01-02T11:00:00+00:00");

    for (label, scheduler) in [
        ("ordinary", RootScheduler::for_root(dir.path())),
        ("team", RootScheduler::for_job_work_dir(dir.path(), &work)),
    ] {
        let planned = meerschaum_jobs::parse_schedule(schedule, day1)
            .unwrap()
            .next()
            .unwrap();
        assert_eq!(planned, day2_run, "{label}");
        scheduler
            .record_planned("daily-job", schedule, planned, anchor_at(day1))
            .unwrap();
        let state = scheduler.state("daily-job").expect(label);
        assert_eq!(state.last_fire, None, "{label}");
        assert_eq!(state.next_fire, Some(day2_run), "{label}");
        assert_eq!(state.anchor, Some(anchor_at(day1)), "{label}");
        // Restarting on day 2 before 11:00 must keep day 2 11:00 instead of pushing to day 3.
        assert_eq!(
            scheduler
                .next_fire("daily-job", schedule, day2_early)
                .unwrap(),
            Some(day2_run),
            "{label}"
        );
    }
    assert!(work.join("schedule.json").is_file());
}

#[test]
fn deleted_and_recreated_unchanged_job_resumes_its_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = common::sh_context(dir.path());
    let scheduler = RootScheduler::for_context(&ctx);
    let schedule = "daily starting 11:00 tomorrow";
    let day2_early = fire("2027-01-02T02:00:00+00:00");
    let day2_run = fire("2027-01-02T11:00:00+00:00");

    let mut job = meerschaum_jobs::Job::new(
        "compose-job",
        Some(vec!["echo".into()]),
        meerschaum_jobs::JobOptions::default(),
        &ctx,
    )
    .unwrap();
    assert!(job.daemon().write_properties().success);
    let day1 = fire("2027-01-01T20:00:00+00:00");
    scheduler
        .record_planned("compose-job", schedule, day2_run, anchor_at(day1))
        .unwrap();
    assert!(job.delete().success);

    // Recreating the same job with the same schedule (as `compose up` does) keeps its cadence.
    let mut recreated = meerschaum_jobs::Job::new(
        "compose-job",
        Some(vec!["echo".into()]),
        meerschaum_jobs::JobOptions::default(),
        &ctx,
    )
    .unwrap();
    assert!(recreated.daemon().write_properties().success);
    assert_eq!(
        scheduler.state("compose-job").and_then(|s| s.next_fire),
        Some(day2_run)
    );
    assert_eq!(
        scheduler
            .next_fire("compose-job", schedule, day2_early)
            .unwrap(),
        Some(day2_run)
    );
}

#[test]
fn longest_fitting_job_name_saves_and_reads_its_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let scheduler = RootScheduler::for_root(dir.path());
    // 125 ASCII bytes hex-encode to 250 chars + ".json" = 255 bytes (NAME_MAX).
    let long_name = "a".repeat(125);
    let now = fire("2027-01-01T10:00:00+00:00");
    let next = fire("2027-01-01T11:00:00+00:00");
    scheduler
        .record_fire(&long_name, "every 1 hour", now, Some(next), anchor_at(now))
        .unwrap();
    let state = scheduler
        .state(&long_name)
        .expect("record for 125-byte job name must be readable");
    assert_eq!(state.next_fire, Some(next));
}

#[cfg(unix)]
#[test]
fn default_root_behind_a_symlink_resumes_ordinary_and_team_schedules() {
    use meerschaum_core::config::{Config, ConfigOptions};
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    let real_root = tmp.path().join("real-mrsm");
    std::fs::create_dir_all(&real_root).unwrap();
    let fake_home = tmp.path().join("home");
    std::fs::create_dir_all(fake_home.join(".config")).unwrap();
    let linked_default_root = fake_home.join(".config/meerschaum");
    symlink(&real_root, &linked_default_root).unwrap();

    // Default root without MRSM_ROOT_DIR: Config resolves it under HOME/.config/meerschaum
    // without canonicalizing the symlink.
    let mut opts = ConfigOptions::with_env(vec![]);
    opts.home = fake_home.clone();
    let config = Config::new(opts).unwrap();
    let root_dir = config.paths().root_dir;
    assert_eq!(root_dir, linked_default_root);

    let anchor = anchor_at(fire("2027-01-01T20:00:00+00:00"));
    let next = fire("2027-01-02T11:00:00+00:00");
    let ordinary = RootScheduler::for_root(&root_dir);
    ordinary
        .record_planned(
            "ordinary-linked",
            "daily starting 11:00 tomorrow",
            next,
            anchor,
        )
        .unwrap();
    assert_eq!(
        ordinary.state("ordinary-linked").and_then(|s| s.next_fire),
        Some(next),
        "ordinary job must read its schedule when default root is behind a symlink"
    );

    let work = root_dir.join("jobs/team-linked/.mrsm_team_work");
    std::fs::create_dir_all(&work).unwrap();
    let team = RootScheduler::for_job_work_dir(&root_dir, &work);
    team.record_planned("team-linked", "daily starting 11:00 tomorrow", next, anchor)
        .unwrap();
    assert_eq!(
        team.state("team-linked").and_then(|s| s.next_fire),
        Some(next),
        "team job must read its schedule when default root is behind a symlink"
    );
}

#[test]
fn hostile_schedule_files_are_refused_without_following_or_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("jobs/hostile/.mrsm_team_work");
    std::fs::create_dir_all(&work).unwrap();
    let scheduler = RootScheduler::for_job_work_dir(dir.path(), &work);
    let record_path = work.join("schedule.json");
    let now = fire("2027-01-01T10:00:00+00:00");
    let next = fire("2027-01-01T11:00:00+00:00");

    // Oversized file (> 64 KiB) is ignored on read and cleanly replaced on write.
    std::fs::write(&record_path, vec![b' '; 128 * 1024]).unwrap();
    assert!(scheduler.state("hostile").is_none());
    scheduler
        .record_planned("hostile", "every 1 hour", next, anchor_at(now))
        .unwrap();
    assert_eq!(
        scheduler.state("hostile").and_then(|s| s.next_fire),
        Some(next)
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        // Symlink to an outside file is never followed on read or overwritten on write.
        let outside = dir.path().join("outside-secret.json");
        let outside_body = serde_json::json!({
            "schedule": "every 1 hour",
            "last_fire": null,
            "next_fire": "2027-01-01T12:00:00+00:00",
        })
        .to_string();
        std::fs::write(&outside, &outside_body).unwrap();
        std::fs::remove_file(&record_path).unwrap();
        symlink(&outside, &record_path).unwrap();
        assert!(
            scheduler.state("hostile").is_none(),
            "symlinked schedule record must not be followed"
        );
        scheduler
            .record_fire("hostile", "every 1 hour", now, Some(next), anchor_at(now))
            .unwrap();
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), outside_body);
        assert!(
            !std::fs::symlink_metadata(&record_path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            scheduler.state("hostile").and_then(|s| s.next_fire),
            Some(next)
        );

        // FIFO is rejected without blocking and replaced cleanly on write, with a real time cap.
        std::fs::remove_file(&record_path).unwrap();
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&record_path)
                .env_remove("TMUX")
                .env_remove("TMUX_PANE")
                .status()
                .unwrap()
                .success()
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let sched_bg = scheduler.clone();
        std::thread::spawn(move || {
            let read = sched_bg.state("hostile");
            let write = sched_bg.record_planned("hostile", "every 1 hour", next, anchor_at(now));
            let _ = tx.send((read, write));
        });
        let (read, write) = rx
            .recv_timeout(Duration::from_secs(3))
            .expect("FIFO schedule read/write blocked past 3s timeout");
        assert!(read.is_none());
        write.unwrap();
        assert_eq!(
            scheduler.state("hostile").and_then(|s| s.next_fire),
            Some(next)
        );

        // A symlinked `.mrsm_team_work` directory itself is still refused (only the host-owned
        // job directory is resolved).
        let linked_job = dir.path().join("jobs/hostile-dir");
        std::fs::create_dir_all(&linked_job).unwrap();
        let linked_work = linked_job.join(".mrsm_team_work");
        symlink(&work, &linked_work).unwrap();
        assert!(
            RootScheduler::for_job_work_dir(dir.path(), &linked_work)
                .state("hostile-dir")
                .is_none()
        );
    }
}

#[test]
fn v532_constant_record_resumes_and_upgrades_to_exact_anchored_restarts() {
    const V532_RECORD: &str = r#"{"schedule":"every 1 hour","last_fire":"2026-01-15T10:02:14.123456+00:00","next_fire":"2026-01-15T11:02:14.123456+00:00"}"#;
    let dir = tempfile::tempdir().unwrap();
    let schedules = dir.path().join(".internal/schedules");
    std::fs::create_dir_all(&schedules).unwrap();
    let hex: String = "legacy".bytes().map(|b| format!("{b:02x}")).collect();
    let record_path = schedules.join(format!("{hex}.json"));
    std::fs::write(&record_path, V532_RECORD).unwrap();

    let scheduler = RootScheduler::for_root(dir.path());
    let state = scheduler.state("legacy").expect("read 5.3.2 record");
    assert_eq!(state.anchor, None);
    let saved = state.next_fire.unwrap();
    assert_eq!(saved, fire("2026-01-15T11:02:14.123456+00:00"));
    let spec = meerschaum_jobs::JitterSpec {
        default_seconds: 300.0,
        seed: "legacy",
    };

    // First restart resumes as in 5.3.2 (`parse_schedule_resumed`) and returns the unjittered
    // anchor so later restarts are exact.
    let first =
        meerschaum_jobs::resume_schedule(&state.schedule, saved, state.anchor, Some(spec)).unwrap();
    let (mut first_trigger, anchor) = (first.trigger, first.anchor);
    let mut legacy_trigger =
        meerschaum_jobs::parse_schedule_resumed(&state.schedule, saved, Some(spec)).unwrap();
    let next1 = first_trigger.next_after(saved).unwrap();
    assert_eq!(next1, legacy_trigger.next_after(saved).unwrap());
    assert_eq!(next1, fire("2026-01-15T12:02:14.123456+00:00"));

    // Persist the upgraded record (now carrying `"anchor"`) and confirm 5.3.2's JSON keys stay intact.
    scheduler
        .record_fire("legacy", &state.schedule, saved, Some(next1), anchor)
        .unwrap();
    let raw: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&record_path).unwrap()).unwrap();
    assert_eq!(
        raw.get("schedule").and_then(|v| v.as_str()),
        Some("every 1 hour")
    );
    assert!(raw.get("last_fire").and_then(|v| v.as_str()).is_some());
    assert!(raw.get("next_fire").and_then(|v| v.as_str()).is_some());
    assert_eq!(
        raw["anchor"],
        serde_json::json!({
            "now": meerschaum_jobs::schedule::isoformat(&anchor.now),
            "today": anchor.today.to_string(),
            "host_zone": anchor.host.map(|tz| tz.name()),
            "jitter_us": anchor.jitter_us,
        })
    );

    // Second restart uses the persisted `anchor` and matches the uninterrupted trigger for 25 runs.
    let upgraded = scheduler.state("legacy").unwrap();
    assert_eq!(upgraded.anchor, Some(anchor));
    let second =
        meerschaum_jobs::resume_schedule(&upgraded.schedule, next1, upgraded.anchor, Some(spec))
            .unwrap();
    assert_eq!((second.anchor, second.after), (anchor, next1));
    let mut second_trigger = second.trigger;
    let mut expected_cur = next1;
    let mut actual_cur = next1;
    for _ in 0..25 {
        expected_cur = first_trigger.next_after(expected_cur).unwrap();
        actual_cur = second_trigger.next_after(actual_cur).unwrap();
        assert_eq!(actual_cur, expected_cur);
    }
}
