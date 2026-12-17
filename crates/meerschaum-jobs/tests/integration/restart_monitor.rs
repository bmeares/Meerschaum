//! The API server's restart monitor (v4's `start_check_jobs_thread`): stopped `--restart` jobs
//! come back unless they were stopped by hand.

use crate::common;
use std::time::Duration;

use meerschaum_core::value::{Map, Value};
use meerschaum_jobs::job::{Job, JobOptions};
use meerschaum_jobs::{JobsContext, Status, monitor};

fn context(root: &std::path::Path) -> JobsContext {
    let mut ctx = common::sh_context(root);
    ctx.config.startup.enabled = false;
    ctx
}

fn job(ctx: &JobsContext, name: &str, restart: bool) -> Job {
    shell_job(ctx, name, restart, "echo lap")
}

fn shell_job(ctx: &JobsContext, name: &str, restart: bool, command: &str) -> Job {
    let mut props = Map::new();
    props.insert("restart".into(), Value::Bool(restart));
    Job::new(
        name,
        Some(vec!["-c".into(), command.into()]),
        JobOptions {
            properties: Some(props),
            ..Default::default()
        },
        ctx,
    )
    .unwrap()
}

/// `process.began` as written on disk (a `Job` keeps the properties it read in memory).
fn began(job: &mut Job) -> String {
    let path = job.daemon().paths().properties.clone();
    meerschaum_jobs::properties::read_properties(&path)
        .unwrap_or_default()
        .get("process")
        .and_then(|p| p.get("began"))
        .map(Value::py_str)
        .unwrap_or_default()
}

fn wait_done(job: &mut Job) {
    assert!(
        common::wait_for(30.0, || job.status() == Status::Stopped
            && job
                .daemon()
                .properties()
                .get("result")
                .is_some_and(|r| !r.is_null())),
        "job {} did not finish",
        job.name
    );
}

#[test]
fn a_check_restarts_jobs_that_were_not_stopped_by_hand() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let mut restarter = job(&ctx, "restarter", true);
    let mut once = job(&ctx, "once", false);
    let mut stopped = job(&ctx, "stopped", true);
    for job in [&mut restarter, &mut once, &mut stopped] {
        assert!(job.start().success);
        wait_done(job);
    }
    // A manual stop records `stop_time`; the monitor leaves that job alone.
    assert!(stopped.stop(None).success);
    assert!(stopped.stop_time().is_some());
    let before = (began(&mut restarter), began(&mut once), began(&mut stopped));

    let result = monitor::check_once(&ctx).expect("the check-jobs lock is free");
    assert!(result.success, "{}", result.message);
    assert!(
        common::wait_for(30.0, || began(&mut restarter) != before.0),
        "the restart job was not restarted"
    );
    wait_done(&mut restarter);
    assert_eq!(
        began(&mut once),
        before.1,
        "a job without --restart was restarted"
    );
    assert_eq!(
        began(&mut stopped),
        before.2,
        "a manually stopped job was restarted"
    );
}

#[test]
fn the_monitor_keeps_restarting_until_it_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let mut restarter = job(&ctx, "looping", true);
    assert!(restarter.start().success);
    wait_done(&mut restarter);
    let first = began(&mut restarter);

    let running = monitor::spawn(ctx.clone(), Duration::from_millis(100)).unwrap();
    assert!(
        common::wait_for(30.0, || began(&mut restarter) != first),
        "the monitor did not restart the job"
    );
    running.stop();
    // Once stopped, the monitor starts nothing more.
    wait_done(&mut restarter);
    let last = began(&mut restarter);
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(began(&mut restarter), last);
}

/// The monitor of a root without restart jobs still sees one added later.
#[test]
fn a_restart_job_added_to_an_idle_root_is_restarted() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let running = monitor::spawn(ctx.clone(), Duration::from_millis(100)).unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let mut restarter = job(&ctx, "late", true);
    assert!(restarter.start().success);
    wait_done(&mut restarter);
    let first = began(&mut restarter);
    assert!(
        common::wait_for(30.0, || began(&mut restarter) != first),
        "the monitor did not restart the job"
    );
    running.stop();
}

/// Between full checks the monitor only watches the running restart jobs it tracks: a new job,
/// a rewritten `properties.json` (even within one timestamp tick), an ended tracked job or the
/// rescan interval brings the next full check.
#[test]
fn the_monitor_reads_the_jobs_again_only_when_a_restart_may_be_due() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let mut long = shell_job(&ctx, "long", true, "sleep 60");
    assert!(long.start().success);
    assert!(common::wait_for(30.0, || long.is_running()));
    let mut tracker = monitor::RestartTracker::new(Duration::from_secs(3600));
    assert!(tracker.poll(&ctx), "the first tick is a full check");
    for _ in 0..3 {
        assert!(
            !tracker.poll(&ctx),
            "a running tracked job needs no full check"
        );
    }

    // A stopped restart job added later is discovered and started; once its start has written
    // its properties, it is tracked like the first.
    let mut added = shell_job(&ctx, "added", true, "sleep 60");
    assert!(added.daemon().setup(true).success);
    assert!(tracker.poll(&ctx), "a new job is discovered");
    assert!(common::wait_for(10.0, || added.is_running()));
    assert!(common::wait_for(10.0, || !tracker.poll(&ctx)));
    assert!(!tracker.poll(&ctx));

    let properties = long.daemon().paths().properties.clone();
    let copy = properties.with_extension("json.tmp");
    std::fs::copy(&properties, &copy).unwrap();
    std::fs::rename(&copy, &properties).unwrap();
    assert!(tracker.poll(&ctx), "rewritten properties are noticed");
    assert!(!tracker.poll(&ctx));

    let pid = long.pid().unwrap();
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(pid),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    assert!(
        common::wait_for(10.0, || {
            meerschaum_jobs::process::proc_state(pid) == meerschaum_jobs::process::ProcState::Gone
        }),
        "the job's process did not end"
    );
    assert!(
        tracker.poll(&ctx),
        "an ended tracked job brings a full check"
    );

    let mut always = monitor::RestartTracker::new(Duration::ZERO);
    assert!(
        always.poll(&ctx) && always.poll(&ctx),
        "the rescan interval"
    );
    for job in [&mut long, &mut added] {
        let _ = job.stop(None);
        let _ = job.delete();
    }
}

#[test]
fn a_held_lock_skips_the_check() {
    use nix::fcntl::{Flock, FlockArg};
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    std::fs::create_dir_all(ctx.paths.check_jobs_lock.parent().unwrap()).unwrap();
    let file = std::fs::File::create(&ctx.paths.check_jobs_lock).unwrap();
    let _held = Flock::lock(file, FlockArg::LockExclusiveNonblock).unwrap();
    assert!(monitor::check_once(&ctx).is_none());
}

#[test]
fn deletion_waits_for_a_restart_check_and_a_stale_job_stays_deleted() {
    use nix::fcntl::{Flock, FlockArg};
    use std::sync::mpsc::{RecvTimeoutError, channel};

    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let mut deleting = job(&ctx, "deleted", true);
    assert!(deleting.daemon().setup(true).success);
    let mut stale = job(&ctx, "deleted", true);
    assert!(stale.restarts());

    std::fs::create_dir_all(ctx.paths.check_jobs_lock.parent().unwrap()).unwrap();
    let file = std::fs::File::create(&ctx.paths.check_jobs_lock).unwrap();
    let held = Flock::lock(file, FlockArg::LockExclusiveNonblock).unwrap();
    let (ready, entered) = channel();
    let (finished, result) = channel();
    let thread = std::thread::spawn(move || {
        ready.send(()).unwrap();
        finished.send(deleting.delete()).unwrap();
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(
        result.recv_timeout(Duration::from_millis(200)),
        Err(RecvTimeoutError::Timeout)
    ));
    assert!(stale.exists());

    drop(held);
    let deleted = result.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(deleted.success, "{}", deleted.message);
    thread.join().unwrap();
    let checked = stale.check_restart();
    assert!(checked.success, "{}", checked.message);
    assert!(!stale.exists());
}
