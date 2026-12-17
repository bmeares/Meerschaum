//! The restart monitor an API server runs: v4's `start_check_jobs_thread()`
//! (`meerschaum/jobs/__init__.py`, started by the API's startup event in `api/_events.py`).
//!
//! Every `check_restart_seconds` (static config, 1 s) it restarts the root's stopped `local`
//! jobs which were created with `--restart` (or `--loop`, `-s`) and were not stopped by hand,
//! like `check_restart_jobs('local', silent=True)` under `CHECK_JOBS_LOCK_PATH`. A container
//! or machine restart kills a job's supervisor without a manual stop, so the API brings the job
//! back once it starts. Restarts go through the startup gate as bulk starts.
//!
//! `systemd` jobs are not checked: systemd restarts its own units. Between full checks the
//! monitor only watches the processes of the running restart jobs it found and the jobs'
//! `properties.json` files: a full check runs when a tracked process ends, a job's properties
//! appear, change or go away, a restart failed, or [`RESCAN_INTERVAL`] passed. It sleeps on a
//! condition variable between checks.

use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use crate::daemon::JobsContext;
use crate::executor::{check_restart_jobs, get_restart_jobs};

/// A running restart monitor; dropping it stops the thread (within one interval).
#[derive(Debug)]
pub struct RestartMonitor {
    stop: Arc<(Mutex<bool>, Condvar)>,
    handle: Option<JoinHandle<()>>,
}

impl RestartMonitor {
    /// Stop the monitor and wait for its thread.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        let (stopped, wake) = &*self.stop;
        *stopped.lock().unwrap_or_else(|e| e.into_inner()) = true;
        wake.notify_all();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for RestartMonitor {
    fn drop(&mut self) {
        self.halt();
    }
}

/// The interval of v4's monitor: `STATIC_CONFIG['jobs']['check_restart_seconds']`.
pub fn default_interval() -> Duration {
    let seconds = meerschaum_core::static_config::static_config()
        .jobs
        .check_restart_seconds;
    Duration::from_secs_f64(if seconds.is_finite() && seconds > 0.0 {
        seconds
    } else {
        1.0
    })
}

/// One check: restart the stopped restart-jobs of `ctx`'s root under the check-jobs lock.
/// `None` when another process holds the lock (it is doing the same check).
pub fn check_once(ctx: &JobsContext) -> Option<meerschaum_core::success::SuccessTuple> {
    check(ctx).map(|(result, _)| result)
}

/// The longest time between full checks, whatever the tracked jobs and properties say.
pub const RESCAN_INTERVAL: Duration = Duration::from_secs(30);

/// A full check: [`check_once`], and the PIDs of the restart jobs left running (`None` when the
/// restart of a stopped job failed, so the next tick checks again).
fn check(ctx: &JobsContext) -> Option<(meerschaum_core::success::SuccessTuple, Option<Vec<i32>>)> {
    let _lock = lock(ctx, false).ok()?;
    let mut jobs = get_restart_jobs(ctx, true);
    let mut running = Vec::new();
    jobs.retain(|_, job| match job.pid().filter(|_| job.is_running()) {
        Some(pid) => {
            running.push(pid);
            false
        }
        None => job.stop_time().is_none(),
    });
    if jobs.is_empty() {
        return Some((
            meerschaum_core::success::SuccessTuple::ok("No jobs to restart."),
            Some(running),
        ));
    }
    let result = check_restart_jobs(&mut jobs);
    // The restarted jobs are tracked from their new properties on the next check.
    let tracked = result.success.then_some(running);
    Some((result, tracked))
}

/// A `properties.json` identity: modification time, length and inode, so a rewrite within one
/// timestamp tick still differs.
type PropertiesStamp = Option<(SystemTime, u64, u64)>;

/// Each job directory's name and [`PropertiesStamp`], sorted.
type Fingerprint = Vec<(std::ffi::OsString, PropertiesStamp)>;

/// Every job directory's name and its `properties.json` stamp: what decides whether a job
/// restarts. Reading it costs one directory listing and a `stat` per job; `None` when the jobs
/// directory cannot be listed.
fn properties_fingerprint(ctx: &JobsContext) -> Option<Fingerprint> {
    let entries = match std::fs::read_dir(&ctx.paths.jobs_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Some(Vec::new()),
        Err(_) => return None,
    };
    let mut fingerprint = Vec::new();
    for entry in entries {
        let entry = entry.ok()?;
        let stamp = std::fs::metadata(entry.path().join("properties.json"))
            .ok()
            .and_then(|m| Some((m.modified().ok()?, m.len(), inode(&m))));
        fingerprint.push((entry.file_name(), stamp));
    }
    fingerprint.sort();
    Some(fingerprint)
}

#[cfg(unix)]
fn inode(meta: &std::fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::ino(meta)
}

#[cfg(not(unix))]
fn inode(_meta: &std::fs::Metadata) -> u64 {
    0
}

/// What the monitor knows between full checks.
#[derive(Debug)]
pub struct RestartTracker {
    rescan: Duration,
    /// The fingerprint, time and running restart-job PIDs of the last complete full check.
    last: Option<(Fingerprint, Instant, Vec<i32>)>,
}

impl RestartTracker {
    /// A tracker running a full check at least every `rescan`.
    pub fn new(rescan: Duration) -> RestartTracker {
        RestartTracker { rescan, last: None }
    }

    /// One tick: a full check when something may have changed, else only the liveness of the
    /// tracked restart jobs. Returns whether a full check ran.
    pub fn poll(&mut self, ctx: &JobsContext) -> bool {
        let fingerprint = properties_fingerprint(ctx);
        if let (Some((last, at, pids)), Some(fingerprint)) = (&self.last, &fingerprint)
            && last == fingerprint
            && at.elapsed() < self.rescan
            && pids.iter().all(|pid| {
                use crate::process::{ProcState, proc_state};
                matches!(proc_state(*pid), ProcState::Alive | ProcState::Stopped)
            })
        {
            return false;
        }
        // PARITY: `silent=True`; a failed restart is retried on the next check.
        self.last = match (check(ctx), fingerprint) {
            (Some((_, Some(pids))), Some(fingerprint)) => Some((fingerprint, Instant::now(), pids)),
            _ => None,
        };
        true
    }
}

/// Start the monitor thread for `ctx`'s root.
pub fn spawn(ctx: JobsContext, interval: Duration) -> std::io::Result<RestartMonitor> {
    let stop = Arc::new((Mutex::new(false), Condvar::new()));
    let signal = stop.clone();
    let handle = std::thread::Builder::new()
        .name("mrsm-restart-jobs".into())
        .spawn(move || {
            let (stopped, wake) = &*signal;
            let mut tracker = RestartTracker::new(RESCAN_INTERVAL);
            loop {
                tracker.poll(&ctx);
                let guard = stopped.lock().unwrap_or_else(|e| e.into_inner());
                let (guard, _) = wake
                    .wait_timeout_while(guard, interval, |stopped| !*stopped)
                    .unwrap_or_else(|e| e.into_inner());
                if *guard {
                    break;
                }
            }
        })?;
    Ok(RestartMonitor {
        stop,
        handle: Some(handle),
    })
}

// The Python restart monitor also holds this file while it reads and starts jobs.
#[cfg(unix)]
pub(crate) fn lock(
    ctx: &JobsContext,
    blocking: bool,
) -> std::io::Result<nix::fcntl::Flock<std::fs::File>> {
    use nix::fcntl::{Flock, FlockArg};
    let path = &ctx.paths.check_jobs_lock;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let kind = if blocking {
        FlockArg::LockExclusive
    } else {
        FlockArg::LockExclusiveNonblock
    };
    Flock::lock(file, kind).map_err(|(_, error)| std::io::Error::from_raw_os_error(error as i32))
}

#[cfg(not(unix))]
pub(crate) fn lock(_ctx: &JobsContext, _blocking: bool) -> std::io::Result<()> {
    Ok(())
}
