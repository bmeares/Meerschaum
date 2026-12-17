//! The restart monitor an API server runs: v4's `start_check_jobs_thread()`
//! (`meerschaum/jobs/__init__.py`, started by the API's startup event in `api/_events.py`).
//!
//! Every `check_restart_seconds` (static config, 1 s) it restarts the root's stopped `local`
//! jobs which were created with `--restart` (or `--loop`, `-s`) and were not stopped by hand,
//! like `check_restart_jobs('local', silent=True)` under `CHECK_JOBS_LOCK_PATH`. A container
//! or machine restart kills a job's supervisor without a manual stop, so the API brings the job
//! back once it starts. Restarts go through the startup gate as bulk starts.
//!
//! `systemd` jobs are not checked: systemd restarts its own units. While the root has no
//! restart job, the jobs are opened again only after a job's `properties.json` appears, changes
//! or goes away; the monitor sleeps on a condition variable between checks.

use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};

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

/// [`check_once`], and whether the root has any restart job (running or not).
fn check(ctx: &JobsContext) -> Option<(meerschaum_core::success::SuccessTuple, bool)> {
    let _lock = lock(ctx, false).ok()?;
    let mut jobs = get_restart_jobs(ctx, true);
    let any = !jobs.is_empty();
    jobs.retain(|_, job| !job.is_running() && job.stop_time().is_none());
    if jobs.is_empty() {
        return Some((
            meerschaum_core::success::SuccessTuple::ok("No jobs to restart."),
            any,
        ));
    }
    Some((check_restart_jobs(&mut jobs), any))
}

/// Every job directory's name and its `properties.json` modification time: what decides whether
/// a job restarts. Reading it costs one directory listing and a `stat` per job.
fn properties_fingerprint(ctx: &JobsContext) -> Vec<(std::ffi::OsString, Option<SystemTime>)> {
    let Ok(entries) = std::fs::read_dir(&ctx.paths.jobs_dir) else {
        return Vec::new();
    };
    let mut fingerprint: Vec<_> = entries
        .flatten()
        .map(|e| {
            let modified = std::fs::metadata(e.path().join("properties.json"))
                .and_then(|m| m.modified())
                .ok();
            (e.file_name(), modified)
        })
        .collect();
    fingerprint.sort();
    fingerprint
}

/// Start the monitor thread for `ctx`'s root.
pub fn spawn(ctx: JobsContext, interval: Duration) -> std::io::Result<RestartMonitor> {
    let stop = Arc::new((Mutex::new(false), Condvar::new()));
    let signal = stop.clone();
    let handle = std::thread::Builder::new()
        .name("mrsm-restart-jobs".into())
        .spawn(move || {
            let (stopped, wake) = &*signal;
            // The fingerprint of the last check that found no restart job.
            let mut idle = None;
            loop {
                let fingerprint = properties_fingerprint(&ctx);
                if idle.as_ref() != Some(&fingerprint) {
                    // PARITY: `silent=True`; a failed restart is retried on the next check.
                    idle = match check(&ctx) {
                        Some((_, false)) => Some(fingerprint),
                        _ => None,
                    };
                }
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
