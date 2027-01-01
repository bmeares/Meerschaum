//! Read daemon status and reconcile PID files with detached processes and recorded timestamps.

use super::{Daemon, Status};
use crate::detached::{self, Timestamps};
use crate::process::{self, ProcState};
use std::fs;

impl Daemon {
    /// `pid`: the PID file's contents; without one, a detached process of a job which began
    /// and never ended (see [`crate::detached`]). A job which completed, or never ran, has no
    /// process and is never searched for.
    pub fn pid(&self) -> Option<i32> {
        if !self.paths.pid.exists() {
            return self.detached_pid();
        }
        // A PID file left from a run which has ended names no process of this job: its
        // process is gone or the PID was reused. (A file written after `ended` belongs to a
        // newer run and stands.)
        if self.pid_file_is_stale() {
            self.unlink_pid();
            return None;
        }
        let text = fs::read_to_string(&self.paths.pid).ok()?;
        if text.is_empty() {
            return None;
        }
        // PARITY: `int(text.rstrip())`.
        meerschaum_core::pyfmt::parse_py_int(text.trim_end()).map(|p| p as i32)
    }

    /// The PID file is older than the recorded end of the last run.
    fn pid_file_is_stale(&self) -> bool {
        let timestamps = self.timestamps();
        if !timestamps.is_completed() {
            return false;
        }
        let (Some(ended), Ok(modified)) = (
            timestamps.ended,
            fs::metadata(&self.paths.pid).and_then(|m| m.modified()),
        ) else {
            return false;
        };
        chrono::DateTime::<chrono::Utc>::from(modified).naive_utc() <= ended
    }

    /// The recorded `began` / `ended` / `launched` of the job (no process is inspected).
    pub fn timestamps(&self) -> Timestamps {
        Timestamps::from_properties(&self.read_properties().unwrap_or_default())
    }

    /// Forget the shared process scan and what is remembered as missing for this job
    /// (started, stopped, paused, resumed or deleted through Meerschaum).
    pub(super) fn forget_detached(&self) {
        detached::invalidate(&self.daemon_id, &self.ctx.paths.jobs_dir);
    }

    /// The process of a job whose PID file is missing, from the recorded metadata first.
    fn detached_pid(&self) -> Option<i32> {
        if !self.paths.dir.exists() {
            return None;
        }
        let timestamps = self.timestamps();
        if timestamps.is_completed() || timestamps.never_ran() {
            return None;
        }
        let limits = self.ctx.config.detached;
        let jobs_dir = &self.ctx.paths.jobs_dir;
        let now = crate::pytime::utcnow().naive_utc();
        let launching = timestamps.in_launch_window(now, limits.launch_grace);
        if !launching && detached::is_known_missing(&self.daemon_id, jobs_dir, &timestamps, &limits)
        {
            return None;
        }
        let mut found = detached::find_pids(
            &self.daemon_id,
            jobs_dir,
            &limits,
            launching.then_some(timestamps.launched).flatten(),
            false,
        );
        // A process which started after the recorded `began` is a reused PID.
        if let Some(began) = timestamps.current_began() {
            found.retain(|f| !detached::is_stale_process(f.pid, began, limits.create_slack));
        }
        let Some(first) = found.first().copied() else {
            if !launching {
                detached::remember_missing(&self.daemon_id, jobs_dir, &timestamps);
            }
            return None;
        };
        if !first.supervisor {
            // A Python daemon is the worker.
            self.restore_pid_file(first.pid, &timestamps);
            return Some(first.pid);
        }
        // The command line names the supervisor; `process.pid` and every signal belong to its
        // worker (stopping the supervisor alone would report `paused` while the job runs).
        let children = (self.ctx.children)(first.pid);
        match detached::resolve_supervisor(
            first.pid,
            children.as_deref(),
            timestamps.current_began().is_some(),
        ) {
            detached::Resolved::Worker(worker) => {
                self.restore_pid_file(worker, &timestamps);
                Some(worker)
            }
            // The supervisor stands for the job, and nothing is written down.
            detached::Resolved::Supervisor(pid) => Some(pid),
            // The worker exited and the supervisor is only recording `ended` and closing the
            // logs: stopped, not running.
            detached::Resolved::Stopping => None,
        }
    }

    /// Write the PID file again for a running job which lost it, so that later reads are cheap.
    /// Only once the job has recorded `began` for this launch: before that the process found
    /// may be the launcher.
    fn restore_pid_file(&self, pid: i32, timestamps: &Timestamps) {
        if timestamps.current_began().is_some() && !self.paths.pid.exists() {
            let _ = fs::write(&self.paths.pid, pid.to_string());
        }
    }

    pub(super) fn unlink_pid(&self) {
        let _ = fs::remove_file(&self.paths.pid);
    }

    /// `process`: the PID if the process exists (the PID file is removed otherwise).
    pub fn process(&self) -> Option<i32> {
        let pid = self.pid()?;
        if process::proc_state(pid) == ProcState::Gone {
            self.unlink_pid();
            return None;
        }
        Some(pid)
    }

    /// `status`: `running`, `paused` or `stopped`.
    pub fn status(&self) -> Status {
        let Some(pid) = self.process() else {
            return Status::Stopped;
        };
        match process::proc_state(pid) {
            ProcState::Stopped => Status::Paused,
            ProcState::Zombie | ProcState::Gone => {
                self.unlink_pid();
                Status::Stopped
            }
            ProcState::Alive => Status::Running,
        }
    }
}
