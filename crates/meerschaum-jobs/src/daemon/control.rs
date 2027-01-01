//! Signal and wait for daemon processes, including detached workers and supervisors.

use super::{Daemon, Map, Status, SuccessTuple, properties};
use crate::config::Seconds;
use crate::detached;
use crate::process::{self, ProcState, Sig};
use std::time::{Duration, Instant};

impl Daemon {
    /// Wait (up to the timeout) until no supervisor of this job is left, by fresh scans. A worker
    /// which exited leaves its supervisor a moment longer (it records `ended` and closes the
    /// logs); starting the job again meanwhile would find it "already running" or have the
    /// old supervisor's `ended` land after the new launch.
    pub(super) fn wait_supervisor_gone(&self, timeout: Option<Seconds>) {
        let limits = self.ctx.config.detached;
        let timeout = self.get_timeout_seconds(timeout);
        let interval = self.get_check_timeout_interval_seconds(None);
        let _ = self.wait_until(timeout, interval, |d| {
            !detached::find_pids(&d.daemon_id, &d.ctx.paths.jobs_dir, &limits, None, true)
                .iter()
                .any(|f| f.supervisor)
        });
        self.forget_detached();
    }

    /// `get_timeout_seconds(timeout)`.
    pub fn get_timeout_seconds(&self, timeout: Option<Seconds>) -> Seconds {
        timeout.unwrap_or(self.ctx.config.timeout_seconds)
    }

    /// `get_check_timeout_interval_seconds(interval)`.
    pub fn get_check_timeout_interval_seconds(&self, interval: Option<Seconds>) -> Seconds {
        interval.unwrap_or(self.ctx.config.check_timeout_interval_seconds)
    }

    /// Poll `predicate` every `interval` for up to `timeout`.
    fn wait_until(
        &self,
        timeout: Seconds,
        interval: Seconds,
        mut predicate: impl FnMut(&Self) -> bool,
    ) -> bool {
        let begin = Instant::now();
        while begin.elapsed() < timeout.duration() {
            if predicate(self) {
                return true;
            }
            std::thread::sleep(interval.duration().max(Duration::from_millis(1)));
        }
        false
    }

    fn timeout_msg(&self, verb: &str, timeout: Seconds) -> String {
        format!(
            "Failed to {verb} daemon '{}' within {timeout} second{}.",
            self.daemon_id,
            timeout.plural()
        )
    }

    fn sweep_stop(&self, action: &str) {
        let _ = properties::write_stop_file(&self.paths.stop, action);
        self.stdin_file().close();
        let _ = self.remove_blocking_stdin_file();
    }

    /// `_send_signal(signal, timeout)`: signal the daemon and wait until it is no longer running.
    pub fn send_signal(
        &self,
        sig: Sig,
        timeout: Option<Seconds>,
        interval: Option<Seconds>,
    ) -> SuccessTuple {
        let Some(pid) = self.pid() else {
            return SuccessTuple::fail(format!(
                "Daemon '{}' is not running, cannot send signal '{}'.",
                self.daemon_id,
                sig.py_str()
            ));
        };
        if let Err(e) = process::send_signal(pid, sig) {
            return SuccessTuple::fail(format!("Failed to send signal {}:\n{e}", sig.py_str()));
        }
        let timeout = self.get_timeout_seconds(timeout);
        let interval = self.get_check_timeout_interval_seconds(interval);
        if !timeout.is_truthy() {
            return SuccessTuple::ok(format!(
                "Successfully sent '{}' to daemon '{}'.",
                sig.py_str(),
                self.daemon_id
            ));
        }
        if self.wait_until(timeout, interval, |d| d.status() != Status::Running) {
            return SuccessTuple::success();
        }
        SuccessTuple::fail(format!(
            "Failed to stop daemon '{}' (PID: {pid}) within {timeout} second{}.",
            self.daemon_id,
            timeout.plural()
        ))
    }

    /// `_kill_detached_processes(timeout)`: SIGTERM, then SIGKILL, every process whose command
    /// line carries this daemon's marker. Returns how many were targeted.
    pub fn kill_detached_processes(&self, timeout: Option<Seconds>) -> usize {
        // An explicit stop searches fresh: nothing cached is trusted.
        let pids: Vec<i32> = detached::find_pids(
            &self.daemon_id,
            &self.ctx.paths.jobs_dir,
            &self.ctx.config.detached,
            None,
            true,
        )
        .into_iter()
        .map(|f| f.pid)
        .collect();
        if pids.is_empty() {
            return 0;
        }
        for pid in &pids {
            let _ = process::send_signal(*pid, Sig::Term);
        }
        let timeout = self.get_timeout_seconds(timeout);
        let wait = if timeout.is_truthy() {
            timeout.duration()
        } else {
            Duration::from_secs(8)
        };
        let deadline = Instant::now() + wait;
        for pid in &pids {
            let left = deadline.saturating_duration_since(Instant::now());
            if !process::wait_gone(*pid, left) {
                let _ = process::send_signal(*pid, Sig::Kill);
            }
        }
        self.forget_detached();
        pids.len()
    }

    fn reaped_msg(reaped: usize, otherwise: &str) -> String {
        if reaped > 0 {
            format!(
                "Reaped {reaped} detached process{}.",
                if reaped != 1 { "es" } else { "" }
            )
        } else {
            otherwise.to_string()
        }
    }

    /// `kill(timeout)`: SIGTERM (then SIGKILL) the daemon.
    pub fn kill(&mut self, timeout: Option<Seconds>) -> SuccessTuple {
        self.forget_detached();
        if !self.paths.pid.exists() {
            let reaped = self.kill_detached_processes(timeout);
            self.sweep_stop("kill");
            return SuccessTuple::ok(Self::reaped_msg(reaped, "Process has already stopped."));
        }
        if self.status() != Status::Paused {
            let sent = self.send_signal(Sig::Term, timeout, None);
            if sent.success {
                self.kill_detached_processes(timeout);
                self.sweep_stop("kill");
                self.wait_supervisor_gone(timeout);
                return sent;
            }
        }
        if self.status() == Status::Stopped {
            let reaped = self.kill_detached_processes(timeout);
            self.sweep_stop("kill");
            return SuccessTuple::ok(Self::reaped_msg(reaped, "Process has already stopped."));
        }
        let Some(pid) = self.process() else {
            self.sweep_stop("kill");
            return SuccessTuple::success();
        };
        let process_repr = format!("psutil.Process(pid={pid})");
        let _ = process::send_signal(pid, Sig::Term);
        let _ = process::send_signal(pid, Sig::Kill);
        // PARITY: `process.wait(timeout=None)` waits indefinitely.
        let wait = timeout.map(Seconds::duration).unwrap_or(Duration::MAX);
        if !process::wait_gone(pid, wait) {
            return SuccessTuple::fail(format!(
                "Failed to kill job {} ({process_repr}) with exception: timeout after {} seconds",
                self.daemon_id,
                timeout.map(|t| t.to_string()).unwrap_or_default()
            ));
        }
        // A supervised worker is a zombie until its supervisor reaps it.
        let reaped = (0..50).any(|_| {
            let gone = process::proc_state(pid) == ProcState::Gone;
            if !gone {
                std::thread::sleep(Duration::from_millis(10));
            }
            gone
        });
        if !reaped {
            // PARITY: the message lacks its f-string prefix in Python.
            return SuccessTuple::fail("Failed to stop daemon '{self}' ({process}).");
        }
        self.unlink_pid();
        self.sweep_stop("kill");
        self.wait_supervisor_gone(timeout);
        SuccessTuple::success()
    }

    /// `quit(timeout)`: SIGINT the daemon (a paused daemon is killed).
    pub fn quit(&mut self, timeout: Option<Seconds>) -> SuccessTuple {
        self.forget_detached();
        if self.status() == Status::Paused {
            return self.kill(timeout);
        }
        if !self.paths.pid.exists() {
            let reaped = self.kill_detached_processes(timeout);
            self.sweep_stop("quit");
            return SuccessTuple::ok(Self::reaped_msg(reaped, "Process is not running."));
        }
        let sent = self.send_signal(Sig::Int, timeout, None);
        if sent.success {
            self.sweep_stop("quit");
            self.wait_supervisor_gone(timeout);
        }
        sent
    }

    /// `pause(timeout)`: SIGSTOP the daemon and wait until it is stopped.
    pub fn pause(&mut self, timeout: Option<Seconds>, interval: Option<Seconds>) -> SuccessTuple {
        self.forget_detached();
        let _ = self.remove_blocking_stdin_file();
        let timeout = self.get_timeout_seconds(timeout);
        let interval = self.get_check_timeout_interval_seconds(interval);
        let begin = Instant::now();
        // The PID file may still name the supervisor at the startup gate. It records `began`
        // only after replacing that PID with the worker's. Keep the supervisor able to stop the job.
        let ready = |daemon: &Self| {
            let times = daemon.timestamps();
            times.launched.is_none() || times.current_began().is_some() || times.is_completed()
        };
        if !ready(self) && !self.wait_until(timeout, interval, ready) {
            return SuccessTuple::fail(self.timeout_msg("pause", timeout));
        }
        let Some(pid) = self.process() else {
            return SuccessTuple::fail(format!(
                "Daemon '{}' is not running and cannot be paused.",
                self.daemon_id
            ));
        };
        if self.status() == Status::Paused {
            return SuccessTuple::ok(format!("Daemon '{}' is already paused.", self.daemon_id));
        }
        self.sweep_stop("pause");
        if let Err(e) = process::send_signal(pid, Sig::Stop) {
            return SuccessTuple::fail(format!(
                "Failed to pause daemon '{}':\n{e}",
                self.daemon_id
            ));
        }
        if !timeout.is_truthy() {
            let state = process::proc_state(pid);
            let success = matches!(state, ProcState::Stopped | ProcState::Gone);
            if success {
                self.capture_process_timestamp("paused", true);
                return SuccessTuple::success();
            }
            return SuccessTuple::fail(format!("Failed to suspend daemon '{}'.", self.daemon_id));
        }
        while begin.elapsed() < timeout.duration() {
            match process::proc_state(pid) {
                ProcState::Stopped => {
                    self.capture_process_timestamp("paused", true);
                    return SuccessTuple::success();
                }
                ProcState::Gone => {
                    return SuccessTuple::fail(format!(
                        "Process exited unexpectedly. Was it killed?\nprocess no longer exists (pid={pid})"
                    ));
                }
                _ => {}
            }
            std::thread::sleep(interval.duration());
        }
        SuccessTuple::fail(self.timeout_msg("pause", timeout))
    }

    /// `resume(timeout)`: SIGCONT a paused daemon and wait until it runs.
    pub fn resume(&mut self, timeout: Option<Seconds>, interval: Option<Seconds>) -> SuccessTuple {
        self.forget_detached();
        match self.status() {
            Status::Running => {
                return SuccessTuple::ok(format!(
                    "Daemon '{}' is already running.",
                    self.daemon_id
                ));
            }
            Status::Stopped => {
                return SuccessTuple::fail(format!(
                    "Daemon '{}' is stopped and cannot be resumed.",
                    self.daemon_id
                ));
            }
            Status::Paused => {}
        }
        // A signed execution context can rotate to narrower grants while this process is
        // paused. Its existing kernel boundary cannot be replaced by rewriting the spec or
        // bearer file. Keep it paused; only an explicit stop and fresh start apply new scope.
        // This protocol marker is shared with executor::environment::JOB_CONTEXT_PROPERTY.
        if self.properties().contains_key("mrsm_launch_context") {
            return SuccessTuple::fail(
                "This signed job is paused. Stop it, then start it again to apply its current source permissions; its existing process cannot safely resume.",
            );
        }
        let _ = properties::remove_stop_file(&self.paths.stop);
        let Some(pid) = self.process() else {
            return SuccessTuple::fail(format!("Cannot resume daemon '{}'.", self.daemon_id));
        };
        if let Err(e) = process::send_signal(pid, Sig::Cont) {
            return SuccessTuple::fail(format!(
                "Failed to resume daemon '{}':\n{e}",
                self.daemon_id
            ));
        }
        let timeout = self.get_timeout_seconds(timeout);
        let interval = self.get_check_timeout_interval_seconds(interval);
        if !timeout.is_truthy() {
            if self.status() == Status::Running {
                self.capture_process_timestamp("began", true);
                return SuccessTuple::success();
            }
            return SuccessTuple::fail(format!("Failed to resume daemon '{}'.", self.daemon_id));
        }
        if self.wait_until(timeout, interval, |d| d.status() == Status::Running) {
            self.capture_process_timestamp("began", true);
            return SuccessTuple::success();
        }
        SuccessTuple::fail(self.timeout_msg("resume", timeout))
    }

    /// `_read_stop_file()`.
    pub fn read_stop_file(&self) -> Option<Map> {
        properties::read_stop_file(&self.paths.stop)
    }

    /// `_write_stop_file(action)`.
    pub fn write_stop_file(&self, action: &str) -> SuccessTuple {
        properties::write_stop_file(&self.paths.stop, action)
    }

    /// `_remove_stop_file()`.
    pub fn remove_stop_file(&self) -> SuccessTuple {
        properties::remove_stop_file(&self.paths.stop)
    }
}
