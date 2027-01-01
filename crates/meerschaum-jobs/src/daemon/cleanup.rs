//! Remove a stopped daemon’s directory and, when requested, its log files.

use super::Status;
use super::{Daemon, SuccessTuple};
use std::fs;

impl Daemon {
    /// `cleanup(keep_logs)`: remove the daemon's directory (and its logs and log offset).
    pub fn cleanup(&mut self, keep_logs: bool) -> SuccessTuple {
        self.forget_detached();
        // Never remove anything which is not `<jobs dir>/<one component>`: the daemon id may
        // come straight from an HTTP path or a command line.
        if crate::names::invalid_job_name_reason(&self.daemon_id).is_some()
            || (self.paths.dir.exists()
                && !crate::names::is_direct_child(
                    &self.ctx.paths.jobs_dir,
                    &self.paths.dir,
                    &self.daemon_id,
                ))
        {
            return SuccessTuple::fail(format!(
                "Refusing to clean up '{}': it is not a job directory.",
                self.daemon_id
            ));
        }
        // A finished worker reads as stopped before its supervisor has drained the
        // output and published the final metadata. Wait before removing that metadata
        // directory, or its atomic staging files can make remove_dir_all fail with
        // ENOTEMPTY. An unstarted launch is still deleted immediately.
        if self.status() == Status::Stopped && self.timestamps().current_began().is_some() {
            self.wait_supervisor_gone(None);
        }
        if self.paths.dir.exists()
            && let Err(e) = fs::remove_dir_all(&self.paths.dir)
        {
            return SuccessTuple::fail(format!("Failed to clean up '{}':\n{e}", self.daemon_id));
        }
        if !keep_logs {
            if let Some(mut log) = self.rotating_log() {
                log.delete(false);
            }
            if self.paths.log_offset.exists()
                && let Err(e) = fs::remove_file(&self.paths.log_offset)
            {
                return SuccessTuple::fail(format!(
                    "Failed to remove offset file for '{}':\n{e}",
                    self.daemon_id
                ));
            }
        }
        SuccessTuple::success()
    }
}
