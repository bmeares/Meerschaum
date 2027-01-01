//! Watch the native lifecycle owner and deadline and hold the startup slot.

use super::{LaunchState, SupervisorOptions, launch_state};
use crate::config::DaemonPaths;
use crate::rotating::RotatingFile;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(super) struct OwnerWatch {
    done: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl OwnerWatch {
    pub(super) fn start(
        owner: Option<super::LifecycleOwner>,
        deadline: Option<std::time::Instant>,
        stopping: Arc<AtomicBool>,
        dead: Arc<AtomicBool>,
        expired: Arc<AtomicBool>,
    ) -> Option<Self> {
        if owner.is_none() && deadline.is_none() {
            return None;
        }
        let done = Arc::new(AtomicBool::new(false));
        let finished = done.clone();
        let thread = std::thread::spawn(move || {
            while !finished.load(Ordering::SeqCst) {
                if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                    expired.store(true, Ordering::SeqCst);
                    dead.store(true, Ordering::SeqCst);
                    stopping.store(true, Ordering::SeqCst);
                    return;
                }
                if owner.as_ref().is_some_and(|owner| !owner.alive()) {
                    dead.store(true, Ordering::SeqCst);
                    stopping.store(true, Ordering::SeqCst);
                    return;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        Some(Self {
            done,
            thread: Some(thread),
        })
    }
}

impl Drop for OwnerWatch {
    fn drop(&mut self) {
        self.done.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(super) const OWNER_ENDED: &str =
    "The executor runtime owner ended; explicitly start the job to run it again.";
pub(super) const COMPUTE_ENDED: &str = "Credential-free metadata reached its immutable compute deadline. Trigger a new admitted operation to discover again.";

pub(super) fn mark_owner_stopped(opts: &SupervisorOptions, paths: &DaemonPaths) {
    // Never recreate a deleted directory or stop a superseding launch. Opening the file
    // directly avoids write_stop_file's legacy create-parent behavior.
    if launch_state(&paths.dir, &paths.properties, opts.launch_id.as_deref())
        != LaunchState::Current
    {
        return;
    }
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&paths.stop)
    {
        let data = serde_json::json!({
            "action": "kill",
            "stop_time": crate::pytime::aware_isoformat(crate::pytime::utcnow()),
        });
        let _ = file.write_all(data.to_string().as_bytes());
    }
}

pub(super) fn hold_slot(
    opts: &SupervisorOptions,
    admission: Option<crate::startup::Admission>,
    log: &Arc<Mutex<RotatingFile>>,
    pid: i32,
) -> Arc<AtomicBool> {
    // The slot is held until the worker's first lap is done, it exits, or the timeout.
    let exited = Arc::new(AtomicBool::new(false));
    if let Some(admission) = admission {
        let exited = exited.clone();
        let opts = opts.clone();
        let log = log.clone();
        let settle = Duration::from_secs_f64(
            opts.startup
                .as_ref()
                .map_or(0.0, |p| p.settle_seconds.max(0.0)),
        );
        std::thread::spawn(move || {
            admission.hold(&exited, Some((pid, settle)), &mut |m| {
                if let Ok(mut l) = log.lock() {
                    let line = if opts.write_timestamps {
                        format!("{}{m}\n", l.get_timestamp_prefix_str())
                    } else {
                        format!("{m}\n")
                    };
                    let _ = l.write_raw(line.as_bytes());
                }
            });
        });
    }
    exited
}
