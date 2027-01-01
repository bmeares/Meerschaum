//! Open the rotating log and forward the two worker streams through refreshable interceptors.

use super::SupervisorOptions;
use crate::rotating::{Interceptor, RotatingFile, RotatingFileOptions};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(super) fn log_error(opts: &SupervisorOptions, msg: &str) {
    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&opts.error_log_path)
    {
        let _ = write!(f, "Error in Daemon '{}':\n\n{msg}\n\n", opts.daemon_id);
    }
}

fn set_cloexec(fd: &OwnedFd) {
    use nix::fcntl::{FcntlArg, FdFlag, fcntl};
    let _ = fcntl(fd, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC));
}

pub(super) fn pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let (r, w) = nix::unistd::pipe().map_err(std::io::Error::from)?;
    set_cloexec(&r);
    set_cloexec(&w);
    Ok((r, w))
}

pub(super) fn open_log(opts: &SupervisorOptions) -> Result<Arc<Mutex<RotatingFile>>, i32> {
    let log = match RotatingFile::new(
        &opts.log_path,
        RotatingFileOptions {
            num_files_to_keep: opts.num_files_to_keep,
            max_file_size: opts.max_file_size,
            write_timestamps: opts.write_timestamps,
            timestamp_format: opts.timestamp_format.clone(),
        },
    ) {
        Ok(l) => l,
        Err(e) => {
            log_error(opts, &e.to_string());
            return Err(1);
        }
    };
    let log = Arc::new(Mutex::new(log));
    if let Err(e) = log.lock().map(|mut l| l.refresh_files(0)).unwrap_or(Ok(())) {
        log_error(opts, &format!("Failed to open the log: {e}"));
    }

    Ok(log)
}

pub(super) fn forward_output(
    opts: &SupervisorOptions,
    log: &Arc<Mutex<RotatingFile>>,
    out_r: OwnedFd,
    err_r: OwnedFd,
    nudger: &Option<crate::stdin_watch::Nudger>,
) -> (Arc<AtomicBool>, std::sync::mpsc::Receiver<()>) {
    // Python reinstalls the interceptors on every log-refresh tick.
    let resets = [
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    ];
    let done = Arc::new(AtomicBool::new(false));
    {
        let resets = resets.clone();
        let done = done.clone();
        let interval = opts
            .refresh_files_seconds
            .duration()
            .max(Duration::from_millis(10));
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                std::thread::sleep(interval);
                for r in &resets {
                    r.store(true, Ordering::Relaxed);
                }
            }
        });
    }

    let (tx, rx) = std::sync::mpsc::channel::<()>();
    for (fd, reset) in [(out_r, resets[0].clone()), (err_r, resets[1].clone())] {
        let log = log.clone();
        let tx = tx.clone();
        let write_timestamps = opts.write_timestamps;
        let nudger = nudger.clone();
        std::thread::spawn(move || {
            let mut file = File::from(fd);
            let mut interceptor = Interceptor::new();
            let mut buf = vec![0u8; 1024];
            loop {
                let n = match file.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                };
                if reset.swap(false, Ordering::Relaxed) {
                    interceptor.reset();
                }
                let Ok(mut l) = log.lock() else { break };
                let data = if write_timestamps {
                    let prefix = l.get_timestamp_prefix_str();
                    interceptor.transform(&buf[..n], &prefix)
                } else {
                    buf[..n].to_vec()
                };
                let _ = l.write_raw(&data);
                drop(l);
                if let Some(n) = &nudger {
                    n.nudge();
                }
            }
            let _ = tx.send(());
        });
    }
    drop(tx);
    (done, rx)
}
