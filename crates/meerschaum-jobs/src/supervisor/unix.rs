//! Run one detached supervisor. Keep signal delivery, launch checks and all exit cleanup in order.

use super::monitor::{COMPUTE_ENDED, OWNER_ENDED, OwnerWatch, hold_slot, mark_owner_stopped};
use super::output::{forward_output, log_error, open_log, pipe};
use super::result::worker_result;
use std::fs::{self, File, OpenOptions};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meerschaum_core::value::{Map, Value};
use nix::fcntl::{Flock, FlockArg};
use nix::sys::signal::{SigSet, Signal};
use nix::unistd::Pid;

use super::{LaunchState, RESULT_FILE_NAME, RESULT_PATH_ENV, SupervisorOptions, launch_state};
use crate::config::{DaemonPaths, JobPaths};
use crate::properties::{merge_properties, read_properties, write_existing_properties};
use crate::rotating::RotatingFile;

/// The in-memory properties of the supervisor, merged with the file like `Daemon.properties`.
struct Props {
    path: std::path::PathBuf,
    mem: Map,
}

impl Props {
    fn get(&mut self) -> Map {
        let file = read_properties(&self.path);
        self.mem = merge_properties(&self.mem, file.as_ref());
        self.mem.clone()
    }

    fn set(&mut self, key: &str, value: Value) {
        let mut p = self.get();
        p.insert(key.to_string(), value);
        self.mem = p;
    }

    fn capture(&mut self, key: &str) {
        let mut p = self.get();
        let process = p
            .entry("process".to_string())
            .or_insert_with(Value::new_map);
        if !process.is_map() {
            *process = Value::new_map();
        }
        if let Some(m) = process.as_map_mut() {
            m.insert(
                key.to_string(),
                Value::Str(crate::pytime::naive_isoformat(crate::pytime::utcnow())),
            );
        }
        self.mem = p;
        self.write();
    }

    /// Write the properties into the job's directory, which is never created again (a job
    /// deleted while it ran stays deleted).
    fn write(&mut self) {
        let p = self.get();
        let _ = write_existing_properties(&self.path, &p);
    }
}

/// Give up a launch that is no longer the job's: a deleted job's log files (created again
/// by this supervisor) are removed; a superseded launch leaves the shared files to the newer
/// one. The PID file is removed when it still names `pids`.
fn abandon(
    opts: &SupervisorOptions,
    dpaths: &DaemonPaths,
    log: &Arc<Mutex<RotatingFile>>,
    state: LaunchState,
    pids: &[i32],
) {
    if state == LaunchState::Deleted {
        if let Ok(mut l) = log.lock() {
            l.delete(false);
        }
        let _ = fs::remove_file(&opts.log_offset_path);
    }
    remove_pid_file_naming(dpaths, pids);
}

/// Remove `process.pid` if it names one of `pids` (never another launch's process).
fn remove_pid_file_naming(dpaths: &DaemonPaths, pids: &[i32]) {
    remove_pid_path_naming(&dpaths.pid, pids);
}

fn remove_pid_path_naming(pid_path: &std::path::Path, pids: &[i32]) {
    if fs::read_to_string(pid_path)
        .ok()
        .as_deref()
        .map(str::trim)
        .is_some_and(|p| pids.iter().any(|pid| p == pid.to_string()))
    {
        let _ = fs::remove_file(pid_path);
    }
}

/// Removes `process.pid` on drop if it still names this supervisor (or its worker) and
/// releases the exclusive flock, including on early error returns.
pub(super) struct PidFileGuard {
    pid_path: std::path::PathBuf,
    pids: Vec<i32>,
    lock: Option<Flock<File>>,
}

impl PidFileGuard {
    pub(super) fn new(
        pid_path: std::path::PathBuf,
        own_pid: i32,
        lock: Option<Flock<File>>,
    ) -> Self {
        Self {
            pid_path,
            pids: vec![own_pid],
            lock,
        }
    }

    pub(super) fn track_worker(&mut self, worker_pid: i32) {
        self.pids.push(worker_pid);
    }
}

impl Drop for PidFileGuard {
    fn drop(&mut self) {
        remove_pid_path_naming(&self.pid_path, &self.pids);
        let _ = self.lock.take();
    }
}

/// Stop a worker started for a launch that turned out not to be the job's any more.
fn stop_worker(child: &mut std::process::Child) {
    let pid = Pid::from_raw(child.id() as i32);
    let _ = nix::sys::signal::kill(pid, Signal::SIGTERM);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// Owner death never resumes a paused command. The direct Child stays unreaped while
/// signalled, so its PID cannot be adopted by an unrelated process between these calls.
fn stop_owned_worker(child: &mut std::process::Child) {
    if matches!(child.try_wait(), Ok(Some(_))) {
        return;
    }
    let pid = child.id() as i32;

    if crate::process::proc_state(pid) != crate::process::ProcState::Stopped {
        let _ = nix::sys::signal::kill(Pid::from_raw(pid), Signal::SIGTERM);
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while std::time::Instant::now() < deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// Record the end of the run (`ended`), or remove the job and its logs when the output is not
/// kept (`cleanup()`).
fn finish(
    opts: &SupervisorOptions,
    paths: &JobPaths,
    dpaths: &DaemonPaths,
    props: &mut Props,
    log: &Arc<Mutex<RotatingFile>>,
) {
    if opts.keep_output {
        props.capture("ended");
    } else {
        if crate::names::is_direct_child(&paths.jobs_dir, &dpaths.dir, &opts.daemon_id) {
            let _ = fs::remove_dir_all(&dpaths.dir);
        }
        if let Ok(mut l) = log.lock() {
            l.delete(false);
        }
        let _ = fs::remove_file(&opts.log_offset_path);
    }
}

struct NativeLifecycle {
    children: Option<crate::process_children::OwnedChildren>,
    generation: Option<super::JobGeneration>,
    spawned: bool,
}

impl NativeLifecycle {
    fn retire(&mut self) -> std::io::Result<()> {
        if let Some(children) = self.children.take() {
            drop(children);
            if let Some(generation) = &self.generation {
                super::owner::record_job_cleanup(generation, !self.spawned)?;
            }
        }
        Ok(())
    }
}

impl Drop for NativeLifecycle {
    fn drop(&mut self) {
        let _ = self.retire();
    }
}

pub(super) fn supervise(opts: SupervisorOptions) -> i32 {
    if let Err(message) = opts.validate_compute_profile() {
        log_error(&opts, &message);
        return 1;
    }
    // The signed Main deadline is resolved once before any worker can start. Credential
    // rotation, a backward wall-clock jump or child-controlled state cannot extend it.
    let compute_deadline = match opts
        .compute_deadline
        .map(super::ComputeDeadline::pin)
        .transpose()
    {
        Ok(deadline) => deadline,
        Err(error) => {
            log_error(&opts, &error.to_string());
            return 1;
        }
    };
    let mut children = if opts.lifecycle_owner.is_some() {
        match crate::process_children::OwnedChildren::prepare() {
            Ok(children) => Some(NativeLifecycle {
                children: Some(children),
                generation: opts.job_generation.clone(),
                spawned: false,
            }),
            Err(error) => {
                eprintln!("The native job lifecycle cannot inspect its descendants: {error}");
                return 1;
            }
        }
    } else {
        None
    };
    let paths = JobPaths {
        jobs_dir: opts.jobs_dir.clone(),
        ..JobPaths::for_root(opts.jobs_dir.parent().unwrap_or(&opts.jobs_dir), "/")
    };
    let dpaths = DaemonPaths::new(&paths, &opts.daemon_id);
    let launch_id = opts.launch_id.as_deref();
    // A job deleted before this supervisor got here, or started again since, is left alone:
    // nothing is created, written or run.
    if launch_state(&dpaths.dir, &dpaths.properties, launch_id) != LaunchState::Current {
        return 0;
    }
    let _publication = if opts.lifecycle_owner.is_some() && opts.job_generation.is_none() {
        match launch_id.and_then(|id| super::FactoryPublication::claim(&dpaths.dir, id).ok()) {
            Some(guard) => Some(guard),
            None => {
                log_error(
                    &opts,
                    "The native supervisor could not claim its result publication.",
                );
                return 1;
            }
        }
    } else {
        None
    };
    let mut props = Props {
        path: dpaths.properties.clone(),
        mem: Map::new(),
    };

    // Signals are handled by a dedicated thread (`sigwait`); block them before any thread
    // starts so that every thread inherits the mask (the worker's mask is cleared below).
    let mut sigset = SigSet::empty();
    for s in [Signal::SIGTERM, Signal::SIGINT, Signal::SIGHUP] {
        sigset.add(s);
    }
    let _ = sigset.thread_block();

    let log = match open_log(&opts) {
        Ok(log) => log,
        Err(code) => return code,
    };
    let stdin: Stdio = if opts.capture_stdin {
        match crate::stdin::open_fifo_for_daemon(&dpaths.stdin) {
            Ok(f) => Stdio::from(f),
            Err(e) => {
                log_error(&opts, &format!("Cannot daemonize without stdin: {e}"));
                Stdio::null()
            }
        }
    } else {
        Stdio::null()
    };

    let pipes = pipe().and_then(|o| pipe().map(|e| (o, e)));
    let ((out_r, out_w), (err_r, err_w)) = match pipes {
        Ok(p) => p,
        Err(e) => {
            log_error(&opts, &format!("Failed to create pipes: {e}"));
            return 1;
        }
    };

    // `process.pid`: under an exclusive `flock` for the job's lifetime. It names this
    // supervisor while the startup gate holds the worker back (a stop signals it), then the
    // worker. The job's directory is never created here: when it is gone, the job was
    // deleted while this supervisor started.
    let own_pid = std::process::id() as i32;
    let pid_lock = match OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&dpaths.pid)
    {
        Ok(file) => Flock::lock(file, FlockArg::LockExclusiveNonblock).ok(),
        Err(_) if !dpaths.dir.is_dir() => {
            abandon(&opts, &dpaths, &log, LaunchState::Deleted, &[]);
            return 0;
        }
        Err(_) => None,
    };
    let _ = fs::write(&dpaths.pid, own_pid.to_string());
    let mut pid_guard = PidFileGuard::new(dpaths.pid.clone(), own_pid, pid_lock);

    // Termination signals: before the worker exists they stop the wait at the startup gate;
    // afterwards they are forwarded to the worker. `signals.0` is the worker's PID (0 until
    // it runs), `signals.1` a signal which arrived before that.
    let signals = Arc::new(Mutex::new((0i32, 0i32)));
    let stopping = Arc::new(AtomicBool::new(false));
    let owner_dead = Arc::new(AtomicBool::new(false));
    let deadline_expired = Arc::new(AtomicBool::new(false));
    let lifecycle_message = || {
        if deadline_expired.load(Ordering::SeqCst) {
            COMPUTE_ENDED
        } else {
            OWNER_ENDED
        }
    };
    let owner_watch = OwnerWatch::start(
        opts.lifecycle_owner.clone(),
        compute_deadline,
        stopping.clone(),
        owner_dead.clone(),
        deadline_expired.clone(),
    );
    {
        let signals = signals.clone();
        let stopping = stopping.clone();
        std::thread::spawn(move || {
            loop {
                if let Ok(sig) = sigset.wait() {
                    let Ok(mut state) = signals.lock() else {
                        continue;
                    };
                    if state.0 > 0 {
                        let _ = nix::sys::signal::kill(Pid::from_raw(state.0), sig);
                    } else {
                        state.1 = sig as i32;
                        stopping.store(true, Ordering::SeqCst);
                    }
                }
            }
        });
    }

    // The startup gate (see `crate::startup`): jitter, load and memory, then a slot.
    let write_log_line = |msg: &str| {
        if let Ok(mut l) = log.lock() {
            let line = if opts.write_timestamps {
                format!("{}{msg}\n", l.get_timestamp_prefix_str())
            } else {
                format!("{msg}\n")
            };
            let _ = l.write_raw(line.as_bytes());
        }
    };
    let admission = match &opts.startup {
        None => None,
        Some(policy) => {
            match crate::startup::admit(policy, &opts.daemon_id, &stopping, &mut |m| {
                write_log_line(m)
            }) {
                Ok(admission) => Some(admission),
                Err(crate::startup::Stopped) => {
                    write_log_line("Startup: stopped before the job started.");
                    let lost_owner = owner_dead.load(Ordering::SeqCst);
                    if lost_owner {
                        mark_owner_stopped(&opts, &dpaths);
                    }
                    props.set(
                        "result",
                        Value::List(vec![
                            Value::Bool(!lost_owner),
                            Value::Str(if lost_owner {
                                lifecycle_message().into()
                            } else {
                                format!("Stopped daemon '{}'.", opts.daemon_id)
                            }),
                        ]),
                    );
                    finish(&opts, &paths, &dpaths, &mut props, &log);
                    drop(pid_guard);
                    let _ = fs::remove_file(&dpaths.stdin_block);
                    return 0;
                }
            }
        }
    };

    if owner_dead.load(Ordering::SeqCst)
        || opts
            .lifecycle_owner
            .as_ref()
            .is_some_and(|owner| !owner.alive())
    {
        mark_owner_stopped(&opts, &dpaths);
        props.set(
            "result",
            Value::List(vec![
                Value::Bool(false),
                Value::Str(lifecycle_message().into()),
            ]),
        );
        finish(&opts, &paths, &dpaths, &mut props, &log);
        drop(pid_guard);
        return 0;
    }

    // The job may have been deleted (or started again) while this supervisor waited.
    let state = launch_state(&dpaths.dir, &dpaths.properties, launch_id);
    if state != LaunchState::Current {
        drop(admission);
        abandon(&opts, &dpaths, &log, state, &[own_pid]);
        drop(pid_guard);
        return 0;
    }

    // 5.1: a sandboxed team job's command may write only in its work directory: its result,
    // heartbeat and start-up release go there (the job's properties and PID file, which
    // this supervisor and the server trust, stay out of its reach).
    let work_dir = meerschaum_core::team_scope::sandbox::job_work_dir_from_env();
    let mut admission = admission;
    if let (Some(work), Some(a)) = (&work_dir, admission.as_mut()) {
        a.relocate_release(work);
    }
    let release_file = admission.as_ref().map(|a| a.release_file().to_path_buf());
    let output_dir = work_dir.clone().unwrap_or_else(|| dpaths.dir.clone());
    let result_path = output_dir.join(RESULT_FILE_NAME);
    let _ = fs::remove_file(&result_path);
    let mut cmd = Command::new(&opts.command[0]);
    cmd.env_remove(meerschaum_core::team_scope::sandbox::runtime::LIFECYCLE_VAR);
    cmd.args(&opts.command[1..])
        .current_dir(&opts.cwd)
        .stdin(stdin)
        .stdout(Stdio::from(out_w))
        .stderr(Stdio::from(err_w))
        .env(RESULT_PATH_ENV, &result_path)
        // The worker's lap heartbeats (job health): see `crate::health`.
        .env(
            crate::health::LAPS_PATH_ENV,
            output_dir.join(crate::health::LAPS_FILE_NAME),
        )
        .env(
            crate::health::LAPS_PARENT_ENV,
            std::process::id().to_string(),
        );
    if let Some(a) = &admission {
        cmd.env(crate::startup::RELEASE_ENV, a.release_env());
    }
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: runs in the forked worker before `exec`; `sigaction` (via `signal`) and
        // `pthread_sigmask` are async-signal-safe and nothing is allocated. Termination
        // signals get their default dispositions and an empty mask, so a SIGINT / SIGTERM
        // from `stop` reaches the worker even if the launching shell ignored them (ignored
        // dispositions survive `exec`).
        unsafe {
            cmd.pre_exec(|| {
                use nix::sys::signal::{SigHandler, signal};
                for s in [
                    Signal::SIGINT,
                    Signal::SIGTERM,
                    Signal::SIGHUP,
                    Signal::SIGQUIT,
                ] {
                    signal(s, SigHandler::SigDfl).map_err(std::io::Error::from)?;
                }
                SigSet::empty()
                    .thread_set_mask()
                    .map_err(std::io::Error::from)?;
                Ok(())
            });
        }
    }

    if opts.lifecycle_owner.is_some()
        && let Err(error) = super::seal_native_command(&mut cmd)
    {
        log_error(
            &opts,
            &format!("The native descriptor barrier is unavailable: {error}"),
        );
        return 1;
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            drop(cmd);
            let msg = format!("Failed to start '{}': {e}", opts.command[0]);
            log_error(&opts, &msg);
            if let Ok(mut l) = log.lock() {
                let _ = l.write_raw(format!("{msg}\n").as_bytes());
            }
            props.set(
                "result",
                Value::List(vec![Value::Bool(false), Value::Str(msg)]),
            );
            props.capture("ended");
            drop(admission);
            drop(pid_guard);
            return 1;
        }
    };
    if let Some(lifecycle) = children.as_mut() {
        lifecycle.spawned = true;
    }
    // Close our copies of the write ends so that the readers see EOF.
    drop(cmd);
    let pid = child.id() as i32;

    if let Some(generation) = &opts.job_generation
        && super::owner::record_job_child(generation, pid).is_err()
    {
        stop_owned_worker(&mut child);
        props.set(
            "result",
            Value::List(vec![
                Value::Bool(false),
                Value::Str("The native job lifecycle proof could not be recorded.".into()),
            ]),
        );
        props.capture("ended");
        drop(admission);
        drop(pid_guard);
        return 1;
    }

    // `process.pid`: now the worker's PID (the `flock` taken above stays).
    let _ = fs::write(&dpaths.pid, pid.to_string());
    pid_guard.track_worker(pid);

    // Deleted (or started again) in the moment the worker took to start: stop it, record
    // nothing.
    let state = launch_state(&dpaths.dir, &dpaths.properties, launch_id);
    if state != LaunchState::Current {
        stop_worker(&mut child);
        drop(admission);
        if let Some(file) = &release_file {
            let _ = fs::remove_file(file);
        }
        abandon(&opts, &dpaths, &log, state, &[pid, own_pid]);
        drop(pid_guard);
        return 0;
    }

    props.set("result", Value::Null);
    props.capture("began");

    // `input.stdin.block` while the worker (or any of its descendants) waits for input:
    // see `crate::stdin_watch`.
    let stdin_watch = opts
        .capture_stdin
        .then(|| crate::stdin_watch::StdinWatch::spawn(&dpaths.stdin, &dpaths.stdin_block, pid));
    let nudger = stdin_watch.as_ref().map(|w| w.nudger());

    // A signal which arrived while the worker was being started is forwarded now.
    if let Ok(mut state) = signals.lock() {
        state.0 = pid;
        if state.1 != 0
            && let Ok(sig) = Signal::try_from(state.1)
        {
            let _ = nix::sys::signal::kill(Pid::from_raw(pid), sig);
        }
    }

    let exited = hold_slot(&opts, admission, &log, pid);
    let (done, rx) = forward_output(&opts, &log, out_r, err_r, &nudger);

    let status = if opts.lifecycle_owner.is_some() {
        loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Err(error) => {
                    stop_owned_worker(&mut child);
                    break Err(error);
                }
                Ok(None) => {}
            }
            if owner_dead.load(Ordering::SeqCst) {
                mark_owner_stopped(&opts, &dpaths);
                stop_owned_worker(&mut child);
                break child.wait();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    } else {
        child.wait()
    };
    // Daemonized workers remain descendants even after setsid or their parent exits.
    // Retire them before status/finished records could authorize another generation.
    if let Some(mut lifecycle) = children.take()
        && lifecycle.retire().is_err()
    {
        props.set(
            "result",
            Value::List(vec![
                Value::Bool(false),
                Value::Str("The native descendant cleanup proof could not be recorded.".into()),
            ]),
        );
        props.capture("ended");
        return 1;
    }
    drop(owner_watch);
    exited.store(true, Ordering::SeqCst);
    // A job which ended while it waited for input waits no more.
    if let Some(w) = &stdin_watch {
        w.halt();
    }
    if let Some(file) = &release_file {
        let _ = fs::remove_file(file);
    }
    // Drain the remaining output (a background grandchild may keep the pipes open).
    for _ in 0..2 {
        if rx.recv_timeout(Duration::from_secs(2)).is_err() {
            break;
        }
    }
    done.store(true, Ordering::Relaxed);

    let result = worker_result(&opts, &status, &result_path, &owner_dead, lifecycle_message);
    if let Some((success, msg)) = result {
        props.set(
            "result",
            Value::List(vec![Value::Bool(success), Value::Str(msg)]),
        );
        finish(&opts, &paths, &dpaths, &mut props, &log);
    }

    // The PID file outlives a Python daemon until the next status check; remove it now if it
    // still names our worker (so a recycled PID is never mistaken for the job), or this
    // supervisor (a status read which found the job without its PID file wrote it back).
    drop(pid_guard);
    drop(stdin_watch);
    let _ = fs::remove_file(&dpaths.stdin_block);
    0
}
