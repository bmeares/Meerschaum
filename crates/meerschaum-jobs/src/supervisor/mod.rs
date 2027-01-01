//! The detached job supervisor: the Rust counterpart of `Daemon._run_exit` inside
//! `daemon.DaemonContext`.
//!
//! `Daemon::run` launches the supervisor with a double fork (`fork`, `setsid`, `fork`, `exec`): the
//! intermediate child exits immediately, so the supervisor is re-parented to init, has no
//! controlling terminal, and outlives the launching process. The supervisor then:
//!
//! 1. starts the worker (`<program> <sysargs>`) with stdin on the job's FIFO and stdout / stderr
//!    on two pipes;
//! 2. writes the worker's PID into `process.pid` (holding an `flock` on it, like Python's
//!    `pidfile=InterProcessLock(...)`), and records `result: null` and `process.began`;
//! 3. copies the worker's output into the rotating log, through one [`Interceptor`](crate::rotating::Interceptor) per stream
//!    (the timestamp prefixes), reinstalling the interceptors every `refresh_files_seconds` like
//!    Python's log-refresh timer;
//! 4. forwards `SIGTERM` / `SIGINT` / `SIGHUP` it receives to the worker;
//! 5. when the worker exits, records `result` and `process.ended` (or removes the job when the
//!    output is not kept), and removes the PID file.
//!
//! The PID file holds the *worker's* PID, so `pause` (SIGSTOP), `stop` (SIGINT / SIGTERM) and the
//! Python `Job` class act on the process doing the work, exactly as with a Python daemon. The
//! supervisor's own command line carries `daemon_id='<id>'` so that `_find_detached_pids` (Python
//! and Rust) finds it when the PID file is missing.
//!
//! The worker may report its `SuccessTuple` by writing `[success, message]` as JSON to the path
//! in `MRSM_JOB_RESULT_PATH`; otherwise the result is derived from its exit status.
//!
//! **A deleted job stays deleted.** The launcher records a random `process.launch_id` in the
//! job's properties and passes it as `--launch-id`. The supervisor never creates the job's
//! directory: when it starts, after the startup gate, and right after the worker started, it
//! checks [`launch_state`]. A job whose directory is gone (deleted between `start()` returning
//! and the supervisor starting) exits without writing anything (an already started worker is
//! stopped), and a launch superseded by a newer one (`process.launch_id` changed) yields to it.

use std::process::Command;

mod launch;
mod options;
pub use launch::{LAUNCH_ID_KEY, LaunchState, launch_state};
pub use options::{Launcher, ResultProtocol, SupervisorOptions};

#[cfg(unix)]
mod monitor;
#[cfg(unix)]
mod output;
#[cfg(unix)]
mod result;
#[cfg(unix)]
mod unix;

mod deadline;
mod owner;
pub use deadline::ComputeDeadline;
mod exec;
pub use exec::seal_native_command;
pub use owner::{
    FactoryPublication, JobGeneration, LifecycleOwner, MetadataResult, record_terminal_child,
    terminal_child_pid,
};
pub use owner::{
    cancel_unlaunched_terminal, claim_terminal_launch, complete_terminal_launch,
    prepare_terminal_launch, record_terminal_launch_child, stop_terminal_launches,
    terminal_launches_inactive,
};

/// The first argument that turns a host binary into the supervisor
/// (see [`run_if_requested`]).
pub const SUPERVISOR_ARG: &str = "__mrsm_job_supervisor__";

/// Only an exact native lifecycle entry selected by the host may precede command confinement.
/// Client/persisted env never supplies this reserved marker; a confined descendant forging it
/// still inherits its existing kernel restrictions and cannot regain the host's privileges.
pub fn trusted_launch(arguments: &[String]) -> bool {
    if meerschaum_core::self_exe::native_executable().is_none() {
        return false;
    }
    match std::env::var(meerschaum_core::team_scope::sandbox::runtime::LIFECYCLE_VAR).as_deref() {
        Ok("supervisor") => arguments.first().map(String::as_str) == Some(SUPERVISOR_ARG),
        Ok("systemd") => {
            arguments.first().map(String::as_str) != Some(SUPERVISOR_ARG)
                && std::env::var_os(crate::systemd_job::CHILD_ENV).is_none()
                && std::env::var_os(
                    &meerschaum_core::static_config::static_config()
                        .environment
                        .systemd_log_path,
                )
                .is_some()
        }
        _ => false,
    }
}

/// The environment variable through which a worker may report its result.
pub const RESULT_PATH_ENV: &str = "MRSM_JOB_RESULT_PATH";

/// `MRSM_JOB_SUPERVISOR`: override the supervisor command (shell-split).
pub const SUPERVISOR_ENV: &str = "MRSM_JOB_SUPERVISOR";

/// `MRSM_JOB_PROGRAM`: override the program which runs a job's sysargs (shell-split).
pub const PROGRAM_ENV: &str = "MRSM_JOB_PROGRAM";

/// The result file a worker may write (`jobs/<id>/.result.json`).
pub const RESULT_FILE_NAME: &str = ".result.json";

/// The failure recorded for a worker a signal ended (other than the SIGTERM / SIGINT a stop
/// sends): `Daemon '<id>' was killed by signal 9 (SIGKILL).`, or `... was terminated by signal
/// <n> (<NAME>).` for the others.
#[cfg(unix)]
pub fn signal_message(daemon_id: &str, signal: i32) -> String {
    let verb = if signal == libc::SIGKILL {
        "killed"
    } else {
        "terminated"
    };
    match signal_name(signal) {
        Some(name) => format!("Daemon '{daemon_id}' was {verb} by signal {signal} ({name})."),
        None => format!("Daemon '{daemon_id}' was {verb} by signal {signal}."),
    }
}

/// The name of a signal (`SIGKILL`), when this platform knows it.
#[cfg(unix)]
fn signal_name(signal: i32) -> Option<&'static str> {
    nix::sys::signal::Signal::try_from(signal)
        .ok()
        .map(|s| s.as_str())
}

/// If this process was started as the job supervisor (its first argument is
/// [`SUPERVISOR_ARG`]), run the supervisor and exit. Hosts call this first thing in `main`.
pub fn run_if_requested() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    run_if_requested_with(&args);
}

/// [`run_if_requested`] for a host whose real command line is not `std::env::args()` (the
/// Python extension: the arguments after `python -m meerschaum`).
pub fn run_if_requested_with(args: &[String]) {
    if args.first().map(String::as_str) == Some(SUPERVISOR_ARG) {
        std::process::exit(main_with_args(args[1..].iter().cloned()));
    }
}

/// The supervisor's entry point: parse the arguments and supervise. Returns the exit code.
pub fn main_with_args<I: IntoIterator<Item = String>>(args: I) -> i32 {
    match SupervisorOptions::from_args(args) {
        Ok(opts) => supervise(opts),
        Err(e) => {
            eprintln!("{e}");
            2
        }
    }
}

/// Start `command` fully detached: double fork with `setsid`, stdio on `/dev/null`.
#[cfg(unix)]
pub fn spawn_detached(command: &mut Command) -> std::io::Result<()> {
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: the closure runs in the forked child before `exec` and only calls the
    // async-signal-safe `setsid`, `fork` and `_exit`. The intermediate child `_exit`s at once;
    // the grandchild returns and `std` proceeds to `exec` the supervisor, so no allocation or
    // lock happens between `fork` and `exec` in either process.
    unsafe {
        command.pre_exec(|| {
            nix::unistd::setsid().map_err(std::io::Error::from)?;
            match nix::unistd::fork().map_err(std::io::Error::from)? {
                nix::unistd::ForkResult::Parent { .. } => libc::_exit(0),
                nix::unistd::ForkResult::Child => Ok(()),
            }
        });
    }
    let mut intermediate = command.spawn()?;
    intermediate.wait()?;
    Ok(())
}

/// Start `command` fully detached (not supported on this platform).
#[cfg(not(unix))]
pub fn spawn_detached(_command: &mut Command) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "Cannot run background jobs on Windows.",
    ))
}

/// Run the supervisor (see the module documentation). Returns the exit code.
#[cfg(unix)]
pub fn supervise(opts: SupervisorOptions) -> i32 {
    unix::supervise(opts)
}

/// Run the supervisor (not supported on this platform).
#[cfg(not(unix))]
pub fn supervise(_opts: SupervisorOptions) -> i32 {
    eprintln!("Cannot run background jobs on Windows.");
    1
}

#[cfg(test)]
mod tests;
