//! One Python worker process and its connection.
//!
//! [`Worker::spawn`] creates the worker's channel (on Unix a socket pair whose other end the
//! worker inherits, `--socket fd:<n>`: nothing listens, so no other process can connect in its
//! place; a named pipe on Windows), starts `python -m meerschaum.worker --socket ADDRESS` and
//! checks the `hello` handshake (protocol version). A reader task
//! demultiplexes the worker's messages: `chunk` / `result` / `error` go to the waiting call,
//! `callback` runs the installed [`CallbackHandler`] and answers with `cb_result`. When the
//! process dies, every pending call fails with [`WorkerError::Crashed`] and nothing else.

use std::collections::HashMap;
use std::io::IsTerminal;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meerschaum_core::pipe::PipeDefaults;
use rmpv::Value as Wire;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch};

use crate::callback::CallbackHandler;
use crate::error::{WorkerError, WorkerResult};
use crate::protocol::{Msg, PROTOCOL_VERSION, read_envelope, write_envelope};
use crate::transport::{Channel, ReadHalf, WriteHalf};

mod calls;
mod hooks;
mod launch;
mod preflight;
mod team;

pub use calls::{CallOptions, Reply};
use calls::{Incoming, read_loop};
use hooks::{OUTPUT_HOOK, SPAWN_HOOK, forward_output};
pub use hooks::{
    plugin_import_begin, plugin_import_end, set_in_worker, set_output_hook, set_spawn_hook,
    spawn_refused,
};
pub(crate) use launch::python_launcher;
pub use launch::{PREFLIGHT_TIMEOUT, STARTUP_TIMEOUT, WorkerOptions, default_python};
pub use preflight::{REFUSAL_DELAY_INITIAL, REFUSAL_DELAY_MAX, clear_refusals, refusal};
use preflight::{preflight, refuse, refuse_timeout, refused};
pub use team::{
    TEAM_FINGERPRINT_VAR, TEAM_SCOPE_CAPABILITY, TeamExpectation, TeamReport, defined_connectors,
    sandbox_reports,
};

/// Whether a start already had the same-major warning enabled (one per program).
static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The worker's `hello` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    /// The worker's protocol version.
    pub protocol: u32,
    /// The worker's process ID.
    pub pid: u32,
    /// `platform.python_version()`.
    pub python: String,
    /// `meerschaum.__version__`.
    pub meerschaum: String,
    /// The MessagePack implementation (`msgpack` or `stdlib`).
    pub msgpack: String,
    /// What the worker can do (5.1: [`TEAM_SCOPE_CAPABILITY`]); empty for an older package.
    pub capabilities: Vec<String>,
    /// The proof a worker started for an isolated team gives that it loaded the team's
    /// configuration (5.1); `None` otherwise or from an older package.
    pub team_scope: Option<TeamReport>,
}

struct Shared {
    writer: tokio::sync::Mutex<WriteHalf>,
    pending: Mutex<HashMap<u64, mpsc::Sender<Incoming>>>,
    handler: Mutex<Option<Arc<dyn CallbackHandler>>>,
    alive: AtomicBool,
    next_id: AtomicU64,
    defaults: PipeDefaults,
    dead_tx: watch::Sender<bool>,
}

impl Shared {
    async fn send(&self, msg: Msg, frames: &[Vec<u8>]) -> WorkerResult<()> {
        let mut w = self.writer.lock().await;
        write_envelope(&mut *w, msg, frames).await
    }
}

/// A running worker process.
pub struct Worker {
    shared: Arc<Shared>,
    hello: Hello,
    child: Arc<tokio::sync::Mutex<Option<Child>>>,
    dead_rx: watch::Receiver<bool>,
    reader: tokio::task::JoinHandle<()>,
    _channel: Channel,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("pid", &self.hello.pid)
            .field("alive", &self.is_alive())
            .finish()
    }
}

fn hello_from(msg: &Msg) -> WorkerResult<Hello> {
    if msg.str("t") != Some("hello") {
        return Err(WorkerError::Handshake(format!(
            "expected `hello`, got {:?}",
            msg.str("t")
        )));
    }
    let protocol = msg.u64("protocol").unwrap_or(0) as u32;
    if protocol != PROTOCOL_VERSION {
        return Err(WorkerError::ProtocolVersion {
            expected: PROTOCOL_VERSION,
            got: protocol,
        });
    }
    let strings = |v: Option<&Wire>| -> Vec<String> {
        match v {
            Some(Wire::Array(items)) => items
                .iter()
                .filter_map(|i| i.as_str().map(str::to_string))
                .collect(),
            _ => Vec::new(),
        }
    };
    let team_scope = match msg.get("team_scope") {
        Some(Wire::Map(entries)) => {
            let field = |name: &str| {
                entries
                    .iter()
                    .find(|(k, _)| k.as_str() == Some(name))
                    .map(|(_, v)| v)
            };
            let text = |name: &str| {
                field(name)
                    .and_then(Wire::as_str)
                    .unwrap_or_default()
                    .to_string()
            };
            Some(TeamReport {
                team: text("team"),
                fingerprint: text("fingerprint"),
                config_file: text("config_file"),
                connectors: strings(field("connectors")),
                sandbox: field("sandbox")
                    .filter(|v| !v.is_nil())
                    .and_then(|v| serde_json::from_value(crate::protocol::wire_to_json(v)).ok()),
            })
        }
        _ => None,
    };
    Ok(Hello {
        protocol,
        pid: msg.u64("pid").unwrap_or(0) as u32,
        python: msg.str("python").unwrap_or_default().to_string(),
        meerschaum: msg.str("meerschaum").unwrap_or_default().to_string(),
        msgpack: msg.str("msgpack").unwrap_or_default().to_string(),
        capabilities: strings(msg.get("capabilities")),
        team_scope,
    })
}

impl Worker {
    /// Start a worker and complete the handshake. Refused (`WorkerError::Spawn`) while
    /// [`spawn_refused`].
    pub async fn spawn(opts: &WorkerOptions) -> WorkerResult<Worker> {
        if spawn_refused() {
            return Err(WorkerError::Spawn(
                "not starting a Python worker while a plugin is being imported (a plugin whose \
                 import syncs a plugin pipe or calls `mrsm.entry()` would recurse)"
                    .into(),
            ));
        }
        if let Some(e) = refusal(&opts.python) {
            return Err(e);
        }
        if opts.module == "meerschaum.worker" {
            preflight(opts).await?;
        }
        if !opts.quiet
            && OUTPUT_HOOK.get().is_none()
            && let Some(hook) = SPAWN_HOOK.get()
        {
            hook();
        }
        let mut channel = Channel::new(opts.socket_dir.as_deref())?;
        let (program, prefix, confined) = python_launcher(opts)?;
        let mut cmd = Command::new(program);
        cmd.args(prefix);
        // `-P`: the working directory (the user's, a project's) stays off `sys.path`, where a
        // `meerschaum.py` or `meerschaum/` would replace the package (`-c` and `-m` both put it
        // first). Plugins are imported through the plugins directory, never the working one.
        cmd.arg(meerschaum_core::self_exe::PYTHON_SAFE_PATH_FLAG);
        if opts.module == "meerschaum.worker" {
            // 5.1: an isolated team's worker restricts itself to its sandbox right after the
            // guard, before the host imports anything of the package (`MRSM_TEAM_SANDBOX`).
            cmd.arg("-c").arg(format!(
                "{}\n_mrsm_guard()\n{}\n_mrsm_sandbox()\n{}",
                meerschaum_core::python_guard::SCRIPT,
                include_str!("../python/sandbox.py"),
                include_str!("../python/host.py")
            ));
        } else {
            cmd.arg("-m").arg(&opts.module);
        }
        cmd.arg("--socket")
            .arg(channel.address())
            .stdin(if opts.inherit_stdin {
                Stdio::inherit()
            } else {
                Stdio::null()
            })
            .kill_on_drop(true);
        if opts.quiet {
            cmd.stdout(Stdio::null()).stderr(Stdio::null());
        } else if OUTPUT_HOOK.get().is_some() {
            cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            cmd.env("PYTHONUNBUFFERED", "1");
        }
        if opts.env_clear {
            // Before the variables this function sets (`PYTHONUNBUFFERED`, the guard's).
            cmd.env_clear();
            if OUTPUT_HOOK.get().is_some() && !opts.quiet {
                cmd.env("PYTHONUNBUFFERED", "1");
            }
        }
        for k in &opts.env_remove {
            cmd.env_remove(k);
        }
        // The host refuses a `meerschaum` this program cannot work with, before importing it
        // (`meerschaum_core::python_guard`); one start per program may warn about another release.
        if opts.module == "meerschaum.worker" {
            cmd.envs(meerschaum_core::python_guard::expect_env());
            if !WARNED.swap(true, std::sync::atomic::Ordering::SeqCst) {
                cmd.env(meerschaum_core::python_guard::WARN_ENV, "1");
            }
        }
        cmd.envs(opts.env.iter().map(|(k, v)| (k, v)));
        if confined {
            meerschaum_core::team_scope::sandbox::runtime::sanitize_command(cmd.as_std_mut());
        }
        // The shell forwards these pipes verbatim to its terminal, around live progress.
        // Tell the embedded host where they end so SDK prompts can still move the cursor.
        // Set this after the caller's environment, and consume it before importing plugins.
        for (name, terminal) in [
            (
                "_MRSM_FORWARDED_STDOUT_TTY",
                std::io::stdout().is_terminal(),
            ),
            (
                "_MRSM_FORWARDED_STDERR_TTY",
                std::io::stderr().is_terminal(),
            ),
        ] {
            cmd.env_remove(name);
            if OUTPUT_HOOK.get().is_some() && !opts.quiet && terminal {
                cmd.env(name, "1");
            }
        }
        if let Some(dir) = &opts.current_dir {
            cmd.current_dir(dir);
        }
        channel.prepare(&mut cmd);
        let spawned = cmd.spawn();
        channel.spawned();
        let mut child =
            spawned.map_err(|e| WorkerError::Spawn(format!("{}: {e}", opts.python.display())))?;
        if let Some(&hook) = OUTPUT_HOOK.get() {
            if let Some(stdout) = child.stdout.take() {
                tokio::spawn(forward_output(stdout, false, hook));
            }
            if let Some(stderr) = child.stderr.take() {
                tokio::spawn(forward_output(stderr, true, hook));
            }
        }

        // One deadline for the connection and the `hello` together.
        let deadline = tokio::time::Instant::now() + opts.startup_timeout;
        let silent = |what: &str| {
            let found = refused()
                .checked(&opts.python)
                .map(|f| format!(" ({f})"))
                .unwrap_or_default();
            refuse_timeout(
                &opts.python,
                format!(
                    "The Python worker started by `{python}`{found} {what} within {secs:.0} s, so it \
                     was stopped (a worker normally connects in well under a second). Check that \
                     `{python} -c 'import meerschaum'` returns quickly and that nothing in its \
                     environment (a plugin, `sitecustomize`, a `.pth` file) blocks at start-up, or \
                     set MRSM_PYTHON to another interpreter that has `meerschaum=={version}` \
                     (`MRSM_WORKER_STARTUP_TIMEOUT` raises the limit).",
                    python = opts.python.display(),
                    secs = opts.startup_timeout.as_secs_f64(),
                    version = meerschaum_core::python_guard::expected_version(),
                ),
            )
        };
        // Why a worker that exited before its `hello` did (its output is above).
        let exited = |status: std::io::Result<std::process::ExitStatus>| -> WorkerError {
            if status
                .as_ref()
                .is_ok_and(|s| s.code() == Some(meerschaum_core::python_guard::REFUSED_EXIT_CODE))
                && opts.module == "meerschaum.worker"
            {
                // The host said why on stderr (the preflight normally catches this first, with
                // the message in the error). Do not start another one for this interpreter until
                // `clear_refusals` (`reload`).
                return refuse(
                    &opts.python,
                    format!(
                        "The Python worker host started by `{python}` refused to start (its \
                         message is above): the `meerschaum` package it would import does not \
                         fit this program ({version}). Install the matching release \
                         (`{python} -m pip install 'meerschaum=={version}'`) or set MRSM_PYTHON \
                         to an interpreter that has it.",
                        python = opts.python.display(),
                        version = meerschaum_core::python_guard::expected_version(),
                    ),
                );
            }
            WorkerError::Spawn(format!(
                "the worker started by `{python}` exited before connecting ({status}); its \
                 output is above. Check that `{python} -c 'import meerschaum.worker'` works, or \
                 set MRSM_PYTHON to an interpreter with `meerschaum=={version}`",
                python = opts.python.display(),
                status = status
                    .map(|s| s.to_string())
                    .unwrap_or_else(|e| e.to_string()),
                version = meerschaum_core::python_guard::expected_version(),
            ))
        };
        let accepted = tokio::select! {
            res = tokio::time::timeout_at(deadline, channel.connect()) => match res {
                Ok(Ok(halves)) => halves,
                Ok(Err(e)) => return Err(WorkerError::Io(e)),
                Err(_) => {
                    let _ = child.kill().await;
                    return Err(silent("did not connect"));
                }
            },
            status = child.wait() => return Err(exited(status)),
        };
        let (mut reader, writer): (ReadHalf, WriteHalf) = accepted;
        let hello = tokio::select! {
            res = tokio::time::timeout_at(deadline, read_envelope(&mut reader)) => match res {
                Ok(Ok(env)) => hello_from(&env.msg),
                Ok(Err(e)) => {
                    // The channel closed: a worker that exited (a refusal, a crash) says why
                    // by its exit status.
                    match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
                        Ok(status) => return Err(exited(status)),
                        Err(_) => Err(WorkerError::Handshake(e.to_string())),
                    }
                }
                // On Unix the channel is inherited, not connected: a worker that never speaks
                // never connected.
                Err(_) => Err(silent(if cfg!(unix) {
                    "did not connect"
                } else {
                    "connected but sent no `hello`"
                })),
            },
            status = child.wait() => return Err(exited(status)),
        };
        // 5.1: an isolated team's worker proves it loaded the team's configuration before it
        // receives anything; one that cannot (an older package) is stopped.
        let hello = hello.and_then(|h| match &opts.team {
            Some(expected) => expected
                .check(&h, &opts.python)
                .map(|()| h)
                .map_err(WorkerError::Refused),
            None => Ok(h),
        });
        let hello = match hello {
            Ok(h) => h,
            Err(e) => {
                let _ = child.kill().await;
                return Err(e);
            }
        };

        let (dead_tx, dead_rx) = watch::channel(false);
        let shared = Arc::new(Shared {
            writer: tokio::sync::Mutex::new(writer),
            pending: Mutex::new(HashMap::new()),
            handler: Mutex::new(None),
            alive: AtomicBool::new(true),
            next_id: AtomicU64::new(1),
            defaults: opts.pipe_defaults.clone(),
            dead_tx,
        });
        let reader_task = tokio::spawn(read_loop(Arc::clone(&shared), reader));
        tracing::debug!(pid = hello.pid, "Python worker started");
        Ok(Worker {
            shared,
            hello,
            child: Arc::new(tokio::sync::Mutex::new(Some(child))),
            dead_rx,
            reader: reader_task,
            _channel: channel,
        })
    }

    /// The handshake.
    pub fn hello(&self) -> &Hello {
        &self.hello
    }

    /// The worker's process ID.
    pub fn pid(&self) -> u32 {
        self.hello.pid
    }

    /// Whether the connection is still open.
    pub fn is_alive(&self) -> bool {
        self.shared.alive.load(Ordering::SeqCst)
    }

    /// Install (or clear) the handler for callbacks from plugin code.
    pub fn set_callback_handler(&self, handler: Option<Arc<dyn CallbackHandler>>) {
        *self
            .shared
            .handler
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = handler;
    }

    /// Wait until the worker's connection closes (the process exited or was killed).
    pub async fn closed(&self) {
        let mut rx = self.dead_rx.clone();
        let _ = rx.wait_for(|dead| *dead).await;
    }

    async fn exit_detail(&self) -> String {
        let mut guard = self.child.lock().await;
        if let Some(child) = guard.as_mut()
            && let Ok(Ok(status)) = tokio::time::timeout(Duration::from_secs(2), child.wait()).await
        {
            return format!(" ({status})");
        }
        String::new()
    }

    /// Kill the process immediately.
    pub async fn kill(&self) {
        self.shared.alive.store(false, Ordering::SeqCst);
        if let Some(child) = self.child.lock().await.as_mut() {
            let _ = child.kill().await;
        }
    }

    /// Ask the worker to exit, then kill it if it has not exited within `grace`.
    pub async fn shutdown(self, grace: Duration) {
        if self.is_alive() {
            let _ = tokio::time::timeout(
                grace,
                self.call("shutdown", Msg::new(), Vec::new(), CallOptions::default()),
            )
            .await;
        }
        let mut guard = self.child.lock().await;
        if let Some(child) = guard.as_mut()
            && tokio::time::timeout(grace, child.wait()).await.is_err()
        {
            let _ = child.kill().await;
        }
        self.reader.abort();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.reader.abort();
        if let Ok(mut guard) = self.child.try_lock()
            && let Some(child) = guard.as_mut()
        {
            let _ = child.start_kill();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handshake_checks_the_protocol_version() {
        let hello = Msg::new()
            .set("t", "hello")
            .set("protocol", PROTOCOL_VERSION as u64)
            .set("pid", 42u64)
            .set("msgpack", "stdlib");
        let h = hello_from(&hello).unwrap();
        assert_eq!((h.pid, h.msgpack.as_str()), (42, "stdlib"));

        let newer = hello.clone().set("protocol", PROTOCOL_VERSION as u64 + 1);
        assert!(matches!(
            hello_from(&newer),
            Err(WorkerError::ProtocolVersion { .. })
        ));
        let wrong = Msg::new().set("t", "result");
        assert!(matches!(hello_from(&wrong), Err(WorkerError::Handshake(_))));
    }
}
