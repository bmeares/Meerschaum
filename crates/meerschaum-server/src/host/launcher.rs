use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;

use super::{HostEndpoint, HostLauncher, HostManifest, HostProcess, PROXY_TOKEN_ENV};

/// Launches the API host, `python -m meerschaum.api.host --socket <path>` behind the version guard.
#[derive(Debug, Clone)]
pub struct PythonHostLauncher {
    /// The interpreter (`MRSM_PYTHON` or the environment that installed the binary).
    pub python: PathBuf,
    /// Extra environment variables (`MRSM_ROOT_DIR`, `MRSM_PLUGINS_DIR`, ...).
    pub env: Vec<(String, String)>,
}

/// The environment variable naming the interpreter that runs the host.
pub const PYTHON_ENV: &str = "MRSM_PYTHON";
/// Comma-separated manifest web plugin names passed to `meerschaum.api.host` so non-web plugins
/// are skipped on startup (empty string when the manifest is known and has none).
pub const HOST_PLUGINS_ENV: &str = "MRSM_API_HOST_PLUGINS";
/// Default idle shutdown timeout (seconds) for a console-only API host (`api:host:idle_seconds`).
pub const DEFAULT_IDLE_SECONDS: u64 = 900;

/// Thread-pool and glibc malloc arena clamps applied to the Python API host when unset in the
/// parent environment, preventing idle BLAS/Polars pools and per-core arenas from inflating RSS.
pub(super) const HOST_MEMORY_ENV_DEFAULTS: [(&str, &str); 5] = [
    ("POLARS_MAX_THREADS", "2"),
    ("OPENBLAS_NUM_THREADS", "1"),
    ("OMP_NUM_THREADS", "1"),
    ("MKL_NUM_THREADS", "1"),
    ("MALLOC_ARENA_MAX", "2"),
];

impl PythonHostLauncher {
    /// The interpreter: `MRSM_PYTHON`, else `python3`.
    pub fn python_from_env() -> PathBuf {
        std::env::var_os(PYTHON_ENV)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("python3"))
    }

    /// A launcher for a server: the host serves the same root and instance with the same
    /// `--no-auth`, `--production`, `--private`, `--no-dash` and `--debug` flags
    /// (`MRSM_API_HOST_CONFIG`, read by `meerschaum.api` in host mode). The host never serves the
    /// web terminal (this crate does, [`crate::webterm`]), so `no_webterm` is always `true`.
    pub fn for_config(cfg: &crate::config::ServerConfig, python: PathBuf) -> PythonHostLauncher {
        let host_config = serde_json::json!({
            "mrsm_instance": cfg.instance_keys,
            "no_auth": cfg.no_auth,
            "production": cfg.production,
            "private": cfg.private,
            "debug": cfg.debug,
            // `no_dash`: mount no console and no plugin pages (v4's `--no-dash`).
            "no_dash": cfg.no_dash,
            // The Dash console is the host's (D21): mount it unless `--no-dash`.
            "console": !cfg.no_dash,
            // The Rust server on loopback, for calls back into it (execute, native pages): its own
            // port, or under HTTPS its loopback-only plain listener (`tls::internal_url`).
            "server_url": crate::tls::internal_url(cfg),
            // The terminal is served by the Rust server, never proxied to the host.
            "no_webterm": true,
            // Whether the Rust server serves `/webterm/<session-id>` (the console shows the
            // terminal page and its iframe only then).
            "webterm": !cfg.no_dash && !cfg.no_webterm,
            // The public preset (`api:permissions:preset: public`, `--public`): the host serves
            // the login page and plugin pages, not the console's own pages.
            "public": cfg.public,
            // Whether non-administrators may run actions and edit pipes from the console:
            // `api:permissions:actions:non_admin`, forced off by `--secure`.
            "actions_non_admin": cfg.actions_non_admin,
            // The role of users without permissions of their own, as the server resolved it
            // (`api:permissions:default_role`, or `operator` from 4.1's `actions:non_admin`).
            "default_role": cfg.default_role,
            // Whether visitors may register accounts (off by default and under the preset; the
            // first account of an empty user store is always allowed).
            "registration_users": cfg.registration_users,
        });
        let mut env = vec![
            ("MRSM_ROOT_DIR".into(), cfg.root_dir.display().to_string()),
            ("MRSM_API_HOST".into(), "1".into()),
            ("MRSM_API_HOST_CONFIG".into(), host_config.to_string()),
        ];
        for (key, value) in HOST_MEMORY_ENV_DEFAULTS {
            if std::env::var_os(key).is_none() {
                env.push((key.into(), value.into()));
            }
        }
        PythonHostLauncher { python, env }
    }

    /// Record the manifest's web plugin names in [`HOST_PLUGINS_ENV`] so `meerschaum.api.host`
    /// only imports plugins that declare API, Dash, web page or MCP hooks.
    pub fn set_manifest_plugins(&mut self, manifest: &HostManifest) {
        self.env.retain(|(k, _)| k != HOST_PLUGINS_ENV);
        self.env.push((
            HOST_PLUGINS_ENV.into(),
            manifest.web_plugin_names().join(","),
        ));
    }

    /// The arguments after `meerschaum.api.host` that bind `endpoint`.
    pub fn endpoint_args(endpoint: &HostEndpoint) -> Vec<std::ffi::OsString> {
        match endpoint {
            HostEndpoint::Unix { socket, .. } => {
                vec!["--socket".into(), socket.as_os_str().to_owned()]
            }
            HostEndpoint::Tcp { addr, .. } => vec!["--tcp".into(), addr.to_string().into()],
        }
    }

    /// The environment that goes with `endpoint` (its proxy token).
    pub fn endpoint_env(endpoint: &HostEndpoint) -> Vec<(&'static str, String)> {
        endpoint
            .token()
            .map(|token| vec![(PROXY_TOKEN_ENV, token.to_string())])
            .unwrap_or_default()
    }

    pub(super) fn spawn_child(&self, endpoint: &HostEndpoint) -> std::io::Result<HostChild> {
        // `python -c <guard> + runpy` instead of `python -m`: the guard refuses a `meerschaum`
        // this program cannot work with before anything of it is imported (importing a stale v4
        // would run its start-up), then the module runs as `-m` would run it.
        let program = format!(
            "{}\n_mrsm_guard()\nimport runpy\nrunpy.run_module('meerschaum.api.host', run_name='__main__', alter_sys=True)\n",
            meerschaum_core::python_guard::SCRIPT
        );
        HostChild::spawn(
            tokio::process::Command::new(&self.python)
                .args([
                    meerschaum_core::self_exe::PYTHON_SAFE_PATH_FLAG,
                    "-c",
                    program.as_str(),
                ])
                .args(PythonHostLauncher::endpoint_args(endpoint))
                .envs(PythonHostLauncher::endpoint_env(endpoint))
                .envs(meerschaum_core::python_guard::expect_env())
                // `start api --allow-protected`: plugin routes may write to protected connectors.
                .envs(meerschaum_core::protected::child_env())
                .env(meerschaum_core::python_guard::WARN_ENV, "1")
                .env(
                    meerschaum_core::python_guard::RETRY_HINT_ENV,
                    "Then restart `mrsm start api` (or it is retried within 5 minutes, and when the plugins change).",
                )
                .envs(self.env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
                .kill_on_drop(true),
        )
    }
}

/// How long a terminating host may take to exit before it is killed.
pub const TERMINATE_GRACE: Duration = Duration::from_secs(10);

/// End a child process the caller owns and wait for it: SIGTERM first (the host runs its shutdown
/// events), up to `grace` for it to exit, then SIGKILL. The signal goes to that child alone (never
/// a process group), and only while it is not yet reaped, so it cannot reach a reused PID. Where
/// there are no signals the child is killed at once.
pub async fn terminate_child(
    child: &mut tokio::process::Child,
    grace: Duration,
) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(pid) = child.id()
        && let Ok(raw) = i32::try_from(pid)
        && let Some(pid) = rustix::process::Pid::from_raw(raw)
    {
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
        if tokio::time::timeout(grace, child.wait()).await.is_ok() {
            return Ok(());
        }
    }
    #[cfg(not(unix))]
    let _ = grace;
    child.kill().await
}

/// Set on the host's environment: its stdin is a pipe whose write end this server holds and never
/// writes to. When this server dies without stopping the host (SIGKILL, the OOM killer), the
/// kernel closes it, and the host (`meerschaum.api.host._app.exit_with_parent`) shuts down
/// instead of running on as an orphan.
pub const PARENT_PIPE_ENV: &str = "MRSM_API_HOST_PARENT_PIPE";

/// A running host process and the write end of its stdin ([`PARENT_PIPE_ENV`]). Every launcher
/// of the Python host spawns it with [`HostChild::spawn`].
pub struct HostChild {
    child: tokio::process::Child,
    /// Held, never written, for as long as the process runs. Taken out of `child`, since
    /// `Child::wait` closes the stdin it still holds.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) parent_pipe: Option<tokio::process::ChildStdin>,
}

impl HostChild {
    /// Spawn `command` with its stdin a pipe this process holds and [`PARENT_PIPE_ENV`] set.
    pub fn spawn(command: &mut tokio::process::Command) -> std::io::Result<HostChild> {
        let mut child = command
            .stdin(std::process::Stdio::piped())
            .env(PARENT_PIPE_ENV, "1")
            .spawn()?;
        let parent_pipe = child.stdin.take();
        Ok(HostChild { child, parent_pipe })
    }

    /// The child process (to take its `stdout`, say).
    pub fn child_mut(&mut self) -> &mut tokio::process::Child {
        &mut self.child
    }
}

#[async_trait]
impl HostProcess for HostChild {
    async fn wait(&mut self) -> std::io::Result<Option<i32>> {
        Ok(self.child.wait().await?.code())
    }
    async fn kill(&mut self) -> std::io::Result<()> {
        // SIGTERM first so the host runs its shutdown events; SIGKILL only when it does not exit
        // within the grace period.
        terminate_child(&mut self.child, TERMINATE_GRACE).await
    }
}

#[async_trait]
impl HostLauncher for PythonHostLauncher {
    async fn launch(&self, socket: &Path) -> std::io::Result<Box<dyn HostProcess>> {
        self.launch_endpoint(&HostEndpoint::from(socket)).await
    }

    async fn launch_endpoint(
        &self,
        endpoint: &HostEndpoint,
    ) -> std::io::Result<Box<dyn HostProcess>> {
        Ok(Box::new(self.spawn_child(endpoint)?))
    }
}
