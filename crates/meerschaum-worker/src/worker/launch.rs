//! Worker launch options and selection of the Python interpreter or native launcher.

use super::{TeamExpectation, WorkerError, WorkerResult};
use meerschaum_core::pipe::PipeDefaults;
use std::path::PathBuf;
use std::time::Duration;

/// How worker processes are started.
#[derive(Debug, Clone)]
pub struct WorkerOptions {
    /// The Python interpreter (`MRSM_PYTHON`, else `python3` / `python`).
    pub python: PathBuf,
    /// The module to run (`meerschaum.worker`).
    pub module: String,
    /// Extra environment variables (`MRSM_ROOT_DIR`, `MRSM_PLUGINS_DIR`, `PYTHONPATH`, ...).
    pub env: Vec<(String, String)>,
    /// Environment variables to remove.
    pub env_remove: Vec<String>,
    /// Start from an empty environment: the worker gets [`WorkerOptions::env`] only (5.1: an
    /// isolated team's workers, whose environment is an allowlist).
    pub env_clear: bool,
    /// The working directory.
    pub current_dir: Option<PathBuf>,
    /// How long to wait, in all, for the worker to connect and say hello (`MRSM_WORKER_STARTUP_TIMEOUT`
    /// seconds in [`WorkerOptions::default`], 60 by default). A worker that is silent for longer is
    /// killed and the interpreter is refused ([`WorkerError::Refused`]) for 10 seconds (a
    /// timeout alone is never remembered longer or with a growing delay).
    pub startup_timeout: Duration,
    /// How long the preflight check of the interpreter (`python -P -c ...`, reads files, imports
    /// nothing) may take before the interpreter is declared hung.
    pub preflight_timeout: Duration,
    /// Where to create the socket directory (default: the system temporary directory).
    pub socket_dir: Option<PathBuf>,
    /// Allow interactive CLI actions to read the host terminal. Servers leave this disabled.
    pub inherit_stdin: bool,
    /// Discard the worker's stdout / stderr instead of inheriting them.
    pub quiet: bool,
    /// The defaults used to rebuild pipes sent back by the worker.
    pub pipe_defaults: PipeDefaults,
    /// What a worker must prove in its handshake before it receives a call (5.1: an isolated
    /// team's worker; [`TeamExpectation::from_process_env`] by default, so a team job's workers
    /// are checked too). `None`: nothing (the shared pool).
    pub team: Option<TeamExpectation>,
}

/// Select the host-prepared native trampoline before Python preflight, entry-point discovery
/// or startup. No interpreter or executable from a persisted job environment is trusted here.
pub(crate) fn python_launcher(
    options: &WorkerOptions,
) -> WorkerResult<(PathBuf, Vec<String>, bool)> {
    use meerschaum_core::team_scope::sandbox::{self, runtime};
    let spec_path = if options
        .env_remove
        .iter()
        .any(|name| name == sandbox::SPEC_VAR)
    {
        None
    } else {
        options
            .env
            .iter()
            .rev()
            .find(|(name, _)| name == sandbox::SPEC_VAR)
            .map(|(_, value)| PathBuf::from(value))
            .or_else(|| {
                (!options.env_clear)
                    .then(|| std::env::var_os(sandbox::SPEC_VAR).map(PathBuf::from))
                    .flatten()
            })
    };
    let Some(path) = spec_path.filter(|path| !path.as_os_str().is_empty()) else {
        use meerschaum_core::team_scope::source_namespace;
        let selected = if options
            .env_remove
            .iter()
            .any(|key| key == source_namespace::ENV)
        {
            None
        } else {
            options
                .env
                .iter()
                .rev()
                .find(|(key, _)| key == source_namespace::ENV)
                .map(|(_, path)| PathBuf::from(path))
                .or_else(|| {
                    (!options.env_clear)
                        .then(|| std::env::var_os(source_namespace::ENV).map(PathBuf::from))
                        .flatten()
                })
        };
        let retained = source_namespace::launch().map_err(WorkerError::Refused)?;
        let launch = match retained {
            Some(launch) => {
                let fixed = launch
                    .namespace
                    .cache
                    .parent()
                    .ok_or_else(|| {
                        WorkerError::Refused("The captured Team source context is invalid.".into())
                    })?
                    .join(source_namespace::FILE);
                if selected.as_ref().is_some_and(|selected| selected != &fixed) {
                    return Err(WorkerError::Refused(
                        "A later environment cannot replace the captured Team source context."
                            .into(),
                    ));
                }
                Some(launch.clone())
            }
            None => {
                if selected.is_some() && source_namespace::is_captured() {
                    return Err(WorkerError::Refused("A later environment cannot add a Team source context to this native process.".into()));
                }
                selected
                    .as_deref()
                    .map(source_namespace::Launch::read)
                    .transpose()
                    .map_err(WorkerError::Refused)?
            }
        };
        if let Some(launch) = launch {
            let root = options
                .env
                .iter()
                .rev()
                .find(|(key, _)| key == "MRSM_ROOT_DIR")
                .map(|(_, root)| PathBuf::from(root))
                .or_else(|| {
                    (!options.env_clear)
                        .then(|| std::env::var_os("MRSM_ROOT_DIR").map(PathBuf::from))
                        .flatten()
                });
            if root.as_deref() != Some(launch.namespace.root.as_path()) {
                return Err(WorkerError::Refused(
                    "A Team source launch cannot change its durable runtime root.".into(),
                ));
            }
            return Ok((
                launch.runtime.launcher,
                vec![
                    source_namespace::PYTHON_CHILD.into(),
                    options.python.to_string_lossy().into_owned(),
                ],
                true,
            ));
        }
        return Ok((options.python.clone(), Vec::new(), false));
    };
    let spec = sandbox::Spec::read(&path).map_err(|_| {
        WorkerError::Refused("The isolated worker's host sandbox is unavailable.".into())
    })?;
    let runtime = spec.runtime.ok_or_else(|| WorkerError::Refused("The isolated worker has no host-prepared native runtime. Restart it through a trusted standalone mrsm host.".into()))?;
    if !runtime.launcher.is_absolute()
        || std::fs::canonicalize(&runtime.launcher).ok().as_ref() != Some(&runtime.launcher)
    {
        return Err(WorkerError::Refused(
            "The isolated worker's native launcher has no canonical provenance.".into(),
        ));
    }
    Ok((
        runtime.launcher,
        vec![
            runtime::PYTHON_CHILD.into(),
            options.python.to_string_lossy().into_owned(),
        ],
        true,
    ))
}

/// The interpreter to use: `MRSM_PYTHON`, else `python3` (`python` on Windows).
pub fn default_python() -> PathBuf {
    if let Ok(p) = std::env::var("MRSM_PYTHON")
        && !p.trim().is_empty()
    {
        return PathBuf::from(p);
    }
    PathBuf::from(if cfg!(windows) { "python" } else { "python3" })
}

/// The default of [`WorkerOptions::startup_timeout`]: a healthy worker connects in well under a
/// second, a cold first start in a few, and one on a slow disk, a Raspberry Pi or behind
/// real-time antivirus in tens of seconds (the rc1 limit, kept).
pub const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

/// The default of [`WorkerOptions::preflight_timeout`].
pub const PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(10);

fn startup_timeout_default() -> Duration {
    std::env::var("MRSM_WORKER_STARTUP_TIMEOUT")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|s| s.is_finite() && *s > 0.0)
        .map(Duration::from_secs_f64)
        .unwrap_or(STARTUP_TIMEOUT)
}

impl Default for WorkerOptions {
    fn default() -> Self {
        WorkerOptions {
            python: default_python(),
            module: "meerschaum.worker".into(),
            env: Vec::new(),
            env_remove: Vec::new(),
            env_clear: false,
            current_dir: None,
            startup_timeout: startup_timeout_default(),
            preflight_timeout: PREFLIGHT_TIMEOUT,
            socket_dir: None,
            quiet: false,
            inherit_stdin: false,
            pipe_defaults: PipeDefaults::default(),
            team: TeamExpectation::from_process_env(),
        }
    }
}
