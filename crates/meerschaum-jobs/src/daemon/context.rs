//! Define the runtime inputs and host launch policy shared by daemons.

use crate::config::{JobPaths, JobsConfig};
use crate::process;
use crate::remote::RemoteJobsResolver;
use crate::runner::{ProcessRunner, SystemRunner};
use crate::supervisor::Launcher;
use meerschaum_core::value::Map;
use std::path::PathBuf;
use std::sync::Arc;

/// A host-owned source of a job's complete launch environment. The jobs crate never opens
/// credentials or chooses an execution profile itself; the injecting host owns that policy.
pub trait LaunchEnvironment: std::fmt::Debug + Send + Sync {
    /// Whether this exact launch replaces persisted job environment with host authority.
    /// A resolver shared with legacy jobs may opt those jobs out without bypassing lookup.
    fn authoritative(&self, _name: &str, _properties: &Map) -> bool {
        true
    }

    /// Resolve the current environment on every actual launch, including automatic restarts.
    fn environment(
        &self,
        name: &str,
        properties: &Map,
        base: &[(String, String)],
    ) -> std::io::Result<Vec<(String, String)>>;

    /// Prepare a callback-free Team command only at actual launch. Reading a job's
    /// properties never allocates its workspace. Other hosts keep ordinary job behavior.
    fn unattributed_team_environment(
        &self,
        _name: &str,
        _properties: &Map,
    ) -> std::io::Result<Option<Vec<(String, String)>>> {
        Ok(None)
    }

    /// This Factory also owns callback-free Team job directories and their native publishers.
    fn tracks_unattributed_publication(&self) -> bool {
        false
    }

    /// Optional host-selected process which owns a detached launch. Never derive this from
    /// persisted job fields, environment variables, or caller-selected paths.
    fn owner_guard(
        &self,
        _name: &str,
        _properties: &Map,
    ) -> std::io::Result<Option<crate::supervisor::LifecycleOwner>> {
        Ok(None)
    }

    /// Immutable pure-compute lifetime, selected by a trusted Metadata launch only.
    fn compute_deadline(
        &self,
        _name: &str,
        _properties: &Map,
    ) -> std::io::Result<Option<crate::supervisor::ComputeDeadline>> {
        Ok(None)
    }

    /// A larger encoded Metadata result is selected only from the host's signed context.
    fn result_protocol(
        &self,
        _name: &str,
        _properties: &Map,
    ) -> std::io::Result<crate::supervisor::ResultProtocol> {
        Ok(crate::supervisor::ResultProtocol::Ordinary)
    }

    /// Resolve an API job's sealed native lifecycle binding from the trusted host only.
    fn job_generation(
        &self,
        _name: &str,
        _properties: &Map,
    ) -> std::io::Result<Option<crate::supervisor::JobGeneration>> {
        Ok(None)
    }

    /// Read the host's retained generation without preparing a launch or invalidating its
    /// completion. Status/GET callers must never use the launch-mutating job_generation.
    fn retained_generation(
        &self,
        _name: &str,
        _properties: &Map,
    ) -> std::io::Result<Option<crate::supervisor::JobGeneration>> {
        Ok(None)
    }
}

/// Where jobs live and how they run: paths, configuration and launcher.
#[derive(Debug, Clone)]
pub struct JobsContext {
    /// The root's job-related paths.
    pub paths: JobPaths,
    /// The `jobs` configuration.
    pub config: JobsConfig,
    /// How the supervisor and the worker are started.
    pub launcher: Launcher,
    /// Runs `systemctl --user` for the `systemd` executor ([`SystemRunner`] unless replaced).
    pub process: Arc<dyn ProcessRunner>,
    /// Resolves `api:<label>` executor keys to a jobs client (`None`: remote executors report an
    /// error). Installed by the host; see [`crate::remote`].
    pub remote: Option<Arc<dyn RemoteJobsResolver>>,
    /// Resolves executor keys of other types (`<type>:<label>` executors of native plugins;
    /// `None`: only `local`, `systemd` and `api:`). See [`crate::executor::CustomExecutors`].
    pub executors: Option<Arc<dyn crate::executor::CustomExecutors>>,
    /// The environment a `systemd` unit is written from (`None`: this process's). Tests pin it.
    pub process_env: Option<Vec<(String, String)>>,
    /// Complete environment for local supervisors and workers; `None` inherits this process.
    /// Executor roles use this to launch only with their filtered private configuration.
    pub launch_environment: Option<Vec<(String, String)>>,
    /// Optional host policy for a particular canonical job; errors refuse a launch.
    pub launch_resolver: Option<Arc<dyn LaunchEnvironment>>,
    /// Reads the children of a process ([`process::children`]); tests inject a reader.
    pub children: fn(i32) -> Option<Vec<i32>>,
}

impl JobsContext {
    /// A context from its parts, with the real process runner and no remote client.
    pub fn new(paths: JobPaths, config: JobsConfig, launcher: Launcher) -> JobsContext {
        JobsContext {
            paths,
            config,
            launcher,
            process: Arc::new(SystemRunner),
            remote: None,
            executors: None,
            process_env: None,
            launch_environment: None,
            launch_resolver: None,
            children: process::children,
        }
    }

    /// From the process environment (`MRSM_ROOT_DIR`, config files, `MRSM_JOB_*`).
    pub fn from_env() -> Result<JobsContext, String> {
        let config = meerschaum_core::config::Config::from_env().map_err(|e| e.to_string())?;
        Ok(JobsContext::new(
            JobPaths::from_config(&config),
            JobsConfig::from_config(&config),
            Launcher::from_env(),
        ))
    }

    /// For a root directory with the default configuration.
    pub fn for_root(root: impl Into<PathBuf>) -> JobsContext {
        JobsContext::new(
            JobPaths::for_root(root, crate::config::default_dot_config_dir()),
            JobsConfig::default(),
            Launcher::from_env(),
        )
    }

    /// Replace the launcher.
    pub fn with_launcher(mut self, launcher: Launcher) -> JobsContext {
        self.launcher = launcher;
        self
    }

    /// Replace the process runner (tests pass [`crate::runner::FakeSystemctl`]).
    pub fn with_process_runner(mut self, runner: Arc<dyn ProcessRunner>) -> JobsContext {
        self.process = runner;
        self
    }

    /// Write `systemd` units from this environment instead of the process's.
    pub fn with_process_env(mut self, env: Vec<(String, String)>) -> JobsContext {
        self.process_env = Some(env);
        self
    }

    /// Start local processes from this complete environment, without changing the host.
    pub fn with_launch_environment(mut self, env: Vec<(String, String)>) -> JobsContext {
        self.launch_environment = Some(env);
        self
    }

    /// Resolve a canonical job's environment through the injecting host on every launch.
    pub fn with_launch_resolver(mut self, resolver: Arc<dyn LaunchEnvironment>) -> Self {
        self.launch_resolver = Some(resolver);
        self
    }

    /// The complete current environment, before the jobs crate adds its own runtime stamps.
    pub fn environment_for(
        &self,
        name: &str,
        properties: &Map,
    ) -> std::io::Result<Vec<(String, String)>> {
        let base = self
            .launch_environment
            .clone()
            .unwrap_or_else(crate::config_files::process_env);
        match &self.launch_resolver {
            Some(resolver) => resolver.environment(name, properties, &base),
            None => Ok(base),
        }
    }

    /// Read the children of a process with `reader` (tests simulate a kernel without them).
    pub fn with_children_reader(mut self, reader: fn(i32) -> Option<Vec<i32>>) -> JobsContext {
        self.children = reader;
        self
    }

    /// Install the resolver for executor types beyond `local`, `systemd` and `api`.
    pub fn with_executors(
        mut self,
        resolver: Arc<dyn crate::executor::CustomExecutors>,
    ) -> JobsContext {
        self.executors = Some(resolver);
        self
    }

    /// Install the resolver for `api:<label>` executors.
    pub fn with_remote(mut self, resolver: Arc<dyn RemoteJobsResolver>) -> JobsContext {
        self.remote = Some(resolver);
        self
    }
}
