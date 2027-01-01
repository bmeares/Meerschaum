//! Set up the job directory and launch the supervisor with the resolved worker environment.

use super::{Daemon, Map, Status, SuccessTuple, TARGET_MODULE, TARGET_NAME, Value, properties};
use crate::config::Seconds;
use crate::supervisor::SupervisorOptions;
use std::fs;
use std::path::PathBuf;

/// Marked launches enter the registered native CLI before any interpreter or wrapper runs.
/// A supervisor itself remains trusted native lifecycle code outside the command's sandbox.
pub(crate) fn validate_native_command(
    environment: &[(String, String)],
    command: &[String],
    supervisor: bool,
) -> std::io::Result<bool> {
    use meerschaum_core::team_scope::{api_execution, sandbox};
    let Some(path) = environment
        .iter()
        .rev()
        .find(|(name, value)| name == sandbox::SPEC_VAR && !value.is_empty())
        .map(|(_, value)| value)
    else {
        if environment
            .iter()
            .any(|(name, _)| name == api_execution::PROFILE_VAR)
        {
            return Err(std::io::Error::other(
                "API execution cannot start without its mandatory sandbox.",
            ));
        }
        return Ok(false);
    };
    let spec = sandbox::Spec::read(std::path::Path::new(path))?;
    let runtime = spec.runtime.ok_or_else(|| {
        std::io::Error::other("The isolated job has no host-prepared native runtime.")
    })?;
    if meerschaum_core::self_exe::native_executable().as_ref() != Some(&runtime.launcher) {
        return Err(std::io::Error::other(
            "The isolated job's native runtime does not belong to this host.",
        ));
    }
    let valid_arguments = if supervisor {
        command.len() == 2 && command[1] == crate::supervisor::SUPERVISOR_ARG
    } else {
        command.len() == 1
    };
    let actual = command
        .first()
        .map(std::path::Path::new)
        .filter(|path| path.is_absolute())
        .and_then(|path| std::fs::canonicalize(path).ok());
    if !valid_arguments || actual.as_ref() != Some(&runtime.launcher) {
        return Err(std::io::Error::other(
            "An isolated job and its supervisor must use the host's canonical native mrsm launcher; interpreter or wrapper overrides cannot run before confinement.",
        ));
    }
    Ok(true)
}

impl Daemon {
    /// Write `process.launched` and a new `process.launch_id` into the properties file, and
    /// return the id (`None` when the file could not be written). It goes to the file only: the
    /// in-memory properties must not keep a copy of `began` / `ended`, which would then shadow
    /// what the supervisor records later. An in-memory `process` (read from an earlier run)
    /// learns the new launch, so a later write from this daemon never puts an old id back.
    ///
    /// The supervisor compares the id with the file (see [`crate::supervisor::launch_state`]):
    /// a job deleted, or started again, before its supervisor got going is never brought back.
    /// The job's directory is not created again here: when a delete removed it while this start
    /// ran, nothing is written (and [`Daemon::run`] launches nothing).
    fn record_launch(&mut self) -> Option<String> {
        let mut props = self.read_properties().unwrap_or_default();
        let launched = Value::Str(crate::pytime::naive_isoformat(crate::pytime::utcnow()));
        let launch_id = Value::Str(properties::random_alnum(16));
        let process = props
            .entry("process".to_string())
            .or_insert_with(Value::new_map);
        if !process.is_map() {
            *process = Value::new_map();
        }
        if let Some(m) = process.as_map_mut() {
            m.insert("launched".to_string(), launched.clone());
            m.insert(
                crate::supervisor::LAUNCH_ID_KEY.to_string(),
                launch_id.clone(),
            );
        }
        if let Some(m) = self.mem.get_mut("process").and_then(Value::as_map_mut) {
            m.insert("launched".to_string(), launched);
            m.insert(
                crate::supervisor::LAUNCH_ID_KEY.to_string(),
                launch_id.clone(),
            );
        }
        properties::write_existing_properties(&self.paths.properties, &props)
            .success
            .then(|| launch_id.py_str())
    }

    /// Undo [`Daemon::record_launch`] after a launch which failed: nothing is starting.
    fn clear_launch(&self) {
        let Some(mut props) = self.read_properties() else {
            return;
        };
        let removed = props
            .get_mut("process")
            .and_then(Value::as_map_mut)
            .is_some_and(|m| {
                let launch_id = m.shift_remove(crate::supervisor::LAUNCH_ID_KEY).is_some();
                m.shift_remove("launched").is_some() || launch_id
            });
        if removed {
            let _ = properties::write_properties(&self.paths.properties, &props);
        }
    }

    /// `mkdir_if_not_exists(allow_dirty_run)`.
    pub fn mkdir_if_not_exists(&self, allow_dirty_run: bool) -> SuccessTuple {
        if let Err(e) = fs::create_dir_all(&self.paths.dir) {
            return SuccessTuple::fail(e.to_string());
        }
        let already_exists = fs::read_dir(&self.paths.dir)
            .map(|mut d| d.next().is_some())
            .unwrap_or(true);
        if already_exists && !allow_dirty_run {
            return SuccessTuple::fail(format!(
                "Daemon '{id}' already exists. To allow this daemon to run, do one of the following:\n  - Execute `daemon.cleanup()`.\n  - Delete the directory '{dir}'.\n  - Pass `allow_dirty_run=True` to `daemon.run()`.\n",
                id = self.daemon_id,
                dir = self.paths.dir.display(),
            ));
        }
        SuccessTuple::success()
    }

    /// `_setup()`: record the target and write the properties before launching.
    ///
    /// PARITY (divergence): Python intends to persist
    /// `target = {name, module, args, kw}` here, but `self._properties.update({...})` binds the
    /// old dict before evaluating `self.target_kw`, whose getter replaces `self._properties`, so
    /// the target never reaches `properties.json` for jobs (`target_kw` is empty). Rust does write
    /// it: without a pickle, Python's `Daemon(daemon_id=...)` rebuilds a daemon from the target in
    /// `properties.json`, and deletes a target-less properties file.
    pub fn setup(&mut self, allow_dirty_run: bool) -> SuccessTuple {
        let mut target = Map::new();
        target.insert("name".into(), Value::Str(TARGET_NAME.into()));
        target.insert("module".into(), Value::Str(TARGET_MODULE.into()));
        target.insert(
            "args".into(),
            Value::List(vec![Value::List(
                self.target_args.iter().cloned().map(Value::Str).collect(),
            )]),
        );
        target.insert("kw".into(), Value::new_map());
        let _ = self.properties();
        self.mem.insert("target".into(), Value::Map(target));
        // A worker which exited (killed from outside, or stopped) leaves its supervisor a moment
        // longer: let it finish before launching again.
        self.wait_supervisor_gone(None);
        let made = self.mkdir_if_not_exists(allow_dirty_run);
        if !made.success {
            return made;
        }
        self.write_properties()
    }

    /// `run(keep_daemon_output, allow_dirty_run)`: start the daemon in the background.
    pub fn run(&mut self, keep_daemon_output: bool, allow_dirty_run: bool) -> SuccessTuple {
        if cfg!(windows) {
            return SuccessTuple::fail("Cannot run background jobs on Windows.");
        }
        if self.status() == Status::Paused {
            return self.resume(None, None);
        }
        let _ = properties::remove_stop_file(&self.paths.stop);
        if self.status() == Status::Running {
            return SuccessTuple::ok(format!("Daemon '{}' is already running.", self.daemon_id));
        }
        let made = self.mkdir_if_not_exists(allow_dirty_run);
        if !made.success {
            return made;
        }
        let setup = self.setup(true);
        if !setup.success {
            return setup;
        }
        // The PID file does not exist until the supervisor has started: record the launch so a
        // job which completed earlier is not taken for a finished one (and launched twice) in the
        // meantime. (v4.1.5 records the same `process.launched`.)
        self.forget_detached();
        let launch_id = self.record_launch();
        if launch_id.is_none() && !self.paths.dir.is_dir() {
            // Deleted while it was being started: a deleted job stays deleted.
            return SuccessTuple::fail(format!(
                "Daemon '{}' was deleted while it was starting.",
                self.daemon_id
            ));
        }
        let launched = self.launch(keep_daemon_output, launch_id);
        if launched.is_err() {
            // Nothing is starting: do not leave the job looking like it is for 30 s and then
            // searched for once a minute.
            self.clear_launch();
        }
        self.forget_detached();
        match launched {
            Ok(()) => SuccessTuple::success(),
            Err(e) => {
                SuccessTuple::fail(format!("Failed to start daemon '{}'.\n{e}", self.daemon_id))
            }
        }
    }

    /// The supervisor options for this daemon.
    pub fn supervisor_options(&mut self, keep_output: bool) -> SupervisorOptions {
        let props = self.properties();
        let logs = props
            .get("logs")
            .and_then(Value::as_map)
            .cloned()
            .unwrap_or_default();
        let log_opts = self.log_options();
        let refresh = logs
            .get("refresh_files_seconds")
            .and_then(|v| match v {
                Value::Int(i) => Some(Seconds::Int(*i)),
                Value::Float(f) => Some(Seconds::Float(*f)),
                _ => None,
            })
            .unwrap_or(self.ctx.config.refresh_files_seconds);
        let cwd = props
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("/"));
        let mut command = self.ctx.launcher.program.clone();
        command.extend(self.target_args.iter().cloned());
        SupervisorOptions {
            compute_deadline: None,
            daemon_id: self.daemon_id.clone(),
            jobs_dir: self.ctx.paths.jobs_dir.clone(),
            log_path: self.log_path(),
            error_log_path: self.ctx.paths.daemon_error_log.clone(),
            log_offset_path: self.paths.log_offset.clone(),
            keep_output,
            write_timestamps: log_opts.write_timestamps,
            timestamp_format: log_opts.timestamp_format,
            num_files_to_keep: log_opts.num_files_to_keep,
            max_file_size: log_opts.max_file_size,
            refresh_files_seconds: refresh,
            capture_stdin: logs.get("stdin").is_none_or(Value::truthy),
            cwd,
            command,
            startup: self.startup_policy(self.start_kind),
            launch_id: None,
            lifecycle_owner: None,
            job_generation: None,
            result_protocol: crate::supervisor::ResultProtocol::Ordinary,
        }
    }

    /// The environment the worker runs with (on top of the launching process's environment).
    pub fn worker_env(&mut self) -> Vec<(String, String)> {
        let sc = meerschaum_core::static_config::static_config();
        let mut env = vec![
            (
                "LINES".to_string(),
                self.ctx.config.terminal_lines.to_string(),
            ),
            (
                "COLUMNS".to_string(),
                self.ctx.config.terminal_columns.to_string(),
            ),
            (sc.environment.daemon_id.clone(), self.daemon_id.clone()),
            ("PYTHONUNBUFFERED".to_string(), "1".to_string()),
        ];
        let properties = self.properties();
        let authoritative = self.ctx.launch_environment.is_some()
            || self
                .ctx
                .launch_resolver
                .as_ref()
                .is_some_and(|resolver| resolver.authoritative(&self.daemon_id, &properties));
        // Allow the user to override environment variables.
        if let Some(Value::Map(user_env)) = properties.get("env") {
            for (k, v) in user_env {
                // A complete runtime environment is authoritative on *every* restart. In
                // particular, a persisted executor job cannot restore old plugin grants,
                // configuration paths or credentials after signed reconfiguration.
                if authoritative
                    && ![
                        &sc.environment.noninteractive,
                        &sc.environment.compose_project,
                        &sc.environment.compose_root,
                    ]
                    .contains(&k)
                {
                    continue;
                }
                env.push((k.clone(), v.py_str()));
            }
        }
        env
    }

    fn launch(&mut self, keep_output: bool, launch_id: Option<String>) -> std::io::Result<()> {
        let mut opts = self.supervisor_options(keep_output);
        opts.launch_id = launch_id;
        let properties = self.properties();
        if let Some(resolver) = &self.ctx.launch_resolver {
            opts.lifecycle_owner = resolver.owner_guard(&self.daemon_id, &properties)?;
            opts.result_protocol = resolver.result_protocol(&self.daemon_id, &properties)?;
            opts.compute_deadline = resolver.compute_deadline(&self.daemon_id, &properties)?;
        }
        let launcher = &self.ctx.launcher;
        let Some((program, leading)) = launcher.supervisor.split_first() else {
            return Err(std::io::Error::other("No supervisor command."));
        };
        let mut cmd = std::process::Command::new(program);
        cmd.args(leading);
        let resolver = self.ctx.launch_resolver.as_ref();
        let unattributed = resolver
            .map(|resolver| resolver.unattributed_team_environment(&self.daemon_id, &properties))
            .transpose()?
            .flatten();
        let unattributed_team = unattributed.is_some();
        let process_env = match unattributed {
            Some(environment) => environment,
            None => self.ctx.environment_for(&self.daemon_id, &properties)?,
        };
        // API-only selection is host authority, never a persisted worker environment stamp.
        let authoritative =
            resolver.filter(|resolver| resolver.authoritative(&self.daemon_id, &properties));
        let api_only = authoritative.is_some()
            && process_env.iter().any(|(key, value)| {
                key == meerschaum_core::team_scope::api_execution::PROFILE_VAR && value == "1"
            });
        let team_descriptor = (authoritative.is_some() || unattributed_team)
            .then(|| {
                process_env
                    .iter()
                    .rev()
                    .find(|(key, _)| key == meerschaum_core::team_scope::source_namespace::ENV)
                    .map(|(_, value)| std::path::Path::new(value))
            })
            .flatten();
        if unattributed_team && team_descriptor.is_none() {
            return Err(std::io::Error::other(
                "The Factory Team command lost its source descriptor.",
            ));
        }
        if api_only || team_descriptor.is_some() {
            if !validate_native_command(&process_env, &self.ctx.launcher.program, false)? {
                return Err(std::io::Error::other(
                    "The launch needs its prepared native runtime.",
                ));
            }
            validate_native_command(&process_env, &self.ctx.launcher.supervisor, true)?;
            let spec = process_env
                .iter()
                .rev()
                .find(|(key, _)| key == meerschaum_core::team_scope::sandbox::SPEC_VAR)
                .map(|(_, value)| std::path::Path::new(value))
                .ok_or_else(|| std::io::Error::other("The confinement spec is unavailable."))?;
            if let Some(descriptor) = team_descriptor {
                let launch =
                    meerschaum_core::team_scope::source_namespace::Launch::read(descriptor)
                        .map_err(std::io::Error::other)?;
                if spec.parent() != descriptor.parent()
                    || meerschaum_core::team_scope::sandbox::Spec::read(spec)? != launch.sandbox
                {
                    return Err(std::io::Error::other(
                        "The Team launch has another confinement spec.",
                    ));
                }
                opts.cwd = launch.namespace.root;
            }
            if let Some(resolver) = authoritative {
                let generation = resolver
                    .job_generation(&self.daemon_id, &properties)?
                    .ok_or_else(|| {
                        std::io::Error::other("The launch has no sealed lifecycle binding.")
                    })?;
                generation.validate(&self.daemon_id)?;
                if spec.parent() != Some(generation.directory.as_path()) {
                    return Err(std::io::Error::other(
                        "The generation differs from its actual runtime.",
                    ));
                }
                opts.job_generation = Some(generation);
            }
        }
        if api_only {
            opts.cwd = process_env
                .iter()
                .rev()
                .find(|(key, _)| key == "MRSM_ROOT_DIR")
                .map(|(_, value)| PathBuf::from(value))
                .ok_or_else(|| {
                    std::io::Error::other("API execution has no private working directory.")
                })?;
        }
        cmd.args(opts.to_args());
        // A lifecycle owner is selected only by the trusted host resolver. Persisted env or
        // a public job property cannot make an unmarked job select this native exec barrier.
        if opts.lifecycle_owner.is_some() {
            crate::supervisor::seal_native_command(&mut cmd)?;
        }
        if self.ctx.launch_environment.is_some() || self.ctx.launch_resolver.is_some() {
            cmd.env_clear().envs(process_env.iter().cloned());
        }
        let sc = meerschaum_core::static_config::static_config();
        cmd.env_remove(&sc.environment.systemd_stdin_path);
        let worker_env = self.worker_env();
        for (k, v) in &worker_env {
            cmd.env(k, v);
        }
        if api_only || team_descriptor.is_some() {
            // The resolver already supplied the exact sealed launch configuration.
            meerschaum_core::team_scope::sandbox::runtime::sanitize_command(&mut cmd);
            cmd.env(
                meerschaum_core::team_scope::sandbox::runtime::LIFECYCLE_VAR,
                "supervisor",
            );
            return crate::supervisor::spawn_detached(&mut cmd);
        }
        // 5.1: `MRSM_CONFIG` / `MRSM_PATCH` reach the job in owner-only files in its directory
        // (`config_files`). A file that cannot be written leaves the environment as it is.
        // 5.1: a job of an isolated team gets that team's configuration and an allowlisted
        // environment only, or does not start.
        if let Some(changes) = self.team_environment(&process_env, &worker_env)? {
            let mut environment = process_env.clone();
            environment.extend(worker_env.iter().cloned());
            let environment = changes.apply(&environment);
            validate_native_command(&environment, &self.ctx.launcher.program, false)?;
            validate_native_command(&environment, &self.ctx.launcher.supervisor, true)?;
            changes.apply_to(&mut cmd);
            meerschaum_core::team_scope::sandbox::runtime::sanitize_command(&mut cmd);
            cmd.env(
                meerschaum_core::team_scope::sandbox::runtime::LIFECYCLE_VAR,
                "supervisor",
            );
            return crate::supervisor::spawn_detached(&mut cmd);
        }
        let mut launching = process_env;
        launching.extend(worker_env);
        let marked = validate_native_command(&launching, &self.ctx.launcher.program, false)?;
        if marked {
            validate_native_command(&launching, &self.ctx.launcher.supervisor, true)?;
        }
        if let Ok(changes) = crate::config_files::externalize(&self.paths.dir, &launching) {
            changes.apply_to(&mut cmd);
        }
        if marked {
            meerschaum_core::team_scope::sandbox::runtime::sanitize_command(&mut cmd);
            cmd.env(
                meerschaum_core::team_scope::sandbox::runtime::LIFECYCLE_VAR,
                "supervisor",
            );
        }
        crate::supervisor::spawn_detached(&mut cmd)
    }

    /// The environment of a job of an isolated team (5.1,
    /// [`crate::config_files::externalize_team`]): an allowlist of `process_env` (the launching
    /// process's) and `job_env` (the job's own variables, [`Daemon::worker_env`]), applied to a
    /// command started from an empty environment; `None` for any other job. Records the job's
    /// scope for good ([`crate::config_files::TEAM_SCOPE_PROPERTY`]) and reduces its `env`
    /// property to the allowlist, so no later launch (the restart monitor's after a reboot)
    /// brings the server's environment back. `Err` when the team's files cannot be written.
    fn team_environment(
        &mut self,
        process_env: &[(String, String)],
        job_env: &[(String, String)],
    ) -> std::io::Result<Option<crate::config_files::JobEnvironment>> {
        use crate::config_files::{
            TEAM_SCOPE_PROPERTY, externalize_team_with, job_team_scope, may_be_team_job,
            requires_team_execution, strip_team_env,
        };
        let props = self.properties();
        let required = requires_team_execution(&props);
        if !may_be_team_job(&props) {
            if required {
                return Err(std::io::Error::other(
                    "This job runs a team member's command but names no isolated team, so it \
                     does not start.",
                ));
            }
            return Ok(None);
        }
        // The job's own variables win (a registry reads the first of a name).
        let mut launching: Vec<(String, String)> = process_env
            .iter()
            .filter(|(k, _)| !job_env.iter().any(|(j, _)| j == k))
            .cloned()
            .collect();
        launching.extend(job_env.iter().cloned());
        let config = meerschaum_core::Config::new(
            meerschaum_core::config::ConfigOptions::with_env(launching),
        )
        .map_err(std::io::Error::other)?;
        let paths = config.paths();
        let Some((key, scope)) = job_team_scope(&paths.root_dir, &props) else {
            // 5.1: a team member's command never runs with the server's configuration.
            if required {
                return Err(std::io::Error::other(
                    "This job runs a team member's command, but its team's scope is not \
                     recorded (the team is no longer isolated, or the API server has not \
                     recorded it), so it does not start.",
                ));
            }
            return Ok(None);
        };
        let changes = externalize_team_with(
            &self.paths.dir,
            process_env,
            job_env,
            &config,
            &scope,
            required,
        )?;
        let passthrough = meerschaum_core::team_scope::Passthrough::from_config(&config);
        let mut patch = Map::new();
        patch.insert(TEAM_SCOPE_PROPERTY.into(), Value::Str(key));
        self.update_properties(&patch);
        // Replaced, not merged: a merge would keep the names the file still holds.
        let written = match props.get("env").cloned() {
            Some(Value::Map(mut env)) => {
                if strip_team_env(&mut env, &passthrough) {
                    self.replace_property("env", Value::Map(env))
                } else {
                    self.write_properties()
                }
            }
            _ => self.write_properties(),
        };
        if !written.success {
            return Err(std::io::Error::other(written.message));
        }
        Ok(Some(changes))
    }
}

#[cfg(all(test, unix))]
mod team_launch_tests;
