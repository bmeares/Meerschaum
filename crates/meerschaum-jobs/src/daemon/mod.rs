//! Port of `meerschaum.utils.daemon.Daemon`: the on-disk state of one job and its supervision.

use std::fs;

use meerschaum_core::success::SuccessTuple;
use meerschaum_core::value::{Map, Value};

use crate::config::{DaemonPaths, JobPaths};
use crate::properties::{self, merge_properties};
use crate::startup::{StartKind, StartupPolicy};
use crate::stdin::StdinFile;

mod cleanup;
mod context;
mod control;
mod launch;
mod logs;
mod state;

pub use context::{JobsContext, LaunchEnvironment};
pub(crate) use launch::validate_native_command;

/// The module and function Python daemons run (`target=entry`).
pub const TARGET_MODULE: &str = "meerschaum._internal.entry";
/// See [`TARGET_MODULE`].
pub const TARGET_NAME: &str = "entry";

/// `Daemon.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// `'running'`.
    Running,
    /// `'paused'`.
    Paused,
    /// `'stopped'`.
    Stopped,
}

impl Status {
    /// The Python string.
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Running => "running",
            Status::Paused => "paused",
            Status::Stopped => "stopped",
        }
    }
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Errors constructing a [`Daemon`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DaemonError {
    /// The daemon's properties file does not exist.
    #[error("Daemon '{0}' does not exist. Pass a target to create a new Daemon.")]
    NotFound(String),
}

/// A daemon (the process side of a job) and its directory `jobs/<daemon_id>/`.
#[derive(Debug, Clone)]
pub struct Daemon {
    /// The job's name.
    pub daemon_id: String,
    ctx: JobsContext,
    paths: DaemonPaths,
    /// `_properties`.
    mem: Map,
    target_args: Vec<String>,
    /// Whether `target_args` came from `properties['target']` (Rust-written jobs).
    has_target: bool,
    label: String,
    /// How the next [`Daemon::run`] is classified for the startup gate.
    start_kind: StartKind,
}

impl Daemon {
    /// `Daemon(daemon_id=...)` for an existing daemon (its `properties.json` must exist).
    ///
    /// Python reads the sysargs from `pickle.pkl`; Rust reads `target.args[0]` from the properties
    /// (written by Rust), then a v4 job's `pickle.pkl` (read as data, see [`crate::v4_pickle`]),
    /// then splits the `label` (Python never persists `target`, see [`Daemon::setup`]; jobs v4
    /// created through the API or a container have an empty label).
    pub fn open(daemon_id: &str, ctx: &JobsContext) -> Result<Daemon, DaemonError> {
        let paths = DaemonPaths::new(&ctx.paths, daemon_id);
        let Some(props) = properties::read_properties(&paths.properties) else {
            return Err(DaemonError::NotFound(daemon_id.to_string()));
        };
        let label = props
            .get("label")
            .and_then(Value::as_str)
            .unwrap_or(daemon_id)
            .to_string();
        // An empty persisted command (5.0.0 wrote one when it started a v4 job whose command it
        // could not read) is no command: fall through to the pickle and the label.
        let from_target = sysargs_from_properties(&props).filter(|args| !args.is_empty());
        let has_target = from_target.is_some();
        let target_args = from_target
            .or_else(|| crate::v4_pickle::sysargs_from_file(&paths.pickle))
            .or_else(|| crate::shlex::split(&label).ok())
            .unwrap_or_default();
        Ok(Daemon {
            daemon_id: daemon_id.to_string(),
            ctx: ctx.clone(),
            paths,
            mem: Map::new(),
            target_args,
            has_target,
            label,
            start_kind: StartKind::default(),
        })
    }

    /// `Daemon(target=entry, target_args=[sysargs], daemon_id=..., label=..., properties=...)`.
    pub fn new(
        daemon_id: &str,
        sysargs: Vec<String>,
        label: Option<String>,
        properties: Map,
        ctx: &JobsContext,
    ) -> Daemon {
        let label = label.unwrap_or_else(|| TARGET_NAME.to_string());
        let mut mem = properties;
        mem.insert("label".into(), Value::Str(label.clone()));
        Daemon {
            daemon_id: daemon_id.to_string(),
            ctx: ctx.clone(),
            paths: DaemonPaths::new(&ctx.paths, daemon_id),
            mem,
            target_args: sysargs,
            has_target: true,
            label,
            start_kind: StartKind::default(),
        }
    }

    /// How the next [`Daemon::run`] is classified for the startup gate (default
    /// [`StartKind::Single`]).
    pub fn set_start_kind(&mut self, kind: StartKind) {
        self.start_kind = kind;
    }

    /// The startup gate of a start of `kind` (`None`: ungated): the configured limits patched
    /// with this job's `startup` property.
    pub fn startup_policy(&mut self, kind: StartKind) -> Option<StartupPolicy> {
        let props = self.properties();
        StartupPolicy::resolve(
            &self.ctx.config.startup,
            props.get("startup").and_then(Value::as_map),
            kind,
            &self.ctx.paths.jobs_dir,
        )
    }

    /// The daemon's file layout.
    pub fn paths(&self) -> &DaemonPaths {
        &self.paths
    }

    /// The context (paths, config, launcher).
    pub fn context(&self) -> &JobsContext {
        &self.ctx
    }

    /// `label`.
    pub fn label(&self) -> &str {
        &self.label
    }

    /// `target_args[0]`: the job's sysargs.
    pub fn sysargs(&self) -> &[String] {
        &self.target_args
    }

    /// `properties['target']['args'][0]`, if the properties carry a target (Python-written
    /// properties never do; Python then reads the sysargs from `pickle.pkl`).
    pub fn target_sysargs(&self) -> Option<&[String]> {
        self.has_target.then_some(self.target_args.as_slice())
    }

    /// `hidden`: names starting with `_` or `.`.
    pub fn hidden(&self) -> bool {
        self.daemon_id.starts_with('_') || self.daemon_id.starts_with('.')
    }

    /// `read_properties()`.
    pub fn read_properties(&self) -> Option<Map> {
        properties::read_properties(&self.paths.properties)
    }

    /// The getter `properties`: the file's properties patched with the in-memory ones.
    pub fn properties(&mut self) -> Map {
        let file = self.read_properties();
        self.mem = merge_properties(&self.mem, file.as_ref());
        self.mem.clone()
    }

    /// The in-memory properties only (no `properties.json` merge): what a job which does not
    /// live in this root's `jobs/` directory (an `api:` or `systemd` job) sends to its executor.
    pub fn memory_properties(&self) -> Map {
        self.mem.clone()
    }

    /// Patch the in-memory properties (`self._properties.update(...)`).
    pub fn update_properties(&mut self, patch: &Map) {
        for (k, v) in patch {
            self.mem.insert(k.clone(), v.clone());
        }
    }

    /// Replace the property `key` with `value` (not merged with what `properties.json` holds,
    /// unlike [`Daemon::update_properties`]: a map loses the entries `value` does not have) and
    /// write the properties.
    pub fn replace_property(&mut self, key: &str, value: Value) -> SuccessTuple {
        let mut props = self.properties();
        props.insert(key.to_string(), value.clone());
        self.mem.insert(key.to_string(), value);
        properties::write_properties(&self.paths.properties, &props)
    }

    /// Pop a key from the in-memory properties.
    pub fn pop_property(&mut self, key: &str) -> Option<Value> {
        self.mem.shift_remove(key)
    }

    /// `write_properties()`.
    pub fn write_properties(&mut self) -> SuccessTuple {
        let props = self.properties();
        properties::write_properties(&self.paths.properties, &props)
    }

    /// `_capture_process_timestamp(key)`: record `process.<key>` and write the properties.
    pub fn capture_process_timestamp(&mut self, key: &str, write: bool) -> SuccessTuple {
        if !matches!(key, "began" | "ended" | "paused" | "stopped" | "launched") {
            return SuccessTuple::fail(format!("Invalid key '{key}'."));
        }
        let mut props = self.properties();
        let process = props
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
        self.mem = props;
        if write {
            return self.write_properties();
        }
        SuccessTuple::success()
    }

    /// The stdin FIFO (`stdin_file`).
    pub fn stdin_file(&self) -> StdinFile {
        StdinFile::new(&self.paths.stdin, Some(self.paths.stdin_block.clone()))
            .with_refresh(self.ctx.config.cli_refresh_seconds.duration())
    }

    /// `_remove_blocking_stdin_file()`.
    pub fn remove_blocking_stdin_file(&self) -> SuccessTuple {
        match fs::remove_file(&self.paths.stdin_block) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => SuccessTuple::fail(e.to_string()),
            _ => SuccessTuple::success(),
        }
    }
}

impl std::fmt::Display for Daemon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.daemon_id)
    }
}

/// `properties['target']['args'][0]` as strings, if present.
pub fn sysargs_from_properties(props: &Map) -> Option<Vec<String>> {
    let args = props.get("target")?.get("args")?.as_list()?;
    let first = args.first()?.as_list()?;
    Some(first.iter().map(|v| v.py_str()).collect())
}

/// `get_daemon_ids()`: the names under `jobs/` which have a `properties.json`, sorted.
pub fn get_daemon_ids(paths: &JobPaths) -> Vec<String> {
    let Ok(entries) = fs::read_dir(&paths.jobs_dir) else {
        return Vec::new();
    };
    let mut ids: Vec<String> = entries
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| paths.jobs_dir.join(n).join("properties.json").exists())
        .collect();
    ids.sort();
    ids
}
