//! Project resolution: a port of `meerschaum/compose/utils/config.py`, `utils/stack.py` and
//! `utils/__init__.py::init` (locating the compose file, reading it with environment
//! substitution, resolving connectors and directories, and the per-project environment).
//!
//! The resolved compose configuration is kept as an ordered [`Map`] with the same keys, values
//! and key order as Python's `compose_config` dictionary (paths are stored as POSIX strings,
//! which is how Python serializes its `pathlib.Path` values into `MRSM__COMPOSE_CONFIG`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::env::{EnvDict, ProcessEnv};
use crate::error::{ComposeError, ErrorKind, Messages};
use meerschaum_core::config::{Config, ConfigOptions, GetOptions, paths::resolve_path};
use meerschaum_core::pyfmt::py_str;
use meerschaum_core::value::{Map, Value};

mod cache;
mod directories;
mod environment;
mod overlays;
mod read;

pub use cache::{
    CONFIG_CACHE_FILENAME, config_cache_path, config_has_changed, hash_config, json_sorted_compact,
    read_config_cache, write_config_cache,
};
pub use directories::{
    ensure_dir_keys, ensure_dir_keys_in, ensure_project_name, get_dir_paths, get_project_name,
    replace_config_paths,
};
pub use environment::{env_dict_as_process_env, get_env_dict, get_env_dict_in, json_compact};
pub use read::{
    COMPOSE_KEYS, ReadOptions, ReadResult, infer_compose_file_path, init_env, read_compose_config,
    read_compose_config_in,
};

/// `Path.as_posix()`.
pub fn posix(p: &Path) -> String {
    meerschaum_core::config::paths::posix(p)
}

/// `pathlib.Path(p).resolve()` against an explicit base directory for relative paths.
pub fn resolve_against(base: &Path, p: &Path) -> PathBuf {
    if p.is_absolute() {
        resolve_path(p)
    } else {
        resolve_path(&base.join(p))
    }
}

/// `pathlib.PurePath(name).stem` of a file or directory name.
pub fn py_stem(name: &str) -> String {
    match name.rfind('.') {
        Some(i) if i > 0 && i < name.len() - 1 => name[..i].to_string(),
        _ => name.to_string(),
    }
}

/// Python's `type(x).__name__` for a [`Value`].
pub fn py_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Int(_) => "int",
        Value::Float(_) => "float",
        Value::Str(_) => "str",
        Value::List(_) => "list",
        Value::Map(_) => "dict",
    }
}

/// `meerschaum.utils.misc.items_str(items)` with the default arguments.
pub fn items_str(items: &[String]) -> String {
    let q = "'";
    match items.len() {
        0 => String::new(),
        1 => format!("{q}{}{q}", items[0]),
        2 => format!("{q}{}{q} and {q}{}{q}", items[0], items[1]),
        n => {
            let sep = format!("{q}, {q}");
            let mut out = format!("{q}{}{q}", items[..n - 1].join(&sep));
            out.push(',');
            out.push_str(&format!(" and {q}{}{q}", items[n - 1]));
            out
        }
    }
}

/// The host environment compose runs in: the working directory, the process environment and
/// the host's config registry (used for `MRSM{}` symlinks and `'{type:label}'` references).
#[derive(Debug)]
pub struct Host {
    /// The working directory (Python resolves relative `--file` paths and envyaml's default
    /// `.env` against it).
    pub cwd: PathBuf,
    /// The process environment (`os.environ`) before compose runs.
    pub env: ProcessEnv,
    /// The host config registry.
    pub config: Config,
}

impl Host {
    /// Build the host context. The registry never writes files.
    pub fn new(cwd: impl Into<PathBuf>, env: ProcessEnv) -> Result<Host, ComposeError> {
        let mut opts =
            ConfigOptions::with_env(env.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
        opts.allow_writes = false;
        if let Some(home) = env.get("HOME") {
            opts.home = PathBuf::from(home);
        }
        let config =
            Config::new(opts).map_err(|e| ComposeError::new(ErrorKind::Os, e.to_string()))?;
        Ok(Host {
            cwd: cwd.into(),
            env,
            config,
        })
    }

    /// `get_config(*keys)` on the host registry, forwarding its warnings.
    pub fn get_config(&self, keys: &[&str], msgs: &mut Messages) -> Option<Value> {
        let (valid, value) = self.config.get_with(keys, GetOptions::default());
        for w in self.config.take_warnings() {
            msgs.warn(w);
        }
        valid.then_some(value)
    }

    /// A named path from the host registry (`PLUGINS_RESOURCES_PATH`, `ROOT_DIR_PATH`, ...).
    pub fn path(&self, name: &str) -> PathBuf {
        self.config.paths().path(name)
    }
}

/// The per-process compose state Python keeps in module globals: the config-cache memo
/// (`CONFIG_METADATA`) and whether the obsolete plugin warning was shown.
#[derive(Debug, Clone, Default)]
pub struct Session {
    /// `CONFIG_METADATA`: cache path -> (hash, has_changed).
    pub config_metadata: HashMap<String, (String, bool)>,
    /// `_warned_about_plugin`.
    pub warned_about_plugin: bool,
}

/// A loaded compose project.
#[derive(Debug, Clone)]
pub struct Project {
    /// The resolved compose configuration (`compose_config`).
    pub config: Map,
    /// The compose file.
    pub file: PathBuf,
    /// The process environment after loading `.env` and blanking undefined variables (the
    /// `os.environ` that Python's subactions see before the project environment is applied).
    pub process_env: ProcessEnv,
    /// The compose file's YAML document as parsed (after substitution, including unknown keys),
    /// for the model and the lint.
    pub document: Map,
    /// References that could not be resolved while reading the file (host connector references
    /// `'{type:label}'` and `MRSM{...}` symlinks): the lint reports each one and `up` / `run` /
    /// `sync` refuse to start on a missing connector.
    pub unresolved: Vec<UnresolvedRef>,
    /// The root compose file of the tree this project runs in (`None` for a project that runs
    /// alone). Jobs started from a root carry it as the `MRSM__COMPOSE_ROOT` label.
    pub compose_root: Option<PathBuf>,
    /// A suffix for the config cache file of an included project (several projects share one
    /// root directory), `None` for the root project.
    pub cache_suffix: Option<String>,
    /// Pipes an ancestor project defines (the ancestor's entry wins): `(connector, metric,
    /// location, instance)` keys this project must not define.
    pub excluded_pipes: Vec<PipeKey>,
}

/// The keys that identify a pipe in a project tree: connector, metric, location and instance.
pub type PipeKey = (String, String, Option<String>, String);

/// A reference in the compose file that does not resolve on this host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedRef {
    /// `connector` (a `'{type:label}'` host reference) or `symlink` (`MRSM{a:b}`).
    pub kind: &'static str,
    /// What is referenced (`mqtt:x`, `meerschaum:foo:bar`).
    pub name: String,
    /// Where it is referenced (`config.meerschaum.connectors.mqtt.y`).
    pub location: String,
}

/// The label compose stamps on the jobs it starts from a root compose file.
pub const COMPOSE_ROOT_VAR: &str = "MRSM__COMPOSE_ROOT";

/// The default compose file names (`DEFAULT_COMPOSE_FILE_CANDIDATES`).
pub const DEFAULT_COMPOSE_FILE_CANDIDATES: &[&str] = &["mrsm-compose.yaml", "mrsm-compose.yml"];

impl Project {
    /// The project root directory (`compose_config['root_dir']`).
    pub fn root_dir(&self) -> PathBuf {
        PathBuf::from(self.config.get("root_dir").map(py_str).unwrap_or_default())
    }

    /// The plugins directories (`compose_config['plugins_dir']`).
    pub fn plugins_dirs(&self) -> Vec<PathBuf> {
        match self.config.get("plugins_dir") {
            Some(Value::List(items)) => items.iter().map(|v| PathBuf::from(py_str(v))).collect(),
            _ => Vec::new(),
        }
    }

    /// `get_project_name(compose_config)` as a string.
    pub fn project_name(&self) -> String {
        self.config
            .get("project_name")
            .map(py_str)
            .unwrap_or_default()
    }

    /// `get_env_dict(compose_config)`, plus the `MRSM__COMPOSE_ROOT` label when the project runs
    /// in a tree.
    pub fn env_dict(&self) -> Result<EnvDict, ComposeError> {
        get_env_dict_in(
            &self.config,
            &self.process_env,
            self.compose_root.as_deref(),
        )
    }

    /// The project's `config:` block (`compose_config.get('config', {})`).
    pub fn config_block(&self) -> Map {
        match self.config.get("config") {
            Some(Value::Map(m)) => m.clone(),
            _ => Map::new(),
        }
    }
}

/// `meerschaum.compose.utils.init(file, env_file, isolated)` without `init_root` (see
/// `subactions::init_root`): locate, load and resolve the project.
pub fn load_project(
    host: &Host,
    file: Option<&Path>,
    env_file: Option<&Path>,
    isolated: bool,
    msgs: &mut Messages,
) -> Result<Project, ComposeError> {
    load_project_in(
        host,
        &LoadOptions {
            file,
            env_file,
            isolated,
            ..LoadOptions::default()
        },
        msgs,
    )
}

/// How to load a project (see [`load_project_in`]).
#[derive(Debug, Clone, Default)]
pub struct LoadOptions<'a> {
    /// `--file`.
    pub file: Option<&'a Path>,
    /// `--env-file`.
    pub env_file: Option<&'a Path>,
    /// `--isolated`.
    pub isolated: bool,
    /// The working directory (default: the host's). An included project resolves its `.env`
    /// from its own directory.
    pub cwd: Option<&'a Path>,
    /// The process environment the file is read under (default: the host's). An included
    /// project is read under the including project's environment, so the root's variables win.
    pub env: Option<&'a ProcessEnv>,
    /// The root directory an included project without a `root_dir` uses.
    pub inherit_root: Option<&'a Path>,
}

/// [`load_project`] with [`LoadOptions`].
pub fn load_project_in(
    host: &Host,
    opts: &LoadOptions<'_>,
    msgs: &mut Messages,
) -> Result<Project, ComposeError> {
    let cwd = opts.cwd.unwrap_or(&host.cwd);
    let Some(compose_file) = infer_compose_file_path(opts.file, cwd, msgs) else {
        return Err(ComposeError::new(
            ErrorKind::FileNotFound,
            "No compose file could be found.\n    \
             Create a file mrsm-compose.yaml or specify a path with `--file`.",
        ));
    };
    let mut process_env = opts.env.cloned().unwrap_or_else(|| host.env.clone());
    init_env(&compose_file, opts.env_file, &mut process_env, msgs);
    let read = read_compose_config_in(
        host,
        &ReadOptions {
            cwd,
            compose_file: &compose_file,
            env_file: opts.env_file,
            isolated: opts.isolated,
            inherit_root: opts.inherit_root,
        },
        &mut process_env,
        msgs,
    )?;
    Ok(Project {
        config: read.config,
        file: compose_file,
        process_env,
        document: read.document,
        unresolved: read.unresolved,
        compose_root: None,
        cache_suffix: None,
        excluded_pipes: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn items_str_matches_python() {
        let v = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(items_str(&v(&["a"])), "'a'");
        assert_eq!(items_str(&v(&["a", "b"])), "'a' and 'b'");
        assert_eq!(items_str(&v(&["a", "b", "c"])), "'a', 'b', and 'c'");
    }

    #[test]
    fn stems_like_pathlib() {
        assert_eq!(py_stem("my.project"), "my");
        assert_eq!(py_stem(".hidden"), ".hidden");
        assert_eq!(py_stem("plain"), "plain");
    }
}
