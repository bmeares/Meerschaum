//! Locate compose files, load dotenv and YAML inputs and drive project resolution.

use super::overlays::resolve_overlays;
use super::{
    ComposeError, ErrorKind, Host, Map, Messages, Path, PathBuf, ProcessEnv, UnresolvedRef, Value,
    ensure_dir_keys_in, ensure_project_name, items_str, posix, py_str, replace_config_paths,
    resolve_path,
};
use crate::dotenv;
use crate::envyaml::{EnvYaml, EnvYamlError, EnvYamlOptions};

/// The top-level keys Python keeps from the compose file (`COMPOSE_KEYS`), in order.
pub const COMPOSE_KEYS: &[&str] = &[
    "root_dir",
    "plugins_dir",
    "plugins",
    "sync",
    "config",
    "connectors",
    "instance",
    "environment",
    "project_name",
    "pipes",
    "pipelines",
    "jobs",
    "isolation",
    "daemon",
];

/// The default compose file names (`DEFAULT_COMPOSE_FILE_CANDIDATES`).
pub const DEFAULT_COMPOSE_FILE_CANDIDATES: &[&str] = &["mrsm-compose.yaml", "mrsm-compose.yml"];

/// `infer_compose_file_path(file)`.
pub fn infer_compose_file_path(
    file: Option<&Path>,
    cwd: &Path,
    msgs: &mut Messages,
) -> Option<PathBuf> {
    if let Some(file) = file {
        let abs = if file.is_absolute() {
            file.to_path_buf()
        } else {
            cwd.join(file)
        };
        return abs.exists().then(|| resolve_path(&abs));
    }
    let found: Vec<PathBuf> = DEFAULT_COMPOSE_FILE_CANDIDATES
        .iter()
        .map(|name| resolve_path(&cwd.join(name)))
        .filter(|p| p.exists())
        .collect();
    if found.len() > 1 {
        msgs.warn(format!(
            "Found multiple YAML files. Compose will use this file:\n{}.",
            found[0].display()
        ));
    }
    found.into_iter().next()
}

/// `init_env(compose_file_path, env_file)`: load the project's `.env` (or `env_file`) into the
/// process environment with python-dotenv (existing variables win).
pub fn init_env(
    compose_file: &Path,
    env_file: Option<&Path>,
    env: &mut ProcessEnv,
    msgs: &mut Messages,
) {
    let env_path = env_file.map_or_else(|| PathBuf::from(".env"), Path::to_path_buf);
    let env_path = if env_path.is_absolute() {
        env_path
    } else {
        compose_file
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(env_path)
    };
    if env_path.exists() {
        match std::fs::read_to_string(&env_path) {
            Ok(text) => {
                dotenv::load_into(&text, env);
            }
            Err(e) => msgs.warn(format!("Failed to load '{}':\n{}", env_path.display(), e)),
        }
    }
}

/// The hacky parse of envyaml's `ValueError` message in `read_compose_config`.
fn missing_vars_from_message(message: &str) -> Vec<String> {
    // PARITY: `str(ve).split(' variables ', 1)[-1].split(' are not ', 1)[0]
    //          .replace(' ', '').split(',')` (config.py:110). A "defined several times" error
    // yields garbage names, exactly like Python.
    let after = message
        .split_once(" variables ")
        .map_or(message, |(_, rest)| rest);
    let before = after
        .split_once(" are not ")
        .map_or(after, |(head, _)| head);
    before
        .replace(' ', "")
        .split(',')
        .map(String::from)
        .collect()
}

fn load_envyaml(
    compose_file: &Path,
    env_file: Option<&Path>,
    cwd: &Path,
    process_env: &mut ProcessEnv,
    msgs: &mut Messages,
) -> Result<EnvYaml, ComposeError> {
    let env_file_path = env_file.map(|p| {
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            compose_file
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(p)
        }
    });
    let attempt = |environ: &ProcessEnv| {
        EnvYaml::load(&EnvYamlOptions {
            yaml_file: compose_file,
            env_file: env_file_path.clone(),
            cwd,
            environ,
            strict: true,
        })
    };
    match attempt(process_env) {
        Ok(env) => Ok(env),
        Err(e @ (EnvYamlError::Undefined(_) | EnvYamlError::DefinedSeveralTimes(_))) => {
            let missing_vars = missing_vars_from_message(&e.to_string());
            let singular = missing_vars.len() == 1;
            msgs.warn(format!(
                "{} {} not defined!\n     Using {} empty string{} for {}.",
                items_str(&missing_vars),
                if singular { "is" } else { "are" },
                // PARITY: Python builds "Using  empty strings" (two spaces) in the plural.
                if singular { "an" } else { "" },
                if singular { "" } else { "s" },
                if singular {
                    "this variable"
                } else {
                    "these variables"
                },
            ));
            for var in &missing_vars {
                process_env.insert(var.trim_start_matches('$').to_string(), String::new());
            }
            attempt(process_env).map_err(envyaml_error)
        }
        Err(e) => Err(envyaml_error(e)),
    }
}

fn envyaml_error(e: EnvYamlError) -> ComposeError {
    match e {
        EnvYamlError::Io(m) => ComposeError::new(ErrorKind::FileNotFound, m),
        EnvYamlError::Yaml(m) => ComposeError::new(ErrorKind::Yaml, m),
        other => ComposeError::value(other.to_string()),
    }
}

/// `read_compose_config(compose_file_path, env_file, isolated)`.
///
/// `process_env` is `os.environ` at the call (after [`init_env`]); undefined variables are added
/// to it as empty strings, as Python does.
pub fn read_compose_config(
    host: &Host,
    compose_file: &Path,
    env_file: Option<&Path>,
    isolated: bool,
    process_env: &mut ProcessEnv,
    msgs: &mut Messages,
) -> Result<(Map, Map), ComposeError> {
    let read = read_compose_config_in(
        host,
        &ReadOptions {
            cwd: &host.cwd,
            compose_file,
            env_file,
            isolated,
            inherit_root: None,
        },
        process_env,
        msgs,
    )?;
    Ok((read.config, read.document))
}

/// The inputs of [`read_compose_config_in`].
#[derive(Debug, Clone, Copy)]
pub struct ReadOptions<'a> {
    /// The working directory (envyaml's default `.env` is read from here).
    pub cwd: &'a Path,
    /// The compose file.
    pub compose_file: &'a Path,
    /// `--env-file`.
    pub env_file: Option<&'a Path>,
    /// `--isolated`.
    pub isolated: bool,
    /// An included project without a `root_dir` of its own uses the including project's root.
    pub inherit_root: Option<&'a Path>,
}

/// What reading a compose file produced.
#[derive(Debug, Clone)]
pub struct ReadResult {
    /// The resolved compose configuration.
    pub config: Map,
    /// The parsed document (after substitution).
    pub document: Map,
    /// References that do not resolve on this host.
    pub unresolved: Vec<UnresolvedRef>,
}

/// [`read_compose_config`] with the working directory, the inherited root directory of an
/// included project, and the unresolved references.
pub fn read_compose_config_in(
    host: &Host,
    opts: &ReadOptions<'_>,
    process_env: &mut ProcessEnv,
    msgs: &mut Messages,
) -> Result<ReadResult, ComposeError> {
    let ReadOptions {
        cwd,
        compose_file,
        env_file,
        isolated,
        inherit_root,
    } = *opts;
    let mut unresolved: Vec<UnresolvedRef> = Vec::new();
    let env = load_envyaml(compose_file, env_file, cwd, process_env, msgs)?;
    let document = match &env.document {
        Value::Map(m) => m.clone(),
        _ => Map::new(),
    };

    // PARITY: keys are taken from envyaml's merged configuration, so a lower-case environment
    // variable named like a compose key (e.g. `project_name` in `.env`) fills a missing key.
    let mut cc = Map::new();
    for key in COMPOSE_KEYS {
        if let Some(v) = env.cfg.get(*key) {
            cc.insert(key.to_string(), v.clone());
        }
    }

    resolve_overlays(&mut cc, host, &mut unresolved, msgs)?;

    let isolation = if isolated || cc.get("isolation").and_then(Value::as_str) == Some("subprocess")
    {
        "subprocess"
    } else {
        "config"
    };
    cc.insert("isolation".into(), Value::Str(isolation.into()));
    let daemon = cc.get("daemon").cloned().unwrap_or(Value::Bool(true));
    cc.insert("daemon".into(), daemon);

    cc.insert("__file__".into(), Value::Str(posix(compose_file)));
    ensure_dir_keys_in(&mut cc, host, inherit_root, msgs)?;
    ensure_project_name(&mut cc, msgs)?;

    let root_dir = cc.get("root_dir").map(py_str).unwrap_or_default();
    let mut value = Value::Map(cc);
    replace_config_paths(&mut value, &root_dir, "{MRSM_ROOT_DIR}");
    replace_config_paths(&mut value, &posix(compose_file), "{__file__}");
    let Value::Map(cc) = value else {
        unreachable!("a map stays a map")
    };
    Ok(ReadResult {
        config: cc,
        document,
        unresolved,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_missing_vars_like_python() {
        assert_eq!(
            missing_vars_from_message("Strict mode enabled, variables $A, $B are not defined!"),
            vec!["$A".to_string(), "$B".to_string()]
        );
    }
}
