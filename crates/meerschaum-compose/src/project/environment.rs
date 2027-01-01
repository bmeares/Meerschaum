//! Build the environment inherited by compose subactions and their jobs.

use super::{
    COMPOSE_ROOT_VAR, ComposeError, EnvDict, Map, Path, PathBuf, ProcessEnv, Value, posix, py_str,
    py_type_name, resolve_against,
};
use super::{Messages, directories::parse_json_paths, get_project_name};
use meerschaum_core::pyfmt::{JsonStyle, json_dumps};
use meerschaum_core::static_config::static_config;

/// `json.dumps(value, separators=(',', ':'))`.
pub fn json_compact(value: &Value) -> String {
    json_dumps(value, JsonStyle::Compact, true)
}

fn resolve_abs(path_str: &str, base: &Path) -> String {
    posix(&resolve_against(base, Path::new(path_str)))
}

/// `get_env_dict(compose_config)`: the environment every subaction runs under.
pub fn get_env_dict(config: &Map, process_env: &ProcessEnv) -> Result<EnvDict, ComposeError> {
    get_env_dict_in(config, process_env, None)
}

/// [`get_env_dict`] for a project that runs in a tree: `compose_root` (the root compose file)
/// is added as the [`COMPOSE_ROOT_VAR`] label the jobs carry.
pub fn get_env_dict_in(
    config: &Map,
    process_env: &ProcessEnv,
    compose_root: Option<&Path>,
) -> Result<EnvDict, ComposeError> {
    let mut env: EnvDict = process_env
        .iter()
        .map(|(k, v)| (k.clone(), Value::Str(v.clone())))
        .collect();

    if cfg!(windows) {
        let app_data = process_env.get("AppData").cloned().unwrap_or_default();
        let home = process_env.get("HOME").cloned().unwrap_or_default();
        let homepath = process_env.get("HOMEPATH").cloned().unwrap_or(home.clone());
        env.insert("AppData".into(), Value::Str(app_data));
        env.insert("HOME".into(), Value::Str(home));
        env.insert("HOMEPATH".into(), Value::Str(homepath));
    }

    if let Some(Value::Str(root)) = config.get("root_dir") {
        env.insert("MRSM_ROOT_DIR".into(), Value::Str(root.clone()));
    }
    match config.get("plugins_dir") {
        Some(Value::List(items)) if !items.is_empty() => {
            env.insert(
                "MRSM_PLUGINS_DIR".into(),
                Value::Str(json_compact(&Value::List(items.clone()))),
            );
        }
        Some(v @ Value::Str(_)) if v.truthy() => {
            env.insert("MRSM_PLUGINS_DIR".into(), v.clone());
        }
        _ => {}
    }

    env.insert(
        "MRSM__COMPOSE_CONFIG".into(),
        Value::Str(json_compact(&Value::Map(config.clone()))),
    );

    let statics = static_config();
    let env_names = statics.get(&["environment"]).and_then(Value::as_map);
    let env_name = |key: &str, default: &str| -> String {
        env_names
            .and_then(|m| m.get(key))
            .and_then(Value::as_str)
            .unwrap_or(default)
            .to_string()
    };
    let mut scratch = Messages::default();
    if let Ok(name) = get_project_name(config, &mut scratch) {
        env.insert(env_name("compose_project", "MRSM__COMPOSE_PROJECT"), name);
    }

    if let Some(cfg) = config.get("config").filter(|v| v.truthy()) {
        env.insert("MRSM_CONFIG".into(), Value::Str(json_compact(cfg)));
        // The block replaces the parent's MRSM_CONFIG, also one read from a file (5.1): the
        // project's processes, which get this environment whole, never see both.
        env.shift_remove(&env_name("config_file", "MRSM_CONFIG_FILE"));
    }

    match config.get("environment") {
        Some(Value::Map(m)) if !m.is_empty() => {
            for (k, v) in m {
                env.insert(k.clone(), v.clone());
            }
        }
        Some(Value::List(l)) if !l.is_empty() => {
            return Err(ComposeError::value(
                "dictionary update sequence element #0 has length 1; 2 is required",
            ));
        }
        _ => {}
    }

    let compose_file = config.get("__file__").map(|v| PathBuf::from(py_str(v)));
    let base_dir = compose_file
        .as_ref()
        .and_then(|f| f.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."));
    for key in ["root", "config_dir", "plugins", "venvs", "work_dir"] {
        let Some(var) = env_names
            .and_then(|m| m.get(key))
            .and_then(Value::as_str)
            .map(String::from)
        else {
            continue;
        };
        let Some(Value::Str(val)) = env.get(&var).cloned() else {
            continue;
        };
        if val.is_empty() {
            continue;
        }
        if val.trim_start().starts_with('[') {
            let Ok(items) = parse_json_paths(&val) else {
                continue;
            };
            let resolved: Vec<Value> = items
                .iter()
                .map(|s| Value::Str(resolve_abs(s, &base_dir)))
                .collect();
            env.insert(var, Value::Str(json_compact(&Value::List(resolved))));
        } else {
            env.insert(var, Value::Str(resolve_abs(&val, &base_dir)));
        }
    }

    if let Some(root) = compose_root {
        env.insert(COMPOSE_ROOT_VAR.into(), Value::Str(posix(root)));
    }

    for v in env.values_mut() {
        if v.is_null() {
            *v = Value::Str(String::new());
        }
    }
    Ok(env)
}

/// Apply an [`EnvDict`] as a process environment (`replace_env(env)`): every value must be a
/// string, as `os.environ` requires.
pub fn env_dict_as_process_env(env: &EnvDict) -> Result<ProcessEnv, ComposeError> {
    let mut out = ProcessEnv::new();
    for (k, v) in env {
        match v {
            Value::Str(s) => {
                out.insert(k.clone(), s.clone());
            }
            other => {
                return Err(ComposeError::type_error(format!(
                    "str expected, not {}",
                    py_type_name(other)
                )));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    /// 5.1: a project's `config:` block replaces the parent's `MRSM_CONFIG_FILE` too, so its
    /// processes never start with both forms set (an error); without a block it is inherited.
    #[test]
    fn a_config_block_replaces_an_inherited_config_file() {
        let process_env: ProcessEnv = [
            (
                "MRSM_CONFIG_FILE".to_string(),
                "/run/mrsm-config.json".to_string(),
            ),
            (
                "MRSM_PATCH_FILE".to_string(),
                "/run/mrsm-patch.json".to_string(),
            ),
        ]
        .into_iter()
        .collect();
        let with_block =
            Value::from_json_str(r#"{"config": {"meerschaum": {"instance": "sql:x"}}}"#)
                .unwrap()
                .to_map();
        let env = get_env_dict(&with_block, &process_env).unwrap();
        assert!(env.contains_key("MRSM_CONFIG"));
        assert!(!env.contains_key("MRSM_CONFIG_FILE"));
        assert!(env.contains_key("MRSM_PATCH_FILE"));
        let env = get_env_dict(&Map::new(), &process_env).unwrap();
        assert!(env.contains_key("MRSM_CONFIG_FILE"));
    }

    #[test]
    fn the_root_label_is_the_static_environment_name() {
        assert_eq!(COMPOSE_ROOT_VAR, static_config().environment.compose_root);
    }
}
