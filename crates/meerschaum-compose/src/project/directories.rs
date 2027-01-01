//! Resolve the project directories, substitute path placeholders and derive the project name.

use super::{
    ComposeError, DEFAULT_COMPOSE_FILE_CANDIDATES, Host, Map, Messages, Path, PathBuf, Value,
    posix, py_str, py_type_name, resolve_against, resolve_path,
};

/// `ensure_dir_keys(compose_config)`.
pub fn ensure_dir_keys(
    config: &mut Map,
    host: &Host,
    msgs: &mut Messages,
) -> Result<(), ComposeError> {
    ensure_dir_keys_in(config, host, None, msgs)
}

/// [`ensure_dir_keys`] where an included project with no `root_dir` (and no `MRSM_ROOT_DIR` in
/// its `environment:`) uses `inherit_root`, the including project's root directory.
pub fn ensure_dir_keys_in(
    config: &mut Map,
    host: &Host,
    inherit_root: Option<&Path>,
    msgs: &mut Messages,
) -> Result<(), ComposeError> {
    let inherits = inherit_root.is_some()
        && !config.contains_key("root_dir")
        && environment_get(config, "MRSM_ROOT_DIR")?.is_none();
    let root = match inherit_root {
        Some(root) if inherits => vec![root.to_path_buf()],
        _ => get_dir_paths(config, "root", host, msgs)?,
    };
    config.insert(
        "root_dir".into(),
        Value::Str(root.first().map(|p| posix(p)).unwrap_or_default()),
    );
    let plugins = get_dir_paths(config, "plugins", host, msgs)?;
    config.insert(
        "plugins_dir".into(),
        Value::List(plugins.iter().map(|p| Value::Str(posix(p))).collect()),
    );
    Ok(())
}

fn environment_get<'a>(config: &'a Map, key: &str) -> Result<Option<&'a Value>, ComposeError> {
    match config.get("environment") {
        None => Ok(None),
        Some(Value::Map(m)) => Ok(m.get(key)),
        Some(other) => Err(ComposeError::attribute(format!(
            "'{}' object has no attribute 'get'",
            py_type_name(other)
        ))),
    }
}

pub(super) fn parse_json_paths(s: &str) -> Result<Vec<String>, ComposeError> {
    let v = Value::from_json_str(s).map_err(|e| ComposeError::value(e.to_string()))?;
    match v {
        Value::List(items) => Ok(items.iter().map(py_str).collect()),
        other => Err(ComposeError::type_error(format!(
            "'{}' object is not iterable",
            py_type_name(&other)
        ))),
    }
}

/// `get_dir_paths(compose_config, dir_name)` for `root` and `plugins`.
pub fn get_dir_paths(
    config: &Map,
    dir_name: &str,
    host: &Host,
    msgs: &mut Messages,
) -> Result<Vec<PathBuf>, ComposeError> {
    let compose_file = config.get("__file__").map(|v| PathBuf::from(py_str(v)));
    let base_dir = compose_file
        .as_ref()
        .and_then(|f| f.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| host.cwd.clone());
    let configured = config.get(&format!("{dir_name}_dir"));
    let env_dir = environment_get(config, &format!("MRSM_{}_DIR", dir_name.to_uppercase()))?;
    let local_dir = compose_file
        .as_ref()
        .and_then(|f| f.parent().map(|p| p.join(dir_name)));

    let mut env_paths = Vec::new();
    if let Some(Value::Str(env_dir)) = env_dir {
        if env_dir.trim_start().starts_with('[') {
            for s in parse_json_paths(env_dir)? {
                env_paths.push(resolve_against(&base_dir, Path::new(&s)));
            }
        } else {
            env_paths.push(resolve_against(&base_dir, Path::new(env_dir)));
        }
    }

    let configured_vals: Vec<Value> = match configured {
        None => Vec::new(),
        Some(Value::List(items)) => items.clone(),
        Some(v) => vec![v.clone()],
    };
    let mut configured_paths: Vec<PathBuf> = Vec::new();
    for val in configured_vals {
        let path = match &val {
            Value::Null => null_dir(dir_name, host, msgs),
            Value::Str(s) if s.is_empty() => null_dir(dir_name, host, msgs),
            Value::Str(s) => resolve_against(&base_dir, Path::new(s)),
            other => {
                return Err(ComposeError::type_error(format!(
                    "argument should be a str or an os.PathLike object where __fspath__ returns a str, not '{}'",
                    py_type_name(other)
                )));
            }
        };
        if !configured_paths.contains(&path) {
            configured_paths.push(path);
        }
    }

    let mut paths = configured_paths;
    if let Some(local) = local_dir {
        paths.push(resolve_path(&local));
    }
    paths.extend(env_paths);

    let mut unique: Vec<PathBuf> = Vec::new();
    for p in paths {
        let real = resolve_path(&p);
        if !unique.contains(&real) {
            unique.push(real);
        }
    }
    let existing = unique.iter().filter(|p| p.exists()).count();
    if existing > 1 && dir_name != "plugins" {
        let path = unique[0].clone();
        msgs.warn(format!(
            "Detected multiple values for {dir_name}_dir.\n   Compose will use '{}' for {dir_name}_dir.",
            path.display()
        ));
        return Ok(vec![path]);
    }
    Ok(unique)
}

fn null_dir(dir_name: &str, host: &Host, msgs: &mut Messages) -> PathBuf {
    if dir_name == "plugins" {
        msgs.info(
            "A null value for `plugins_dir` will include your regular Meerschaum plugins.\n    \
             This will be less isolated than project-specific plugins directories.",
        );
        host.path("PLUGINS_RESOURCES_PATH")
    } else {
        msgs.info("A null value for `root_dir` will use the host Meerschaum root directory.");
        host.path("ROOT_DIR_PATH")
    }
}

/// `replace_config_paths(config, path, pattern)`: replace a pattern in every string.
pub fn replace_config_paths(value: &mut Value, path: &str, pattern: &str) {
    match value {
        Value::Map(m) => m
            .values_mut()
            .for_each(|v| replace_config_paths(v, path, pattern)),
        Value::List(l) => l
            .iter_mut()
            .for_each(|v| replace_config_paths(v, path, pattern)),
        Value::Str(s) if s.contains(pattern) => {
            *s = s.replace(pattern, path);
        }
        _ => {}
    }
}

/// `get_project_name(compose_config)`.
pub fn get_project_name(config: &Map, msgs: &mut Messages) -> Result<Value, ComposeError> {
    if let Some(name) = config.get("project_name").filter(|v| v.truthy()) {
        return Ok(name.clone());
    }
    // PARITY: Python reads a top-level `stack` key here, which `read_compose_config` never
    // keeps (stack.py:17), so this branch only fires for hand-built configs.
    if let Some(name) = config
        .get("stack")
        .and_then(Value::as_map)
        .and_then(|s| s.get("project_name"))
        .filter(|v| v.truthy())
    {
        msgs.warn(format!(
            "Detected a project_name '{}' under 'config:stack:project_name'.\n    \
             Will use this as the project name for this compose file.",
            py_str(name)
        ));
        return Ok(name.clone());
    }
    let Some(file) = config.get("__file__").map(|v| PathBuf::from(py_str(v))) else {
        return Err(ComposeError::value(
            "Could not determine the project name. Is `project_name` set?",
        ));
    };
    // Custom files identify independent projects in a shared directory. Conventional
    // filenames retain directory identity, including dots in the directory's name.
    let filename = file.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let name = if DEFAULT_COMPOSE_FILE_CANDIDATES.contains(&filename) {
        file.parent()
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    } else {
        filename
            .strip_suffix(".yaml")
            .or_else(|| filename.strip_suffix(".yml"))
            .unwrap_or(filename)
            .to_string()
    };
    if name.is_empty() {
        return Err(ComposeError::value(
            "Could not determine the project name. Set `project_name` explicitly.",
        ));
    }
    Ok(Value::Str(name))
}

/// `ensure_project_name(compose_config)`.
pub fn ensure_project_name(config: &mut Map, msgs: &mut Messages) -> Result<(), ComposeError> {
    let name = get_project_name(config, msgs)?;
    config.insert("project_name".into(), name.clone());
    let cfg = config
        .entry("config".to_string())
        .or_insert_with(Value::new_map);
    if let Value::Map(cfg) = cfg {
        let stack = cfg
            .entry("stack".to_string())
            .or_insert_with(Value::new_map);
        if let Value::Map(stack) = stack {
            stack.insert("project_name".into(), name);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn project_defaults_follow_custom_files_and_conventional_directories() {
        for (file, expected) in [
            ("/projects/acme/metrics.yaml", "metrics"),
            ("/projects/acme/analytics.yml", "analytics"),
            ("/projects/acme/metrics.prod.yaml", "metrics.prod"),
            ("/projects/acme/mrsm-compose.yaml", "acme"),
            ("/projects/acme.prod/mrsm-compose.yml", "acme.prod"),
        ] {
            let mut config = Map::new();
            config.insert("__file__".into(), Value::Str(file.into()));
            assert_eq!(
                get_project_name(&config, &mut Messages::default()).unwrap(),
                Value::Str(expected.into()),
                "{file}"
            );
            config.insert("project_name".into(), Value::Str("explicit".into()));
            assert_eq!(
                get_project_name(&config, &mut Messages::default()).unwrap(),
                Value::Str("explicit".into())
            );
        }
    }
}
