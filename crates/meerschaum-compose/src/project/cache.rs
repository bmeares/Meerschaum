//! Hash the resolved project configuration and cache change detection on disk and per session.

use super::{Map, PathBuf, Project, Session, Value, posix, resolve_path};
use meerschaum_core::pyfmt::{JsonStyle, json_dumps};
use sha2::{Digest, Sha256};

/// The config cache file name inside the project root.
pub const CONFIG_CACHE_FILENAME: &str = ".compose-cache.pkl";

fn sort_keys(value: &Value) -> Value {
    match value {
        Value::Map(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            Value::Map(
                keys.into_iter()
                    .map(|k| (k.clone(), sort_keys(&m[k])))
                    .collect(),
            )
        }
        Value::List(l) => Value::List(l.iter().map(sort_keys).collect()),
        other => other.clone(),
    }
}

/// `json.dumps(value, sort_keys=True, separators=(',', ':'))`.
pub fn json_sorted_compact(value: &Value) -> String {
    json_dumps(&sort_keys(value), JsonStyle::Compact, true)
}

/// `hash_config(compose_config)`: the SHA-256 of `json.dumps(config, sort_keys=True, default=str)`.
pub fn hash_config(config: &Map) -> String {
    let text = json_dumps(
        &sort_keys(&Value::Map(config.clone())),
        JsonStyle::Default,
        true,
    );
    let digest = Sha256::digest(text.as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// `get_config_cache_path(compose_config)`.
pub fn config_cache_path(project: &Project) -> PathBuf {
    match &project.cache_suffix {
        // Included projects share the root directory: one cache file each.
        Some(suffix) => project.root_dir().join(format!(
            ".compose-cache.{}.pkl",
            suffix.replace(['/', '\\'], "_")
        )),
        None => project.root_dir().join(CONFIG_CACHE_FILENAME),
    }
}

/// `read_config_cache(compose_config)`: the cached hash, if valid.
pub fn read_config_cache(project: &Project) -> Option<String> {
    let text = std::fs::read(config_cache_path(project)).ok()?;
    let text = String::from_utf8(text).ok()?;
    let text = text.trim();
    (text.len() == 64 && text.chars().all(|c| "0123456789abcdef".contains(c)))
        .then(|| text.to_string())
}

/// `write_config_cache(compose_config)`.
pub fn write_config_cache(project: &Project) -> std::io::Result<()> {
    std::fs::write(config_cache_path(project), hash_config(&project.config))
}

/// `config_has_changed(compose_config)`, memoized per process like Python's `CONFIG_METADATA`.
pub fn config_has_changed(project: &Project, session: &mut Session) -> bool {
    let key = posix(&resolve_path(&config_cache_path(project)));
    let hashed = hash_config(&project.config);
    if let Some((h, changed)) = session.config_metadata.get(&key)
        && *h == hashed
    {
        return *changed;
    }
    let changed = read_config_cache(project).as_deref() != Some(hashed.as_str());
    session.config_metadata.insert(key, (hashed, changed));
    changed
}
