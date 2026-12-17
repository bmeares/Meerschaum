//! Retire persisted SQL connection-pool defaults.
//!
//! Every root writes the full default `system.connectors.sql.create_engine` mapping to its
//! `system` file, so a root created before the pool defaults shrank keeps the old ones forever.
//! [`migrate_sql_pool_defaults`] rewrites them to the current defaults when all three still hold
//! the old ones. Removing them would not do: Python then falls back to CPU-count-sized pools.

use std::path::{Path, PathBuf};

use super::backup::backup_file_to_dir;
use super::dataframe::PinLock;
use super::lossless::{ConfigValue, json_loads};
use super::migrate_v4::{backups_dir, keyfile, parse_config, serialize_config};
use super::paths::posix;
use super::{ConfigState, write_file_atomically};

/// The `create_engine` pool values earlier releases wrote to every root.
pub const OLD_POOL_DEFAULTS: [(&str, i64); 3] = [
    ("pool_size", 8),
    ("max_overflow", 12),
    ("pool_recycle", 3600),
];

const CREATE_ENGINE_PATH: [&str; 3] = ["connectors", "sql", "create_engine"];

fn create_engine_mut(root: &mut ConfigValue) -> Option<&mut ConfigValue> {
    CREATE_ENGINE_PATH
        .iter()
        .try_fold(root, |node, key| node.as_map_mut()?.get_mut(*key))
}

/// The current defaults of the [`OLD_POOL_DEFAULTS`] keys, from the embedded default config.
fn current_pool_defaults() -> Option<Vec<(&'static str, ConfigValue)>> {
    let mut defaults = json_loads(super::DEFAULT_CONFIG_JSON).ok()?;
    let system = defaults.as_map_mut()?.get_mut("system")?;
    let engine = create_engine_mut(system)?.as_map()?;
    OLD_POOL_DEFAULTS
        .iter()
        .map(|(key, _)| Some((*key, engine.get(*key)?.clone())))
        .collect()
}

/// Rewrite `pool_size: 8`, `max_overflow: 12` and `pool_recycle: 3600` in the
/// `system.{yaml,yml,json}` file of `config_dir` to the current defaults when all three hold
/// those values (a backup is written first). Returns the notice to show when the file was
/// changed or could not be. Idempotent: the rewritten values no longer match. A file this
/// process cannot write, or a lock held elsewhere, skips the migration quietly (a later run
/// with access retries it).
pub fn migrate_sql_pool_defaults(config_dir: &Path, backups_root: Option<&Path>) -> Option<String> {
    let path = keyfile(config_dir, "system")?;
    let json = path.extension().is_some_and(|ext| ext == "json");
    let is_old = |root: &mut ConfigValue| {
        create_engine_mut(root)
            .and_then(|engine| engine.as_map())
            .is_some_and(|engine| {
                OLD_POOL_DEFAULTS.iter().all(|(key, value)| {
                    matches!(engine.get(*key), Some(ConfigValue::Int(found)) if found == value)
                })
            })
    };
    let read = || {
        let text = std::fs::read_to_string(&path).ok()?;
        parse_config(&text, &path, json)
    };
    if !is_old(&mut read()?) {
        return None;
    }
    if let Err(error) = std::fs::OpenOptions::new().write(true).open(&path) {
        tracing::debug!("Not migrating the SQL pool defaults of {path:?}: {error}");
        return None;
    }
    let lock = PinLock::acquire(config_dir);
    if !lock.held() {
        tracing::debug!("Not migrating the SQL pool defaults of {path:?}: the lock is busy.");
        return None;
    }
    // Another process may have migrated the file while this one waited for the lock.
    let mut root = read()?;
    if !is_old(&mut root) {
        return None;
    }
    let current = current_pool_defaults()?;
    if let Some(engine) = create_engine_mut(&mut root).and_then(ConfigValue::as_map_mut) {
        for (key, value) in current {
            engine.insert(key.to_string(), value);
        }
    }
    let shown = posix(&path);
    let failed = |error: String| {
        Some(format!(
            "{shown} keeps the earlier SQL pool defaults (pool_size 8, max_overflow 12, \
             pool_recycle 3600) and could not be updated ({error}): set \
             `connectors:sql:create_engine` to pool_size 2, max_overflow 18, pool_recycle 900."
        ))
    };
    let Some(new_text) = serialize_config(&root, &path, json) else {
        return failed("failed to serialize the updated config".into());
    };
    let backups = backups_dir(config_dir, backups_root, "system");
    let backup = match backup_file_to_dir(&path, &backups, ConfigState::max_backups_per_key()) {
        Ok((backup, _)) => backup,
        Err(e) => return failed(format!("could not create a backup: {e}")),
    };
    if let Err(e) = write_file_atomically(&path, new_text.as_bytes()) {
        return failed(e.to_string());
    }
    Some(format!(
        "Replaced the earlier SQL pool defaults (pool_size 8, max_overflow 12, pool_recycle 3600) \
         in {shown} with the current ones (backup: {}).",
        posix(&backup)
    ))
}

/// [`migrate_sql_pool_defaults`] for the config directory the process environment names.
pub fn migrate_process_pool_defaults() -> Option<String> {
    let (config_dir, backups): (PathBuf, PathBuf) = super::dataframe::process_config_dirs()?;
    migrate_sql_pool_defaults(&config_dir, Some(&backups))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "mrsm-migrate-pool-test-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        (root, config_dir)
    }

    const OLD_SYSTEM_JSON: &str = r#"{
  "connectors": {
    "sql": {
      "create_engine": {
        "method": "multi",
        "pool_size": 8,
        "max_overflow": 12,
        "pool_recycle": 3600,
        "connect_args": {}
      }
    }
  },
  "api": {
    "port": 8000
  }
}"#;

    #[test]
    fn old_pool_defaults_are_backed_up_and_replaced_once() {
        let (root, config_dir) = root("json");
        let path = config_dir.join("system.json");
        std::fs::write(&path, OLD_SYSTEM_JSON).unwrap();

        let notice = migrate_sql_pool_defaults(&config_dir, None).expect("migrated");
        assert!(notice.contains("backup:"), "{notice}");
        let updated: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(
            updated["connectors"]["sql"]["create_engine"],
            serde_json::json!({
                "method": "multi",
                "pool_size": 2,
                "max_overflow": 18,
                "pool_recycle": 900,
                "connect_args": {}
            })
        );
        assert_eq!(updated["api"]["port"], 8000);

        let backups = root.join(".internal").join("config_backups").join("system");
        let backup = std::fs::read_dir(&backups)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(backup.path()).unwrap(),
            OLD_SYSTEM_JSON
        );

        assert_eq!(migrate_sql_pool_defaults(&config_dir, None), None);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn chosen_pool_settings_are_kept() {
        let (root, config_dir) = root("chosen");
        for text in [
            OLD_SYSTEM_JSON.replace("\"pool_size\": 8", "\"pool_size\": 16"),
            OLD_SYSTEM_JSON.replace("\"pool_recycle\": 3600,", ""),
            "connectors:\n  sql:\n    create_engine:\n      pool_size: 2\n".to_string(),
        ] {
            let name = if text.starts_with('{') {
                "system.json"
            } else {
                "system.yaml"
            };
            let path = config_dir.join(name);
            std::fs::write(&path, &text).unwrap();
            assert_eq!(migrate_sql_pool_defaults(&config_dir, None), None, "{text}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
            std::fs::remove_file(&path).unwrap();
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_file_is_skipped_quietly() {
        use std::os::unix::fs::PermissionsExt;
        let (root, config_dir) = root("read_only");
        let path = config_dir.join("system.json");
        std::fs::write(&path, OLD_SYSTEM_JSON).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
        if std::fs::OpenOptions::new().write(true).open(&path).is_err() {
            assert_eq!(migrate_sql_pool_defaults(&config_dir, None), None);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), OLD_SYSTEM_JSON);
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_busy_lock_skips_the_migration() {
        let (root, config_dir) = root("busy");
        let path = config_dir.join("system.json");
        std::fs::write(&path, OLD_SYSTEM_JSON).unwrap();
        let held = PinLock::acquire(&config_dir);
        assert!(held.held());
        let other = std::thread::spawn({
            let config_dir = config_dir.clone();
            move || migrate_sql_pool_defaults(&config_dir, None)
        });
        assert_eq!(other.join().unwrap(), None);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), OLD_SYSTEM_JSON);
        drop(held);
        assert!(migrate_sql_pool_defaults(&config_dir, None).is_some());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn yaml_keeps_its_other_keys() {
        let (root, config_dir) = root("yaml");
        let path = config_dir.join("system.yaml");
        std::fs::write(
            &path,
            "connectors:\n  sql:\n    create_engine:\n      method: multi\n      pool_size: 8\n      \
             max_overflow: 12\n      pool_recycle: 3600\n",
        )
        .unwrap();
        assert!(migrate_sql_pool_defaults(&config_dir, None).is_some());
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("method: multi"), "{text}");
        assert!(text.contains("pool_size: 2"), "{text}");
        assert!(text.contains("pool_recycle: 900"), "{text}");
        std::fs::remove_dir_all(&root).unwrap();
    }
}
