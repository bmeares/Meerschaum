//! First-run migration helpers for pre-v5 Meerschaum roots.
//!
//! Meerschaum 4 shipped `pipes.parameters.verify.chunk_minutes: 1440` (1 day) in `pipes.json`
//! / `pipes.yaml`, whereas Meerschaum 5 defaults to `43200` (30 days) so TimescaleDB hypertables
//! and partitioned tables do not accumulate thousands of tiny chunks. On the first v5 run against
//! an upgraded pre-v5 root (the same one-time transition where [`super::dataframe::pin_old_root`]
//! adds `dataframe: pandas` to `meerschaum.{yaml,yml,json}`), [`migrate_pipes_chunk_minutes`]
//! backs up `pipes.{yaml,yml,json}` and removes the persisted `1440` value so v5's default takes
//! effect.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use super::backup::backup_file_to_dir;
use super::lossless::{ConfigValue, json_dumps, json_loads};
use super::paths::{Paths, posix, resolve_path};
use super::{ConfigOptions, ConfigState, FILETYPES, write_file_atomically};
use crate::pyfmt::JsonStyle;
use crate::yaml::dumper::{DumpOptions, dump_node};
use crate::yaml::loader::{LoadOptions, load_text};

/// The default `pipes.parameters.verify.chunk_minutes` value shipped by Meerschaum 4 (1 day).
pub const V4_DEFAULT_CHUNK_MINUTES: i64 = 1440;

/// The default `pipes.parameters.verify.chunk_minutes` value shipped by Meerschaum 5 (30 days).
pub const V5_DEFAULT_CHUNK_MINUTES: i64 = 43200;

/// What [`migrate_pipes_chunk_minutes`] found or did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipesMigrationOutcome {
    /// No `pipes.{yaml,yml,json}` file exists in the config directory.
    NotPresent,
    /// The `pipes` file could not be read or parsed, or is not a mapping.
    Skipped,
    /// `parameters.verify.chunk_minutes` was absent or set to a value other than `1440`.
    Unchanged,
    /// Backed up the file and removed `parameters.verify.chunk_minutes: 1440`.
    Migrated {
        /// Path of the updated `pipes` config file.
        path: PathBuf,
        /// Path of the backup written before updating `path`.
        backup: PathBuf,
        /// One-line notice describing the change and backup path.
        notice: String,
    },
    /// Found `parameters.verify.chunk_minutes: 1440`, but backing up or writing failed.
    Failed {
        /// Path of the `pipes` config file.
        path: PathBuf,
        /// One-line notice describing what failed and what to change manually.
        notice: String,
    },
}

impl PipesMigrationOutcome {
    /// Consume the outcome and return its one-line user notice, if any.
    pub fn into_notice(self) -> Option<String> {
        match self {
            Self::Migrated { notice, .. } | Self::Failed { notice, .. } => Some(notice),
            Self::NotPresent | Self::Skipped | Self::Unchanged => None,
        }
    }
}

/// Choose the `key` keyfile in `config_dir` using the registry's file selection rules.
pub(super) fn keyfile(config_dir: &Path, key: &str) -> Option<PathBuf> {
    let mut names: Vec<String> = FILETYPES
        .iter()
        .map(|ft| format!("{key}.{ft}"))
        .filter(|name| config_dir.join(name).is_file())
        .collect();
    if names.is_empty() {
        return None;
    }
    names.sort();
    let selection = ConfigState::select_filekeys(&names, Some(&[key.to_string()]));
    selection.filekeys.first().map(|name| config_dir.join(name))
}

/// Parse a config file losslessly (`None` when it does not parse).
pub(super) fn parse_config(text: &str, path: &Path, json: bool) -> Option<ConfigValue> {
    if json {
        return json_loads(text).ok();
    }
    load_text(
        text,
        &posix(path),
        false,
        LoadOptions {
            safe: false,
            project: false,
        },
    )
    .ok()
    .map(|node| ConfigValue::from_node(&node))
}

/// Serialize an updated config mapping back to JSON or YAML and verify it round-trips.
pub(super) fn serialize_config(updated: &ConfigValue, path: &Path, json: bool) -> Option<String> {
    let text = if json {
        json_dumps(updated, JsonStyle::Indent(2), true).ok()?
    } else {
        dump_node(
            &updated.to_node(),
            &DumpOptions {
                sort_keys: false,
                ..DumpOptions::default()
            },
        )
        .ok()?
    };
    (parse_config(&text, path, json).as_ref() == Some(updated)).then_some(text)
}

/// Resolve the backup directory for `key` (`<CONFIG_BACKUPS_RESOURCES_PATH>/<key>`, keeping
/// subdirectories out of `config_dir` so `read_config()` never trips over them).
pub(super) fn backups_dir(config_dir: &Path, backups_root: Option<&Path>, key: &str) -> PathBuf {
    if let Some(root) = backups_root {
        return root.join(key);
    }
    if config_dir.file_name() == Some(OsStr::new("config"))
        && let Some(root) = config_dir.parent()
    {
        return root.join(".internal").join("config_backups").join(key);
    }
    let opts = ConfigOptions::from_process();
    let lookup = |key: &str| opts.lookup(key);
    if let Ok(paths) = Paths::from_env_with_writes(
        &lookup,
        &opts.home,
        opts.windows,
        opts.package_root.clone(),
        false,
    ) && resolve_path(&paths.config_dir) == resolve_path(config_dir)
    {
        return paths.path("CONFIG_BACKUPS_RESOURCES_PATH").join(key);
    }
    config_dir
        .join(".internal")
        .join("config_backups")
        .join(key)
}

/// One-line notice when `parameters.verify.chunk_minutes: 1440` was removed.
pub fn migrated_notice(path: &Path, backup: &Path) -> String {
    format!(
        "Removed v4 default `parameters.verify.chunk_minutes: {V4_DEFAULT_CHUNK_MINUTES}` from {} \
         so v5's {V5_DEFAULT_CHUNK_MINUTES}-minute (30-day) default applies (backup: {}).",
        posix(path),
        posix(backup),
    )
}

/// One-line notice when `parameters.verify.chunk_minutes: 1440` could not be migrated.
pub fn failed_notice(path: &Path, error: &str) -> String {
    format!(
        "Found v4 default `parameters.verify.chunk_minutes: {V4_DEFAULT_CHUNK_MINUTES}` in {}, \
         but could not update it ({error}): remove it so v5's {V5_DEFAULT_CHUNK_MINUTES}-minute \
         (30-day) default applies.",
        posix(path),
    )
}

/// Check `pipes.{yaml,yml,json}` in `config_dir` and, if `parameters.verify.chunk_minutes` equals
/// v4's shipped default (`1440`), back it up and remove that key so v5's `43200` default applies.
///
/// Callers must hold the config-directory migration lock and only invoke this during the first v5
/// transition of a pre-v5 root (so an explicit `1440` chosen on v5 is never clobbered).
pub fn migrate_pipes_chunk_minutes(
    config_dir: &Path,
    backups_root: Option<&Path>,
) -> PipesMigrationOutcome {
    let Some(path) = keyfile(config_dir, "pipes") else {
        return PipesMigrationOutcome::NotPresent;
    };
    let json = path.extension().is_some_and(|ext| ext == "json");
    let Ok(bytes) = std::fs::read(&path) else {
        return PipesMigrationOutcome::Skipped;
    };
    let Ok(text) = String::from_utf8(bytes) else {
        return PipesMigrationOutcome::Skipped;
    };
    let Some(mut root) = parse_config(&text, &path, json) else {
        return PipesMigrationOutcome::Skipped;
    };
    let is_v4_default = root
        .as_map()
        .and_then(|m| m.get("parameters"))
        .and_then(ConfigValue::as_map)
        .and_then(|m| m.get("verify"))
        .and_then(ConfigValue::as_map)
        .and_then(|m| m.get("chunk_minutes"))
        .is_some_and(|v| matches!(v, ConfigValue::Int(V4_DEFAULT_CHUNK_MINUTES)));
    if !is_v4_default {
        return PipesMigrationOutcome::Unchanged;
    }

    if let Some(verify) = root
        .as_map_mut()
        .and_then(|m| m.get_mut("parameters"))
        .and_then(ConfigValue::as_map_mut)
        .and_then(|m| m.get_mut("verify"))
        .and_then(ConfigValue::as_map_mut)
    {
        verify.shift_remove("chunk_minutes");
    }

    let Some(new_text) = serialize_config(&root, &path, json) else {
        let notice = failed_notice(&path, "failed to serialize updated config");
        return PipesMigrationOutcome::Failed { path, notice };
    };

    let backups_dir = backups_dir(config_dir, backups_root, "pipes");
    let backup = match backup_file_to_dir(&path, &backups_dir, ConfigState::max_backups_per_key()) {
        Ok((backup_path, _)) => backup_path,
        Err(e) => {
            let notice = failed_notice(&path, &format!("could not create backup: {e}"));
            return PipesMigrationOutcome::Failed { path, notice };
        }
    };

    if let Err(e) = write_file_atomically(&path, new_text.as_bytes()) {
        let notice = failed_notice(&path, &e.to_string());
        return PipesMigrationOutcome::Failed { path, notice };
    }

    let notice = migrated_notice(&path, &backup);
    PipesMigrationOutcome::Migrated {
        path,
        backup,
        notice,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::dataframe::{PinOutcome, pin_old_root};
    use crate::config::{Config, ConfigOptions};

    fn v4_root(name: &str) -> (PathBuf, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "mrsm-migrate-v4-test-{name}-{}-{}",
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

    #[test]
    fn v4_root_with_pipes_json_1440_is_backed_up_and_migrated() {
        let (root, config_dir) = v4_root("json1440");
        std::fs::write(config_dir.join("meerschaum.yaml"), "instance: sql:local\n").unwrap();
        let original_pipes = r#"{
  "parameters": {
    "fetch": {
      "backtrack_minutes": 1440
    },
    "verify": {
      "bound_days": 366,
      "chunk_minutes": 1440
    },
    "custom": "MRSM{meerschaum:instance}"
  },
  "cache": {
    "enabled": true
  }
}"#;
        std::fs::write(config_dir.join("pipes.json"), original_pipes).unwrap();

        let PinOutcome::Pinned { notice } = pin_old_root(&config_dir) else {
            panic!("expected Pinned outcome");
        };
        assert!(notice.contains("dataframe: pandas"), "{notice}");
        assert!(
            notice.contains("parameters.verify.chunk_minutes: 1440"),
            "{notice}"
        );
        assert!(notice.contains("43200"), "{notice}");
        assert!(notice.contains("backup:"), "{notice}");

        // Backup written in `<root>/.internal/config_backups/pipes/<ts>.json` with exact original bytes.
        let backups_dir = root.join(".internal").join("config_backups").join("pipes");
        let backups: Vec<PathBuf> = std::fs::read_dir(&backups_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .collect();
        assert_eq!(backups.len(), 1, "{backups:?}");
        assert_eq!(
            backups[0].extension().and_then(|e| e.to_str()),
            Some("json")
        );
        assert_eq!(
            std::fs::read_to_string(&backups[0]).unwrap(),
            original_pipes
        );

        // Updated `pipes.json` has `chunk_minutes` removed while preserving everything else verbatim.
        let updated_text = std::fs::read_to_string(config_dir.join("pipes.json")).unwrap();
        let updated = json_loads(&updated_text).unwrap();
        let verify = updated
            .get("parameters")
            .and_then(|p| p.get("verify"))
            .and_then(ConfigValue::as_map)
            .unwrap();
        assert!(!verify.contains_key("chunk_minutes"));
        assert_eq!(verify.get("bound_days"), Some(&ConfigValue::Int(366)));
        assert_eq!(
            updated
                .get("parameters")
                .and_then(|p| p.get("fetch"))
                .and_then(|f| f.get("backtrack_minutes")),
            Some(&ConfigValue::Int(1440))
        );
        assert_eq!(
            updated
                .get("parameters")
                .and_then(|p| p.get("custom"))
                .and_then(ConfigValue::as_str),
            Some("MRSM{meerschaum:instance}")
        );

        // The live config registry reads the root cleanly and resolves v5's 43200 default.
        let cfg = Config::new(ConfigOptions::with_env(vec![(
            "MRSM_ROOT_DIR".into(),
            root.to_string_lossy().into_owned(),
        )]))
        .unwrap();
        assert_eq!(
            cfg.get(&["pipes", "parameters", "verify", "chunk_minutes"]),
            Some(crate::Value::Int(V5_DEFAULT_CHUNK_MINUTES))
        );

        // Second run is a no-op.
        assert_eq!(pin_old_root(&config_dir), PinOutcome::Decided);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn v4_root_with_pipes_yaml_1440_is_migrated() {
        let (root, config_dir) = v4_root("yaml1440");
        std::fs::write(config_dir.join("meerschaum.yaml"), "instance: sql:local\n").unwrap();
        let original_pipes =
            "parameters:\n  verify:\n    bound_days: 366\n    chunk_minutes: 1440\n";
        std::fs::write(config_dir.join("pipes.yaml"), original_pipes).unwrap();

        let PinOutcome::Pinned { notice } = pin_old_root(&config_dir) else {
            panic!("expected Pinned outcome");
        };
        assert!(
            notice.contains("parameters.verify.chunk_minutes: 1440"),
            "{notice}"
        );
        let updated_text = std::fs::read_to_string(config_dir.join("pipes.yaml")).unwrap();
        let parsed = parse_config(&updated_text, &config_dir.join("pipes.yaml"), false).unwrap();
        let verify = parsed
            .get("parameters")
            .and_then(|p| p.get("verify"))
            .and_then(ConfigValue::as_map)
            .unwrap();
        assert!(!verify.contains_key("chunk_minutes"));
        assert_eq!(verify.get("bound_days"), Some(&ConfigValue::Int(366)));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn v4_root_with_custom_chunk_minutes_is_untouched() {
        let (root, config_dir) = v4_root("custom60");
        std::fs::write(config_dir.join("meerschaum.yaml"), "instance: sql:local\n").unwrap();
        let original_pipes = r#"{"parameters": {"verify": {"chunk_minutes": 60}}}"#;
        std::fs::write(config_dir.join("pipes.json"), original_pipes).unwrap();

        let PinOutcome::Pinned { notice } = pin_old_root(&config_dir) else {
            panic!("expected Pinned outcome");
        };
        assert!(notice.contains("dataframe: pandas"), "{notice}");
        assert!(!notice.contains("chunk_minutes"), "{notice}");
        assert_eq!(
            std::fs::read_to_string(config_dir.join("pipes.json")).unwrap(),
            original_pipes
        );
        assert!(!root.join(".internal").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn v5_root_with_dataframe_set_keeps_explicit_1440() {
        let (root, config_dir) = v4_root("v5_explicit");
        std::fs::write(
            config_dir.join("meerschaum.yaml"),
            "instance: sql:local\ndataframe: polars\n",
        )
        .unwrap();
        let original_pipes = r#"{"parameters": {"verify": {"chunk_minutes": 1440}}}"#;
        std::fs::write(config_dir.join("pipes.json"), original_pipes).unwrap();

        assert_eq!(pin_old_root(&config_dir), PinOutcome::Decided);
        assert_eq!(
            std::fs::read_to_string(config_dir.join("pipes.json")).unwrap(),
            original_pipes
        );
        assert!(!root.join(".internal").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn read_only_config_dir_produces_graceful_notice() {
        use std::os::unix::fs::PermissionsExt;
        let (root, config_dir) = v4_root("readonly");
        let mrsm_path = config_dir.join("meerschaum.yaml");
        let pipes_path = config_dir.join("pipes.json");
        let original_pipes = r#"{"parameters": {"verify": {"chunk_minutes": 1440}}}"#;
        std::fs::write(&mrsm_path, "instance: sql:local\n").unwrap();
        std::fs::write(&pipes_path, original_pipes).unwrap();
        std::fs::set_permissions(&mrsm_path, std::fs::Permissions::from_mode(0o444)).unwrap();
        std::fs::set_permissions(&pipes_path, std::fs::Permissions::from_mode(0o444)).unwrap();
        std::fs::set_permissions(&config_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o555)).unwrap();

        // Root user bypasses POSIX read-only permissions; check both outcomes cleanly.
        match pin_old_root(&config_dir) {
            PinOutcome::Failed { notice } => {
                assert!(notice.contains("could not be added"), "{notice}");
                assert!(
                    notice.contains("parameters.verify.chunk_minutes: 1440"),
                    "{notice}"
                );
                assert!(notice.contains("could not update"), "{notice}");
                assert_eq!(
                    std::fs::read_to_string(&pipes_path).unwrap(),
                    original_pipes
                );
            }
            PinOutcome::Pinned { .. } => {}
            other => panic!("unexpected outcome: {other:?}"),
        }

        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&config_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&mrsm_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&pipes_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }
}
