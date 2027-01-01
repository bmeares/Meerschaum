//! Discover plugin trees, fingerprint their Python sources and identify stale manifest entries.

use super::{MANIFEST_SCHEMA_VERSION, Manifest, PluginManifest};
use indexmap::IndexMap;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// A plugin source tree: a module file (`foo.py`) or a package directory (`foo/`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginSource {
    /// The plugin name.
    pub name: String,
    /// The file or directory.
    pub path: PathBuf,
}

/// The plugins found in `plugins_dirs`, in v4's discovery order (directories in order, entries
/// sorted by name; the first directory providing a name wins). `__init__.py`, hidden entries,
/// `__pycache__` and non-Python files are skipped.
pub fn discover_plugins(plugins_dirs: &[PathBuf]) -> Vec<PluginSource> {
    let mut out: Vec<PluginSource> = Vec::new();
    for dir in plugins_dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut entries: Vec<_> = entries.flatten().map(|e| e.path()).collect();
        entries.sort();
        for path in entries {
            let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if file_name.starts_with('.') || file_name.starts_with('_') {
                continue;
            }
            let name = if path.is_dir() {
                if !path.join("__init__.py").exists() {
                    continue;
                }
                file_name.to_string()
            } else if let Some(stem) = file_name.strip_suffix(".py") {
                stem.to_string()
            } else {
                continue;
            };
            if out.iter().any(|p| p.name == name) {
                continue;
            }
            out.push(PluginSource { name, path });
        }
    }
    out
}

fn hash_tree(hasher: &mut Sha256, root: &Path, path: &Path) {
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    let rel = path
        .strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/");
    if meta.is_dir() {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name == "__pycache__" || (name.starts_with('.') && path != root) {
            return;
        }
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        let mut children: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
        children.sort();
        for child in children {
            hash_tree(hasher, root, &child);
        }
        return;
    }
    // Only Python sources: data files written into a plugin's tree must not invalidate it.
    if path.extension().and_then(|e| e.to_str()) != Some("py") {
        return;
    }
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    hasher.update(rel.as_bytes());
    hasher.update([0]);
    hasher.update(meta.len().to_le_bytes());
    hasher.update(mtime.to_le_bytes());
}

/// The fingerprint of one plugin's source tree: SHA-256 over every file's relative path, size
/// and modification time (`__pycache__` and `.pyc` files excluded).
pub fn plugin_fingerprint(source: &PluginSource) -> String {
    let mut hasher = Sha256::new();
    hasher.update(source.name.as_bytes());
    hasher.update([0]);
    let root = if source.path.is_dir() {
        source.path.clone()
    } else {
        source
            .path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default()
    };
    hash_tree(&mut hasher, &root, &source.path);
    hex::encode(hasher.finalize())
}

/// The combined fingerprint of every plugin in `plugins_dirs`, plus each plugin's own.
pub fn fingerprint(plugins_dirs: &[PathBuf]) -> (String, IndexMap<String, String>) {
    fingerprint_sources(&discover_plugins(plugins_dirs))
}

/// The combined fingerprint of `sources`, plus each plugin's own.
pub fn fingerprint_sources(sources: &[PluginSource]) -> (String, IndexMap<String, String>) {
    let mut per_plugin = IndexMap::new();
    let mut hasher = Sha256::new();
    hasher.update(MANIFEST_SCHEMA_VERSION.to_le_bytes());
    for source in sources {
        let fp = plugin_fingerprint(source);
        hasher.update(source.name.as_bytes());
        hasher.update([0]);
        hasher.update(fp.as_bytes());
        per_plugin.insert(source.name.clone(), fp);
    }
    (hex::encode(hasher.finalize()), per_plugin)
}

/// The plugins a manifest tracks: everything [`discover_plugins`] finds in `plugins_dirs`, then
/// every plugin of `listed` that discovery did not find but that has a `path` (entry-point
/// plugins). A package's `__init__.py` stands for its directory.
pub(super) fn tracked_sources(
    plugins_dirs: &[PathBuf],
    listed: &IndexMap<String, PluginManifest>,
) -> Vec<PluginSource> {
    let mut sources = discover_plugins(plugins_dirs);
    for (name, info) in listed {
        if sources.iter().any(|s| &s.name == name) {
            continue;
        }
        let Some(path) = info.path.as_deref().filter(|p| !p.is_empty()) else {
            continue;
        };
        let mut path = PathBuf::from(path);
        if path.file_name().is_some_and(|n| n == "__init__.py")
            && let Some(parent) = path.parent()
        {
            path = parent.to_path_buf();
        }
        sources.push(PluginSource {
            name: name.clone(),
            path,
        });
    }
    sources
}

/// Whether a cached manifest is stale for `plugins_dirs`, and the plugins that changed
/// (added, removed or modified). See the module documentation for what is tracked. The
/// entry-point plugins are taken to be the ones the manifest was built with; see
/// [`stale_plugins_for`].
pub fn stale_plugins(manifest: &Manifest, plugins_dirs: &[PathBuf]) -> (bool, Vec<String>) {
    stale_plugins_for(manifest, plugins_dirs, &manifest.entry_point_plugins)
}

/// [`stale_plugins`] for the entry-point plugins `entry_points` the interpreter has now
/// ([`crate::entry_points::plugins`]): a manifest built with another set is stale, and the
/// plugins that appeared or disappeared are reported as changed.
pub fn stale_plugins_for(
    manifest: &Manifest,
    plugins_dirs: &[PathBuf],
    entry_points: &[String],
) -> (bool, Vec<String>) {
    let (mut stale, mut changed) = tracked_staleness(manifest, plugins_dirs);
    let mut built = manifest.entry_point_plugins.clone();
    built.sort();
    let mut now = entry_points.to_vec();
    now.sort();
    if built != now {
        stale = true;
        for name in built.iter().chain(&now) {
            if built.contains(name) != now.contains(name) && !changed.contains(name) {
                changed.push(name.clone());
            }
        }
    }
    (stale, changed)
}

fn tracked_staleness(manifest: &Manifest, plugins_dirs: &[PathBuf]) -> (bool, Vec<String>) {
    let sources = tracked_sources(plugins_dirs, &manifest.plugins);
    let (combined, per_plugin) = fingerprint_sources(&sources);
    let mut changed = Vec::new();
    for (name, fp) in &per_plugin {
        // A discovered plugin Python listed nothing for is covered by the combined fingerprint.
        if let Some(plugin) = manifest.plugins.get(name)
            && plugin.fingerprint.as_ref() != Some(fp)
        {
            changed.push(name.clone());
        }
    }
    for (name, plugin) in &manifest.plugins {
        // Listed with a fingerprint but no longer tracked: its source was removed.
        if !per_plugin.contains_key(name) && plugin.fingerprint.is_some() {
            changed.push(name.clone());
        }
    }
    // A manifest cached before rc15 has no `handles_loop` on its actions: rebuild it once (the
    // host's worker extension writes the field for every action), as a schema bump would.
    let predates_fields = manifest
        .plugins
        .values()
        .flat_map(|p| &p.actions)
        .any(|a| a.handles_loop.is_none());
    let stale = manifest.schema_version != MANIFEST_SCHEMA_VERSION
        || manifest.fingerprint.as_deref() != Some(combined.as_str())
        || predates_fields;
    if stale && changed.is_empty() {
        // Added plugins (listed nowhere yet) and a schema bump have no per-plugin report.
        changed.extend(
            per_plugin
                .keys()
                .filter(|name| !manifest.plugins.contains_key(*name))
                .cloned(),
        );
    }
    (stale, changed)
}

#[cfg(test)]
mod tests {
    use super::super::ActionManifest;
    use super::super::tests::{listed, stamped};
    use super::*;
    #[test]
    fn a_different_entry_point_set_is_stale() {
        let plugins = tempfile::tempdir().unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        let (combined, _) = fingerprint(&dirs);
        let mut manifest = Manifest {
            schema_version: MANIFEST_SCHEMA_VERSION,
            fingerprint: Some(combined),
            ..Default::default()
        };
        let none: Vec<String> = Vec::new();
        let one = vec!["w17bhello".to_string()];
        assert_eq!(stale_plugins_for(&manifest, &dirs, &none), (false, vec![]));
        // Installed after the manifest was built.
        assert_eq!(
            stale_plugins_for(&manifest, &dirs, &one),
            (true, vec!["w17bhello".to_string()])
        );
        // Built with it: fresh, whatever order the probe lists them in.
        manifest.entry_point_plugins = vec!["w17bhello".into(), "w17bzed".into()];
        let two = vec!["w17bzed".to_string(), "w17bhello".to_string()];
        assert_eq!(stale_plugins_for(&manifest, &dirs, &two), (false, vec![]));
        // Uninstalled since.
        assert_eq!(
            stale_plugins_for(&manifest, &dirs, &one),
            (true, vec!["w17bzed".to_string()])
        );
        assert!(stale_plugins_for(&manifest, &dirs, &none).0);
        // `stale_plugins` judges against what the manifest was built with.
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));
    }

    #[test]
    fn a_manifest_cached_before_handles_loop_is_rebuilt_once() {
        let plugins = tempfile::tempdir().unwrap();
        std::fs::create_dir(plugins.path().join("poll")).unwrap();
        std::fs::write(
            plugins.path().join("poll").join("__init__.py"),
            "def poll(loop=False):\n    pass\n",
        )
        .unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        let mut manifest = Manifest {
            schema_version: MANIFEST_SCHEMA_VERSION,
            ..Default::default()
        };
        manifest.plugins.insert(
            "poll".into(),
            PluginManifest {
                name: "poll".into(),
                actions: vec![ActionManifest {
                    name: "poll".into(),
                    ..ActionManifest::default()
                }],
                ..PluginManifest::default()
            },
        );
        let (combined, per_plugin) =
            fingerprint_sources(&tracked_sources(&dirs, &manifest.plugins));
        manifest.fingerprint = Some(combined);
        for (name, plugin) in manifest.plugins.iter_mut() {
            plugin.fingerprint = per_plugin.get(name).cloned();
        }
        // Unchanged plugins, but no `handles_loop` (an rc14 cache): stale, so `--loop` knows
        // whether the action repeats itself.
        assert!(stale_plugins(&manifest, &dirs).0);
        // Rebuilt by this version: fresh again.
        for plugin in manifest.plugins.values_mut() {
            for action in &mut plugin.actions {
                action.handles_loop = Some(true);
            }
        }
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));
        // Older manifests read as before; the field round-trips.
        let json = serde_json::to_value(&manifest.plugins["poll"].actions[0]).unwrap();
        assert_eq!(json["handles_loop"], serde_json::json!(true));
        let legacy: ActionManifest =
            serde_json::from_value(serde_json::json!({"name": "poll"})).unwrap();
        assert_eq!(legacy.handles_loop, None);
    }

    #[test]
    fn fingerprint_tracks_changes() {
        let dir = tempfile::tempdir().unwrap();
        let dirs = vec![dir.path().to_path_buf()];
        std::fs::write(dir.path().join("a.py"), "x = 1\n").unwrap();
        std::fs::create_dir(dir.path().join("b")).unwrap();
        std::fs::write(dir.path().join("b").join("__init__.py"), "").unwrap();
        std::fs::write(dir.path().join("README.md"), "ignored").unwrap();
        let names: Vec<_> = discover_plugins(&dirs)
            .into_iter()
            .map(|p| p.name)
            .collect();
        assert_eq!(names, vec!["a", "b"]);

        let (fp1, per1) = fingerprint(&dirs);
        let (fp2, _) = fingerprint(&dirs);
        assert_eq!(fp1, fp2);

        let mut manifest = Manifest {
            schema_version: MANIFEST_SCHEMA_VERSION,
            fingerprint: Some(fp1.clone()),
            ..Default::default()
        };
        for (name, fp) in &per1 {
            manifest.plugins.insert(
                name.clone(),
                PluginManifest {
                    name: name.clone(),
                    fingerprint: Some(fp.clone()),
                    ..Default::default()
                },
            );
        }
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));

        std::fs::write(dir.path().join("b").join("extra.py"), "y = 2\n").unwrap();
        let (stale, changed) = stale_plugins(&manifest, &dirs);
        assert!(stale);
        assert_eq!(changed, vec!["b"]);

        std::fs::remove_file(dir.path().join("a.py")).unwrap();
        let (_, changed) = stale_plugins(&manifest, &dirs);
        assert_eq!(changed, vec!["b", "a"]);
    }

    /// What [`build_manifest`] does after the worker replied: list `plugins` and stamp them.
    #[test]
    fn manifest_only_plugin_without_a_path_is_never_stale() {
        let plugins = tempfile::tempdir().unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        std::fs::write(plugins.path().join("a.py"), "x = 1\n").unwrap();
        // Python listed an extra plugin (an import error, no path) that discovery cannot see.
        let manifest = stamped(
            &dirs,
            vec![
                listed("a", Some(&plugins.path().join("a.py"))),
                listed("ghost", None),
            ],
        );
        assert_eq!(manifest.plugins["ghost"].fingerprint, None);
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));
    }

    #[test]
    fn manifest_only_plugin_with_a_path_is_tracked() {
        let plugins = tempfile::tempdir().unwrap();
        let site = tempfile::tempdir().unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        std::fs::write(plugins.path().join("a.py"), "x = 1\n").unwrap();
        // An entry-point module next to unrelated files, and an entry-point package.
        let module = site.path().join("eppl.py");
        std::fs::write(&module, "x = 1\n").unwrap();
        std::fs::write(site.path().join("other.py"), "y = 1\n").unwrap();
        let package = site.path().join("epkg");
        std::fs::create_dir(&package).unwrap();
        std::fs::write(package.join("__init__.py"), "").unwrap();
        let manifest = stamped(
            &dirs,
            vec![
                listed("a", Some(&plugins.path().join("a.py"))),
                listed("eppl", Some(&module)),
                listed("epkg", Some(&package.join("__init__.py"))),
            ],
        );
        assert!(manifest.plugins["eppl"].fingerprint.is_some());
        assert!(manifest.plugins["epkg"].fingerprint.is_some());
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));

        // Unrelated files next to the module and data files in the package change nothing.
        std::fs::write(site.path().join("other.py"), "y = 22222\n").unwrap();
        std::fs::write(package.join("cache.json"), "{}").unwrap();
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));

        // Editing the module or any source of the package invalidates it.
        std::fs::write(&module, "x = 12345\n").unwrap();
        assert_eq!(stale_plugins(&manifest, &dirs), (true, vec!["eppl".into()]));
        let manifest = stamped(
            &dirs,
            vec![
                listed("a", Some(&plugins.path().join("a.py"))),
                listed("eppl", Some(&module)),
                listed("epkg", Some(&package.join("__init__.py"))),
            ],
        );
        std::fs::write(package.join("extra.py"), "z = 1\n").unwrap();
        assert_eq!(stale_plugins(&manifest, &dirs), (true, vec!["epkg".into()]));

        // Removing the source is a change too.
        let manifest = stamped(
            &dirs,
            vec![
                listed("a", Some(&plugins.path().join("a.py"))),
                listed("eppl", Some(&module)),
            ],
        );
        std::fs::remove_file(&module).unwrap();
        assert_eq!(stale_plugins(&manifest, &dirs), (true, vec!["eppl".into()]));
    }

    #[test]
    fn discovered_plugin_missing_from_the_manifest_does_not_loop() {
        let plugins = tempfile::tempdir().unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        std::fs::write(plugins.path().join("a.py"), "x = 1\n").unwrap();
        std::fs::write(plugins.path().join("b.py"), "x = 2\n").unwrap();
        // Python listed only `a`: `b` is discovered by Rust but absent from the manifest.
        let manifest = stamped(&dirs, vec![listed("a", Some(&plugins.path().join("a.py")))]);
        assert!(!manifest.plugins.contains_key("b"));
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));

        // Editing the omitted plugin still invalidates the manifest, and the report names it.
        std::fs::write(plugins.path().join("b.py"), "x = 22222\n").unwrap();
        assert_eq!(stale_plugins(&manifest, &dirs), (true, vec!["b".into()]));

        // A plugin added after the build is reported as changed.
        let manifest = stamped(&dirs, vec![listed("a", Some(&plugins.path().join("a.py")))]);
        std::fs::write(plugins.path().join("c.py"), "x = 3\n").unwrap();
        let (stale, changed) = stale_plugins(&manifest, &dirs);
        // Unlisted plugins carry no fingerprint of their own: the report names all of them.
        assert!(stale);
        assert_eq!(changed, vec!["b", "c"]);
    }

    #[test]
    fn schema_version_bump_is_stale() {
        let plugins = tempfile::tempdir().unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        std::fs::write(plugins.path().join("a.py"), "x = 1\n").unwrap();
        let mut manifest = stamped(&dirs, vec![listed("a", Some(&plugins.path().join("a.py")))]);
        assert_eq!(stale_plugins(&manifest, &dirs), (false, vec![]));
        manifest.schema_version = MANIFEST_SCHEMA_VERSION - 1;
        let (stale, changed) = stale_plugins(&manifest, &dirs);
        assert!(stale);
        assert!(changed.is_empty());
    }

    #[test]
    fn data_files_do_not_change_the_fingerprint() {
        let plugins = tempfile::tempdir().unwrap();
        let dirs = vec![plugins.path().to_path_buf()];
        let package = plugins.path().join("pkg");
        std::fs::create_dir(&package).unwrap();
        std::fs::write(package.join("__init__.py"), "").unwrap();
        let before = fingerprint(&dirs);
        std::fs::write(package.join("state.json"), "{\"n\": 1}").unwrap();
        std::fs::write(package.join("state.json"), "{\"n\": 22}").unwrap();
        assert_eq!(fingerprint(&dirs), before);
        std::fs::write(package.join("mod.py"), "").unwrap();
        assert_ne!(fingerprint(&dirs), before);
    }
}
