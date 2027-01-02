//! A process-level view of the native plugins in the configured plugin directories: the merged
//! manifest (cached without loading code on a fingerprint hit) and lazily loaded libraries.
//!
//! Plugin directories are trusted exactly as v4's Python plugin directories are: placing a
//! plugin there is consent to run its code. The libraries are loaded on first use only.
use crate::{
    LoadedPlugin, NativeConnector, Result,
    discovery::{self, Candidate},
    error,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// The native plugins found in an ordered list of plugin directories.
pub struct NativePlugins {
    candidates: Vec<Candidate>,
    failures: HashMap<String, String>,
    manifest: Value,
    loaded: Mutex<HashMap<String, Arc<LoadedPlugin>>>,
    directories: Vec<PathBuf>,
    cache: PathBuf,
    policy: crate::source::compiler::CompilerPolicy,
}

impl NativePlugins {
    /// Discover native plugins and read or rebuild the manifest cached at `cache`.
    /// A cache hit loads no code. Directories without native plugins yield an empty set.
    pub fn open(directories: &[PathBuf], cache: &Path) -> Result<Self> {
        Self::open_with_policy(
            directories,
            cache,
            &crate::source::compiler::CompilerPolicy::Ambient,
        )
    }

    /// Open only with the host's explicitly selected compilation policy. The policy is
    /// attached afresh to discovery and is never restored from cached manifest data.
    pub fn open_with_policy(
        directories: &[PathBuf],
        cache: &Path,
        policy: &crate::source::compiler::CompilerPolicy,
    ) -> Result<Self> {
        Self::open_inner(directories, cache, policy, false)
    }

    /// Like [`NativePlugins::open_with_policy`], suppressing stderr warnings (used for background
    /// shell manifest refreshes so warnings never write over an active prompt).
    pub fn open_with_policy_quiet(
        directories: &[PathBuf],
        cache: &Path,
        policy: &crate::source::compiler::CompilerPolicy,
    ) -> Result<Self> {
        Self::open_inner(directories, cache, policy, true)
    }

    fn open_inner(
        directories: &[PathBuf],
        cache: &Path,
        policy: &crate::source::compiler::CompilerPolicy,
        quiet: bool,
    ) -> Result<Self> {
        // Source plugins (Cargo crates) are built here when their library is missing or stale;
        // a current build, and a manifest cache hit, load no code and run no cargo.
        let mut discovery = discovery::discover_report_in_with_policy(
            directories,
            &discovery::build_dir_for_cache(cache),
            policy,
        );
        discovery.build_pending();
        let in_job = std::env::var_os("MRSM_DAEMON_ID").is_some();
        let skipped_message = |item: &discovery::Skipped| {
            if in_job {
                item.job_message()
            } else {
                item.message()
            }
        };
        if !quiet {
            for warning in discovery
                .candidates
                .iter()
                .filter_map(|c| c.warning.as_deref())
            {
                eprintln!("Warning: {warning}");
            }
            for item in &discovery.skipped {
                eprintln!("Warning: {}", skipped_message(item));
            }
        }
        let failures_for = |skipped: &[discovery::Skipped]| {
            skipped
                .iter()
                .filter_map(|s| {
                    let path = &s.directory;
                    let descriptor = std::fs::read_to_string(path.join("plugin.toml"))
                        .ok()
                        .and_then(|text| toml::from_str::<toml::Value>(&text).ok());
                    let name = descriptor
                        .as_ref()
                        .and_then(|v| v.get("name"))
                        .and_then(|v| v.as_str())
                        .or_else(|| path.file_stem()?.to_str())?;
                    Some((name.to_owned(), skipped_message(s)))
                })
                .collect()
        };
        let known = discovery.skipped.len();
        let mut candidates = discovery.candidates.clone();
        if candidates.is_empty() {
            return Ok(Self {
                failures: failures_for(&discovery.skipped),
                ..Self::empty()
            });
        }
        // SAFETY: the configured plugin directories are trusted (see the module documentation).
        // Load-time failures were not visible to the scan; warn about those here.
        let (manifest, load_skipped) =
            unsafe { discovery::manifest_for_in(discovery, directories, cache) }?;
        if !quiet {
            for item in load_skipped.iter().skip(known) {
                eprintln!("Warning: {}", skipped_message(item));
            }
        }
        candidates.retain(|c| manifest["plugins"].get(&c.name).is_some());
        Ok(Self {
            failures: failures_for(&load_skipped),
            candidates,
            manifest,
            loaded: Mutex::new(HashMap::new()),
            directories: directories.to_vec(),
            cache: cache.to_path_buf(),
            policy: policy.clone(),
        })
    }

    /// No native plugins.
    pub fn empty() -> Self {
        Self {
            candidates: Vec::new(),
            failures: HashMap::new(),
            manifest: Value::Null,
            loaded: Mutex::new(HashMap::new()),
            directories: Vec::new(),
            cache: PathBuf::new(),
            policy: crate::source::compiler::CompilerPolicy::Ambient,
        }
    }

    /// Discovery or loading error for a native plugin that could not be selected.
    pub fn failure_for(&self, name: &str) -> Option<&str> {
        self.failures.get(name).map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.candidates.is_empty()
    }

    /// The worker-shaped manifest of the native plugins (`Null` when there are none).
    pub fn manifest(&self) -> &Value {
        &self.manifest
    }

    /// The manifest entry of the plugin `name` (`Null` when unknown).
    pub fn plugin_entry(&self, name: &str) -> &Value {
        &self.manifest["plugins"][name]
    }

    /// The names of the discovered plugins, in discovery order.
    pub fn names(&self) -> Vec<String> {
        self.candidates.iter().map(|c| c.name.clone()).collect()
    }

    pub fn contains(&self, name: &str) -> bool {
        self.candidates.iter().any(|c| c.name == name)
    }

    /// The plugin named `name`, loading its library on first use.
    pub fn plugin(&self, name: &str) -> Result<Arc<LoadedPlugin>> {
        let mut loaded = self
            .loaded
            .lock()
            .map_err(|_| error("plugin table poisoned"))?;
        if let Some(plugin) = loaded.get(name) {
            return Ok(plugin.clone());
        }
        let candidate = self
            .candidates
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| error(format!("unknown native plugin: {name}")))?;
        // SAFETY: trusted plugin directory.
        let plugin = match unsafe { LoadedPlugin::load(&candidate.library) } {
            Ok(plugin) => plugin,
            Err(first) if !candidate.library.is_file() && !self.directories.is_empty() => {
                // Another process may have rotated copies between discovery and first use; rescan once.
                let fresh = discovery::discover_report_in_with_policy(
                    &self.directories,
                    &discovery::build_dir_for_cache(&self.cache),
                    &self.policy,
                );
                let Some(next) = fresh.candidates.into_iter().find(|c| {
                    c.name == name
                        && c.build.is_none()
                        && c.library.is_file()
                        && c.library != candidate.library
                }) else {
                    return Err(first);
                };
                // SAFETY: trusted plugin directory.
                let plugin = unsafe { LoadedPlugin::load(&next.library) }?;
                if plugin.name != next.name || plugin.version != next.version {
                    return Err(error("descriptor and exported metadata differ"));
                }
                plugin
            }
            Err(e) => return Err(e),
        };
        loaded.insert(name.to_owned(), plugin.clone());
        Ok(plugin)
    }

    /// The plugin that declares the connector type `connector_type`.
    pub fn connector_plugin(&self, connector_type: &str) -> Option<String> {
        let plugin = self.manifest["connector_types"][connector_type]["plugin"].as_str()?;
        self.contains(plugin).then(|| plugin.to_owned())
    }

    /// Whether the connector type is a native instance connector.
    pub fn is_instance_type(&self, connector_type: &str) -> bool {
        self.connector_plugin(connector_type).is_some()
            && self.manifest["connector_types"][connector_type]["is_instance"]
                .as_bool()
                .unwrap_or(false)
    }

    /// A connector `<connector_type>:<label>` from a native plugin, if one declares the type.
    pub fn connector(
        &self,
        connector_type: &str,
        label: &str,
        config: Value,
    ) -> Option<Result<NativeConnector>> {
        let name = self.connector_plugin(connector_type)?;
        Some(
            self.plugin(&name)
                .and_then(|plugin| plugin.connector(connector_type, label, config)),
        )
    }

    /// The plugin that declares the executor type `executor_type` (manifest `executor_types`).
    pub fn executor_plugin(&self, executor_type: &str) -> Option<String> {
        let plugin = self.manifest["executor_types"][executor_type]["plugin"].as_str()?;
        self.contains(plugin).then(|| plugin.to_owned())
    }

    /// The executor types the native plugins declare.
    pub fn executor_types(&self) -> Vec<String> {
        self.manifest["executor_types"]
            .as_object()
            .map(|types| {
                types
                    .keys()
                    .filter(|t| self.executor_plugin(t).is_some())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The executor `<executor_type>:<label>` from a native plugin, if one declares the type.
    pub fn executor(
        &self,
        executor_type: &str,
        label: &str,
        config: Value,
    ) -> Option<Result<crate::executor::NativeExecutor>> {
        let name = self.executor_plugin(executor_type)?;
        Some(
            self.plugin(&name)
                .and_then(|plugin| plugin.executor(executor_type, label, config)),
        )
    }

    /// A stream source `plugin:<name>`: a native plugin whose `data_functions` list `subscribe`.
    pub fn stream_source(&self, name: &str) -> Option<Result<NativeConnector>> {
        self.has_data_function(name, "subscribe")
            .then(|| self.plugin(name).map(|plugin| plugin.source(Value::Null)))
    }

    /// The source connector `plugin:<name>` if `name` is a native plugin with a `fetch`.
    pub fn source(&self, name: &str) -> Option<Result<NativeConnector>> {
        if !self.contains(name) {
            return None;
        }
        let functions = self.manifest["plugins"][name]["data_functions"].as_array()?;
        functions
            .iter()
            .any(|f| f == "fetch")
            .then(|| self.plugin(name).map(|plugin| plugin.source(Value::Null)))
    }

    /// Whether `plugin:<name>` is a native plugin declaring the data function `function`.
    pub fn has_data_function(&self, name: &str, function: &str) -> bool {
        self.contains(name)
            && self.manifest["plugins"][name]["data_functions"]
                .as_array()
                .is_some_and(|f| f.iter().any(|f| f == function))
    }

    /// Plugins with the pre or post sync hooks, with the hook names.
    pub fn hooks(&self, post: bool) -> Vec<(String, Vec<String>)> {
        let key = if post {
            "post_sync_hooks"
        } else {
            "pre_sync_hooks"
        };
        self.names()
            .into_iter()
            .filter_map(|name| {
                let names: Vec<String> = self.manifest["plugins"][&name][key]
                    .as_array()?
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();
                (!names.is_empty()).then_some((name, names))
            })
            .collect()
    }
}
