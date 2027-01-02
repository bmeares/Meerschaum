//! Ordered multi-directory discovery; native entries take precedence over Python entries.
use crate::{
    LoadedPlugin, Result, error,
    host::validate_manifest,
    source::{
        self, SourceBuild,
        build_dir::BuildDir,
        compiler::{CompilerPolicy, SourceCompiler},
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Candidate {
    pub name: String,
    pub version: String,
    pub directory: PathBuf,
    /// The library to load. For a source plugin this is the file Cargo produces under the
    /// build directory, which does not exist yet while `build` is `Some`.
    pub library: PathBuf,
    /// Names, sizes and mtimes of the plugin tree; for a source plugin the content hash of
    /// the sources (see [`crate::source`]).
    pub fingerprint: String,
    /// The plugin is built from a Cargo crate by Meerschaum.
    #[serde(default)]
    pub source_crate: bool,
    /// Set while the library still has to be built (see [`Discovery::build_pending`]).
    #[serde(default)]
    pub build: Option<SourceBuild>,
    /// A one-line warning for a plugin that still loads (a stale shipped library that could
    /// not be rebuilt); printed by `discover`, `cached_manifest` and `NativePlugins::open`.
    #[serde(default)]
    pub warning: Option<String>,
}
#[derive(Deserialize)]
struct Descriptor {
    name: String,
    version: String,
}
/// Spec naming includes `lib` on Windows too (`lib<name>.dll`).
pub fn library_name(name: &str) -> String {
    format!("lib{name}.{}", std::env::consts::DLL_EXTENSION)
}
/// A plugin directory that was skipped, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    pub directory: PathBuf,
    pub reason: String,
    /// The plugin is a valid source crate that could not be built (no toolchain, failed
    /// build) rather than an invalid plugin.
    pub source_crate: bool,
    /// Fixed reason and log path used in job logs so compiler output is never leaked there.
    pub(crate) job_reason: Option<String>,
}

impl Skipped {
    /// The warning text printed for this plugin.
    pub fn message(&self) -> String {
        self.format_with(&self.reason)
    }

    /// Warning text safe for shared job logs: keeps fixed reasons and the log path, omits compiler output.
    pub fn job_message(&self) -> String {
        self.format_with(self.job_reason.as_deref().unwrap_or(&self.reason))
    }

    /// Message safe for the current process: omits compiler output inside job processes.
    pub fn log_message(&self) -> String {
        if std::env::var_os("MRSM_DAEMON_ID").is_some() {
            self.job_message()
        } else {
            self.message()
        }
    }

    fn format_with(&self, reason: &str) -> String {
        format!(
            "Skipping {}native plugin at '{}': {reason}",
            if self.source_crate { "" } else { "invalid " },
            self.directory.display(),
        )
    }
}

/// The result of scanning the plugin directories: the usable plugins and the ones skipped.
#[derive(Debug, Clone)]
pub struct Discovery {
    pub candidates: Vec<Candidate>,
    pub skipped: Vec<Skipped>,
    ambient: bool,
    build_dir: Option<PathBuf>,
}

impl Default for Discovery {
    fn default() -> Self {
        Self {
            candidates: Vec::new(),
            skipped: Vec::new(),
            ambient: true,
            build_dir: None,
        }
    }
}

fn warn_candidates(candidates: &[Candidate]) {
    for warning in candidates.iter().filter_map(|c| c.warning.as_deref()) {
        eprintln!("Warning: {warning}");
    }
}

fn warn_skipped(skipped: &[Skipped]) {
    for item in skipped {
        eprintln!("Warning: {}", item.log_message());
    }
}

struct Skip {
    reason: String,
    source_crate: bool,
    job_reason: Option<String>,
    log: Option<PathBuf>,
}

impl Skip {
    fn invalid(e: impl std::fmt::Display) -> Skip {
        Skip {
            reason: e.to_string(),
            source_crate: false,
            job_reason: None,
            log: None,
        }
    }
    fn invalid_for_job(e: impl std::fmt::Display, job_reason: &str) -> Skip {
        Skip {
            reason: e.to_string(),
            source_crate: false,
            job_reason: Some(job_reason.to_owned()),
            log: None,
        }
    }
    fn source(reason: String) -> Skip {
        Skip {
            reason,
            source_crate: true,
            job_reason: None,
            log: None,
        }
    }
}

fn job_failure_reason(log: Option<&Path>) -> String {
    log.map_or_else(
        || "the current build failed.".into(),
        |path| {
            format!(
                "the current build failed. Compiler output: {}",
                path.display()
            )
        },
    )
}

/// Where source plugins are built: explicit, or `<root>/cache/native_build` of the process
/// environment's Meerschaum root (resolved by `meerschaum-core`, only when a source plugin
/// needs it).
struct BuildRoot<'a> {
    directory: Option<&'a Path>,
    policy: &'a CompilerPolicy,
    verify: bool,
}

impl BuildRoot<'_> {
    fn resolve(&self) -> Result<PathBuf> {
        let root = if let Some(path) = self.directory {
            path.to_path_buf()
        } else {
            let lookup = |key: &str| std::env::var(key).ok();
            let home = ["HOME", "USERPROFILE"]
                .iter()
                .find_map(std::env::var_os)
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/"));
            let paths =
                meerschaum_core::config::Paths::from_env(&lookup, &home, cfg!(windows), None)
                    .map_err(error)?;
            paths.root_dir.join("cache").join(source::BUILD_DIR_NAME)
        };
        self.policy.build_root(&root).map_err(error)
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn read_descriptor(directory: &Path) -> std::result::Result<Descriptor, Skip> {
    let text = std::fs::read_to_string(directory.join("plugin.toml"))
        .map_err(|e| Skip::invalid_for_job(e, "could not read 'plugin.toml'"))?;
    let desc: Descriptor = toml::from_str(&text)
        .map_err(|e| Skip::invalid_for_job(e, "could not read 'plugin.toml'"))?;
    if !valid_name(&desc.name) || desc.version.is_empty() {
        return Err(Skip::invalid("invalid native plugin descriptor"));
    }
    Ok(desc)
}

fn read_candidate(
    directory: &Path,
    seen: &HashMap<String, PathBuf>,
    build_root: &BuildRoot<'_>,
) -> std::result::Result<Option<Candidate>, Skip> {
    if directory.is_file() && directory.extension().is_some_and(|ext| ext == "rs") {
        let name = directory.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if !valid_name(name) {
            return Err(Skip::invalid("invalid Rust plugin filename"));
        }
        if let Some(first) = seen.get(name) {
            return Err(Skip::invalid(format!(
                "duplicate native plugin '{}'; selected {}",
                name,
                first.display()
            )));
        }
        return source_or_single_candidate(directory, name, build_root);
    }
    let descriptor = directory.join("plugin.toml");
    if !descriptor.is_file() {
        return Ok(None);
    }
    if build_root.policy.is_confined() {
        return Err(Skip::source(
            "Confined native packages are unsupported by the pinned single-file compiler.".into(),
        ));
    }
    let desc = match read_descriptor(directory) {
        Ok(desc) => desc,
        Err(skip) => {
            // An edit may have broken the descriptor itself. Use only a known
            // installation's identity, never an invalid name as a cache path.
            let name = directory
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if valid_name(name)
                && !seen.contains_key(name)
                && (source::is_source_crate(directory) || directory.join(source::SHIPPED).is_file())
            {
                return recover(directory, name, build_root, Err(skip));
            }
            return Err(skip);
        }
    };
    if let Some(first) = seen.get(&desc.name) {
        return Err(Skip::invalid(format!(
            "duplicate native plugin '{}'; selected {}",
            desc.name,
            first.display()
        )));
    }
    if let Some(prebuilt) = prebuilt_for_descriptor(directory, &desc)? {
        return Ok(Some(prebuilt));
    }
    source_or_single_candidate(directory, &desc.name, build_root)
}

fn prebuilt_for_descriptor(
    directory: &Path,
    desc: &Descriptor,
) -> std::result::Result<Option<Candidate>, Skip> {
    let library = directory.join(library_name(&desc.name));
    let single = source::packaged_single_file(directory);
    let is_source = source::is_source_crate(directory) || single.is_some();
    let record = directory.join(source::SHIPPED);
    let prebuilt = library.is_file()
        && (!is_source
            || if record.exists() {
                source::shipped_source(directory).is_some_and(|saved| {
                    saved.name == desc.name
                        && saved.version == desc.version
                        && source::source_fingerprint(directory).ok().as_deref()
                            == Some(saved.fingerprint.as_str())
                })
            } else {
                !source::sources_newer_than(directory, &library)
            });
    if prebuilt || !is_source {
        if !library.is_file() {
            return Err(Skip::invalid(format!(
                "missing native library for {}",
                desc.name
            )));
        }
        return Ok(Some(Candidate {
            fingerprint: fingerprint(directory).map_err(Skip::invalid)?,
            name: desc.name.clone(),
            version: desc.version.clone(),
            directory: directory.to_path_buf(),
            library,
            source_crate: false,
            build: None,
            warning: None,
        }));
    }
    Ok(None)
}

fn current_prebuilt(directory: &Path, name: &str) -> Option<Candidate> {
    if !directory.is_dir() {
        return None;
    }
    let desc = read_descriptor(directory).ok()?;
    (desc.name == name)
        .then(|| prebuilt_for_descriptor(directory, &desc).ok().flatten())
        .flatten()
}

fn recover(
    directory: &Path,
    name: &str,
    root: &BuildRoot<'_>,
    result: std::result::Result<Option<Candidate>, Skip>,
) -> std::result::Result<Option<Candidate>, Skip> {
    let Err(skip) = result else { return result };
    if !root.verify && !root.policy.is_confined() {
        let build_dir = BuildDir::new(root.resolve().map_err(Skip::invalid)?.join(name));
        let reason = if skip.log.is_some() {
            "the current build failed"
        } else if skip.reason.contains(source::NO_CARGO_REASON) {
            source::NO_CARGO_REASON
        } else {
            "the current source could not be built"
        };
        if let Some(ready) = build_dir.fallback(directory, name, reason, skip.log.as_deref()) {
            return Ok(Some(ready));
        }
    }
    Err(skip)
}

struct SourceSpec {
    version: String,
    legacy_lib: PathBuf,
    manifest_path: PathBuf,
    shared_target: Option<PathBuf>,
    fingerprint: String,
    generated: Option<crate::single_file::GeneratedCrate>,
    source_file: Option<PathBuf>,
}

/// Read a single-file or Cargo crate source purely in memory (no locks, no writes).
fn inspect_source(
    directory: &Path,
    name: &str,
    root_dir: &Path,
    build_dir: &BuildDir,
    compiler: Option<&dyn SourceCompiler>,
) -> std::result::Result<SourceSpec, Skip> {
    let single_file = if directory.is_file() {
        Some(directory.to_path_buf())
    } else {
        source::packaged_single_file(directory)
    };
    if let Some(file) = single_file {
        let fallback_version = if directory.is_dir() {
            let desc = read_descriptor(directory)?;
            if desc.name != name {
                return Err(Skip::invalid(
                    "The plugin name differs from its descriptor.",
                ));
            }
            Some(desc.version)
        } else {
            None
        };
        let generated_dir = build_dir.root.join("source");
        let crate_files =
            crate::single_file::generate(&file, name, fallback_version.as_deref(), compiler)
                .map_err(|e| Skip::invalid_for_job(e, "could not parse plugin source"))?;
        let fingerprint = crate_files.fingerprint(&generated_dir, compiler);
        return Ok(SourceSpec {
            version: crate_files.version.clone(),
            legacy_lib: source::built_library(&build_dir.root, &name.replace('-', "_")),
            manifest_path: generated_dir.join("Cargo.toml"),
            shared_target: Some(root_dir.join(".single_file_target")),
            fingerprint,
            generated: Some(crate_files),
            source_file: Some(file),
        });
    }
    let desc = read_descriptor(directory)?;
    if desc.name != name {
        return Err(Skip::invalid(
            "The plugin name differs from its descriptor.",
        ));
    }
    let info = source::read_crate(directory)
        .map_err(|e| Skip::invalid_for_job(e, "could not read 'Cargo.toml'"))?;
    if info.package_name != desc.name {
        return Err(Skip::invalid(format!(
            "the crate's package name '{}' does not match the plugin.toml name '{}'",
            info.package_name, desc.name
        )));
    }
    if !info.cdylib {
        return Err(Skip::invalid(
            "the crate must build a cdylib (add `[lib] crate-type = [\"cdylib\"]` to Cargo.toml)",
        ));
    }
    Ok(SourceSpec {
        version: desc.version,
        legacy_lib: source::built_library(&build_dir.root, &info.library_name),
        manifest_path: directory.join("Cargo.toml"),
        shared_target: None,
        fingerprint: source::build_fingerprint(directory, compiler).map_err(Skip::invalid)?,
        generated: None,
        source_file: None,
    })
}

fn source_or_single_candidate(
    directory: &Path,
    name: &str,
    build_root: &BuildRoot<'_>,
) -> std::result::Result<Option<Candidate>, Skip> {
    let result = (|| {
        let compiler = build_root.policy.selected().map_err(Skip::source)?;
        let root_dir = build_root
            .resolve()
            .map_err(|e| Skip::source(e.to_string()))?;
        let build_dir = BuildDir::new(root_dir.join(name));
        let spec = inspect_source(directory, name, &root_dir, &build_dir, compiler.as_deref())?;
        let mut candidate = Candidate {
            name: name.into(),
            version: spec.version,
            directory: directory.to_path_buf(),
            library: spec.legacy_lib,
            fingerprint: spec.fingerprint,
            source_crate: true,
            build: None,
            warning: None,
        };
        if let Some(good) = build_dir.good(&candidate.fingerprint, &candidate.library) {
            candidate.library = good;
            return Ok(Some(candidate));
        }
        if !build_root.verify
            && let Some((log, detail)) = build_dir.failed(&candidate.fingerprint)
        {
            return Err(Skip {
                reason: format!(
                    "the last build failed; edit the sources, run `mrsm verify plugins {name}` or delete '{}' to retry\n{detail}",
                    build_dir.root.display(),
                ),
                source_crate: true,
                job_reason: Some(job_failure_reason(Some(&log))),
                log: Some(log),
            });
        }
        let cargo = compiler
            .as_ref()
            .map(|c| c.cargo().to_path_buf())
            .or_else(source::find_cargo);
        match cargo {
            Some(cargo) => {
                candidate.build = Some(SourceBuild {
                    cargo,
                    manifest_path: spec.manifest_path,
                    target_dir: build_dir.root,
                    shared_target: spec.shared_target,
                    fingerprint: candidate.fingerprint.clone(),
                    compiler_required: compiler.is_some(),
                    compiler,
                });
                Ok(Some(candidate))
            }
            None => Err(Skip::source(format!(
                "it is a source crate and {} (install a Rust toolchain or ship {})",
                source::NO_CARGO_REASON,
                library_name(name)
            ))),
        }
    })();
    recover(directory, name, build_root, result)
}

/// Scan the directories without building anything. An invalid plugin is recorded in
/// `skipped` and the scan continues (PARITY: v4 warns about a broken Python plugin and loads
/// the rest). No implicit home/config fallback. Callers supply configured directories in
/// priority order.
///
/// A source plugin whose library is missing or out of date is returned with
/// [`Candidate::build`] set; [`Discovery::build_pending`] builds it. The build directory is
/// `<root>/cache/native_build` of the Meerschaum root from the process environment; use
/// [`discover_report_in`] to name it.
pub fn discover_report(directories: &[PathBuf]) -> Discovery {
    scan(
        directories,
        &BuildRoot {
            directory: None,
            verify: false,
            policy: &CompilerPolicy::Ambient,
        },
    )
}

/// [`discover_report`] with an explicit build directory (the parent of the per-plugin target
/// directories, normally `<root>/cache/native_build`).
pub fn discover_report_in(directories: &[PathBuf], build_dir: &Path) -> Discovery {
    discover_report_in_with_policy(directories, build_dir, &CompilerPolicy::Ambient)
}

/// Discover under an explicit trusted host policy. A missing confined compiler never
/// searches environment/toolchain settings or adopts a shipped native package.
pub fn discover_report_in_with_policy(
    directories: &[PathBuf],
    build_dir: &Path,
    policy: &CompilerPolicy,
) -> Discovery {
    scan(
        directories,
        &BuildRoot {
            directory: Some(build_dir),
            verify: false,
            policy,
        },
    )
}

fn scan(directories: &[PathBuf], build_root: &BuildRoot<'_>) -> Discovery {
    let mut seen = HashMap::new();
    let ambient = !build_root.policy.is_confined();
    let mut found = Discovery {
        ambient,
        build_dir: ambient.then(|| build_root.resolve().ok()).flatten(),
        ..Discovery::default()
    };
    for root in directories {
        if !root.exists() {
            continue;
        }
        let entries =
            match std::fs::read_dir(root).and_then(|rd| rd.collect::<std::io::Result<Vec<_>>>()) {
                Ok(mut entries) => {
                    entries.sort_by_key(|e| e.file_name());
                    entries
                }
                Err(e) => {
                    found.skipped.push(Skipped {
                        directory: root.clone(),
                        reason: e.to_string(),
                        source_crate: false,
                        job_reason: None,
                    });
                    continue;
                }
            };
        for entry in entries {
            let directory = entry.path();
            match read_candidate(&directory, &seen, build_root) {
                Ok(Some(candidate)) => {
                    meerschaum_core::dprint!(
                        "Discovered native plugin '{}' in {}.",
                        candidate.name,
                        directory.display()
                    );
                    seen.insert(candidate.name.clone(), directory.clone());
                    found.candidates.push(candidate);
                }
                Ok(None) => {}
                Err(skip) => {
                    let skipped = Skipped {
                        directory,
                        reason: skip.reason,
                        source_crate: skip.source_crate,
                        job_reason: skip.job_reason,
                    };
                    meerschaum_core::dprint!("{}", skipped.log_message());
                    found.skipped.push(skipped);
                }
            }
        }
    }
    found
}

fn verify_library(library: &Path, name: &str, version: &str) -> std::result::Result<(), String> {
    // SAFETY: the library was discovered or built from a trusted plugin directory.
    let plugin = unsafe { LoadedPlugin::load(library) }.map_err(|e| e.to_string())?;
    if plugin.name != name || plugin.version != version {
        return Err(format!(
            "descriptor and exported metadata differ (descriptor: {name} {version}, library: {} {})",
            plugin.name, plugin.version
        ));
    }
    Ok(())
}

fn is_good_copy(library: &Path) -> bool {
    library.parent().and_then(|p| p.file_name()) == Some(std::ffi::OsStr::new("good"))
}

/// Unlike ordinary discovery, explicit verification waits for the current source
/// and reports its diagnostic even if a previous library is available.
pub fn verify_source(
    directory: &Path,
    name: &str,
    build_dir: &Path,
    policy: &CompilerPolicy,
) -> std::result::Result<(), String> {
    let root = BuildRoot {
        directory: Some(build_dir),
        policy,
        verify: true,
    };
    let mut candidate = read_candidate(directory, &HashMap::new(), &root)
        .map_err(|skip| skip.reason)?
        .ok_or("Missing native descriptor.")?;
    if candidate.name != name {
        return Err("The plugin name differs from its descriptor.".into());
    }
    // If a cached good/ copy is damaged, remove it and rebuild once.
    if candidate.build.is_none()
        && candidate.source_crate
        && is_good_copy(&candidate.library)
        && verify_library(&candidate.library, &candidate.name, &candidate.version).is_err()
    {
        let _ = std::fs::remove_file(&candidate.library);
        candidate = read_candidate(directory, &HashMap::new(), &root)
            .map_err(|skip| skip.reason)?
            .ok_or("Missing native descriptor.")?;
    }
    if let Some(spec) = candidate.build.take() {
        build_candidate(&mut candidate, spec, true).map_err(|(_, reason)| reason)?;
        if let Some(warning) = &candidate.warning {
            eprintln!("Warning: {warning}");
        }
    }
    verify_library(&candidate.library, &candidate.name, &candidate.version)?;
    if !policy.is_confined() {
        let bd = BuildDir::new(build_dir.join(&candidate.name));
        if candidate.source_crate {
            if is_good_copy(&candidate.library) {
                bd.ensure_last_good(
                    &candidate.directory,
                    &candidate.version,
                    &candidate.fingerprint,
                );
            } else {
                bd.adopt_legacy(&mut candidate);
            }
        } else {
            bd.clear_last_good_if_owned(&candidate.directory);
        }
    }
    Ok(())
}

fn source_inputs_hash(directory: &Path, source_file: Option<&Path>) -> Option<String> {
    if let Some(file) = source_file {
        let mut items = vec![("source.rs", std::fs::read(file).ok()?)];
        if directory.is_dir() {
            if let Ok(desc) = std::fs::read(directory.join("plugin.toml")) {
                items.push(("plugin.toml", desc));
            }
            if let Ok(shipped) = std::fs::read(directory.join(source::SHIPPED)) {
                items.push((source::SHIPPED, shipped));
            }
        }
        Some(source::hash_entries(
            items.iter().map(|(k, v)| (*k, v.as_slice())),
        ))
    } else {
        let mut hash = source::hash_sources(directory, false).ok()?;
        if let Ok(shipped) = std::fs::read(directory.join(source::SHIPPED)) {
            hash =
                source::hash_entries([("sources", hash.as_bytes()), (source::SHIPPED, &shipped)]);
        }
        Some(hash)
    }
}

fn build_candidate(
    candidate: &mut Candidate,
    mut spec: SourceBuild,
    wait: bool,
) -> std::result::Result<(), (Option<PathBuf>, String)> {
    if spec.compiler_required && spec.compiler.is_none() {
        return Err((
            None,
            "The confined build lost its host-owned compiler policy.".into(),
        ));
    }
    let ambient = !spec.compiler_required && spec.compiler.is_none();
    let build_dir = BuildDir::new(spec.target_dir.clone());
    let lock = match build_dir.lock(wait) {
        Ok(Some(lock)) => Ok(lock),
        Ok(None) => {
            if ambient
                && !wait
                && let Some(ready) = build_dir.fallback(
                    &candidate.directory,
                    &candidate.name,
                    "a build is running",
                    None,
                )
            {
                *candidate = ready;
                return Ok(());
            }
            build_dir
                .lock(true)
                .and_then(|l| l.ok_or_else(|| std::io::Error::other("lock unavailable")))
        }
        Err(e) => Err(e),
    };
    let result = match lock {
        Ok(_lock) => build_locked(candidate, &mut spec, &build_dir, ambient, wait),
        Err(e) => Err(("the build cache is not writable", None, e.to_string())),
    };
    match result {
        Ok(()) => Ok(()),
        Err((why, log, reason)) => {
            if ambient
                && !wait
                && let Some(ready) =
                    build_dir.fallback(&candidate.directory, &candidate.name, why, log.as_deref())
            {
                *candidate = ready;
                return Ok(());
            }
            Err((log, reason))
        }
    }
}

fn build_locked(
    candidate: &mut Candidate,
    spec: &mut SourceBuild,
    build_dir: &BuildDir,
    ambient: bool,
    wait: bool,
) -> std::result::Result<(), (&'static str, Option<PathBuf>, String)> {
    let root_dir = spec
        .target_dir
        .parent()
        .unwrap_or(&spec.target_dir)
        .to_path_buf();
    for _ in 0..3 {
        if ambient && let Some(shipped) = current_prebuilt(&candidate.directory, &candidate.name) {
            build_dir.clear_last_good_if_owned_locked(&candidate.directory);
            *candidate = shipped;
            return Ok(());
        }
        let source_file = candidate
            .directory
            .is_file()
            .then(|| candidate.directory.clone())
            .or_else(|| source::packaged_single_file(&candidate.directory));
        let before = source_inputs_hash(&candidate.directory, source_file.as_deref());
        let fresh = inspect_source(
            &candidate.directory,
            &candidate.name,
            &root_dir,
            build_dir,
            spec.compiler.as_deref(),
        )
        .map_err(|skip| ("the current source could not be built", None, skip.reason))?;
        if let Some(good) = build_dir.good(&fresh.fingerprint, &fresh.legacy_lib) {
            candidate.fingerprint = fresh.fingerprint;
            candidate.library = good;
            candidate.version = fresh.version;
            if ambient {
                if is_good_copy(&candidate.library) {
                    build_dir.ensure_last_good(
                        &candidate.directory,
                        &candidate.version,
                        &candidate.fingerprint,
                    );
                } else {
                    build_dir.adopt_legacy_locked(candidate);
                }
            }
            return Ok(());
        }
        if !wait && let Some((log, reason)) = build_dir.failed(&fresh.fingerprint) {
            return Err(("the current build failed", Some(log), reason));
        }
        // Remove any legacy stamp before generating files or overwriting release/lib….
        build_dir.remove_legacy_stamp().map_err(|e| {
            (
                "the build cache is not writable",
                None,
                format!("the build cache is not writable: {e}"),
            )
        })?;
        let manifest_dir = fresh.manifest_path.parent().unwrap_or(&candidate.directory);
        if let Some(generated) = &fresh.generated {
            generated
                .write_atomic(manifest_dir)
                .map_err(|e| ("the build cache is not writable", None, e.to_string()))?;
        }
        let before_lock = std::fs::read(manifest_dir.join("Cargo.lock")).ok();
        spec.manifest_path = fresh.manifest_path.clone();
        spec.shared_target = fresh.shared_target;
        let built = source::run_cargo(&candidate.name, spec, &fresh.legacy_lib);
        if source_inputs_hash(&candidate.directory, fresh.source_file.as_deref()) != before {
            continue;
        }
        let after_lock = std::fs::read(manifest_dir.join("Cargo.lock")).ok();
        if before_lock.is_some() && after_lock != before_lock {
            continue;
        }
        if ambient && let Some(shipped) = current_prebuilt(&candidate.directory, &candidate.name) {
            build_dir.clear_last_good_if_owned_locked(&candidate.directory);
            *candidate = shipped;
            return Ok(());
        }
        let final_fp = match &fresh.generated {
            Some(generated) => generated.fingerprint(manifest_dir, spec.compiler.as_deref()),
            None => source::build_fingerprint(manifest_dir, spec.compiler.as_deref())
                .unwrap_or(fresh.fingerprint),
        };
        match built
            .and_then(|()| verify_library(&fresh.legacy_lib, &candidate.name, &fresh.version))
        {
            Ok(()) => {
                candidate.version = fresh.version;
                candidate.fingerprint = final_fp;
                match build_dir.publish_good(
                    &fresh.legacy_lib,
                    &candidate.directory,
                    &candidate.version,
                    &candidate.fingerprint,
                    ambient,
                ) {
                    Ok(good_path) => candidate.library = good_path,
                    Err(e) => {
                        candidate.library = fresh.legacy_lib;
                        if ambient {
                            candidate.warning = Some(format!(
                                "Could not save a recovery copy of native plugin '{}': {e}",
                                candidate.name
                            ));
                        }
                    }
                }
                return Ok(());
            }
            Err(reason) => {
                let log = build_dir.record_failure(&final_fp, &reason);
                return Err(("the current build failed", log, reason));
            }
        }
    }
    Err((
        "the source changed during the build",
        None,
        "the plugin source changed during the build; retry after saving".into(),
    ))
}

impl Discovery {
    /// Build the source plugins whose library is missing or out of date with
    /// `cargo build --release`. Keep an ambient plugin's previous library on failure.
    /// Without a usable fallback the plugin moves to `skipped` with the compiler error.
    pub fn build_pending(&mut self) {
        let mut ready = Vec::with_capacity(self.candidates.len());
        for mut candidate in std::mem::take(&mut self.candidates) {
            if let Some(spec) = candidate.build.take() {
                match build_candidate(&mut candidate, spec, false) {
                    Ok(()) => (),
                    Err((log, reason)) => {
                        self.skipped.push(Skipped {
                            directory: candidate.directory,
                            reason,
                            source_crate: true,
                            job_reason: Some(job_failure_reason(log.as_deref())),
                        });
                        continue;
                    }
                }
            } else if self.ambient && candidate.warning.is_none() {
                if candidate.source_crate {
                    if let Some(root) = candidate.library.parent().and_then(|p| p.parent()) {
                        let bd = BuildDir::new(root.to_path_buf());
                        if is_good_copy(&candidate.library) {
                            bd.ensure_last_good(
                                &candidate.directory,
                                &candidate.version,
                                &candidate.fingerprint,
                            );
                        } else {
                            bd.adopt_legacy(&mut candidate);
                        }
                    }
                } else if let Some(builds) = &self.build_dir {
                    BuildDir::new(builds.join(&candidate.name))
                        .clear_last_good_if_owned(&candidate.directory);
                }
            }
            ready.push(candidate);
        }
        self.candidates = ready;
    }
}

/// Like [`discover_report`] but building source plugins, and printing a warning for every
/// skipped plugin.
pub fn discover(directories: &[PathBuf]) -> Result<Vec<Candidate>> {
    let mut found = discover_report(directories);
    found.build_pending();
    warn_candidates(&found.candidates);
    warn_skipped(&found.skipped);
    Ok(found.candidates)
}
/// Parse the OS path-list form of MRSM_PLUGINS_DIR, without resolving defaults.
pub fn environment_directories() -> Vec<PathBuf> {
    std::env::var_os("MRSM_PLUGINS_DIR")
        .map(|v| std::env::split_paths(&v).collect())
        .unwrap_or_default()
}

/// SHA-256 of sorted relative paths, sizes and nanosecond mtimes, ignoring Python bytecode.
/// Symlinks are rejected to avoid cycles and untracked external dependencies.
pub fn fingerprint(root: &Path) -> Result<String> {
    fn walk(root: &Path, dir: &Path, hash: &mut Sha256) -> Result<()> {
        let mut entries = std::fs::read_dir(dir)
            .map_err(error)?
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(error)?;
        entries.sort_by_key(|e| e.path());
        for entry in entries {
            let path = entry.path();
            let kind = entry.file_type().map_err(error)?;
            if entry.file_name() == "__pycache__"
                || path.extension().is_some_and(|e| e == "pyc")
                || entry.file_name().to_string_lossy().starts_with('.')
            {
                continue;
            }
            if kind.is_symlink() {
                return Err(error("symlinks in native plugin trees are unsupported"));
            }
            let meta = entry.metadata().map_err(error)?;
            if kind.is_dir() {
                walk(root, &path, hash)?;
            } else if kind.is_file() {
                let rel = path
                    .strip_prefix(root)
                    .map_err(error)?
                    .to_string_lossy()
                    .replace('\\', "/");
                hash.update(rel.as_bytes());
                hash.update([0]);
                hash.update(meta.len().to_le_bytes());
                hash.update(
                    meta.modified()
                        .map_err(error)?
                        .duration_since(UNIX_EPOCH)
                        .map_err(error)?
                        .as_nanos()
                        .to_le_bytes(),
                );
            }
        }
        Ok(())
    }
    let mut hash = Sha256::new();
    let descriptor: Descriptor =
        toml::from_str(&std::fs::read_to_string(root.join("plugin.toml")).map_err(error)?)
            .map_err(error)?;
    hash.update(descriptor.name.as_bytes());
    hash.update([0]);
    walk(root, root, &mut hash)?;
    Ok(hex::encode(hash.finalize()))
}

/// Read cached manifests without loading code on cache hits. Cache destination must be
/// outside plugin directories. Atomic replacement prevents partially written JSON. Source
/// plugins are built first when their library is missing or out of date, into
/// `native_build` next to the cache file.
/// # Safety
/// Every discovered library must satisfy `LoadedPlugin::load`'s trust requirements.
pub unsafe fn cached_manifest(directories: &[PathBuf], cache: &Path) -> Result<Value> {
    let mut discovery = discover_report_in(directories, &build_dir_for_cache(cache));
    discovery.build_pending();
    warn_candidates(&discovery.candidates);
    // SAFETY: forwarded trust requirement from this function's caller.
    let (manifest, skipped) = unsafe { manifest_for_in(discovery, directories, cache) }?;
    warn_skipped(&skipped);
    Ok(manifest)
}

/// The key a native manifest cache is valid for: the discovered plugins' names, in order, with
/// their fingerprints (the same byte grammar as the Python-worker host manifest fingerprint).
pub fn manifest_cache_key(candidates: &[Candidate]) -> String {
    let mut hash = Sha256::new();
    hash.update(crate::MANIFEST_SCHEMA_VERSION.to_le_bytes());
    for candidate in candidates {
        hash.update(candidate.name.as_bytes());
        hash.update([0]);
        hash.update(candidate.fingerprint.as_bytes());
    }
    hex::encode(hash.finalize())
}

/// The secondary native manifest cache slot keyed by the resolved `directories` list, next to
/// `primary` (`<root>/cache/manifests/native-<hash>.json`). Processes sharing a root directory
/// with different `MRSM_PLUGINS_DIR` values keep independent cached manifests without thrashing
/// each other's primary cache.
pub fn keyed_manifest_cache_path(primary: &Path, directories: &[PathBuf]) -> PathBuf {
    let mut hash = Sha256::new();
    for dir in directories {
        let resolved = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
        hash.update(resolved.to_string_lossy().as_bytes());
        hash.update([0]);
    }
    let digest = hex::encode(hash.finalize());
    primary
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("manifests")
        .join(format!("native-{}.json", &digest[..16]))
}

fn cache_matches_key(path: &Path, key: &str) -> bool {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .is_some_and(|cached| cached["fingerprint"] == key)
}

fn read_valid_cached_manifest(path: &Path, key: &str) -> Option<Value> {
    let bytes = std::fs::read(path).ok()?;
    let v = serde_json::from_slice::<Value>(&bytes).ok()?;
    (v["fingerprint"] == key
        // Caches written before executor types were aggregated are rebuilt.
        && v["executor_types"].is_object()
        && validate_manifest(&v).is_ok())
    .then_some(v)
}

/// Whether the native manifest cache at `cache` (or its `directories`-keyed sibling) describes
/// the plugins `directories` hold now (the key the loader checks before it uses the cache). Only
/// scans: nothing is built, loaded or run, so `mrsm -h` can tell whether the cached plugin
/// actions are current. No plugins and no cache count as current.
pub fn manifest_cache_is_current(directories: &[PathBuf], cache: &Path) -> bool {
    manifest_cache_is_current_with_policy(directories, cache, &CompilerPolicy::Ambient)
}

/// Like [`manifest_cache_is_current`] under an explicit [`CompilerPolicy`].
pub fn manifest_cache_is_current_with_policy(
    directories: &[PathBuf],
    cache: &Path,
    policy: &CompilerPolicy,
) -> bool {
    let discovery =
        discover_report_in_with_policy(directories, &build_dir_for_cache(cache), policy);
    if discovery.candidates.is_empty() {
        return true;
    }
    let key = manifest_cache_key(&discovery.candidates);
    if cache_matches_key(cache, &key) {
        return true;
    }
    let keyed = keyed_manifest_cache_path(cache, directories);
    keyed != cache && cache_matches_key(&keyed, &key)
}

/// Whether [`crate::NativePlugins::open_with_policy`] can answer from cache without building a source
/// plugin or loading any shared library.
pub fn manifest_cache_ready_with_policy(
    directories: &[PathBuf],
    cache: &Path,
    policy: &CompilerPolicy,
) -> bool {
    let discovery =
        discover_report_in_with_policy(directories, &build_dir_for_cache(cache), policy);
    if discovery.candidates.is_empty() {
        return true;
    }
    if discovery.candidates.iter().any(|c| c.build.is_some()) {
        return false;
    }
    let key = manifest_cache_key(&discovery.candidates);
    if cache_matches_key(cache, &key) {
        return true;
    }
    let keyed = keyed_manifest_cache_path(cache, directories);
    keyed != cache && cache_matches_key(&keyed, &key)
}

/// The directory source plugins are built in for a manifest cache file
/// (`<root>/cache/native_plugins_manifest.json` -> `<root>/cache/native_build`).
pub fn build_dir_for_cache(cache: &Path) -> PathBuf {
    cache
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(source::BUILD_DIR_NAME)
}

/// Like [`cached_manifest`], returning the skipped plugins (invalid descriptor, missing or
/// unloadable library, source plugin that could not be built) instead of printing them.
/// Skipped plugins are absent from the manifest. A `Candidate::warning` (stale shipped
/// library) is not printed here.
/// # Safety
/// Every discovered library must satisfy `LoadedPlugin::load`'s trust requirements.
pub unsafe fn cached_manifest_report(
    directories: &[PathBuf],
    cache: &Path,
) -> Result<(Value, Vec<Skipped>)> {
    let mut discovery = discover_report_in(directories, &build_dir_for_cache(cache));
    discovery.build_pending();
    // SAFETY: forwarded trust requirement from this function's caller.
    unsafe { manifest_for_in(discovery, directories, cache) }
}

fn write_atomic_json(path: &Path, payload: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(error)?;
    }
    // A unique temporary sibling also allows concurrent independent manifest builders.
    let temp = path.with_extension(format!(
        "{}.{}.tmp",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(error)?
            .as_nanos()
    ));
    std::fs::write(&temp, payload).map_err(error)?;
    let renamed = std::fs::rename(&temp, path).map_err(error);
    if renamed.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    renamed
}

/// Like [`manifest_for`], also consulting and writing the `directories`-keyed sibling slot so
/// processes sharing a root with different `MRSM_PLUGINS_DIR` lists keep warm caches.
/// # Safety
/// Every candidate's library must satisfy `LoadedPlugin::load`'s trust requirements.
pub(crate) unsafe fn manifest_for_in(
    discovery: Discovery,
    directories: &[PathBuf],
    cache: &Path,
) -> Result<(Value, Vec<Skipped>)> {
    let Discovery {
        candidates,
        mut skipped,
        ..
    } = discovery;
    let key = manifest_cache_key(&candidates);
    if let Some(v) = read_valid_cached_manifest(cache, &key) {
        return Ok((v, skipped));
    }
    let keyed = (!directories.is_empty()).then(|| keyed_manifest_cache_path(cache, directories));
    if let Some(slot) = keyed.as_deref()
        && slot != cache
        && let Some(v) = read_valid_cached_manifest(slot, &key)
    {
        if let Ok(payload) = serde_json::to_vec_pretty(&v) {
            let _ = write_atomic_json(cache, &payload);
        }
        return Ok((v, skipped));
    }
    let mut result = json!({"schema_version":crate::MANIFEST_SCHEMA_VERSION,"meerschaum_version":env!("CARGO_PKG_VERSION"),"python_version":"","python_executable":null,"fingerprint":key,"plugins":{},"connector_types":{},"executor_types":{},"pre_sync_hooks":[],"post_sync_hooks":[],"load_errors":{}});
    for candidate in candidates {
        // SAFETY: forwarded trust requirement from this function's caller.
        let plugin = match unsafe { LoadedPlugin::load(&candidate.library) } {
            Ok(plugin) => plugin,
            Err(e) => {
                skipped.push(Skipped {
                    directory: candidate.directory,
                    reason: e.to_string(),
                    source_crate: false,
                    job_reason: None,
                });
                continue;
            }
        };
        if plugin.name != candidate.name || plugin.version != candidate.version {
            skipped.push(Skipped {
                directory: candidate.directory,
                reason: "descriptor and exported metadata differ".to_owned(),
                source_crate: false,
                job_reason: None,
            });
            continue;
        }
        let mut entry = plugin.manifest["plugins"][&plugin.name].clone();
        entry["fingerprint"] = json!(candidate.fingerprint);
        entry["path"] = json!(candidate.directory);
        if candidate.source_crate {
            // Built by Meerschaum under <root>/cache/native_build, not next to plugin.toml.
            entry["library"] = json!(candidate.library);
        }
        result["plugins"][&plugin.name] = entry;
        if let Some(map) = plugin.manifest["connector_types"].as_object() {
            for (key, value) in map {
                result["connector_types"][key] = value.clone();
            }
        }
        if let Some(map) = plugin.manifest["executor_types"].as_object() {
            for (key, value) in map {
                result["executor_types"][key] = value.clone();
            }
        }
        for field in ["pre_sync_hooks", "post_sync_hooks"] {
            if let Some(items) = plugin.manifest[field].as_array() {
                result[field].as_array_mut().unwrap().extend(items.clone());
            }
        }
    }
    validate_manifest(&result)?;
    let payload = serde_json::to_vec_pretty(&result).map_err(error)?;
    write_atomic_json(cache, &payload)?;
    if let Some(slot) = keyed.as_deref()
        && slot != cache
    {
        let _ = write_atomic_json(slot, &payload);
    }
    Ok((result, skipped))
}

#[cfg(test)]
mod cache_key_tests {
    use super::*;

    /// The scan-only check agrees with the loader's key: no plugins and no cache are current, a
    /// cache written for other plugins is not, a cache keyed for the plugins found now is, and a
    /// changed plugin makes it stale again. Nothing is built or loaded.
    #[test]
    fn manifest_cache_is_current_compares_the_loaders_key() {
        let root = tempfile::tempdir().unwrap();
        let plugins = root.path().join("plugins");
        std::fs::create_dir(&plugins).unwrap();
        let cache = root
            .path()
            .join("cache")
            .join("native_plugins_manifest.json");
        let dirs = vec![plugins.clone()];
        assert!(manifest_cache_is_current(&dirs, &cache));

        let source = plugins.join("demo.rs");
        std::fs::write(
            &source,
            "//! A demo.\nfn sync() -> SuccessTuple { SuccessTuple::ok(\"\") }\n",
        )
        .unwrap();
        assert!(
            !manifest_cache_is_current(&dirs, &cache),
            "a plugin and no cache"
        );
        std::fs::create_dir_all(cache.parent().unwrap()).unwrap();
        std::fs::write(
            &cache,
            json!({"fingerprint": manifest_cache_key(&[])}).to_string(),
        )
        .unwrap();
        assert!(
            !manifest_cache_is_current(&dirs, &cache),
            "a cache for no plugins"
        );

        let found = discover_report_in(&dirs, &build_dir_for_cache(&cache));
        assert_eq!(found.candidates.len(), 1, "{:?}", found.skipped);
        let key = manifest_cache_key(&found.candidates);
        std::fs::write(&cache, json!({"fingerprint": key}).to_string()).unwrap();
        assert!(manifest_cache_is_current(&dirs, &cache));

        std::fs::write(
            &source,
            "//! A demo.\nfn sync() -> SuccessTuple { SuccessTuple::ok(\"x\") }\n",
        )
        .unwrap();
        assert!(
            !manifest_cache_is_current(&dirs, &cache),
            "the plugin changed"
        );
    }

    #[test]
    fn different_plugins_dirs_keep_independent_keyed_native_caches() {
        let root = tempfile::tempdir().unwrap();
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        std::fs::write(
            dir_a.path().join("alpha.rs"),
            "//! Alpha.\nfn sync() -> SuccessTuple { SuccessTuple::ok(\"\") }\n",
        )
        .unwrap();
        std::fs::write(
            dir_b.path().join("beta.rs"),
            "//! Beta.\nfn sync() -> SuccessTuple { SuccessTuple::ok(\"\") }\n",
        )
        .unwrap();

        let cache = root
            .path()
            .join("cache")
            .join("native_plugins_manifest.json");
        let dirs_a = vec![dir_a.path().to_path_buf()];
        let dirs_b = vec![dir_a.path().to_path_buf(), dir_b.path().to_path_buf()];

        let key_a = manifest_cache_key(
            &discover_report_in(&dirs_a, &build_dir_for_cache(&cache)).candidates,
        );
        let key_b = manifest_cache_key(
            &discover_report_in(&dirs_b, &build_dir_for_cache(&cache)).candidates,
        );
        assert_ne!(key_a, key_b);

        write_atomic_json(
            &keyed_manifest_cache_path(&cache, &dirs_a),
            json!({"fingerprint": key_a}).to_string().as_bytes(),
        )
        .unwrap();
        // Primary holds dirs_b; dirs_a stays current through its keyed sibling slot.
        write_atomic_json(&cache, json!({"fingerprint": key_b}).to_string().as_bytes()).unwrap();
        write_atomic_json(
            &keyed_manifest_cache_path(&cache, &dirs_b),
            json!({"fingerprint": key_b}).to_string().as_bytes(),
        )
        .unwrap();

        assert!(manifest_cache_is_current(&dirs_a, &cache));
        assert!(manifest_cache_is_current(&dirs_b, &cache));
    }
}
