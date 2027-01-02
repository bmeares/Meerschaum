//! Content-addressed build cache for one native source plugin (`<build_root>/<name>/`):
//! `good/<fp>.<ext>`, `failed/<fp>.txt`, `last-good.json`, and `mrsm-build.lock`.
use super::{next_temp_id, shipped_source, source_fingerprint, write_stamp};
use crate::discovery::{Candidate, fingerprint, library_name};
use meerschaum_core::{sha256, terminal_request::is_plugin_name};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

const LAST_GOOD: &str = "last-good.json";
const LEGACY_STAMP: &str = "mrsm-source-fingerprint";

#[derive(Serialize, Deserialize)]
struct LastGood {
    directory: PathBuf,
    version: String,
    fingerprint: String,
}

/// Holds `mrsm-build.lock`. It unlocks explicitly: closing the file is not enough while a process
/// that another thread is starting still has a copy of it.
pub(crate) struct BuildLock(File);

impl Drop for BuildLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub(crate) struct BuildDir {
    pub(crate) root: PathBuf,
}

impl BuildDir {
    pub(crate) fn new(root: PathBuf) -> Self {
        Self { root }
    }

    fn good_path(&self, fp: &str) -> PathBuf {
        self.root
            .join("good")
            .join(format!("{fp}.{}", std::env::consts::DLL_EXTENSION))
    }

    fn failed_path(&self, fp: &str) -> PathBuf {
        self.root.join("failed").join(format!("{fp}.txt"))
    }

    fn read_last_good(&self) -> Option<LastGood> {
        let g: LastGood =
            serde_json::from_slice(&fs::read(self.root.join(LAST_GOOD)).ok()?).ok()?;
        sha256::valid_digest(&g.fingerprint).then_some(g)
    }

    /// Verified library for `fp` (or a legacy stamp + Cargo output), without locking or writing.
    pub(crate) fn good(&self, fp: &str, legacy_lib: &Path) -> Option<PathBuf> {
        if !sha256::valid_digest(fp) {
            return None;
        }
        let path = self.good_path(fp);
        if path.is_file() {
            return Some(path);
        }
        let stamp = fs::read_to_string(self.root.join(LEGACY_STAMP)).ok()?;
        (stamp.trim() == fp && legacy_lib.is_file()).then(|| legacy_lib.to_path_buf())
    }

    /// Recorded failure log path and text for `fp`, without locking or writing.
    pub(crate) fn failed(&self, fp: &str) -> Option<(PathBuf, String)> {
        let path = sha256::valid_digest(fp).then(|| self.failed_path(fp))?;
        Some((path.clone(), fs::read_to_string(&path).ok()?))
    }

    pub(crate) fn lock(&self, wait: bool) -> io::Result<Option<BuildLock>> {
        fs::create_dir_all(&self.root)?;
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.root.join("mrsm-build.lock"))?;
        let locked = if wait {
            file.lock().map(|()| true)
        } else {
            match file.try_lock() {
                Ok(()) => Ok(true),
                Err(fs::TryLockError::WouldBlock) => Ok(false),
                Err(fs::TryLockError::Error(e)) => Err(e),
            }
        };
        match locked {
            Ok(true) => Ok(Some(BuildLock(file))),
            Ok(false) => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(Some(BuildLock(file))),
            Err(e) => Err(e),
        }
    }

    /// Publish a verified build into `good/<fp>.<ext>` (synced before atomic rename, never
    /// replacing an existing copy) and, when `write_pointer` is true, update `last-good.json`.
    pub(crate) fn publish_good(
        &self,
        built_lib: &Path,
        dir: &Path,
        version: &str,
        fp: &str,
        write_pointer: bool,
    ) -> io::Result<PathBuf> {
        let dst = self.good_path(fp);
        if !dst.is_file() {
            fs::create_dir_all(self.root.join("good"))?;
            let tmp = self.root.join("good").join(format!(
                ".{fp}.{}.{}.tmp",
                std::process::id(),
                next_temp_id()
            ));
            let copy = (|| -> io::Result<()> {
                let mut src = File::open(built_lib)?;
                let mut out = File::create(&tmp)?;
                io::copy(&mut src, &mut out)?;
                out.sync_all()
            })();
            if let Err(e) = copy {
                let _ = fs::remove_file(&tmp);
                return Err(e);
            }
            let placed = dst.is_file()
                || fs::hard_link(&tmp, &dst).is_ok()
                || fs::rename(&tmp, &dst).is_ok()
                || dst.is_file();
            let _ = fs::remove_file(&tmp);
            if !placed {
                return Err(io::Error::other(format!(
                    "could not place {}",
                    dst.display()
                )));
            }
        }
        let _ = fs::remove_file(self.failed_path(fp));
        let prev = self.read_last_good().map(|e| e.fingerprint);
        if write_pointer {
            self.write_last_good(dir, version, fp)?;
        }
        prune_dir(
            &self.root.join("good"),
            std::env::consts::DLL_EXTENSION,
            fp,
            prev.as_deref(),
            3,
        );
        Ok(dst)
    }

    fn write_last_good(&self, dir: &Path, version: &str, fp: &str) -> io::Result<()> {
        let good = LastGood {
            directory: installation_path(dir),
            version: version.to_owned(),
            fingerprint: fp.to_owned(),
        };
        write_stamp(&self.root, LAST_GOOD, &serde_json::to_string(&good)?)
    }

    /// Ensure `last-good.json` points to an already-existing `good/<fp>.<ext>` copy; writes
    /// only when it differs, best effort (silent on read-only cache).
    pub(crate) fn ensure_last_good(&self, dir: &Path, version: &str, fp: &str) {
        if !sha256::valid_digest(fp) || !self.good_path(fp).is_file() {
            return;
        }
        if let Some(g) = self.read_last_good()
            && same_installation(&g.directory, dir)
            && g.version == version
            && g.fingerprint == fp
        {
            return;
        }
        let _ = self.write_last_good(dir, version, fp);
    }

    /// Clear `last-good.json` when this installation's shipped (prebuilt) library is selected to
    /// run. Does nothing when no pointer exists or another plugins folder owns it; ignores errors
    /// on read-only caches without taking the build lock.
    pub(crate) fn clear_last_good_if_owned(&self, dir: &Path) {
        if self
            .read_last_good()
            .is_some_and(|g| same_installation(&g.directory, dir))
        {
            let _ = fs::remove_file(self.root.join(LAST_GOOD));
        }
    }

    pub(crate) fn record_failure(&self, fp: &str, reason: &str) -> Option<PathBuf> {
        let dir = sha256::valid_digest(fp).then(|| self.root.join("failed"))?;
        write_stamp(&dir, &format!("{fp}.txt"), reason).ok()?;
        prune_dir(&dir, "txt", fp, None, 5);
        Some(self.failed_path(fp))
    }

    /// Remove any legacy `mrsm-source-fingerprint` stamp before Cargo overwrites `release/lib…`.
    pub(crate) fn remove_legacy_stamp(&self) -> io::Result<()> {
        match fs::remove_file(self.root.join(LEGACY_STAMP)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    /// Take over a legacy 5.3.1 build once when its stamp matches `candidate.fingerprint`.
    /// Tries the lock without waiting; if locked, read-only, or unloadable, keeps using the
    /// legacy library in place without error.
    pub(crate) fn adopt_legacy(&self, candidate: &mut Candidate) {
        if let Ok(Some(_lock)) = self.lock(false) {
            self.adopt_legacy_locked(candidate);
        }
    }

    /// Like [`Self::adopt_legacy`], when the caller already holds `mrsm-build.lock`.
    pub(crate) fn adopt_legacy_locked(&self, candidate: &mut Candidate) {
        if !sha256::valid_digest(&candidate.fingerprint) {
            return;
        }
        let good = self.good_path(&candidate.fingerprint);
        if good.is_file() {
            candidate.library = good;
            self.ensure_last_good(
                &candidate.directory,
                &candidate.version,
                &candidate.fingerprint,
            );
            let _ = self.remove_legacy_stamp();
            return;
        }
        let matches = fs::read_to_string(self.root.join(LEGACY_STAMP))
            .ok()
            .is_some_and(|s| s.trim() == candidate.fingerprint);
        if !matches || !candidate.library.is_file() {
            return;
        }
        // SAFETY: the legacy build came from the trusted plugin directory.
        let Ok(plugin) = (unsafe { crate::LoadedPlugin::load(&candidate.library) }) else {
            return;
        };
        let valid = plugin.name == candidate.name && plugin.version == candidate.version;
        drop(plugin);
        if !valid {
            return;
        }
        if let Ok(path) = self.publish_good(
            &candidate.library,
            &candidate.directory,
            &candidate.version,
            &candidate.fingerprint,
            true,
        ) {
            candidate.library = path;
            let _ = self.remove_legacy_stamp();
        }
    }

    /// One read-only fallback resolver for every failure: pointer of this installation,
    /// else shipped library.
    pub(crate) fn fallback(
        &self,
        dir: &Path,
        name: &str,
        reason: &str,
        log: Option<&Path>,
    ) -> Option<Candidate> {
        let (library, version, id, built) = if let Some(g) = self.read_last_good()
            && same_installation(&g.directory, dir)
            && self.good_path(&g.fingerprint).is_file()
        {
            (
                self.good_path(&g.fingerprint),
                g.version,
                g.fingerprint,
                true,
            )
        } else {
            shipped_fallback(dir, name)?
        };
        let source = if dir.is_file() {
            fs::read(dir).ok().map(|b| sha256::digest(&b))
        } else {
            source_fingerprint(dir).ok()
        }
        .unwrap_or_default();
        let suffix = if let Some(p) = log {
            format!(" Compiler output: {}", p.display())
        } else if matches!(
            reason,
            "the current source could not be built" | "the current build failed"
        ) {
            format!(" Run `mrsm verify plugins {name}` to see the error.")
        } else {
            String::new()
        };
        Some(Candidate {
            name: name.into(),
            version,
            directory: dir.into(),
            library,
            fingerprint: sha256::digest(format!("fallback:{id}:{source}").as_bytes()),
            source_crate: built,
            build: None,
            warning: Some(format!(
                "Using native plugin at '{}': {reason}. Using the previous version of '{name}'.{suffix}",
                dir.display(),
            )),
        })
    }
}

fn shipped_fallback(dir: &Path, name: &str) -> Option<(PathBuf, String, String, bool)> {
    let lib = dir.join(library_name(name));
    if !lib.is_file() {
        return None;
    }
    if let Some(r) = shipped_source(dir) {
        return (r.name == name).then_some((lib, r.version, r.fingerprint, false));
    }
    let d: toml::Value = toml::from_str(&fs::read_to_string(dir.join("plugin.toml")).ok()?).ok()?;
    (d.get("name")?.as_str()? == name).then(|| {
        Some((
            lib,
            d.get("version")?.as_str()?.into(),
            fingerprint(dir).ok()?,
            false,
        ))
    })?
}

/// Resolve only the parent plugins folder of an installation path, leaving the plugin's own
/// entry untouched so a symlinked plugin keeps its place and `.rs` vs folder layouts agree.
fn plugins_folder(path: &Path) -> PathBuf {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf())
}

fn installation_path(path: &Path) -> PathBuf {
    let parent = plugins_folder(path);
    path.file_name().map_or(parent.clone(), |n| parent.join(n))
}

fn same_installation(a: &Path, b: &Path) -> bool {
    plugins_folder(a) == plugins_folder(b)
}

fn prune_dir(dir: &Path, ext: &str, current: &str, other: Option<&str>, limit: usize) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let (suffix, cur) = (format!(".{ext}"), format!("{current}.{ext}"));
    let alt = other
        .filter(|o| *o != current)
        .map(|o| format!("{o}.{ext}"));
    let mut rest: Vec<_> = entries
        .flatten()
        .filter_map(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            (n.ends_with(&suffix) && n != cur && alt.as_deref() != Some(n.as_str())).then(|| {
                (
                    e.metadata()
                        .and_then(|m| m.modified())
                        .unwrap_or(UNIX_EPOCH),
                    e.path(),
                )
            })
        })
        .collect();
    let keep = limit.saturating_sub(1 + usize::from(alt.is_some()));
    if rest.len() > keep {
        rest.sort_by_key(|(m, _)| std::cmp::Reverse(*m));
        for (_, path) in rest.into_iter().skip(keep) {
            let _ = fs::remove_file(path);
        }
    }
}

/// Snapshot of an installation's `last-good.json` pointer so a failed install can restore it.
pub struct LastGoodSnapshot {
    target: Option<PathBuf>,
    installation: PathBuf,
    saved: Option<String>,
}

impl LastGoodSnapshot {
    /// Restore `last-good.json` after a failed install, without waiting on the build lock.
    pub fn restore(&self) {
        let Some(dir) = self.target.as_ref().map(|t| BuildDir::new(t.clone())) else {
            return;
        };
        if let Some(text) = &self.saved {
            let _ = write_stamp(&dir.root, LAST_GOOD, text);
        } else if dir
            .read_last_good()
            .is_some_and(|g| same_installation(&g.directory, &self.installation))
        {
            let _ = fs::remove_file(dir.root.join(LAST_GOOD));
        }
    }
}

/// Remember this installation's `last-good.json` pointer without modifying or removing anything.
/// `installation` is the plugin's path inside its plugins folder (`<plugins>/<name>` or `<plugins>/<name>.rs`).
pub fn snapshot_last_good(build_dir: &Path, name: &str, installation: &Path) -> LastGoodSnapshot {
    let target = build_dir.join(name);
    let mut snap = LastGoodSnapshot {
        target: None,
        installation: installation_path(installation),
        saved: None,
    };
    if !is_plugin_name(name) {
        return snap;
    }
    snap.target = Some(target.clone());
    let dir = BuildDir::new(target);
    if dir
        .read_last_good()
        .is_some_and(|g| same_installation(&g.directory, &snap.installation))
    {
        snap.saved = fs::read_to_string(dir.root.join(LAST_GOOD)).ok();
    }
    snap
}

/// Remove a plugin's own build folder on uninstall (best effort), leaving `.single_file_target/`.
pub fn remove_build_dir(build_dir: &Path, name: &str) {
    if is_plugin_name(name) {
        let _ = fs::remove_dir_all(build_dir.join(name));
    }
}
