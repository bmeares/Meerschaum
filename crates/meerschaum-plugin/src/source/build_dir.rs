//! Content-addressed build cache for one native source plugin (`<build_root>/<name>/`):
//! `good/<fp>.<ext>`, `failed/<fp>.txt`, `last-good.json`, and `mrsm-build.lock`.
use super::{
    SHIPPED, built_library, next_temp_id, read_crate, shipped_source, source_fingerprint,
    write_stamp,
};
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
    shipped: Option<String>,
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

    pub(crate) fn lock(&self, wait: bool) -> io::Result<Option<File>> {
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
            Ok(true) => Ok(Some(file)),
            Ok(false) => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(Some(file)),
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
            directory: real_path(dir),
            version: version.to_owned(),
            fingerprint: fp.to_owned(),
            shipped: fs::read_to_string(dir.join(SHIPPED)).ok(),
        };
        write_stamp(&self.root, LAST_GOOD, &serde_json::to_string(&good)?)
    }

    /// Ensure `last-good.json` points to an already-existing `good/<fp>.<ext>` copy; writes
    /// only when it differs, best effort (silent on read-only cache).
    pub(crate) fn ensure_last_good(&self, dir: &Path, version: &str, fp: &str) {
        if !sha256::valid_digest(fp) || !self.good_path(fp).is_file() {
            return;
        }
        let wanted = real_path(dir);
        let shipped_now = fs::read_to_string(dir.join(SHIPPED)).ok();
        if let Some(g) = self.read_last_good()
            && real_path(&g.directory) == wanted
            && g.version == version
            && g.fingerprint == fp
            && g.shipped == shipped_now
        {
            return;
        }
        let _ = self.write_last_good(dir, version, fp);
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

    /// Read a loadable build made by an older Meerschaum without writing anything.
    fn read_legacy(
        &self,
        dir: &Path,
        name: &str,
        explicit_lib: Option<&Path>,
        single: Option<&Path>,
    ) -> Option<(PathBuf, String, String)> {
        let stamp = fs::read_to_string(self.root.join(LEGACY_STAMP)).ok()?;
        let old_fp = stamp.trim();
        if !sha256::valid_digest(old_fp) {
            return None;
        }
        let marker = self.root.join("source/mrsm-source-path.txt");
        match single {
            Some(f)
                if real_path(Path::new(fs::read_to_string(&marker).ok()?.trim()))
                    != real_path(f) =>
            {
                return None;
            }
            None if marker.is_file() => return None,
            _ => {}
        }
        let lib = explicit_lib.map(Path::to_path_buf).unwrap_or_else(|| {
            let n = read_crate(dir)
                .map(|i| i.library_name)
                .unwrap_or_else(|_| name.replace('-', "_"));
            built_library(&self.root, &n)
        });
        // SAFETY: the existing build came from the trusted plugin directory.
        let plugin = lib
            .is_file()
            .then(|| unsafe { crate::LoadedPlugin::load(&lib) }.ok())??;
        let version = (plugin.name == name).then(|| plugin.version.clone())?;
        drop(plugin);
        Some((lib, version, old_fp.to_owned()))
    }

    /// Copy a loadable legacy build into `good/` under the build lock before `write_atomic` or
    /// Cargo runs. Updates `last-good.json` only for ambient builds when no pointer exists yet or
    /// the existing pointer belongs to `dir` and is older than the legacy stamp.
    pub(crate) fn migrate_legacy(
        &self,
        dir: &Path,
        name: &str,
        explicit_lib: Option<&Path>,
        single: Option<&Path>,
        ambient: bool,
    ) {
        let Some((lib, version, old_fp)) = self.read_legacy(dir, name, explicit_lib, single) else {
            return;
        };
        let pointer_path = self.root.join(LAST_GOOD);
        let update_pointer = ambient
            && match self.read_last_good() {
                None => !pointer_path.exists(),
                Some(g) if real_path(&g.directory) == real_path(dir) => {
                    let stamp_m = fs::metadata(self.root.join(LEGACY_STAMP))
                        .and_then(|m| m.modified())
                        .ok();
                    let ptr_m = fs::metadata(&pointer_path).and_then(|m| m.modified()).ok();
                    stamp_m.is_some() && stamp_m > ptr_m
                }
                Some(_) => false,
            };
        let _ = self.publish_good(&lib, dir, &version, &old_fp, update_pointer);
    }

    /// One read-only fallback resolver for every failure: pointer of this installation,
    /// else shipped library, else a legacy build in place (only when no pointer exists).
    pub(crate) fn fallback(
        &self,
        dir: &Path,
        name: &str,
        reason: &str,
        log: Option<&Path>,
    ) -> Option<Candidate> {
        let wanted = real_path(dir);
        let shipped_now = fs::read_to_string(dir.join(SHIPPED)).ok();
        let (library, version, id, built) = if let Some(g) = self.read_last_good()
            && real_path(&g.directory) == wanted
            && g.shipped == shipped_now
            && self.good_path(&g.fingerprint).is_file()
        {
            (
                self.good_path(&g.fingerprint),
                g.version,
                g.fingerprint,
                true,
            )
        } else if let Some(shipped) = shipped_fallback(dir, name) {
            shipped
        } else if !self.root.join(LAST_GOOD).exists() {
            let single = dir
                .is_file()
                .then(|| dir.to_path_buf())
                .or_else(|| super::packaged_single_file(dir));
            let (lib, ver, fp) = self.read_legacy(dir, name, None, single.as_deref())?;
            (lib, ver, fp, true)
        } else {
            return None;
        };
        let source = if dir.is_file() {
            fs::read(dir).ok().map(|b| sha256::digest(&b))
        } else {
            source_fingerprint(dir).ok()
        }
        .unwrap_or_default();
        let suffix = log
            .map(|p| format!(" Compiler output: {}", p.display()))
            .unwrap_or_default();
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

fn real_path(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| {
        path.parent()
            .and_then(|p| fs::canonicalize(p).ok())
            .zip(path.file_name())
            .map_or_else(|| path.to_path_buf(), |(p, n)| p.join(n))
    })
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

/// Snapshot of an installation's `last-good.json` pointer set aside during install or upgrade.
pub struct LastGoodSnapshot {
    target: Option<PathBuf>,
    owner: PathBuf,
    saved: Option<String>,
}

fn owned_by(rec: &Path, owner: &Path) -> bool {
    let r = real_path(rec);
    r == owner || r.parent().is_some_and(|p| p == owner)
}

impl LastGoodSnapshot {
    /// Restore `last-good.json` best effort without waiting on the build lock.
    pub fn restore(&self) {
        let Some(dir) = self.target.as_ref().map(|t| BuildDir::new(t.clone())) else {
            return;
        };
        if let Some(text) = &self.saved {
            let _ = write_stamp(&dir.root, LAST_GOOD, text);
        } else if dir
            .read_last_good()
            .is_some_and(|g| owned_by(&g.directory, &self.owner))
        {
            let _ = fs::remove_file(dir.root.join(LAST_GOOD));
        }
    }
}

/// Set aside `last-good.json` belonging to `directory` (plugin path or its parent folder),
/// clearing `failed/` without touching `good/` or waiting on the build lock.
pub fn set_aside_last_good(build_dir: &Path, name: &str, directory: &Path) -> LastGoodSnapshot {
    let (owner, target) = (real_path(directory), build_dir.join(name));
    let mut snap = LastGoodSnapshot {
        target: None,
        owner,
        saved: None,
    };
    if !is_plugin_name(name) {
        return snap;
    }
    snap.target = Some(target.clone());
    if !target.exists() {
        return snap;
    }
    let dir = BuildDir::new(target);
    if dir
        .read_last_good()
        .is_none_or(|g| owned_by(&g.directory, &snap.owner))
    {
        snap.saved = fs::read_to_string(dir.root.join(LAST_GOOD)).ok();
        let _ = fs::remove_file(dir.root.join(LAST_GOOD));
        let _ = fs::remove_dir_all(dir.root.join("failed"));
    }
    snap
}

/// Discard this installation's fallback pointer and remembered failures without touching `good/`.
pub fn forget_last_good(build_dir: &Path, name: &str, directory: &Path) {
    if let Some(t) = set_aside_last_good(build_dir, name, directory).target {
        let _ = fs::remove_file(t.join(LEGACY_STAMP));
    }
}

/// Remove a plugin's own build folder on uninstall (best effort), leaving `.single_file_target/`.
pub fn remove_build_dir(build_dir: &Path, name: &str) {
    if is_plugin_name(name) {
        let _ = fs::remove_dir_all(build_dir.join(name));
    }
}
