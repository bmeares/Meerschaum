//! Keep fingerprint-named copies of successful ambient builds so Cargo's own output
//! stays free to rebuild (including on Windows) and concurrent readers keep a live file.
use super::{STAMP_NAME, next_temp_id, write_stamp};
use crate::discovery::{Candidate, library_name};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

const GOOD: &str = "mrsm-last-good.json";
const MAX_COPIES: usize = 3;
pub(crate) const LOG: &str = "mrsm-build-error.txt";

#[derive(Serialize, Deserialize)]
struct Good {
    directory: PathBuf,
    version: String,
    fingerprint: String,
    shipped: Option<String>,
}

fn shipped(directory: &Path) -> Option<String> {
    fs::read_to_string(directory.join(super::SHIPPED)).ok()
}

/// Resolve the real path even if the leaf entry was just removed during uninstall.
fn real_path(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| {
        match (
            path.parent().and_then(|p| fs::canonicalize(p).ok()),
            path.file_name(),
        ) {
            (Some(parent), Some(name)) => parent.join(name),
            _ => path.to_path_buf(),
        }
    })
}

fn backup(target: &Path, fingerprint: &str) -> PathBuf {
    target
        .join("last-good")
        .join(format!("{fingerprint}.{}", std::env::consts::DLL_EXTENSION))
}

/// Return the fingerprint-named copy for the current build when it exists.
pub(crate) fn current_copy(target: &Path, fingerprint: &str) -> Option<PathBuf> {
    if !meerschaum_core::sha256::valid_digest(fingerprint) {
        return None;
    }
    let path = backup(target, fingerprint);
    path.is_file().then_some(path)
}

pub(crate) fn preserve(candidate: &Candidate, target: &Path) -> io::Result<PathBuf> {
    let good = Good {
        directory: real_path(&candidate.directory),
        version: candidate.version.clone(),
        fingerprint: candidate.fingerprint.clone(),
        shipped: shipped(&candidate.directory),
    };
    let path = backup(target, &good.fingerprint);
    fs::create_dir_all(target.join("last-good"))?;
    let temporary = path.with_extension(format!("{}.{}.tmp", std::process::id(), next_temp_id()));
    let copied =
        fs::copy(&candidate.library, &temporary).and_then(|_| fs::rename(&temporary, &path));
    if let Err(e) = copied {
        let _ = fs::remove_file(&temporary);
        return Err(e);
    }
    let old = read_good(target);
    write_stamp(target, GOOD, &serde_json::to_string(&good)?)?;
    prune_copies(
        target,
        &good.fingerprint,
        old.as_ref().map(|entry| entry.fingerprint.as_str()),
    );
    Ok(path)
}

/// Keep the current copy, the copy it just replaced, and at most `MAX_COPIES` in all;
/// removing older copies is best effort so open libraries (Windows or lazy loads) stay valid.
fn prune_copies(target: &Path, current: &str, replaced: Option<&str>) {
    let dir = target.join("last-good");
    let Ok(entries) = fs::read_dir(&dir) else {
        return;
    };
    let ext = std::env::consts::DLL_EXTENSION;
    let keep_current = format!("{current}.{ext}");
    let keep_replaced = replaced.map(|fp| format!("{fp}.{ext}"));
    let mut others: Vec<(std::time::SystemTime, PathBuf)> = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(&format!(".{ext}"))
                || name == keep_current
                || keep_replaced.as_deref() == Some(name.as_str())
            {
                return None;
            }
            let modified = entry
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(UNIX_EPOCH);
            Some((modified, entry.path()))
        })
        .collect();
    let keep_extra = MAX_COPIES.saturating_sub(
        1 + usize::from(keep_replaced.as_deref().is_some_and(|r| r != keep_current)),
    );
    if others.len() <= keep_extra {
        return;
    }
    others.sort_by_key(|(modified, _)| std::cmp::Reverse(*modified));
    for (_, path) in others.into_iter().skip(keep_extra) {
        let _ = fs::remove_file(path);
    }
}

/// Preserve a loadable build made by an older version before invalidating or overwriting it.
pub(crate) fn preserve_existing(directory: &Path, name: &str, library: &Path, target: &Path) {
    let real = real_path(directory);
    if let Some(good) = read_good(target)
        && real_path(&good.directory) == real
        && good.shipped == shipped(directory)
        && backup(target, &good.fingerprint).is_file()
    {
        return;
    }
    let Some(old_fp) = super::current_stamp(target) else {
        return;
    };
    if !library.is_file() {
        return;
    }
    // SAFETY: the existing build came from the trusted plugin directory.
    let Ok(plugin) = (unsafe { crate::LoadedPlugin::load(library) }) else {
        return;
    };
    if plugin.name != name {
        return;
    }
    let version = plugin.version.clone();
    // Unload before Cargo overwrites its output on Windows.
    drop(plugin);
    let existing = Candidate {
        name: name.into(),
        version,
        directory: directory.into(),
        library: library.into(),
        fingerprint: old_fp,
        source_crate: true,
        build: None,
        warning: None,
    };
    let _ = preserve(&existing, target);
}

fn read_good(target: &Path) -> Option<Good> {
    let good: Good = serde_json::from_slice(&fs::read(target.join(GOOD)).ok()?).ok()?;
    meerschaum_core::sha256::valid_digest(&good.fingerprint).then_some(good)
}

/// Discard only this installation's recovery copies and build stamp, leaving Cargo's
/// dependency cache and the cross-process lock intact.
pub fn forget_last_good(build_dir: &Path, name: &str, directory: &Path) {
    if !meerschaum_core::terminal_request::is_plugin_name(name) {
        return;
    }
    let target = build_dir.join(name);
    if !target.exists() {
        return;
    }
    let Ok(Some(_lock)) = lock(&target, true) else {
        return;
    };
    let wanted = real_path(directory);
    if let Some(good) = read_good(&target)
        && real_path(&good.directory) != wanted
    {
        return;
    }
    let _ = fs::remove_file(target.join(GOOD));
    let _ = fs::remove_dir_all(target.join("last-good"));
    let _ = invalidate(&target);
}

pub(crate) fn fallback(
    directory: &Path,
    name: &str,
    target: &Path,
    reason: &str,
) -> Option<Candidate> {
    let wanted = real_path(directory);
    let (library, version, id, built) = if let Some(good) = read_good(target)
        && real_path(&good.directory) == wanted
        && good.shipped == shipped(directory)
        && backup(target, &good.fingerprint).is_file()
    {
        (
            backup(target, &good.fingerprint),
            good.version,
            good.fingerprint,
            true,
        )
    } else {
        let library = directory.join(library_name(name));
        if !library.is_file() {
            return None;
        }
        if let Some(record) = super::shipped_source(directory) {
            if record.name != name {
                return None;
            }
            (library, record.version, record.fingerprint, false)
        } else {
            let descriptor: toml::Value =
                toml::from_str(&fs::read_to_string(directory.join("plugin.toml")).ok()?).ok()?;
            if descriptor.get("name")?.as_str()? != name {
                return None;
            }
            (
                library,
                descriptor.get("version")?.as_str()?.to_string(),
                crate::discovery::fingerprint(directory).ok()?,
                false,
            )
        }
    };
    let source = if directory.is_file() {
        meerschaum_core::sha256::digest(&fs::read(directory).ok()?)
    } else {
        super::source_fingerprint(directory).ok()?
    };
    Some(Candidate {
        name: name.into(),
        version,
        directory: directory.into(),
        library,
        fingerprint: meerschaum_core::sha256::digest(format!("fallback:{id}:{source}").as_bytes()),
        source_crate: built,
        build: None,
        warning: Some(format!(
            "Using native plugin at '{}': {reason}. Using the previous version of '{name}'. Compiler output: {}",
            directory.display(),
            target.join(LOG).display()
        )),
    })
}

pub(crate) fn lock(target: &Path, wait: bool) -> io::Result<Option<File>> {
    fs::create_dir_all(target)?;
    let file = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(target.join("mrsm-build.lock"))?;
    if wait {
        match file.lock() {
            Ok(()) => (),
            Err(e) if e.kind() == io::ErrorKind::Unsupported => (),
            Err(e) => return Err(e),
        }
    } else {
        match file.try_lock() {
            Ok(()) => (),
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
            Err(std::fs::TryLockError::Error(e)) if e.kind() == io::ErrorKind::Unsupported => (),
            Err(std::fs::TryLockError::Error(e)) => return Err(e),
        }
    }
    Ok(Some(file))
}

pub(crate) fn invalidate(target: &Path) -> io::Result<()> {
    match fs::remove_file(target.join(STAMP_NAME)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}
