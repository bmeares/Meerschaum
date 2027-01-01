//! Keep an independent copy of a successful ambient build. Cargo may replace or
//! truncate its own output on the next attempt, including on a failed link.
use super::{STAMP_NAME, write_stamp};
use crate::discovery::{Candidate, library_name};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

const GOOD: &str = "mrsm-last-good.json";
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

fn backup(target: &Path, fingerprint: &str) -> PathBuf {
    target
        .join("last-good")
        .join(format!("{fingerprint}.{}", std::env::consts::DLL_EXTENSION))
}

pub(crate) fn preserve(candidate: &Candidate, target: &Path) -> io::Result<()> {
    let good = Good {
        directory: candidate.directory.clone(),
        version: candidate.version.clone(),
        fingerprint: candidate.fingerprint.clone(),
        shipped: shipped(&candidate.directory),
    };
    let path = backup(target, &good.fingerprint);
    fs::create_dir_all(target.join("last-good"))?;
    let temporary = path.with_extension("tmp");
    fs::copy(&candidate.library, &temporary)?;
    fs::rename(temporary, &path)?;
    let old = read_good(target);
    write_stamp(target, GOOD, &serde_json::to_string(&good)?)?;
    if let Some(old) = old
        && old.fingerprint != good.fingerprint
    {
        let _ = fs::remove_file(backup(target, &old.fingerprint));
    }
    Ok(())
}

fn read_good(target: &Path) -> Option<Good> {
    let good: Good = serde_json::from_slice(&fs::read(target.join(GOOD)).ok()?).ok()?;
    meerschaum_core::sha256::valid_digest(&good.fingerprint).then_some(good)
}

/// Discard only this installation's recovery copy, leaving Cargo's cache
/// and the cross-process lock intact.
pub fn forget_last_good(build_dir: &Path, name: &str, directory: &Path) {
    if !meerschaum_core::terminal_request::is_plugin_name(name) {
        return;
    }
    let target = build_dir.join(name);
    if target.join(GOOD).is_file()
        && let Ok(Some(_lock)) = lock(&target, true)
        && let Some(good) = read_good(&target)
        && good.directory == directory
    {
        let _ = fs::remove_file(target.join(GOOD));
        let _ = fs::remove_file(backup(&target, &good.fingerprint));
    }
}

pub(crate) fn fallback(
    directory: &Path,
    name: &str,
    target: &Path,
    reason: &str,
) -> Option<Candidate> {
    let (library, version, id, built) = if let Some(good) = read_good(target)
        && good.directory == directory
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
        file.lock()?;
    } else {
        match file.try_lock() {
            Ok(()) => (),
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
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
