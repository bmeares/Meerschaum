//! The main API owns publication. Admitted Team launchers only verify the published record.
use super::*;
use sha2::{Digest, Sha256};
use std::io::Write;

const READY: &str = ".published";

pub(super) fn absent_ok(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

pub(super) fn verify_mount(mount: &Path) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = fs::symlink_metadata(mount)?;
        let parent = mount
            .parent()
            .ok_or_else(|| io::Error::other("Missing runtime parent."))?;
        if !meta.is_dir()
            || meta.mode() & 0o077 != 0
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.dev() == fs::metadata(parent)?.dev()
            || fs::metadata("/dev/shm").is_ok_and(|shm| shm.dev() == meta.dev())
            || rustix::fs::statfs(mount)?.f_type as u64 != libc::TMPFS_MAGIC as u64
        {
            return Err(io::Error::other(
                "Expected a dedicated owner-only tmpfs for team credentials.",
            ));
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = mount;
        Err(io::Error::other("Team credential delivery requires Linux."))
    }
}

fn write_bytes(dir: &Path, name: &str, value: &[u8]) -> io::Result<()> {
    let dest = dir.join(name);
    // Holding the per-team writer lock, preserve the current inode when nothing changed.
    if fs::read(&dest).is_ok_and(|bytes| bytes == value) {
        return Ok(());
    }
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(value)?;
    tmp.persist(dest)?;
    Ok(())
}

fn clear(dir: &Path) -> io::Result<()> {
    absent_ok(fs::remove_file(dir.join(READY)))?;
    let entries = match fs::read_dir(dir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        fs::remove_file(entry?.path())?;
    }
    Ok(())
}

impl Store {
    /// Whether the operator has configured storage or the delivery mount for this root.
    pub fn configured(&self) -> io::Result<bool> {
        Ok(self.key_file.try_exists()?
            || self.records.try_exists()?
            || self.mount.as_ref().is_some_and(|mount| mount.exists()))
    }

    pub(super) fn team_lock(&self, record: &Path) -> io::Result<File> {
        crate::team_scope::create_private_dir(&self.records)?;
        let lock = crate::file_lock::open(record.with_extension("lock"))?;
        lock.lock()?;
        Ok(lock)
    }

    fn digest(&self, record: &Path) -> io::Result<String> {
        Ok(STANDARD.encode(Sha256::digest(fs::read(record)?)))
    }

    pub(super) fn publish(&self, team: Uuid, record: &Path, values: &Values) -> io::Result<()> {
        let Some(mount) = &self.mount else {
            return Ok(());
        };
        verify_mount(mount)?;
        let dir = mount.join(team.to_string());
        crate::team_scope::create_private_dir(&dir)?;
        if !record.try_exists()? {
            return clear(&dir);
        }
        let digest = self.digest(record)?;
        if fs::read_to_string(dir.join(READY)).is_ok_and(|v| v == digest) {
            return Ok(());
        }
        absent_ok(fs::remove_file(dir.join(READY)))?;
        let result = (|| {
            for entry in fs::read_dir(&dir)? {
                let entry = entry?;
                if !entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| values.contains_key(name))
                {
                    fs::remove_file(entry.path())?;
                }
            }
            for (name, value) in values {
                if !valid_name(name) {
                    return Err(io::Error::other("Invalid stored credential name."));
                }
                write_bytes(&dir, name, value)?;
            }
            write_bytes(&dir, READY, digest.as_bytes())
        })();
        if result.is_err() {
            clear(&dir)?;
        }
        result
    }

    /// Reconcile the current authoritative membership/placement with encrypted storage.
    /// Keep the directory inode so running sandboxes observe rotations on their next open.
    pub fn reconcile_team(&self, team: Uuid, eligible: bool) -> io::Result<()> {
        if !self.configured()? {
            return Ok(());
        }
        let record = self.record(team)?;
        let _lock = self.team_lock(&record)?;
        let mount = self
            .mount
            .as_ref()
            .ok_or_else(|| io::Error::other("Missing runtime mount."))?;
        verify_mount(mount)?;
        let dir = mount.join(team.to_string());
        if !eligible {
            return clear(&dir);
        }
        if !record.try_exists()? {
            crate::team_scope::create_private_dir(&dir)?;
            return clear(&dir);
        }
        match self.values(team) {
            Ok(values) => self.publish(team, &record, &values),
            Err(e) => {
                clear(&dir)?;
                Err(e)
            }
        }
    }

    /// Wipe a confirmed deleted team's record without requiring a working decryption key.
    pub fn delete_team(&self, team: Uuid) -> io::Result<()> {
        if !self.configured()? {
            return Ok(());
        }
        let record = self.record(team)?;
        let _lock = self.team_lock(&record)?;
        absent_ok(fs::remove_file(record))?;
        if let Some(mount) = &self.mount
            && mount.try_exists()?
        {
            verify_mount(mount)?;
            clear(&mount.join(team.to_string()))?;
        }
        Ok(())
    }

    /// Snapshot of encrypted record UUIDs, excluding locks and temporary files.
    pub fn recorded_ids(&self) -> io::Result<std::collections::BTreeSet<Uuid>> {
        let mut ids = std::collections::BTreeSet::new();
        let entries = match fs::read_dir(&self.records) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ids),
            entries => entries?,
        };
        for entry in entries {
            if let Some(id) = entry?
                .file_name()
                .to_str()
                .and_then(|s| Uuid::parse_str(s).ok())
            {
                ids.insert(id);
            }
        }
        Ok(ids)
    }

    /// Remove published credentials in place when the trusted publisher stops.
    pub fn stop(&self) -> io::Result<()> {
        for id in self.recorded_ids()? {
            self.reconcile_team(id, false)?;
        }
        Ok(())
    }

    /// An admitted launcher can verify publication without opening the master key.
    pub fn published_dir(&self, team: Uuid) -> io::Result<Option<PathBuf>> {
        if !self.configured()? {
            return Ok(None);
        }
        let record = self.record(team)?;
        let mount = self
            .mount
            .as_ref()
            .ok_or_else(|| io::Error::other("Missing runtime mount."))?;
        let saved = record.try_exists()?;
        if let Err(error) = verify_mount(mount) {
            return if saved { Err(error) } else { Ok(None) };
        }
        let dir = mount.join(team.to_string());
        if !saved && !dir.is_dir() {
            return Ok(None);
        }
        if !dir.is_dir() {
            return Err(io::Error::other(
                "Team credential directory is unavailable.",
            ));
        }
        if saved && fs::read_to_string(dir.join(READY))? != self.digest(&record)? {
            return Err(io::Error::other(
                "Team credentials have not been published.",
            ));
        }
        Ok(Some(dir))
    }
}
