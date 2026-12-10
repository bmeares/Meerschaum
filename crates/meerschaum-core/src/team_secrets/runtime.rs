//! The main API owns publication. Admitted Team launchers only verify the published record.
use super::*;
use sha2::{Digest, Sha256};
use std::io::Write;

const READY: &str = ".published";
const GENERATION: &str = ".publisher";

/// A live API process holds the mount lock. Each restart invalidates old readiness markers.
pub struct Publisher {
    _lock: File,
    store: Store,
}

impl Publisher {
    /// Invalidate launch admission before withdrawing all projected files.
    pub fn suspend(&self) -> io::Result<()> {
        let mount = self.store.mount.as_ref().expect("publisher mount");
        verify_mount(mount)?;
        absent_ok(fs::remove_file(mount.join(GENERATION)))?;
        self.store.withdraw_all()
    }

    /// Only a successful catalog refresh can resume publication after an outage.
    pub fn resume(&self) -> io::Result<()> {
        let mount = self.store.mount.as_ref().expect("publisher mount");
        verify_mount(mount)?;
        if !mount.join(GENERATION).try_exists()? {
            write_bytes(mount, GENERATION, Uuid::new_v4().to_string().as_bytes())?;
        }
        Ok(())
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        if let Err(error) = self.suspend() {
            tracing::error!(%error, "Could not withdraw team credential files");
        }
    }
}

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
    /// Take exclusive ownership of this publication mount for the API service lifetime.
    pub fn start(&self) -> io::Result<Option<Publisher>> {
        let Some(mount) = &self.mount else {
            return Ok(None);
        };
        if !mount.try_exists()? {
            return Ok(None);
        }
        verify_mount(mount)?;
        let lock = File::open(mount)?;
        lock.try_lock()
            .map_err(|_| io::Error::other("Another API owns credential publication."))?;
        let publisher = Publisher {
            _lock: lock,
            store: self.clone(),
        };
        publisher.suspend()?;
        Ok(Some(publisher))
    }

    pub(super) fn generation(&self, mount: &Path) -> io::Result<String> {
        match File::open(mount)?.try_lock_shared() {
            Err(fs::TryLockError::WouldBlock) => fs::read_to_string(mount.join(GENERATION)),
            _ => Err(io::Error::other(
                "A live API credential publisher is required.",
            )),
        }
    }

    fn withdraw_all(&self) -> io::Result<()> {
        let Some(mount) = &self.mount else {
            return Ok(());
        };
        verify_mount(mount)?;
        let mut first_error = None;
        for entry in fs::read_dir(mount)? {
            let entry = entry?;
            if let Some(team) = entry
                .file_name()
                .to_str()
                .and_then(|name| Uuid::parse_str(name).ok())
                && let Err(error) = self.reconcile_team(team, false)
            {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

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

    fn digest(&self, mount: &Path, record: &Path) -> io::Result<String> {
        Ok(format!(
            "{}:{}",
            self.generation(mount)?,
            STANDARD.encode(Sha256::digest(fs::read(record)?))
        ))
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
        let digest = self.digest(mount, record)?;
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

    pub(super) fn withdraw_team(&self, team: Uuid) -> io::Result<()> {
        if let Some(mount) = &self.mount
            && mount.try_exists()?
        {
            verify_mount(mount)?;
            clear(&mount.join(team.to_string()))?;
        }
        Ok(())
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
            let directory = mount.join(team.to_string());
            clear(&directory)?;
            absent_ok(fs::remove_dir(directory))?;
        }
        Ok(())
    }

    /// Identities with ciphertext or a projection, including a partially retired team.
    pub fn recorded_ids(&self) -> io::Result<std::collections::BTreeSet<Uuid>> {
        let mut ids = std::collections::BTreeSet::new();
        let mut directories = vec![&self.records];
        if let Some(mount) = &self.mount
            && mount.try_exists()?
        {
            verify_mount(mount)?;
            directories.push(mount);
        }
        for directory in directories {
            let entries = match fs::read_dir(directory) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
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
        }
        Ok(ids)
    }

    /// Remote Team runtimes have no credential delivery channel.
    pub fn admit_remote_team(&self, team: Uuid) -> io::Result<()> {
        if self.record(team)?.try_exists()? {
            return Err(io::Error::other("Team credentials require host execution."));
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
        let _lock = self.team_lock(&record)?;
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
        if !saved && fs::read_dir(&dir)?.next().is_some() {
            return Err(io::Error::other("Team credential removal is incomplete."));
        }
        if saved && fs::read_to_string(dir.join(READY))? != self.digest(mount, &record)? {
            return Err(io::Error::other(
                "Team credentials have not been published.",
            ));
        }
        Ok(Some(dir))
    }
}
