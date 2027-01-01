//! Create private backup files and directories and verify their contents and durability.

use super::{Digest, Path, Read, Res, Sha256, StepError, Write};

/// Create `dir` (and its missing parents) readable by the owner only (0700 on Unix): the dumps
/// hold the roles' password hashes.
pub fn private_dir(dir: &Path) -> Res<()> {
    let mut missing = Vec::new();
    let mut probe = Some(dir);
    while let Some(p) = probe {
        if p.exists() {
            break;
        }
        missing.push(p.to_path_buf());
        probe = p.parent();
    }
    std::fs::create_dir_all(dir)
        .map_err(|e| StepError::new(format!("Cannot create '{}': {e}", dir.display())))?;
    #[cfg(unix)]
    for created in missing.iter().chain(std::iter::once(&dir.to_path_buf())) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(created, std::fs::Permissions::from_mode(0o700));
    }
    for created in &missing {
        sync_dir(created)?;
        if let Some(parent) = created.parent() {
            sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Persist directory entries on Unix after recovery-critical creates and renames.
pub fn sync_dir(path: &Path) -> Res<()> {
    #[cfg(unix)]
    std::fs::File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| StepError::new(format!("Cannot sync directory '{}': {e}", path.display())))?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub fn sync_file(path: &Path) -> Res<()> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(cfg!(windows))
        .open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| StepError::new(format!("Cannot sync file '{}': {e}", path.display())))?;
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Create (or truncate) a file readable by the owner only (0600 on Unix).
pub fn private_file(path: &Path) -> Res<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(path)
        .map_err(|e| StepError::new(format!("Cannot write '{}': {e}", path.display())))?;
    #[cfg(unix)]
    {
        // An existing file keeps its mode on open: set it.
        use std::os::unix::fs::PermissionsExt;
        let _ = file.set_permissions(std::fs::Permissions::from_mode(0o600));
    }
    Ok(file)
}

/// Write `bytes` to a private file.
pub fn write_private(path: &Path, bytes: &[u8]) -> Res<()> {
    let mut file = private_file(path)?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| StepError::new(format!("Cannot write/sync '{}': {e}", path.display())))?;
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

/// The SHA-256 of a file (hex), and its size.
pub fn sha256_file(path: &Path) -> Res<(String, u64)> {
    let mut file = std::fs::File::open(path)
        .map_err(|e| StepError::new(format!("Cannot read '{}': {e}", path.display())))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 20];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buffer)
            .map_err(|e| StepError::new(format!("Cannot read '{}': {e}", path.display())))?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        total += n as u64;
    }
    Ok((hex::encode(hasher.finalize()), total))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_files_and_directories() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("backups").join("postgres").join("run");
        private_dir(&nested).unwrap();
        write_private(&nested.join("globals.sql"), b"CREATE ROLE x;\n").unwrap();
        let (sha, size) = sha256_file(&nested.join("globals.sql")).unwrap();
        assert_eq!(size, 15);
        assert_eq!(sha.len(), 64);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(&nested), 0o700);
            assert_eq!(mode(&dir.path().join("backups")), 0o700);
            assert_eq!(mode(&nested.join("globals.sql")), 0o600);
        }
    }
}
