//! Packaging a team plugin for a terminal publish (ADR 0015): the server reads a
//! plugin from the team plugin store (`<root>/team_plugins`, [`plugin_unpack::UNPACKED_DIR`]),
//! which is what a team terminal's plugins directory links to, and builds the archive an API
//! publish would upload.
//!
//! The team's code chooses the plugin's files, so reading them must not let it make the server
//! read or package anything else:
//!
//! - **Bounded depth.** Directories nest at most [`MAX_DIRECTORY_DEPTH`] deep below the plugin,
//!   which also bounds the directory handles held open at once.
//! - **No links.** The store, the plugin and every entry below it are opened relative to their
//!   directory with `O_NOFOLLOW`; a symbolic link anywhere refuses the publish (an unpack install
//!   refuses links in archives too). Names come from the directory listing, so no path is built
//!   from the request and nothing leaves the plugin's directory.
//! - **Only plain files and directories.** A FIFO, socket or device refuses the publish.
//! - **The unpack caps** ([`plugin_unpack::MAX_MEMBERS`], [`plugin_unpack::MAX_MEMBER_BYTES`],
//!   [`plugin_unpack::MAX_ARCHIVE_EXTRACTED_BYTES`]) and the upload limit of `POST /plugins/{name}`
//!   on the compressed archive. Every listed entry counts against the member cap, skipped or not.
//! - **No builds.** A native plugin (`<name>.rs`, or a directory with `plugin.toml` or
//!   `Cargo.toml`) is refused, as for unpack installs.
//! - **Team plugins only.** A plugin of the same name in one of the server's plugins directories is
//!   what the team's plugins directory links to instead (they take precedence), and it is not the
//!   team's to publish: refused.
//!
//! Skipped, as `register plugins` skips them: `__pycache__`, `*.pyc` / `*.pyo` and dotfiles.

use std::path::{Path, PathBuf};

use meerschaum_core::plugin_unpack;

/// What [`package`] built.
#[derive(Debug)]
pub(crate) struct Packaged {
    /// The `.tar.gz` archive (`<name>/...` or `<name>.py`), as `register plugins` builds it.
    pub archive: Vec<u8>,
    /// The plugin's `__version__`, when its source declares a string.
    pub version: Option<String>,
}

/// How deep directories may nest below a published plugin's directory. Each level holds one
/// directory handle open while it is packaged.
pub(crate) const MAX_DIRECTORY_DEPTH: usize = 32;

/// The bounds of one package.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Caps {
    /// Entries listed (files, directories and skipped entries).
    pub members: usize,
    /// Directories nested below the plugin's directory.
    pub depth: usize,
    /// Bytes of one file.
    pub member_bytes: u64,
    /// Bytes of every file.
    pub total_bytes: u64,
    /// Bytes of the compressed archive.
    pub archive_bytes: usize,
}

impl Caps {
    /// The unpack caps and the upload limit of `POST /plugins/{name}`.
    pub(crate) const UNPACK: Caps = Caps {
        members: plugin_unpack::MAX_MEMBERS,
        depth: MAX_DIRECTORY_DEPTH,
        member_bytes: plugin_unpack::MAX_MEMBER_BYTES,
        total_bytes: plugin_unpack::MAX_ARCHIVE_EXTRACTED_BYTES,
        archive_bytes: crate::routes::plugins::ARCHIVE_MAX_BYTES,
    };
}

/// Package the team plugin `name` from `<root_dir>/team_plugins` (see the module docs); `Err` is
/// the refusal to show the member.
pub(crate) fn package(
    root_dir: &Path,
    plugins_dirs: &[PathBuf],
    name: &str,
    caps: Caps,
) -> Result<Packaged, String> {
    if !meerschaum_core::terminal_request::is_plugin_name(name) {
        return Err("Plugin names may only hold letters, digits, `_` and `-`.".into());
    }
    match crate::plugin_jobs::installed_on_host(plugins_dirs, name) {
        Ok(false) => {}
        Ok(true) => {
            return Err(format!(
                "Plugin '{name}' is installed on this server, not in your team's plugins: an \
                 administrator publishes it."
            ));
        }
        Err(e) => return Err(format!("Could not read the server's plugins: {e}")),
    }
    imp::package(&plugin_unpack::unpacked_plugins_dir(root_dir), name, caps)
}

/// Why `name` cannot be published from a terminal: its team's plugins do not hold it.
pub(crate) fn not_in_team_plugins(name: &str) -> String {
    format!(
        "Plugin '{name}' is not in your team's plugins. Create or upload it from the Plugins \
         page of the web console first."
    )
}

fn native(name: &str) -> String {
    format!(
        "Plugin '{name}' is a native plugin, which needs a build: it cannot be published from a \
         team terminal."
    )
}

fn linked(name: &str, relative: &str) -> String {
    format!("Plugin '{name}' holds a link ('{relative}'): links are not published.")
}

fn special(name: &str, relative: &str) -> String {
    format!(
        "Plugin '{name}' holds a special file ('{relative}'): only files and directories are \
         published."
    )
}

fn too_large_compressed(name: &str, caps: Caps) -> String {
    format!(
        "Plugin '{name}' is larger than {} bytes compressed, the upload limit.",
        caps.archive_bytes
    )
}

#[cfg(unix)]
mod imp {
    use std::ffi::CStr;
    use std::io::Read;
    use std::os::fd::{AsFd, OwnedFd};
    use std::path::Path;

    use rustix::fs::{AtFlags, CWD, Dir, FileType, Mode, OFlags, openat, statat};
    use rustix::io::Errno;

    use super::{
        Caps, Packaged, linked, native, not_in_team_plugins, special, too_large_compressed,
    };

    const DIRECTORY: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);
    const FILE: OFlags = OFlags::RDONLY
        .union(OFlags::NOFOLLOW)
        .union(OFlags::NONBLOCK)
        .union(OFlags::CLOEXEC);

    /// An entry of a directory, not followed.
    #[derive(Debug, Clone, Copy)]
    struct Entry {
        file_type: FileType,
        mode: u32,
        mtime: i64,
    }

    /// A raw mode as `u32`: `mode_t` is `u16` on macOS and `u32` on Linux.
    #[allow(clippy::unnecessary_cast)]
    fn mode_bits(raw: rustix::fs::RawMode) -> u32 {
        raw as u32
    }

    /// What an entry is, without following it.
    fn kind(dir: impl AsFd, entry: &str) -> Result<Option<Entry>, Errno> {
        match statat(dir, entry, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => Ok(Some(Entry {
                file_type: FileType::from_raw_mode(stat.st_mode),
                mode: mode_bits(stat.st_mode),
                mtime: stat.st_mtime,
            })),
            Err(Errno::NOENT) => Ok(None),
            Err(e) => Err(e),
        }
    }

    struct Archive {
        builder: tar::Builder<flate2::write::GzEncoder<Vec<u8>>>,
        caps: Caps,
        members: usize,
        total: u64,
        name: String,
        version: Option<String>,
    }

    impl Archive {
        fn count(&mut self) -> Result<(), String> {
            self.members += 1;
            if self.members > self.caps.members {
                return Err(format!(
                    "Plugin '{}' holds more than {} entries.",
                    self.name, self.caps.members
                ));
            }
            Ok(())
        }

        /// Add the regular file `entry` of `dir` as `member`.
        fn file(
            &mut self,
            dir: &OwnedFd,
            entry: &str,
            member: &str,
            mode: u32,
            mtime: i64,
        ) -> Result<(), String> {
            let failed = |e: Errno| format!("Could not read '{member}': {e}");
            let fd = match openat(dir, entry, FILE, Mode::empty()) {
                Ok(fd) => fd,
                Err(Errno::LOOP) => return Err(linked(&self.name, member)),
                Err(e) => return Err(failed(e)),
            };
            let stat = rustix::fs::fstat(&fd).map_err(failed)?;
            if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
                return Err(special(&self.name, member));
            }
            let too_large = || {
                format!(
                    "Plugin '{}' holds a file larger than {} bytes ('{member}').",
                    self.name, self.caps.member_bytes
                )
            };
            let mut bytes = Vec::new();
            std::fs::File::from(fd)
                .take(self.caps.member_bytes + 1)
                .read_to_end(&mut bytes)
                .map_err(|e| format!("Could not read '{member}': {e}"))?;
            if bytes.len() as u64 > self.caps.member_bytes {
                return Err(too_large());
            }
            self.total += bytes.len() as u64;
            if self.total > self.caps.total_bytes {
                return Err(format!(
                    "Plugin '{}' holds more than {} bytes.",
                    self.name, self.caps.total_bytes
                ));
            }
            if self.version.is_none()
                && (member == format!("{}/__init__.py", self.name)
                    || member == format!("{}.py", self.name))
            {
                self.version =
                    meerschaum_core::version::declared_version(&String::from_utf8_lossy(&bytes))
                        .ok()
                        .flatten();
            }
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Regular);
            header.set_size(bytes.len() as u64);
            header.set_mode(mode & 0o755 | 0o644);
            header.set_mtime(mtime.max(0) as u64);
            self.builder
                .append_data(&mut header, member, bytes.as_slice())
                .map_err(|e| format!("Could not package '{member}': {e}"))?;
            if self.builder.get_ref().get_ref().len() > self.caps.archive_bytes {
                return Err(too_large_compressed(&self.name, self.caps));
            }
            Ok(())
        }

        /// Add the files below the directory `dir` (`prefix` is its member path), `depth`
        /// directories below the plugin's.
        fn directory(&mut self, dir: OwnedFd, prefix: &str, depth: usize) -> Result<(), String> {
            let failed = |e: Errno| format!("Could not list '{prefix}': {e}");
            let mut names: Vec<String> = Vec::new();
            for entry in Dir::read_from(&dir).map_err(failed)? {
                let entry = entry.map_err(failed)?;
                let raw: &CStr = entry.file_name();
                let bytes = raw.to_bytes();
                if bytes == b"." || bytes == b".." {
                    continue;
                }
                self.count()?;
                let Ok(name) = std::str::from_utf8(bytes) else {
                    return Err(format!(
                        "Plugin '{}' holds a name that is not UTF-8 in '{prefix}'.",
                        self.name
                    ));
                };
                names.push(name.to_string());
            }
            names.sort();
            for entry in names {
                if entry.starts_with('.')
                    || entry == "__pycache__"
                    || entry.ends_with(".pyc")
                    || entry.ends_with(".pyo")
                {
                    continue;
                }
                let member = format!("{prefix}/{entry}");
                let Some(found) = kind(&dir, entry.as_str())
                    .map_err(|e| format!("Could not read '{member}': {e}"))?
                else {
                    continue;
                };
                match found.file_type {
                    FileType::Symlink => return Err(linked(&self.name, &member)),
                    FileType::Directory if depth >= self.caps.depth => {
                        return Err(format!(
                            "Plugin '{}' nests directories more than {} deep ('{member}').",
                            self.name, self.caps.depth
                        ));
                    }
                    FileType::Directory => {
                        let child = match openat(&dir, entry.as_str(), DIRECTORY, Mode::empty()) {
                            Ok(fd) => fd,
                            Err(Errno::LOOP | Errno::NOTDIR) => {
                                return Err(linked(&self.name, &member));
                            }
                            Err(e) => return Err(format!("Could not open '{member}': {e}")),
                        };
                        self.directory(child, &member, depth + 1)?;
                    }
                    FileType::RegularFile => {
                        self.file(&dir, entry.as_str(), &member, found.mode, found.mtime)?;
                    }
                    _ => return Err(special(&self.name, &member)),
                }
            }
            Ok(())
        }
    }

    pub(super) fn package(store: &Path, name: &str, caps: Caps) -> Result<Packaged, String> {
        let store_fd = match openat(CWD, store, DIRECTORY, Mode::empty()) {
            Ok(fd) => fd,
            Err(Errno::NOENT) => return Err(not_in_team_plugins(name)),
            Err(Errno::LOOP | Errno::NOTDIR) => {
                return Err("The team plugin store must be a directory, not a link.".into());
            }
            Err(e) => return Err(format!("Could not read the team plugin store: {e}")),
        };
        let look = |entry: &str| {
            kind(&store_fd, entry).map_err(|e| format!("Could not read the team plugin store: {e}"))
        };
        if look(&format!("{name}.rs"))?.is_some() {
            return Err(native(name));
        }
        let package = look(name)?;
        let module = look(&format!("{name}.py"))?;
        for (found, entry) in [
            (&package, name.to_string()),
            (&module, format!("{name}.py")),
        ] {
            if found.is_some_and(|found| found.file_type == FileType::Symlink) {
                return Err(linked(name, &entry));
            }
        }
        let mut archive = Archive {
            builder: tar::Builder::new(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::default(),
            )),
            caps,
            members: 0,
            total: 0,
            name: name.to_string(),
            version: None,
        };
        archive.builder.mode(tar::HeaderMode::Deterministic);
        match (
            package.map(|found| found.file_type),
            module.map(|found| found.file_type),
        ) {
            (Some(_), Some(_)) => {
                return Err(format!(
                    "Plugin '{name}' is both a package and a module in your team's plugins: \
                     keep one."
                ));
            }
            (Some(FileType::Directory), None) => {
                let dir = match openat(&store_fd, name, DIRECTORY, Mode::empty()) {
                    Ok(fd) => fd,
                    Err(Errno::LOOP | Errno::NOTDIR) => return Err(linked(name, name)),
                    Err(e) => return Err(format!("Could not open plugin '{name}': {e}")),
                };
                for manifest in ["plugin.toml", "Cargo.toml"] {
                    if kind(&dir, manifest)
                        .map_err(|e| format!("Could not read plugin '{name}': {e}"))?
                        .is_some()
                    {
                        return Err(native(name));
                    }
                }
                match kind(&dir, "__init__.py")
                    .map_err(|e| format!("Could not read plugin '{name}': {e}"))?
                    .map(|found| found.file_type)
                {
                    Some(FileType::RegularFile) => {}
                    Some(FileType::Symlink) => {
                        return Err(linked(name, &format!("{name}/__init__.py")));
                    }
                    _ => return Err(not_in_team_plugins(name)),
                }
                archive.count()?;
                archive.directory(dir, name, 0)?;
            }
            (None, Some(FileType::RegularFile)) => {
                let found = module.expect("a module was found");
                archive.count()?;
                let entry = format!("{name}.py");
                archive.file(&store_fd, &entry, &entry, found.mode, found.mtime)?;
            }
            (None, None) => return Err(not_in_team_plugins(name)),
            _ => {
                return Err(format!(
                    "Plugin '{name}' in your team's plugins is not a file or a directory."
                ));
            }
        }
        let version = archive.version.take();
        let bytes = archive
            .builder
            .into_inner()
            .and_then(|gz| gz.finish())
            .map_err(|e| format!("Could not package plugin '{name}': {e}"))?;
        if bytes.len() > caps.archive_bytes {
            return Err(too_large_compressed(name, caps));
        }
        Ok(Packaged {
            archive: bytes,
            version,
        })
    }
}

#[cfg(not(unix))]
mod imp {
    use std::path::Path;

    use super::{Caps, Packaged};

    pub(super) fn package(_store: &Path, _name: &str, _caps: Caps) -> Result<Packaged, String> {
        Err("Team terminals publish plugins only on Unix servers.".into())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::unix::fs::symlink;

    const SMALL: Caps = Caps {
        members: 50,
        depth: 4,
        member_bytes: 1024,
        total_bytes: 4096,
        archive_bytes: 64 * 1024,
    };

    struct Root {
        dir: tempfile::TempDir,
    }

    impl Root {
        fn new() -> Root {
            let root = Root {
                dir: tempfile::tempdir().unwrap(),
            };
            std::fs::create_dir_all(root.store()).unwrap();
            std::fs::create_dir_all(root.plugins()).unwrap();
            root
        }
        fn path(&self) -> &Path {
            self.dir.path()
        }
        fn store(&self) -> PathBuf {
            self.path().join("team_plugins")
        }
        fn plugins(&self) -> PathBuf {
            self.path().join("plugins")
        }
        fn write(&self, relative: &str, text: &str) {
            let path = self.store().join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        fn package(&self, name: &str, caps: Caps) -> Result<Packaged, String> {
            package(self.path(), &[self.plugins()], name, caps)
        }
    }

    /// The members of an archive and their contents.
    fn members(archive: &[u8]) -> Vec<(String, String)> {
        let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(archive));
        let mut out = Vec::new();
        for entry in tar.entries().unwrap() {
            let mut entry = entry.unwrap();
            let path = entry.path().unwrap().to_string_lossy().into_owned();
            let mut text = String::new();
            entry.read_to_string(&mut text).unwrap();
            out.push((path, text));
        }
        out
    }

    #[test]
    fn a_package_is_archived_like_register_plugins() {
        let root = Root::new();
        root.write("gauge/__init__.py", "__version__ = '1.2.3'\n");
        root.write("gauge/sub/util.py", "x = 1\n");
        root.write("gauge/__pycache__/x.cpython-312.pyc", "junk");
        root.write("gauge/stale.pyc", "junk");
        root.write("gauge/.env", "SECRET=1");
        let packaged = root.package("gauge", SMALL).unwrap();
        assert_eq!(packaged.version.as_deref(), Some("1.2.3"));
        assert_eq!(
            members(&packaged.archive),
            [
                ("gauge/__init__.py".into(), "__version__ = '1.2.3'\n".into()),
                ("gauge/sub/util.py".into(), "x = 1\n".into()),
            ]
        );
    }

    #[test]
    fn a_module_is_archived_as_its_file() {
        let root = Root::new();
        root.write("meter.py", "__version__ = \"0.1\"\nprint(1)\n");
        let packaged = root.package("meter", SMALL).unwrap();
        assert_eq!(packaged.version.as_deref(), Some("0.1"));
        assert_eq!(
            members(&packaged.archive),
            [(
                "meter.py".to_string(),
                "__version__ = \"0.1\"\nprint(1)\n".to_string()
            )]
        );
    }

    /// A terminal publish reads the version `register plugins` reads (v4 `Plugin._install`'s
    /// scan; the CLI's `plugin_admin` tests hold the same sources and versions).
    #[test]
    fn the_version_is_the_one_register_plugins_reads() {
        for (source, version) in [
            ("__version__ = '1.0'  # bump on release\n", Some("1.0")),
            ("__version__ = 'a=b'\n", None),
            ("__version__ = 2\n", Some("2")),
        ] {
            let root = Root::new();
            root.write("meter.py", source);
            let packaged = root.package("meter", SMALL).unwrap();
            assert_eq!(packaged.version.as_deref(), version, "{source}");
        }
    }

    #[test]
    fn links_are_never_followed() {
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret.py"), "password = 1\n").unwrap();
        // A link inside the plugin, to a file or a directory outside it.
        for (link, target) in [
            ("gauge/secret.py", outside.path().join("secret.py")),
            ("gauge/sub", outside.path().to_path_buf()),
            ("gauge/__init__.py", outside.path().join("secret.py")),
        ] {
            let root = Root::new();
            if link != "gauge/__init__.py" {
                root.write("gauge/__init__.py", "");
            }
            std::fs::create_dir_all(root.store().join("gauge")).unwrap();
            symlink(&target, root.store().join(link)).unwrap();
            let refusal = root.package("gauge", SMALL).unwrap_err();
            assert!(refusal.contains("holds a link"), "{link}: {refusal}");
        }
        // The plugin itself, as a package or a module.
        let root = Root::new();
        symlink(outside.path(), root.store().join("gauge")).unwrap();
        assert!(root.package("gauge", SMALL).unwrap_err().contains("link"));
        let root = Root::new();
        symlink(
            outside.path().join("secret.py"),
            root.store().join("gauge.py"),
        )
        .unwrap();
        assert!(root.package("gauge", SMALL).unwrap_err().contains("link"));
        // The store.
        let root = Root::new();
        std::fs::remove_dir(root.store()).unwrap();
        std::fs::create_dir_all(outside.path().join("gauge")).unwrap();
        std::fs::write(outside.path().join("gauge/__init__.py"), "").unwrap();
        symlink(outside.path(), root.store()).unwrap();
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("not a link")
        );
    }

    #[test]
    fn names_that_leave_the_store_are_refused() {
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        for name in ["../gauge", "/etc", "..", "gauge/..", ""] {
            let refusal = root.package(name, SMALL).unwrap_err();
            assert!(
                refusal.contains("Plugin names may only"),
                "{name}: {refusal}"
            );
        }
    }

    #[test]
    fn special_files_are_refused() {
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            root.store().join("gauge/pipe"),
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_raw_mode(0o600),
            0,
        )
        .unwrap();
        let refusal = root.package("gauge", SMALL).unwrap_err();
        assert!(refusal.contains("special file"), "{refusal}");
    }

    #[test]
    fn the_unpack_caps_hold() {
        // One file too large.
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        root.write("gauge/big.py", &"x".repeat(1025));
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("larger than 1024 bytes")
        );
        // Too many bytes in all.
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        for i in 0..5 {
            root.write(&format!("gauge/f{i}.py"), &"x".repeat(1000));
        }
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("more than 4096 bytes")
        );
        // Too many entries, skipped ones included.
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        for i in 0..60 {
            root.write(&format!("gauge/.hidden{i}"), "");
        }
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("more than 50 entries")
        );
        // Too large compressed.
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        let noise: String = (0..1000u32)
            .map(|i| char::from(b'a' + (i.wrapping_mul(2654435761) >> 27) as u8 % 26))
            .collect();
        root.write("gauge/noise.py", &noise);
        let tight = Caps {
            archive_bytes: 200,
            ..SMALL
        };
        assert!(
            root.package("gauge", tight)
                .unwrap_err()
                .contains("upload limit")
        );
        // The real caps are the unpack install's.
        assert_eq!(Caps::UNPACK.members, plugin_unpack::MAX_MEMBERS);
        assert_eq!(Caps::UNPACK.member_bytes, plugin_unpack::MAX_MEMBER_BYTES);
        assert_eq!(
            Caps::UNPACK.total_bytes,
            plugin_unpack::MAX_ARCHIVE_EXTRACTED_BYTES
        );
    }

    /// A chain of nested directories (each level one more open handle) is refused past the depth
    /// limit before any of its handles pile up, whatever the member cap.
    #[test]
    fn a_deep_chain_of_directories_is_refused() {
        let roomy = Caps {
            members: 100_000,
            depth: MAX_DIRECTORY_DEPTH,
            ..SMALL
        };
        let chain = |levels: usize| {
            let mut relative = "gauge".to_string();
            for _ in 0..levels {
                relative.push_str("/d");
            }
            format!("{relative}/leaf.py")
        };
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        root.write(&chain(MAX_DIRECTORY_DEPTH), "x = 1\n");
        let packaged = root.package("gauge", roomy).unwrap();
        assert!(
            members(&packaged.archive)
                .iter()
                .any(|(path, _)| path == &chain(MAX_DIRECTORY_DEPTH))
        );

        let root = Root::new();
        root.write("gauge/__init__.py", "");
        root.write(&chain(MAX_DIRECTORY_DEPTH * 8), "x = 1\n");
        let refusal = root.package("gauge", roomy).unwrap_err();
        assert!(
            refusal.contains(&format!(
                "nests directories more than {MAX_DIRECTORY_DEPTH} deep"
            )),
            "{refusal}"
        );
        assert_eq!(Caps::UNPACK.depth, MAX_DIRECTORY_DEPTH);
    }

    #[test]
    fn native_and_server_plugins_are_refused() {
        let root = Root::new();
        root.write("gauge.rs", "//! native\n");
        assert!(root.package("gauge", SMALL).unwrap_err().contains("native"));
        for manifest in ["plugin.toml", "Cargo.toml"] {
            let root = Root::new();
            root.write("gauge/__init__.py", "");
            root.write(&format!("gauge/{manifest}"), "");
            assert!(root.package("gauge", SMALL).unwrap_err().contains("native"));
        }
        let root = Root::new();
        root.write("gauge/__init__.py", "");
        std::fs::write(root.plugins().join("gauge.py"), "").unwrap();
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("installed on this server")
        );
        let root = Root::new();
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("not in your team")
        );
        root.write("gauge/readme.md", "");
        assert!(
            root.package("gauge", SMALL)
                .unwrap_err()
                .contains("not in your team")
        );
    }
}
