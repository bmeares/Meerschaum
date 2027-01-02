//! Plugin sources on disk: discovery by v4's rule, `required` read from source text, archive
//! extraction, `.mrsm_origins.json`, and the rollback copies `Plugin.install` keeps.
//!
//! # Discovery (`get_plugins_names`)
//!
//! v4 lists the entries of the symlink farm `<root>/.internal/plugins` (every non-hidden entry of
//! every plugins directory except `__pycache__` and `__init__.py`) and keeps the ones
//! `Plugin.is_installed()` accepts, which is a file-system test: a directory with an
//! `__init__.py`, or a `<name>.py` file. A plugin is **never imported** to decide: a plugin
//! whose import fails is listed (released v4.1.4: `show plugins` prints it, `setup plugins`
//! counts it, and the import error is only warned about when something imports it), and a
//! directory without `__init__.py` is not. The first plugins directory providing a name wins.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use meerschaum_core::plugin_unpack::{MAX_ARCHIVE_EXTRACTED_BYTES, MAX_MEMBER_BYTES, MAX_MEMBERS};
use serde_json::Value as Json;

/// The source of an installed plugin: `dir/name/__init__.py` or `dir/name.py`.
pub fn plugin_file(dirs: &[PathBuf], name: &str) -> Option<PathBuf> {
    for dir in dirs {
        let package = dir.join(name).join("__init__.py");
        if package.is_file() {
            return Some(package);
        }
        let module = dir.join(format!("{name}.py"));
        if module.is_file() {
            return Some(module);
        }
    }
    None
}

/// Whether `dir/entry` is a native (C-ABI) plugin: a directory with a `plugin.toml`.
pub fn is_native_plugin_dir(path: &Path) -> bool {
    path.is_dir() && path.join("plugin.toml").is_file()
}

/// Native source or library directory, without compiling or loading it.
pub fn native_plugin_path(dirs: &[PathBuf], name: &str) -> Option<PathBuf> {
    dirs.iter().find_map(|dir| {
        let package = dir.join(name);
        if is_native_plugin_dir(&package) {
            return Some(package);
        }
        let file = dir.join(format!("{name}.rs"));
        file.is_file().then_some(file)
    })
}

/// Editable native entry point. A binary-only package has no source to edit.
pub fn native_source(path: &Path) -> Option<PathBuf> {
    if path.is_file() {
        return Some(path.to_path_buf());
    }
    if let Some(file) = meerschaum_plugin::source::packaged_single_file(path) {
        return Some(file);
    }
    let manifest = std::fs::read_to_string(path.join("Cargo.toml")).ok()?;
    let cargo: toml::Value = toml::from_str(&manifest).ok()?;
    let relative = cargo
        .get("lib")
        .and_then(|lib| lib.get("path"))
        .and_then(toml::Value::as_str)
        .unwrap_or("src/lib.rs");
    if !Path::new(relative).components().all(|c| {
        matches!(
            c,
            std::path::Component::Normal(_) | std::path::Component::CurDir
        )
    }) {
        return None;
    }
    let source = path.join(relative);
    source.is_file().then_some(source)
}

/// Native descriptors carry versions without importing the plugin; a single `.rs` file declares
/// `const VERSION: &str = "...";` (falling back to `plugin.toml` when packaged).
pub fn native_version(path: &Path) -> Option<String> {
    if path.is_file() {
        return meerschaum_plugin::source::single_file_metadata(path)
            .ok()?
            .version;
    }
    if let Some(single) = meerschaum_plugin::source::packaged_single_file(path)
        && let Some(version) = meerschaum_plugin::source::single_file_metadata(&single)
            .ok()
            .and_then(|meta| meta.version)
    {
        return Some(version);
    }
    let text = std::fs::read_to_string(path.join("plugin.toml")).ok()?;
    let descriptor: toml::Value = toml::from_str(&text).ok()?;
    descriptor.get("version")?.as_str().map(str::to_owned)
}

/// The installed Python plugin names (v4's rule, see the module docs), in directory order with
/// each directory's entries sorted by name (v4 lists the farm in file-system order).
pub fn python_plugin_names(dirs: &[PathBuf]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut items: Vec<String> = entries
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        items.sort();
        for item in items {
            if item.starts_with('.') || item == "__pycache__" || item == "__init__.py" {
                continue;
            }
            let path = dir.join(&item);
            let name = if path.is_dir() {
                item.clone()
            } else if let Some(stem) = item.strip_suffix(".py") {
                stem.to_string()
            } else {
                continue;
            };
            if !names.contains(&name) && plugin_file(dirs, &name).is_some() {
                names.push(name);
            }
        }
    }
    names
}

/// Python plugin names plus native plugin directories, native names shadowing Python ones
/// (a name appears once, at the position its first directory gives it).
pub fn installed_plugin_names(dirs: &[PathBuf]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut items: Vec<String> = entries
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        items.sort();
        for item in items {
            if item.starts_with('.') || item == "__pycache__" || item == "__init__.py" {
                continue;
            }
            let path = dir.join(&item);
            // A native directory and a Python package directory both name the plugin after it.
            let name = if path.is_dir() {
                item.clone()
            } else if let Some(stem) = item
                .strip_suffix(".py")
                .or_else(|| item.strip_suffix(".rs"))
            {
                stem.to_string()
            } else {
                continue;
            };
            if names.contains(&name) {
                continue;
            }
            if native_plugin_path(dirs, &name).is_some() || plugin_file(dirs, &name).is_some() {
                names.push(name);
            }
        }
    }
    names
}

/// A plugin name every action may turn into a path (`<plugins>/<name>.py`, `venvs/<name>`,
/// `.archives/<name>.tar.gz`): not empty, no path separators or NUL, no `..`, no leading `.`,
/// and not `mrsm` (the shared core virtual environment). One check for every action; v4 trusts
/// the name and `uninstall plugins ../.. --force` would remove a directory outside `venvs/`.
pub fn validate_plugin_name(name: &str) -> Result<(), String> {
    let invalid = name.is_empty()
        || name.contains(['/', '\\', '\0'])
        || name.contains("..")
        || name.starts_with('.')
        || name == "mrsm";
    if invalid {
        return Err(format!("Invalid plugin name: '{name}'"));
    }
    Ok(())
}

/// `Plugin.__init__`'s split of `name@repo` on the repository separator: `(name, repo)`.
/// More than one separator is v4's `error(f"Invalid plugin name: '{name}'")`; so is a name
/// [`validate_plugin_name`] refuses.
pub fn split_repo(name: &str, separator: &str) -> Result<(String, Option<String>), String> {
    let (plugin, repository) = if !name.contains(separator) {
        (name.to_string(), None)
    } else {
        let parts: Vec<&str> = name.split(separator).collect();
        if parts.len() != 2 {
            return Err(format!("Invalid plugin name: '{name}'"));
        }
        (parts[0].to_string(), Some(parts[1].to_string()))
    };
    validate_plugin_name(&plugin).map_err(|_| format!("Invalid plugin name: '{name}'"))?;
    Ok((plugin, repository))
}

/// The `required` list declared in a plugin's source text, for plugins whose import fails (the
/// manifest has nothing for them).
///
/// Mirrors `Plugin.get_dependencies()`'s module-less AST parse: scans top-level statements
/// (skipping comments, strings/docstrings, and indented blocks) for the last module-level
/// `required[: annotation] = <expr>` assignment and evaluates `<expr>` with `literal_eval`.
///
/// PARITY (deliberate repair): v4's regex + `.replace('=', '', 1)` deleted the first `=` inside
/// the list (`'pandas>=2.0'` became `'pandas>2.0'`), missed line 1, matched `required_other =`,
/// and truncated at `]` inside strings or comments.
pub fn static_required(text: &str) -> Result<Vec<String>, String> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    if !text.contains("required") {
        return Ok(Vec::new());
    }
    let Some(rhs) = find_top_level_required_rhs(text)? else {
        return Ok(Vec::new());
    };
    match crate::pyliteral::literal_eval(rhs.trim()) {
        Ok(crate::value::PyValue::List(items) | crate::value::PyValue::Tuple(items)) => {
            Ok(items.iter().map(crate::value::PyValue::py_str).collect())
        }
        Ok(crate::value::PyValue::None) => Ok(Vec::new()),
        Ok(_) | Err(_) => Err("malformed node or string".to_string()),
    }
}

fn is_py_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

fn skip_comment(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
    }
    i
}

fn skip_string(text: &str, start: usize) -> usize {
    let bytes = text.as_bytes();
    let quote = bytes[start];
    let triple = bytes[start..].starts_with(&[quote, quote, quote]);
    let mut i = start + if triple { 3 } else { 1 };
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 1;
            if i < bytes.len() {
                i += text[i..].chars().next().map_or(0, char::len_utf8);
            }
            continue;
        }
        if triple {
            if bytes[i..].starts_with(&[quote, quote, quote]) {
                return i + 3;
            }
        } else if bytes[i] == quote {
            return i + 1;
        } else if bytes[i] == b'\n' {
            return i;
        }
        i += 1;
    }
    bytes.len()
}

fn skip_hws_and_continuations(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        match bytes[i] {
            b' ' | b'\t' | b'\r' => i += 1,
            b'\\' if bytes.get(i + 1) == Some(&b'\n') => i += 2,
            b'\\' if bytes.get(i + 1) == Some(&b'\r') && bytes.get(i + 2) == Some(&b'\n') => {
                i += 3;
            }
            _ => break,
        }
    }
    i
}

/// Find the RHS expression slice of the last top-level `required[: annotation] = <expr>`
/// assignment, skipping docstrings, comments, and indented blocks.
fn find_top_level_required_rhs(text: &str) -> Result<Option<&str>, String> {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut at_line_start = true;
    let mut last_rhs: Option<&str> = None;

    while i < bytes.len() {
        if at_line_start && depth == 0 {
            at_line_start = false;
            if bytes[i..].starts_with(b"required")
                && !bytes
                    .get(i + "required".len())
                    .copied()
                    .is_some_and(is_py_ident_byte)
            {
                let mut j = skip_hws_and_continuations(bytes, i + "required".len());
                if bytes.get(j) == Some(&b':') {
                    j += 1;
                    let mut ann_depth = 0usize;
                    while j < bytes.len() {
                        match bytes[j] {
                            b'\'' | b'"' => {
                                j = skip_string(text, j);
                                continue;
                            }
                            b'#' => {
                                j = skip_comment(bytes, j);
                                continue;
                            }
                            b'\\' if bytes.get(j + 1) == Some(&b'\n') => {
                                j += 2;
                                continue;
                            }
                            b'\\'
                                if bytes.get(j + 1) == Some(&b'\r')
                                    && bytes.get(j + 2) == Some(&b'\n') =>
                            {
                                j += 3;
                                continue;
                            }
                            b'(' | b'[' | b'{' => ann_depth += 1,
                            b')' | b']' | b'}' => ann_depth = ann_depth.saturating_sub(1),
                            b'\n' if ann_depth == 0 => break,
                            b'=' if ann_depth == 0
                                && bytes.get(j + 1) != Some(&b'=')
                                && bytes.get(j.saturating_sub(1)) != Some(&b':') =>
                            {
                                break;
                            }
                            _ => {}
                        }
                        j += 1;
                    }
                }
                if bytes.get(j) == Some(&b'=') && bytes.get(j + 1) != Some(&b'=') {
                    let rhs_start = skip_hws_and_continuations(bytes, j + 1);
                    let mut k = rhs_start;
                    let mut expr_depth = 0usize;
                    let mut first_opener: Option<u8> = None;
                    while k < bytes.len() {
                        match bytes[k] {
                            b'\'' | b'"' => {
                                k = skip_string(text, k);
                                continue;
                            }
                            b'#' => {
                                k = skip_comment(bytes, k);
                                continue;
                            }
                            b'\\' if bytes.get(k + 1) == Some(&b'\n') => {
                                k += 2;
                                continue;
                            }
                            b'\\'
                                if bytes.get(k + 1) == Some(&b'\r')
                                    && bytes.get(k + 2) == Some(&b'\n') =>
                            {
                                k += 3;
                                continue;
                            }
                            b @ (b'(' | b'[' | b'{') => {
                                if first_opener.is_none() && expr_depth == 0 {
                                    first_opener = Some(b);
                                }
                                expr_depth += 1;
                            }
                            b')' | b']' | b'}' => {
                                expr_depth = expr_depth.saturating_sub(1);
                            }
                            b'\n' | b';' if expr_depth == 0 => break,
                            _ => {}
                        }
                        k += 1;
                    }
                    if expr_depth > 0 {
                        let opener = first_opener.unwrap_or(b'[') as char;
                        return Err(format!("'{opener}' was never closed"));
                    }
                    last_rhs = Some(&text[rhs_start..k]);
                    i = k;
                    continue;
                }
            }
        }

        match bytes[i] {
            b'\'' | b'"' => {
                i = skip_string(text, i);
                continue;
            }
            b'#' => {
                i = skip_comment(bytes, i);
                continue;
            }
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b'\n' => at_line_start = true,
            _ => {}
        }
        i += 1;
    }

    Ok(last_rhs)
}

/// `safely_extract_tar(tarf, output_dir)` for a `.tar.gz`, streaming members to disk.
///
/// Every member must stay inside `output_dir` (v4 compares the absolute paths and raises
/// `Attempted Path Traversal in Tar File`; here by path components, see below). Deviations from v4,
/// which unpacks links: symbolic and hard links are refused outright (a link can point a later
/// member outside the directory, and a lexical check cannot see that), the canonical parent of
/// every destination is checked against the canonical `output_dir` on disk before each write, and
/// a regular member larger than [`MAX_MEMBER_BYTES`] is refused, as is an archive of more than
/// [`MAX_MEMBERS`] members or [`MAX_ARCHIVE_EXTRACTED_BYTES`] in all. `output_dir` should be empty.
pub fn extract_archive(archive: &[u8], output_dir: &Path) -> Result<(), String> {
    const TRAVERSAL: &str = "Attempted Path Traversal in Tar File";
    let decoder = flate2::read::GzDecoder::new(archive);
    let mut tar = tar::Archive::new(decoder);
    std::fs::create_dir_all(output_dir).map_err(|e| e.to_string())?;
    let canonical_root = output_dir.canonicalize().map_err(|e| e.to_string())?;
    let abs_directory = absolute_lexical(output_dir);
    let entries = tar.entries().map_err(|e| e.to_string())?;
    let mut written: u64 = 0;
    for (index, entry) in entries.enumerate() {
        if index >= MAX_MEMBERS {
            return Err(format!(
                "Plugin archives may hold at most {MAX_MEMBERS} members."
            ));
        }
        let mut entry = entry.map_err(|e| e.to_string())?;
        let name = entry.path().map_err(|e| e.to_string())?.into_owned();
        // The shipped-source record is written only by the installer, never trusted from archives.
        if name
            .components()
            .any(|c| c.as_os_str() == meerschaum_plugin::source::SHIPPED)
        {
            continue;
        }
        let destination = output_dir.join(&name);
        // Deviation from v4: `Path::starts_with` compares components. v4 compares the strings, so
        // a member such as `../<name>.txt` next to the directory `<name>` passes its check
        // (`safely_extract_tar`: `abs_target.startswith(abs_directory)`).
        if !absolute_lexical(&destination).starts_with(&abs_directory) {
            return Err(TRAVERSAL.into());
        }
        let entry_type = entry.header().entry_type();
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            return Err(format!(
                "Links are not allowed in plugin archives: '{}'",
                name.display()
            ));
        }
        if !(entry_type.is_dir() || entry_type.is_file()) {
            // Pax headers, devices and other special members carry nothing a plugin needs.
            continue;
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            let canonical_parent = parent.canonicalize().map_err(|e| e.to_string())?;
            if !canonical_parent.starts_with(&canonical_root) {
                return Err(TRAVERSAL.into());
            }
        }
        if entry_type.is_dir() {
            std::fs::create_dir_all(&destination).map_err(|e| e.to_string())?;
            continue;
        }
        let mode = entry.header().mode().unwrap_or(0o644);
        let mtime = entry.header().mtime().ok();
        let mut file = std::fs::File::create(&destination).map_err(|e| e.to_string())?;
        let copied = std::io::copy(&mut (&mut entry).take(MAX_MEMBER_BYTES + 1), &mut file)
            .map_err(|e| e.to_string())?;
        if copied > MAX_MEMBER_BYTES {
            drop(file);
            let _ = std::fs::remove_file(&destination);
            return Err(format!(
                "Archive member '{}' is larger than {} MiB",
                name.display(),
                MAX_MEMBER_BYTES / (1024 * 1024)
            ));
        }
        written += copied;
        if written > MAX_ARCHIVE_EXTRACTED_BYTES {
            drop(file);
            let _ = std::fs::remove_file(&destination);
            return Err(format!(
                "Plugin archives may hold at most {} MiB.",
                MAX_ARCHIVE_EXTRACTED_BYTES / (1024 * 1024)
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(std::fs::Permissions::from_mode(mode & 0o755 | 0o600));
        }
        #[cfg(not(unix))]
        let _ = mode;
        if let Some(mtime) = mtime {
            let _ =
                file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(mtime));
        }
    }
    Ok(())
}

/// Copy files from the target archive into `destination`, skipping any forged shipped record.
fn copy_target_tree(source: &Path, destination: &Path) -> std::io::Result<()> {
    if source
        .file_name()
        .is_some_and(|n| n == meerschaum_plugin::source::SHIPPED)
    {
        return Ok(());
    }
    let meta = std::fs::symlink_metadata(source)?;
    if meta.is_dir() {
        std::fs::create_dir_all(destination)?;
        for entry in std::fs::read_dir(source)? {
            let entry = entry?;
            copy_target_tree(&entry.path(), &destination.join(entry.file_name()))?;
        }
        return Ok(());
    }
    copy_path(source, destination)
}

/// Overlay files from the verified source archive onto the staged target package:
/// - Files covered by the verified source digest win over the target archive.
/// - The loader's native library (`library_name(name)`, case-insensitive) at the root is never
///   taken from the source archive.
/// - Other files are copied only when the target archive does not ship them.
fn overlay_source_tree(
    root: &Path,
    source: &Path,
    destination: &Path,
    verified: &std::collections::HashSet<PathBuf>,
    library: &str,
) -> std::io::Result<()> {
    if source
        .file_name()
        .is_some_and(|n| n == meerschaum_plugin::source::SHIPPED)
    {
        return Ok(());
    }
    let rel = source.strip_prefix(root).unwrap_or(source);
    let meta = std::fs::symlink_metadata(source)?;
    if meta.is_dir() {
        if std::fs::symlink_metadata(destination).is_ok_and(|d| !d.is_dir()) {
            if rel.as_os_str().is_empty() || verified.iter().any(|v| v.starts_with(rel)) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!(
                        "target archive has a non-directory at verified source path '{}'",
                        rel.display()
                    ),
                ));
            }
            return Ok(());
        }
        std::fs::create_dir_all(destination)?;
        for entry in std::fs::read_dir(source)? {
            let entry = entry?;
            overlay_source_tree(
                root,
                &entry.path(),
                &destination.join(entry.file_name()),
                verified,
                library,
            )?;
        }
        return Ok(());
    }
    if rel.parent().is_none_or(|p| p.as_os_str().is_empty())
        && rel
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.eq_ignore_ascii_case(library))
    {
        return Ok(());
    }
    if verified.contains(rel) {
        if std::fs::symlink_metadata(destination).is_ok() {
            remove_path(destination)?;
        }
        return copy_path(source, destination);
    }
    if std::fs::symlink_metadata(destination).is_ok() {
        return Ok(());
    }
    copy_path(source, destination)
}

/// Combine the target archive's binary package with the verified source archive.
/// Only files covered by the verified source digest override the target archive;
/// the loader's root native library is never taken from the source archive.
pub(super) fn stage_native_source(
    binary: &Path,
    name: &str,
    bytes: &[u8],
) -> Result<tempfile::TempDir, Box<dyn std::error::Error>> {
    let library = meerschaum_plugin::discovery::library_name(name);
    if !binary.join(&library).is_file() {
        return Err("missing native library in target archive".into());
    }
    let stage = tempfile::tempdir_in(binary.parent().ok_or("missing package parent")?)?;
    let src_stage = stage.path().join(".src");
    std::fs::create_dir(&src_stage)?;
    extract_archive(bytes, &src_stage)?;
    let src_pkg = src_stage.join(name);
    let single = src_stage.join(format!("{name}.rs"));
    if std::fs::read_dir(&src_stage)?.count() != 1 {
        return Err("unexpected archive members".into());
    }
    if single.is_file() {
        std::fs::create_dir(&src_pkg)?;
        std::fs::rename(&single, src_pkg.join(format!("{name}.rs")))?;
    } else if !src_pkg.join("Cargo.toml").is_file() || native_source(&src_pkg).is_none() {
        return Err("missing crate sources".into());
    }
    let verified: std::collections::HashSet<PathBuf> =
        meerschaum_plugin::source::source_file_paths(&src_pkg)?
            .into_iter()
            .collect();
    let package = stage.path().join(name);
    copy_target_tree(binary, &package)?;
    overlay_source_tree(&src_pkg, &src_pkg, &package, &verified, &library)?;
    std::fs::remove_dir_all(&src_stage)?;
    meerschaum_plugin::source::record_shipped_source(&package)?;
    Ok(stage)
}

/// `os.path.abspath`: make absolute and collapse `.` and `..` lexically.
fn absolute_lexical(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// `plugins/_origins.py`: the `.mrsm_origins.json` of one plugins directory.
pub fn read_origins(dir: &Path, filename: &str) -> BTreeMap<String, String> {
    let Ok(text) = std::fs::read_to_string(dir.join(filename)) else {
        return BTreeMap::new();
    };
    let Ok(Json::Object(map)) = serde_json::from_str::<Json>(&text) else {
        return BTreeMap::new();
    };
    map.into_iter()
        .filter_map(|(name, keys)| {
            keys.as_str()
                .filter(|k| !k.is_empty())
                .map(|k| (name, k.to_string()))
        })
        .collect()
}

/// `write_plugin_origin(name, repo_keys, dir)`: `json.dump(origins, indent=4, sort_keys=True)`.
pub fn write_origin(dir: &Path, filename: &str, name: &str, repo_keys: &str) -> bool {
    if repo_keys.is_empty() {
        return false;
    }
    let mut origins = read_origins(dir, filename);
    if origins.get(name).is_some_and(|k| k == repo_keys) {
        return true;
    }
    origins.insert(name.to_string(), repo_keys.to_string());
    let value: Json = origins
        .into_iter()
        .map(|(k, v)| (k, Json::String(v)))
        .collect::<serde_json::Map<String, Json>>()
        .into();
    let text = super::pip::sorted_pretty(&value, 4);
    std::fs::create_dir_all(dir)
        .and_then(|()| std::fs::write(dir.join(filename), text))
        .is_ok()
}

/// `remove_plugin_origin(name, dir)`: drop a plugin's entry from one plugins directory's
/// `.mrsm_origins.json` (a directory that does not name it is left alone).
pub fn remove_origin(dir: &Path, filename: &str, name: &str) -> bool {
    let mut origins = read_origins(dir, filename);
    if origins.remove(name).is_none() {
        return true;
    }
    let value: Json = origins
        .into_iter()
        .map(|(k, v)| (k, Json::String(v)))
        .collect::<serde_json::Map<String, Json>>()
        .into();
    let text = super::pip::sorted_pretty(&value, 4);
    std::fs::write(dir.join(filename), text).is_ok()
}

/// `_copy_path`: copy a file, directory or symlink without following symlinks.
pub fn copy_path(source: &Path, destination: &Path) -> std::io::Result<()> {
    let meta = std::fs::symlink_metadata(source)?;
    if meta.file_type().is_symlink() {
        #[cfg(unix)]
        {
            let target = std::fs::read_link(source)?;
            return std::os::unix::fs::symlink(target, destination);
        }
        #[cfg(not(unix))]
        {
            return std::fs::copy(source, destination).map(|_| ());
        }
    }
    if meta.is_dir() {
        std::fs::create_dir_all(destination)?;
        for entry in std::fs::read_dir(source)? {
            let entry = entry?;
            copy_path(&entry.path(), &destination.join(entry.file_name()))?;
        }
        return Ok(());
    }
    std::fs::copy(source, destination).map(|_| ())
}

/// `_remove_path`: remove a file, directory or symlink if it exists.
pub fn remove_path(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() || meta.is_file() => std::fs::remove_file(path),
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path),
        _ => Ok(()),
    }
}

/// The copies `Plugin._install_with_rollback` makes of the plugin's sources and venv before it
/// replaces them, and puts them back when the installation fails.
pub struct Rollback {
    tracked: Vec<PathBuf>,
    directory: PathBuf,
    backups: Vec<(PathBuf, PathBuf)>,
    prepared: bool,
    preserve_backup: bool,
}

impl Rollback {
    /// Track `tracked` paths, keeping copies under a fresh directory in `temp_root`.
    pub fn new(name: &str, temp_root: &Path, tracked: Vec<PathBuf>) -> std::io::Result<Rollback> {
        std::fs::create_dir_all(temp_root)?;
        let directory = temp_root.join(format!(
            ".{name}-rollback-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&directory)?;
        Ok(Rollback {
            tracked,
            directory,
            backups: Vec::new(),
            prepared: false,
            preserve_backup: false,
        })
    }

    /// `prepare_rollback`: copy every tracked path that exists.
    pub fn prepare(&mut self) -> std::io::Result<()> {
        for (index, path) in self.tracked.iter().enumerate() {
            if std::fs::symlink_metadata(path).is_err() {
                continue;
            }
            let backup = self.directory.join(index.to_string());
            copy_path(path, &backup)?;
            self.backups.push((path.clone(), backup));
        }
        self.prepared = true;
        Ok(())
    }

    /// `rollback`: restore every backed-up path and clean up newly created tracked paths.
    /// A failure on one path never stops restoring the others and keeps the backup directory on disk.
    pub fn restore(&mut self) -> std::io::Result<()> {
        if !self.prepared {
            return Ok(());
        }
        let mut first_error = None;
        let backups = std::mem::take(&mut self.backups);
        for (path, backup) in &backups {
            let res = remove_path(path)
                .and_then(|()| path.parent().map_or(Ok(()), std::fs::create_dir_all))
                .and_then(|()| {
                    std::fs::rename(backup, path)
                        .or_else(|_| copy_path(backup, path).and_then(|()| remove_path(backup)))
                });
            if let Err(err) = res {
                self.preserve_backup = true;
                first_error.get_or_insert(err);
            }
        }
        for path in &self.tracked {
            if !backups.iter().any(|(b, _)| b == path)
                && let Err(err) = remove_path(path)
            {
                self.preserve_backup = true;
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), |e| {
            Err(std::io::Error::new(
                e.kind(),
                format!("{e} (backup kept at '{}')", self.directory.display()),
            ))
        })
    }
}

impl Drop for Rollback {
    fn drop(&mut self) {
        if !self.preserve_backup {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_edit_source_respects_cargo_library_path() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            &root.join("plugin.toml"),
            "name = 'demo'\nversion = '1.0.0'\n",
        );
        assert_eq!(native_source(root), None);
        write(&root.join("Cargo.toml"), "[package]\nname = 'demo'\n");
        write(&root.join("src/lib.rs"), "");
        assert_eq!(native_source(root), Some(root.join("src/lib.rs")));
        write(&root.join("Cargo.toml"), "[lib]\npath = 'custom.rs'\n");
        assert_eq!(native_source(root), None);
        write(&root.join("custom.rs"), "");
        assert_eq!(native_source(root), Some(root.join("custom.rs")));
        assert_eq!(
            native_source(&root.join("custom.rs")),
            Some(root.join("custom.rs"))
        );
    }

    fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    #[test]
    fn discovery_follows_v4s_file_system_rule() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("ok.py"), "");
        write(&root.join("pkg/__init__.py"), "");
        write(&root.join("no_init/mod.py"), "");
        write(&root.join("_private.py"), "");
        write(&root.join(".hidden.py"), "");
        write(&root.join("README.md"), "");
        write(&root.join("__init__.py"), "");
        write(&root.join("__pycache__/x.pyc"), "");
        write(
            &root.join("broken.py"),
            "import definitely_not_a_module_xyz\n",
        );
        let dirs = vec![root.to_path_buf()];
        // A failing import does not hide a plugin; a package without `__init__.py` is not one.
        assert_eq!(
            python_plugin_names(&dirs),
            vec!["_private", "broken", "ok", "pkg"]
        );
    }

    #[test]
    fn the_first_directory_wins_and_native_directories_count() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        write(&a.path().join("same.py"), "a = 1\n");
        write(&b.path().join("same.py"), "b = 1\n");
        write(&b.path().join("only_b.py"), "");
        write(
            &b.path().join("native_one/plugin.toml"),
            "name = 'native_one'\n",
        );
        let dirs = vec![a.path().to_path_buf(), b.path().to_path_buf()];
        assert_eq!(plugin_file(&dirs, "same"), Some(a.path().join("same.py")));
        assert_eq!(python_plugin_names(&dirs), vec!["same", "only_b"]);
        assert_eq!(
            installed_plugin_names(&dirs),
            vec!["same", "native_one", "only_b"]
        );
    }

    #[test]
    fn repository_separator() {
        assert_eq!(split_repo("noaa", "@").unwrap(), ("noaa".into(), None));
        assert_eq!(
            split_repo("noaa@api:x", "@").unwrap(),
            ("noaa".into(), Some("api:x".into()))
        );
        assert_eq!(
            split_repo("a@b@c", "@").unwrap_err(),
            "Invalid plugin name: 'a@b@c'"
        );
    }

    #[test]
    fn plugin_names_cannot_name_a_path() {
        for bad in [
            "",
            "..",
            "../x",
            "a/b",
            "a\\b",
            ".hidden",
            "a..b",
            "mrsm",
            "a\0b",
            "/abs",
            "../..@api:x",
        ] {
            assert!(split_repo(bad, "@").is_err(), "{bad:?}");
        }
        for good in ["noaa", "my-plugin", "w7_pyfig", "a.b", "plugin@api:mrsm"] {
            assert!(split_repo(good, "@").is_ok(), "{good:?}");
        }
    }

    #[test]
    fn static_required_keeps_specifiers_intact() {
        let text =
            "__version__ = '1'\n\nrequired = ['pandas>=2.0', 'x==1', 'plugin:foo@api:bar']\n";
        assert_eq!(
            static_required(text).unwrap(),
            vec!["pandas>=2.0", "x==1", "plugin:foo@api:bar"]
        );
        let first_line = "required = ['esptool==4.12.0', 'pyserial>=3.5', 'pkg[extra]==1.0', 'nested[a[b]]>=2.0']\n";
        assert_eq!(
            static_required(first_line).unwrap(),
            vec![
                "esptool==4.12.0",
                "pyserial>=3.5",
                "pkg[extra]==1.0",
                "nested[a[b]]>=2.0"
            ]
        );
        let annotated = concat!(
            "\"\"\"\n",
            "required = ['docstring-fake==0.0']\n",
            "\"\"\"\n",
            "import os\n",
            "required_other = ['wrong==0.1']\n",
            "def helper():\n",
            "    required = ['local==0.2']\n",
            "required: Optional[List[str]] = [\n",
            "    'a==1',   # a comment ]\n",
            "    'b[extra]>=2.0',\n",
            "    'c[x[y]]==3.0',\n",
            "]\n",
            "def setup(): pass\n",
        );
        assert_eq!(
            static_required(annotated).unwrap(),
            vec!["a==1", "b[extra]>=2.0", "c[x[y]]==3.0"]
        );
        assert_eq!(
            static_required("required = ('a==1.0', 'b[x]>=2.0')\n").unwrap(),
            vec!["a==1.0", "b[x]>=2.0"]
        );
        assert!(static_required("x = 1\n").unwrap().is_empty());
        assert!(static_required("required = None\n").unwrap().is_empty());
        assert!(static_required("\nrequired = []\n").unwrap().is_empty());
        assert!(static_required("\nrequired = ['a'\n").is_err());
        assert!(static_required("required = get_deps()\nx = ['not-required']\n").is_err());
    }

    #[test]
    fn single_file_rust_plugins_declare_their_version() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("rusty.rs");
        std::fs::write(
            &file,
            "const VERSION: &str = \"2.0.1\";\n#[make_action]\nfn go() {}\n",
        )
        .unwrap();
        assert_eq!(native_version(&file), Some("2.0.1".into()));
        let package = dir.path().join("rusty");
        std::fs::create_dir(&package).unwrap();
        std::fs::write(package.join("plugin.toml"), "name='rusty'\nversion='1.0.0'").unwrap();
        std::fs::copy(&file, package.join("rusty.rs")).unwrap();
        meerschaum_plugin::source::record_shipped_source(&package).unwrap();
        assert_eq!(native_version(&package), Some("2.0.1".into()));
        std::fs::write(&file, "#[make_action]\nfn go() {}\n").unwrap();
        assert_eq!(native_version(&file), None);
    }

    fn gzip_bytes(bytes: &[u8]) -> Vec<u8> {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut gz, bytes).unwrap();
        gz.finish().unwrap()
    }

    fn tarball(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for (name, data) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_mtime(1_700_000_000);
            header.set_cksum();
            builder.append_data(&mut header, name, *data).unwrap();
        }
        let tar_bytes = builder.into_inner().unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut gz, &tar_bytes).unwrap();
        gz.finish().unwrap()
    }

    #[test]
    fn archives_extract_inside_the_directory_only() {
        let dir = tempfile::tempdir().unwrap();
        let good = tarball(&[
            ("plug/__init__.py", b"x = 1\n"),
            ("plug/sub/data.txt", b"d"),
        ]);
        extract_archive(&good, dir.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("plug/__init__.py")).unwrap(),
            "x = 1\n"
        );
        assert!(dir.path().join("plug/sub/data.txt").is_file());
        // The archive's own modification time is kept.
        let modified = std::fs::metadata(dir.path().join("plug/__init__.py"))
            .unwrap()
            .modified()
            .unwrap();
        assert_eq!(
            modified
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
            1_700_000_000
        );
        let evil = {
            // `append_data` refuses `..`, so write the name into the header directly.
            let mut header = tar::Header::new_gnu();
            header.as_old_mut().name[..11].copy_from_slice(b"../evil.txt");
            header.set_size(1);
            header.set_mode(0o644);
            header.set_cksum();
            let mut builder = tar::Builder::new(Vec::new());
            builder.append(&header, &b"x"[..]).unwrap();
            let tar_bytes = builder.into_inner().unwrap();
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            std::io::Write::write_all(&mut gz, &tar_bytes).unwrap();
            gz.finish().unwrap()
        };
        let target = tempfile::tempdir().unwrap();
        let error = extract_archive(&evil, target.path()).unwrap_err();
        assert_eq!(error, "Attempted Path Traversal in Tar File");
        assert!(!target.path().parent().unwrap().join("evil.txt").exists());
        assert!(extract_archive(b"not a tarball", target.path()).is_err());
        // A sibling whose name starts with the directory's name is outside it too (v4's string
        // comparison lets `../plug.txt` out of `plug`).
        let sibling = {
            let mut header = tar::Header::new_gnu();
            header.as_old_mut().name[..11].copy_from_slice(b"../plug.txt");
            header.set_size(1);
            header.set_mode(0o644);
            header.set_cksum();
            let mut builder = tar::Builder::new(Vec::new());
            builder.append(&header, &b"x"[..]).unwrap();
            gzip_bytes(&builder.into_inner().unwrap())
        };
        let parent = tempfile::tempdir().unwrap();
        std::fs::create_dir(parent.path().join("plug")).unwrap();
        assert_eq!(
            extract_archive(&sibling, &parent.path().join("plug")).unwrap_err(),
            "Attempted Path Traversal in Tar File"
        );
        assert!(!parent.path().join("plug.txt").exists());
    }

    fn raw_member(name: &str, kind: tar::EntryType, link: Option<&str>, data: &[u8]) -> Vec<u8> {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(kind);
        header.set_path(name).unwrap();
        if let Some(link) = link {
            header.set_link_name(link).unwrap();
        }
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        let mut out = header.as_bytes().to_vec();
        out.extend_from_slice(data);
        out.resize(out.len().div_ceil(512) * 512, 0);
        out
    }

    #[test]
    fn links_are_refused_and_nothing_is_written_outside() {
        // `x -> .`, `t -> x/..` (the parent of the output directory on disk), then `t/escaped.txt`.
        let mut tar_bytes = Vec::new();
        tar_bytes.extend(raw_member("x", tar::EntryType::Symlink, Some("."), b""));
        tar_bytes.extend(raw_member("t", tar::EntryType::Symlink, Some("x/.."), b""));
        tar_bytes.extend(raw_member(
            "t/escaped.txt",
            tar::EntryType::Regular,
            None,
            b"owned",
        ));
        tar_bytes.extend([0u8; 1024]);
        let archive = gzip_bytes(&tar_bytes);
        let parent = tempfile::tempdir().unwrap();
        let out = parent.path().join("out");
        let error = extract_archive(&archive, &out).unwrap_err();
        assert!(error.starts_with("Links are not allowed"), "{error}");
        assert!(!parent.path().join("escaped.txt").exists());
        assert!(!out.join("t").exists());
        // Hard links are refused too.
        let mut tar_bytes = raw_member("h", tar::EntryType::Link, Some("/etc/passwd"), b"");
        tar_bytes.extend([0u8; 1024]);
        let error = extract_archive(&gzip_bytes(&tar_bytes), &out).unwrap_err();
        assert!(error.starts_with("Links are not allowed"), "{error}");
    }

    #[test]
    fn origins_are_written_like_python_json() {
        let dir = tempfile::tempdir().unwrap();
        assert!(write_origin(
            dir.path(),
            ".mrsm_origins.json",
            "zeta",
            "api:a"
        ));
        assert!(write_origin(
            dir.path(),
            ".mrsm_origins.json",
            "alpha",
            "api:b"
        ));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(".mrsm_origins.json")).unwrap(),
            "{\n    \"alpha\": \"api:b\",\n    \"zeta\": \"api:a\"\n}"
        );
        assert!(!write_origin(dir.path(), ".mrsm_origins.json", "x", ""));
        assert_eq!(read_origins(dir.path(), ".mrsm_origins.json").len(), 2);
    }

    #[test]
    fn rollback_restores_what_was_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let plugins = dir.path().join("plugins");
        let venv = dir.path().join("venvs/plug");
        write(&plugins.join("plug.py"), "old\n");
        write(&venv.join("lib/marker"), "m");
        let mut rollback = Rollback::new(
            "plug",
            &dir.path().join("tmp"),
            vec![plugins.join("plug"), plugins.join("plug.py"), venv.clone()],
        )
        .unwrap();
        // Nothing prepared: a restore is a no-op.
        std::fs::write(plugins.join("plug.py"), "changed\n").unwrap();
        rollback.restore().unwrap();
        assert_eq!(
            std::fs::read_to_string(plugins.join("plug.py")).unwrap(),
            "changed\n"
        );
        std::fs::write(plugins.join("plug.py"), "old\n").unwrap();
        rollback.prepare().unwrap();
        std::fs::write(plugins.join("plug.py"), "new\n").unwrap();
        write(&plugins.join("plug/__init__.py"), "package\n");
        std::fs::remove_dir_all(&venv).unwrap();
        rollback.restore().unwrap();
        assert_eq!(
            std::fs::read_to_string(plugins.join("plug.py")).unwrap(),
            "old\n"
        );
        assert!(!plugins.join("plug").exists());
        assert!(venv.join("lib/marker").is_file());
    }
}
