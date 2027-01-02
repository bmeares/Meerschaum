//! The plugin administration actions: `uninstall plugins`, `delete plugins`, `edit plugins`,
//! `verify plugins`, `upgrade plugins` and the upload half of `register plugins`, ported from
//! `meerschaum/actions/{uninstall,delete,edit,verify,upgrade,register}.py` and the `Plugin` /
//! `APIConnector` methods they call (`uninstall`, `remove_venv`, `make_tar`,
//! `register_plugin`, `delete_plugin`, `get_plugin_attributes`).
//!
//! # Differences from v4
//!
//! - A plugin's module docstring (the default description in `register plugins`) is read from the
//!   source text, not from the imported module, so a plugin that fails to import still offers it.
//! - `register plugins` reads a changed description as one line (v4's `prompt_toolkit` multiline
//!   box needs a terminal; `Esc+Enter` has no counterpart on a pipe).
//! - `edit plugins` opens `$VISUAL` / `$EDITOR` (default `vi`, `native/editor.rs`); v4 falls back to installing `pyvim`.
//! - `verify plugins` imports each plugin in a fresh worker (`reload`), reports native
//!   plugins as imported when the SDK opened them, and reads a failing plugin's error from the
//!   manifest. v4 imports in the CLI process.
//! - A native (C-ABI) plugin is installed, uninstalled and verified like a Python one; its source
//!   can be edited when its Rust source is present.
//! - `uninstall plugins` never builds the repository connector (only v4's `parse_repo_keys`
//!   check), so an unconfigured repository (as in a team scope) is not an error.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use meerschaum_connector_api::traits::PluginRecord;
use meerschaum_core::static_config::static_config;
use meerschaum_core::value::{Map, Value};
use meerschaum_core::{SuccessTuple, pyfmt};

use crate::builtin::{ActionError, ActionResult};
use crate::dispatch::Runtime;
use crate::format::{OptionsArgs, TupleArgs};
use crate::value::{ArgsMap, PyValue};

use super::ask::{Ask, ask};
use super::lifecycle::{
    all_plugin_names, all_plugin_names_quiet, exception, named_repository, plugin_installed,
    refresh, repo_connector,
};
use super::plugin_files::{
    is_native_plugin_dir, native_plugin_path, native_source, native_version, plugin_file,
    remove_origin, split_repo,
};
use super::{flag, info, items_str, plural, print_tuple, session, warn, words, yes_no};

/// `Plugin(name)`: the name without its `@repository`.
fn plugin_name(name: &str) -> Result<String, ActionError> {
    split_repo(name, &static_config().plugins.repo_separator)
        .map(|(name, _)| name)
        .map_err(exception)
}

fn plugins_dirs(rt: &mut Runtime<'_>) -> Vec<PathBuf> {
    rt.config().paths().plugins_dirs.clone()
}

/// Directories searched by `uninstall plugins`: includes `<root>/team_plugins` on host/admin
/// runs (outside a team sandbox) so unpacked team plugins can be uninstalled cleanly.
fn uninstall_dirs(rt: &mut Runtime<'_>) -> Vec<PathBuf> {
    let mut dirs = plugins_dirs(rt);
    if std::env::var_os(meerschaum_core::team_scope::sandbox::SPEC_VAR).is_none() {
        let unpacked =
            meerschaum_core::plugin_unpack::unpacked_plugins_dir(&rt.config().paths().root_dir);
        if !dirs.iter().any(|d| d == &unpacked) {
            dirs.push(unpacked);
        }
    }
    dirs
}

fn plugin_installed_for_uninstall(rt: &mut Runtime<'_>, args: &ArgsMap, name: &str) -> bool {
    let dirs = uninstall_dirs(rt);
    plugin_installed(rt, args, name) || plugin_file(&dirs, name).is_some()
}

// ---------------------------------------------------------------------------------------------
// uninstall plugins
// ---------------------------------------------------------------------------------------------

/// `Plugin.uninstall()`: the source, the virtual environment and the origin entry.
fn uninstall_plugin(rt: &mut Runtime<'_>, args: &ArgsMap, name: &str) -> SuccessTuple {
    let dirs = uninstall_dirs(rt);
    let mut warnings = 0;
    if !plugin_installed_for_uninstall(rt, args, name) {
        info(
            rt,
            &format!(
                "Plugin '{name}' doesn't seem to be installed.\n    Checking for artifacts..."
            ),
        );
    } else {
        let mut failure: Option<String> = None;
        let mut removed = false;
        if let Some(file) = plugin_file(&dirs, name) {
            removed = true;
            let real = std::fs::canonicalize(&file).unwrap_or(file);
            let result = if real.file_name().is_some_and(|n| n == "__init__.py") {
                real.parent().map_or(Ok(()), std::fs::remove_dir_all)
            } else {
                std::fs::remove_file(&real)
            };
            if let Err(e) = result {
                failure = Some(e.to_string());
            }
        }
        for dir in &dirs {
            let source = dir.join(format!("{name}.rs"));
            if source.is_file() {
                removed = true;
                if let Err(e) = std::fs::remove_file(&source) {
                    failure.get_or_insert(e.to_string());
                }
            }
            let native = dir.join(name);
            if is_native_plugin_dir(&native) {
                removed = true;
                if let Err(e) = std::fs::remove_dir_all(&native) {
                    failure.get_or_insert(e.to_string());
                }
            }
        }
        match failure {
            Some(e) => {
                warn(
                    rt,
                    &format!("Could not remove source files for plugin '{name}':\n{e}"),
                );
                warnings += 1;
            }
            None if removed => info(rt, &format!("Removed source files for plugin '{name}'.")),
            None => {}
        }
    }
    if native_plugin_path(&dirs, name).is_none() {
        let cache = crate::native_plugins::cache_path(&rt.config().paths().root_dir);
        let builds = meerschaum_plugin::discovery::build_dir_for_cache(&cache);
        meerschaum_plugin::source::remove_build_dir(&builds, name);
    }

    let venv_path = {
        let paths = rt.config().paths();
        paths
            .get("VIRTENV_RESOURCES_PATH")
            .map(|p| PathBuf::from(p.as_posix()))
            .unwrap_or_else(|| paths.root_dir.join("venvs"))
            .join(name)
    };
    if venv_path.exists() {
        match std::fs::remove_dir_all(&venv_path) {
            Err(e) => {
                warn(
                    rt,
                    &format!("Failed to remove virtual environment for plugin '{name}':\n{e}"),
                );
                warnings += 1;
            }
            Ok(()) => info(
                rt,
                &format!("Removed virtual environment from plugin '{name}'."),
            ),
        }
    }

    let success = warnings < 3;
    let origins = static_config().plugins.origins_filename.clone();
    for dir in &dirs {
        remove_origin(dir, &origins, name);
    }
    if success {
        SuccessTuple::ok(format!("Successfully uninstalled plugin '{name}'."))
    } else {
        SuccessTuple::fail(format!("Failed to uninstall plugin '{name}'."))
    }
}

/// `uninstall plugins [names] [--force]`: remove plugins; repository registrations stay.
pub fn uninstall_plugins(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    super::show::repo_keys(args, rt)?;
    let force = flag(args, "force");
    let mut to_uninstall: Vec<String> = Vec::new();
    for requested in words(args, "action") {
        let name = plugin_name(&requested)?;
        if force || plugin_installed_for_uninstall(rt, args, &name) {
            to_uninstall.push(name);
        } else {
            warn(
                rt,
                &format!("Plugin '{name}' is not installed. Add `--force` to try anyway."),
            );
        }
    }
    if to_uninstall.is_empty() {
        return Ok(SuccessTuple::fail("No plugins to uninstall."));
    }

    let mut question = "Are you sure you want to remove these plugins?\n".to_string();
    for name in &to_uninstall {
        question.push_str(&format!(" - {name}\n"));
    }
    let answer = force || yes_no(rt, &question, "n", flag(args, "yes"), flag(args, "noask"))?;
    if !answer {
        return Ok(SuccessTuple::fail("No plugins were uninstalled."));
    }

    let (mut succeeded, mut failed) = (0usize, 0usize);
    for name in &to_uninstall {
        let result = uninstall_plugin(rt, args, name);
        if result.success {
            succeeded += 1;
        } else {
            warn(rt, &result.message);
            failed += 1;
        }
    }
    refresh(rt);
    Ok(SuccessTuple {
        success: succeeded > 0,
        message: format!(
            "Done uninstalling {} plugins\n    ({succeeded} succeeded, {failed} failed).",
            succeeded + failed
        ),
    })
}

// ---------------------------------------------------------------------------------------------
// delete plugins
// ---------------------------------------------------------------------------------------------

/// `delete plugins <names>`: delete plugins from a repository. In a team terminal, whose
/// configuration has no repository, the terminal's bridge deletes them from this server
/// (`delete_through_bridge`).
pub fn delete_plugins(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let (keys, connector) = match repo_connector(rt, args) {
        Ok(found) => found,
        Err(error) => return delete_through_bridge(rt, args, error),
    };
    let mut action = Vec::new();
    for requested in words(args, "action") {
        action.push(plugin_name(&requested)?);
    }
    if !confirm_delete(rt, args, &keys, &action)? {
        return Ok(SuccessTuple::fail("No plugins deleted."));
    }
    let session = session(rt);
    for name in &action {
        info(
            rt,
            &format!("Deleting plugin '{name}' from Meerschaum repository '{keys}'..."),
        );
        let record = PluginRecord {
            name: name.clone(),
            ..PluginRecord::default()
        };
        let result = session.block_on(connector.delete_plugin(&record));
        print_tuple(rt, &result, TupleArgs::default());
    }
    refresh(rt);
    Ok(SuccessTuple::success())
}

/// The `delete plugins` question (skipped with `--force`, answered by `--yes` / `--noask`).
fn confirm_delete(
    rt: &mut Runtime<'_>,
    args: &ArgsMap,
    keys: &str,
    names: &[String],
) -> Result<bool, ActionError> {
    if flag(args, "force") {
        return Ok(true);
    }
    let list = format!("\n  - {}", names.join("\n  - "));
    let question = format!(
        "Are you sure you want to delete the following plugins from the repository '{keys}'?\nTHIS CANNOT BE UNDONE!\n{list}\n"
    );
    yes_no(rt, &question, "n", flag(args, "yes"), flag(args, "noask"))
}

/// `delete plugins` in a team terminal (ADR 0015): the bridge deletes each plugin from this
/// server as the terminal's member, with `DELETE /plugins/{name}`'s rules. Outside a team
/// terminal, `error` (no repository) stands.
fn delete_through_bridge(rt: &mut Runtime<'_>, args: &ArgsMap, error: ActionError) -> ActionResult {
    use super::terminal_requests::{Bridge, ask, other_repository};
    use meerschaum_core::terminal_request::Verb;
    let Some(bridge) = Bridge::find(rt) else {
        return Err(error);
    };
    if let Some(repository) = named_repository(rt, args)? {
        return Ok(other_repository(Verb::Delete, &repository));
    }
    let mut names = Vec::new();
    for requested in words(args, "action") {
        names.push(plugin_name(&requested)?);
    }
    if names.is_empty() {
        return Ok(SuccessTuple::fail("No plugins to delete."));
    }
    if !confirm_delete(rt, args, "this server", &names)? {
        return Ok(SuccessTuple::fail("No plugins deleted."));
    }
    match ask(rt, bridge, Verb::Delete, &names) {
        Some(result) => result,
        // No reply channel (a tmux older than 3.3) or no terminal on stdin and stdout.
        None => Ok(SuccessTuple::fail(format!(
            "Could not ask the server from this terminal.\n    Delete the plugins from the Plugins \
             page of the web console, or from a local CLI: \
             `mrsm delete plugins {} -r api:<label>`.",
            names.join(" ")
        ))),
    }
}

// ---------------------------------------------------------------------------------------------
// edit plugins
// ---------------------------------------------------------------------------------------------

/// `edit plugins <names>`: open a plugin's source in `$EDITOR`; an unknown name offers to
/// bootstrap a new plugin.
pub fn edit_plugins(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let action = words(args, "action");
    if action.is_empty() {
        return Ok(SuccessTuple::fail("Specify which plugin to edit."));
    }
    let dirs = plugins_dirs(rt);
    for requested in action {
        let name = plugin_name(&requested)?;
        let native = native_plugin_path(&dirs, &name);
        let file = if let Some(path) = &native {
            let Some(source) = native_source(path) else {
                return Ok(SuccessTuple::fail(format!(
                    "Plugin '{name}' has no editable Rust source. Install its source package to edit it."
                )));
            };
            Some(source)
        } else {
            plugin_file(&dirs, &name)
        };
        let Some(file) = file else {
            warn(rt, &format!("Plugin '{name}' is not installed."));
            let create = yes_no(
                rt,
                &format!("Would you like to create a new plugin '{name}'?"),
                "y",
                flag(args, "yes"),
                flag(args, "noask"),
            )?;
            if !create {
                return Ok(SuccessTuple::fail(format!(
                    "Plugin '{name}' does not exist."
                )));
            }
            let mut bootstrap_args = args.clone();
            bootstrap_args.insert("action".into(), PyValue::str_list(&[name.as_str()]));
            // PARITY: v4 ignores the wizard's result; a failure (an editor that cannot be started,
            // an invalid name) is the action's result here.
            let created = super::bootstrap_plugins::bootstrap_plugins(&bootstrap_args, rt)?;
            if !created.success {
                return Ok(created);
            }
            continue;
        };
        let path = std::fs::canonicalize(&file).unwrap_or(file);
        let opened = ask(
            rt,
            &format!("Press [Enter] to open '{}':", path.display()),
            &Ask::new().no_icon(),
        );
        if opened.is_err() {
            continue;
        }
        edit_file(rt, &path)?;
        crate::builtin::reload(args, rt)?;
    }
    Ok(SuccessTuple::success())
}

/// `edit_file(path)` for the plugin actions: a start failure is an error, not a silent success.
pub fn edit_file(rt: &mut Runtime<'_>, path: &Path) -> Result<bool, ActionError> {
    super::editor::edit_file(rt, path).map_err(exception)
}

// ---------------------------------------------------------------------------------------------
// verify plugins
// ---------------------------------------------------------------------------------------------

/// Job logs can be read by people who cannot read source. Only the source
/// editor reads this bounded diagnostic, after rechecking the author's rights.
fn verification_diagnostic(
    rt: &mut Runtime<'_>,
    name: &str,
    detail: &str,
    single: bool,
    previous: bool,
) -> Option<String> {
    if meerschaum_jobs::ownership::current_job_name().is_none() {
        return Some(detail.to_string());
    }
    if single
        && let Some(dir) =
            meerschaum_jobs::ownership::current_job_dir(&rt.config().paths().root_dir)
        && let Ok(mut file) = std::fs::File::create_new(dir.join("plugin-build.json"))
    {
        let mut start = detail.len().saturating_sub(64 * 1024);
        while !detail.is_char_boundary(start) {
            start += 1;
        }
        let _ = serde_json::to_writer(
            &mut file,
            &serde_json::json!({"plugin":name, "detail":&detail[start..]}),
        );
    }
    let mut notes = Vec::new();
    if detail.contains(meerschaum_plugin::source::NO_CARGO_REASON) {
        notes.push("No `cargo` was found on PATH.".to_string());
    }
    if previous {
        notes.push(format!("The previous version of '{name}' is still in use."));
    }
    (!notes.is_empty()).then(|| notes.join("\n"))
}

/// `verify plugins [names]`: check that each plugin imports.
pub fn verify_plugins(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let action = words(args, "action");
    let dirs = plugins_dirs(rt);
    let session = session(rt);
    let mut native_results = std::collections::HashMap::new();
    let names = if action.is_empty() {
        // Verify native plugins before reading the Python manifest so each source builds once
        // and no fallback warning prints before verify's own report.
        for name in super::plugin_files::installed_plugin_names(&dirs) {
            if let Some(path) = native_plugin_path(&dirs, &name) {
                native_results.insert(
                    name.clone(),
                    session.verify_source(rt.config(), &path, &name),
                );
            }
        }
        all_plugin_names_quiet(rt, args)
    } else {
        action.clone()
    };
    if names.is_empty() {
        return Ok(if action.is_empty() {
            SuccessTuple::ok("There are no installed plugins; nothing to do.")
        } else {
            SuccessTuple::fail(format!("Unable to verify plugins {}.", items_str(&action)))
        });
    }
    let opts = OptionsArgs {
        header: Some(format!("Verifying {} plugins", names.len())),
        ..OptionsArgs::default()
    };
    let text = rt.with_formatter(|f| f.print_options(&names, &opts));
    rt.print(&text);

    for requested in &names {
        let name = plugin_name(requested)?;
        if !native_results.contains_key(&name)
            && let Some(path) = native_plugin_path(&dirs, &name)
        {
            native_results.insert(
                name.clone(),
                session.verify_source(rt.config(), &path, &name),
            );
        }
    }
    // A fresh worker imports every plugin again, so a package installed since is seen.
    // Quiet so fallback warnings do not duplicate verify_plugins' own error output.
    let manifest = session
        .reload_plugins_quiet(rt.config())
        .map_err(|e| ActionError::new("WorkerError", e.message))?;
    let natives = session.native_plugins(rt.config())?;
    let mut failed: Vec<String> = Vec::new();
    let mut diagnostics = Vec::new();
    for requested in &names {
        let name = plugin_name(requested)?;
        let imported = if let Some(result) = native_results.get(&name) {
            if let Err(detail) = result {
                if let Some(message) = verification_diagnostic(
                    rt,
                    &name,
                    detail,
                    names.len() == 1,
                    natives.contains(&name),
                ) {
                    diagnostics.push(message);
                }
                false
            } else {
                true
            }
        } else {
            manifest
                .plugins
                .get(&name)
                .is_some_and(|p| p.import_error.is_none())
                || natives.contains(&name)
        };
        if !imported {
            failed.push(name.clone());
        }
        let message = if imported {
            format!("Imported plugin '{name}'.")
        } else {
            format!("Failed to import plugin '{name}'.")
        };
        print_tuple(
            rt,
            &SuccessTuple {
                success: imported,
                message,
            },
            TupleArgs {
                calm: true,
                ..TupleArgs::default()
            },
        );
    }
    let success = failed.is_empty();
    let message = if success {
        format!("Successfully imported {} plugins.", names.len())
    } else {
        format!(
            "Failed to import plugin{} {}.",
            plural(failed.len()),
            items_str(&failed)
        )
    };
    let message = std::iter::once(message)
        .chain(diagnostics)
        .collect::<Vec<_>>()
        .join("\n");
    Ok(SuccessTuple { success, message })
}

// ---------------------------------------------------------------------------------------------
// upgrade plugins
// ---------------------------------------------------------------------------------------------

/// `upgrade plugins [names]`: install every (or the named) plugin again from its repository.
pub fn upgrade_plugins(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let action = words(args, "action");
    let to_install = if action.is_empty() {
        all_plugin_names(rt, args)
    } else {
        action
    };
    if to_install.is_empty() {
        return Ok(SuccessTuple::fail("No plugins to upgrade."));
    }
    let opts = OptionsArgs {
        header: Some("Plugins to Upgrade:".into()),
        ..OptionsArgs::default()
    };
    let text = rt.with_formatter(|f| f.print_options(&to_install, &opts));
    rt.print(&text);
    let question = format!("Upgrade {} plugins?", to_install.len());
    if flag(args, "force") || yes_no(rt, &question, "y", flag(args, "yes"), flag(args, "noask"))? {
        let mut install_args = args.clone();
        install_args.insert("action".into(), PyValue::str_list(&to_install));
        return super::lifecycle::install_plugins(&install_args, rt);
    }
    Ok(SuccessTuple::fail("No plugins upgraded."))
}

// ---------------------------------------------------------------------------------------------
// register plugins
// ---------------------------------------------------------------------------------------------

/// The module docstring of Python source text (`module.__doc__`): the first statement, when it
/// is a plain string literal.
pub fn module_docstring(source: &str) -> Option<String> {
    let mut rest = source.trim_start_matches('\u{feff}');
    // Blank lines, comments (shebang, encoding cookie) and form feeds come before the statement.
    loop {
        rest = rest.trim_start_matches([' ', '\t', '\r', '\n', '\u{c}']);
        if rest.starts_with('#') {
            rest = rest.split_once('\n').map_or("", |(_, r)| r);
        } else {
            break;
        }
    }
    let prefix_len = rest
        .chars()
        .take_while(|c| matches!(c, 'r' | 'R' | 'u' | 'U'))
        .count();
    let (prefix, body) = rest.split_at(prefix_len);
    let raw = prefix.contains(['r', 'R']);
    let quote = ["\"\"\"", "'''", "\"", "'"]
        .into_iter()
        .find(|q| body.starts_with(q))?;
    let content = &body[quote.len()..];
    let mut out = String::new();
    let mut chars = content.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        if content[i..].starts_with(quote) {
            return Some(out);
        }
        if c == '\\' {
            let (_, next) = chars.next()?;
            if raw {
                out.push('\\');
                out.push(next);
                continue;
            }
            match next {
                '\n' => {}
                'n' => out.push('\n'),
                't' => out.push('\t'),
                'r' => out.push('\r'),
                '\\' => out.push('\\'),
                '\'' => out.push('\''),
                '"' => out.push('"'),
                other => {
                    out.push('\\');
                    out.push(other);
                }
            }
            continue;
        }
        if c == '\n' && quote.len() == 1 {
            return None;
        }
        out.push(c);
    }
    None
}

/// `plugin.module.__doc__` stripped, from the plugin's source file.
fn plugin_docstring(file: &Path) -> String {
    std::fs::read_to_string(file)
        .ok()
        .and_then(|text| module_docstring(&text))
        .map(|doc| doc.trim().to_string())
        .unwrap_or_default()
}

/// Publish an archive produced by a release builder without loading plugin code on the publisher.
pub(super) fn register_archive(
    args: &ArgsMap,
    rt: &mut Runtime<'_>,
    names: &[String],
    params: &Map,
) -> ActionResult {
    use meerschaum_connector_api::plugin_artifacts::{MAX_ARCHIVE_BYTES, valid_target};
    use std::io::Read;
    let [name] = names else {
        return Ok(SuccessTuple::fail(
            "Choose exactly one plugin to publish from an archive.",
        ));
    };
    if !super::lifecycle::is_safe_plugin_name(name) {
        return Ok(SuccessTuple::fail("Invalid plugin name."));
    }
    let text = |key: &str| {
        params
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    };
    let (Some(path), Some(version)) = (text("archive"), text("version")) else {
        return Ok(SuccessTuple::fail(
            "Archive publication requires archive and version in --params.",
        ));
    };
    let target = match (text("target"), text("source_sha256")) {
        (None, None) if !params.contains_key("target") && !params.contains_key("source_sha256") => {
            None
        }
        (Some(target), Some(digest))
            if valid_target(target) && meerschaum_core::sha256::valid_digest(digest) =>
        {
            Some((target, digest))
        }
        _ => {
            return Ok(SuccessTuple::fail(
                "Supply both a Rust target and the lowercase SHA-256 of the source archive.",
            ));
        }
    };
    if !Path::new(path).is_file() {
        return Ok(SuccessTuple::fail(format!(
            "Plugin archive '{path}' is not a regular file."
        )));
    }
    let mut archive = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| {
            f.take(MAX_ARCHIVE_BYTES as u64 + 1)
                .read_to_end(&mut archive)
        })
        .map_err(|e| ActionError::new("OSError", e.to_string()))?;
    if archive.len() > MAX_ARCHIVE_BYTES || !archive.starts_with(&[0x1f, 0x8b]) {
        return Ok(SuccessTuple::fail(
            "Supply a gzip plugin archive within the repository upload limit.",
        ));
    }
    let (_, connector) = repo_connector(rt, args)?;
    let session = session(rt);
    if let Some((target, digest)) = target {
        return Ok(session
            .block_on(connector.register_plugin_artifact(name, version, digest, target, archive)));
    }
    let mut record = PluginRecord {
        name: name.clone(),
        version: Some(version.into()),
        ..Default::default()
    };
    record.attributes = session
        .block_on(connector.existing_plugin_attributes(&record))
        .map_err(|e| exception(e.to_string()))?;
    Ok(session.block_on(connector.register_plugin(&record, archive, &format!("{name}.tar.gz"))))
}

/// `register plugins`: upload each plugin's archive, asking whether to set its description.
pub fn register_uploads(
    args: &ArgsMap,
    rt: &mut Runtime<'_>,
    to_register: &[String],
) -> ActionResult {
    let (keys, connector) = match repo_connector(rt, args) {
        Ok(found) => found,
        Err(error) => return register_through_bridge(rt, args, to_register, error),
    };
    let session = session(rt);
    let dirs = plugins_dirs(rt);
    let (noask, force, yes) = (flag(args, "noask"), flag(args, "force"), flag(args, "yes"));
    let debug = flag(args, "debug");
    let mut succeeded = 0usize;
    let mut failed = 0usize;
    for name in to_register {
        let mut record = PluginRecord {
            name: name.clone(),
            ..PluginRecord::default()
        };
        record.attributes = session
            .block_on(connector.existing_plugin_attributes(&record))
            .map_err(|e| ActionError::new("Exception", e.to_string()))?;
        let (version, doc) = plugin_metadata(&dirs, name);
        record.version = version;
        let existing = record
            .attributes
            .get("description")
            .map(pyfmt::py_str)
            .unwrap_or_default();
        let mut desc: Option<String> = Some(if existing.is_empty() { doc } else { existing });

        let current = desc.clone().unwrap_or_default();
        let mut question = format!("Would you like to add a description to plugin '{name}'?");
        if !current.is_empty() {
            info(
                rt,
                &format!("Found existing description for plugin '{name}':"),
            );
            rt.print(&format!("{current}\n"));
            question = "Would you like to overwrite this description?\nTo edit the existing text, visit /dash/plugins for this repository.".into();
        }
        if !noask && !force && yes_no(rt, &question, "n", yes, false)? {
            info(rt, "Press (Esc + Enter) to submit, (CTRL + C) to cancel.");
            desc = ask(
                rt,
                "",
                &Ask::new().no_icon().editable(current.trim().to_string()),
            )
            .ok();
            if desc.as_deref() == Some("") {
                desc = None;
            }
        }
        if let Some(description) = desc {
            record.attributes =
                Map::from_iter([("description".to_string(), Value::Str(description))]);
        }
        info(
            rt,
            &format!("Registering plugin '{name}' to Meerschaum API '{keys}'...\n"),
        );
        let archive = make_tar(rt, name, debug)?;
        let bytes = std::fs::read(&archive)
            .map_err(|e| ActionError::new("FileNotFoundError", e.to_string()))?;
        let archive_name = format!("{name}.tar.gz");
        let result = session.block_on(connector.register_plugin(&record, bytes, &archive_name));
        print_tuple(
            rt,
            &SuccessTuple {
                success: result.success,
                message: format!("{}\n", result.message),
            },
            TupleArgs::default(),
        );
        if result.success {
            succeeded += 1;
        } else {
            failed += 1;
        }
    }
    let message = format!(
        "Finished registering {} plugins\n    ({succeeded} succeeded, {failed} failed).",
        to_register.len()
    );
    refresh(rt);
    Ok(SuccessTuple {
        success: succeeded > 0,
        message,
    })
}

/// `register plugins` in a team terminal (ADR 0015): the bridge packages each plugin from the
/// team's plugins on the server and publishes it as the terminal's member, with
/// `POST /plugins/{name}`'s rules. Nothing is uploaded from here and no description is asked
/// for (a published one is kept). Outside a team terminal, `error` (no repository) stands.
fn register_through_bridge(
    rt: &mut Runtime<'_>,
    args: &ArgsMap,
    names: &[String],
    error: ActionError,
) -> ActionResult {
    use super::terminal_requests::{Bridge, ask, other_repository};
    use meerschaum_core::terminal_request::Verb;
    let Some(bridge) = Bridge::find(rt) else {
        return Err(error);
    };
    if let Some(repository) = named_repository(rt, args)? {
        return Ok(other_repository(Verb::Publish, &repository));
    }
    match ask(rt, bridge, Verb::Publish, names) {
        Some(result) => result,
        // No reply channel (a tmux older than 3.3) or no terminal on stdin and stdout.
        None => Ok(SuccessTuple::fail(format!(
            "Could not ask the server from this terminal.\n    Publish the plugins from the \
             Plugins page of the web console, or from a local CLI: \
             `mrsm register plugins {} -r api:<label>`.",
            names.join(" ")
        ))),
    }
}

/// `Plugin.make_tar()`: compress the plugin's sources into `<archives>/<name>.tar.gz`.
fn make_tar(rt: &mut Runtime<'_>, name: &str, debug: bool) -> Result<PathBuf, ActionError> {
    let dirs = plugins_dirs(rt);
    let archive_path = {
        let paths = rt.config().paths();
        paths
            .get("PLUGINS_ARCHIVES_RESOURCES_PATH")
            .map(|p| PathBuf::from(p.as_posix()))
            .unwrap_or_else(|| {
                paths
                    .root_dir
                    .join(".internal")
                    .join("plugins")
                    .join(".archives")
            })
            .join(format!("{name}.tar.gz"))
    };
    let bytes = plugin_archive(&dirs, name, debug)?;
    if let Some(parent) = archive_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| ActionError::new("OSError", e.to_string()))?;
    }
    std::fs::write(&archive_path, bytes).map_err(|e| ActionError::new("OSError", e.to_string()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&archive_path, std::fs::Permissions::from_mode(0o775));
    }
    Ok(archive_path)
}

/// Package an installed Python or Rust plugin using the CLI's source filters, without
/// importing it or changing the process's working directory.
pub fn plugin_archive(dirs: &[PathBuf], name: &str, debug: bool) -> Result<Vec<u8>, ActionError> {
    if name.is_empty() || name.contains(['/', '\\', '\0']) || matches!(name, "." | "..") {
        return Err(exception("Invalid plugin name."));
    }
    let native = native_plugin_path(dirs, name);
    let file = native
        .as_deref()
        .and_then(meerschaum_plugin::source::packaged_single_file)
        .or_else(|| native.clone())
        .or_else(|| plugin_file(dirs, name))
        .ok_or_else(|| exception(format!("Could not find file for plugin '{name}'.")))?;
    let is_dir = file.is_dir() || file.file_name().is_some_and(|n| n == "__init__.py");
    let real = std::fs::canonicalize(&file).unwrap_or(file.clone());
    let write = || -> std::io::Result<Vec<u8>> {
        let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut builder = tar::Builder::new(encoder);
        builder.follow_symlinks(false);
        if !is_dir {
            let plain = real.clone();
            let extension = if native.is_some() { "rs" } else { "py" };
            builder.append_path_with_name(&plain, format!("{name}.{extension}"))?;
        } else {
            let root = if native.is_some() {
                real.clone()
            } else {
                real.parent().unwrap_or(&real).to_path_buf()
            };
            let ignored = patterns_to_ignore(&root, native.is_some());
            if debug {
                let mut shown: Vec<&String> = ignored.iter().collect();
                shown.sort();
                eprintln!("Patterns to ignore:\n{shown:?}");
            }
            let mut files = Vec::new();
            walk_files_inner(&root, "", &mut files, native.is_some());
            files.sort();
            for relative in files {
                let member = format!("{name}/{relative}");
                let base = relative.rsplit('/').next().unwrap_or_default();
                // PARITY: `if pattern in str(fp) or f.startswith('.')` runs inside the loop over
                // the patterns, so a plugin whose patterns match nothing keeps its dotfiles.
                let skip = if native.is_some() && root.join(".gitignore").is_file() {
                    ignored.contains(&relative)
                } else if native.is_some() {
                    ignored
                        .iter()
                        .any(|pattern| member.contains(pattern.as_str()))
                } else {
                    ignored
                        .iter()
                        .any(|pattern| member.contains(pattern.as_str()) || base.starts_with('.'))
                };
                if skip {
                    continue;
                }
                builder.append_path_with_name(root.join(&relative), &member)?;
            }
        }
        builder.into_inner()?.finish()
    };
    write().map_err(|e| ActionError::new("OSError", e.to_string()))
}

/// Read the version and default description from current source, without loading the plugin.
pub fn plugin_metadata(dirs: &[PathBuf], name: &str) -> (Option<String>, String) {
    let native = native_plugin_path(dirs, name);
    let file = native
        .as_ref()
        .map(|p| native_source(p))
        .unwrap_or_else(|| plugin_file(dirs, name));
    let source = file
        .as_ref()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .unwrap_or_default();
    let version = if let Some(path) = &native {
        native_version(path)
    } else {
        meerschaum_core::version::declared_version(&source)
            .ok()
            .flatten()
    };
    let description = if native.is_some() {
        source
            .lines()
            .take_while(|line| line.trim().starts_with("//!") || line.trim().is_empty())
            .filter_map(|line| line.trim().strip_prefix("//!"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .join("\n")
    } else {
        file.as_deref().map(plugin_docstring).unwrap_or_default()
    };
    (version, description)
}

/// Files below `dir` as `/`-joined relative paths (`os.walk` with `followlinks=False`: a
/// symlink to a directory is listed but not entered, and is not a file).
fn walk_files_inner(dir: &Path, prefix: &str, out: &mut Vec<String>, native: bool) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if native
            && (matches!(name.as_str(), "target" | "__pycache__")
                || (name.starts_with('.') && name != ".cargo")
                || (dir.join("Cargo.toml").is_file()
                    && matches!(
                        entry.path().extension().and_then(|s| s.to_str()),
                        Some("dll" | "dylib" | "so")
                    ))
                || entry.file_type().is_ok_and(|t| t.is_symlink()))
        {
            continue;
        }
        let relative = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}/{name}")
        };
        let path = entry.path();
        let is_link = entry.file_type().is_ok_and(|t| t.is_symlink());
        if path.is_dir() {
            if !is_link {
                walk_files_inner(&path, &relative, out, native);
            }
        } else {
            out.push(relative);
        }
    }
}

/// `parse_gitignore()`: the default patterns themselves without a `.gitignore`, else the set of
/// files below `root` that `default_patterns + .gitignore` match (`PathSpec.match_tree`).
fn patterns_to_ignore(root: &Path, native: bool) -> BTreeSet<String> {
    const DEFAULTS: [&str; 5] = [".pyc", "__pycache__/", "eggs/", "__pypackages__/", ".git"];
    let gitignore = root.join(".gitignore");
    let Ok(text) = std::fs::read_to_string(&gitignore) else {
        return DEFAULTS.iter().map(|s| s.to_string()).collect();
    };
    let patterns: Vec<GitPattern> = DEFAULTS
        .iter()
        .copied()
        .chain(text.lines())
        .filter_map(GitPattern::new)
        .collect();
    let mut files = Vec::new();
    walk_files_inner(root, "", &mut files, native);
    files
        .into_iter()
        .filter(|file| {
            let mut included = false;
            for pattern in &patterns {
                if pattern.regex.is_match(file) {
                    included = pattern.include;
                }
            }
            included
        })
        .collect()
}

/// One `gitwildmatch` pattern: a regex over `/`-joined relative paths.
struct GitPattern {
    regex: regex::Regex,
    include: bool,
}

impl GitPattern {
    fn new(line: &str) -> Option<GitPattern> {
        let mut pattern = line.trim();
        if pattern.is_empty() || pattern.starts_with('#') || pattern == "/" {
            return None;
        }
        let include = !pattern.starts_with('!');
        if !include {
            pattern = &pattern[1..];
        }
        let directory = pattern.ends_with('/');
        let pattern = pattern.trim_end_matches('/');
        let anchored = pattern.contains('/');
        let pattern = pattern.trim_start_matches('/');
        let segments: Vec<&str> = pattern.split('/').collect();
        let last = segments.len() - 1;
        let mut body = String::new();
        for (i, segment) in segments.iter().enumerate() {
            if *segment == "**" {
                if last == 0 {
                    body.push_str(".*");
                } else if i == 0 {
                    body.push_str("(?:.*/)?");
                } else if i == last {
                    body.push_str(".*");
                } else {
                    body.push_str("(?:[^/]+/)*");
                }
                continue;
            }
            body.push_str(&glob_segment(segment));
            if i != last {
                body.push('/');
            }
        }
        let head = if anchored { "^" } else { "^(?:.*/)?" };
        let tail = if directory { "/.*$" } else { "(?:/.*)?$" };
        regex::Regex::new(&format!("{head}{body}{tail}"))
            .ok()
            .map(|regex| GitPattern { regex, include })
    }
}

/// One path segment of a glob as a regex fragment.
fn glob_segment(segment: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = segment.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => out.push_str("[^/]*"),
            '?' => out.push_str("[^/]"),
            '\\' if i + 1 < chars.len() => {
                i += 1;
                out.push_str(&regex::escape(&chars[i].to_string()));
            }
            '[' => {
                if let Some(end) = chars[i + 1..].iter().position(|c| *c == ']') {
                    let class: String = chars[i + 1..i + 1 + end].iter().collect();
                    let class = match class.strip_prefix(['!', '^']) {
                        Some(rest) => format!("^{rest}"),
                        None => class,
                    };
                    out.push('[');
                    out.push_str(&class.replace('\\', "\\\\"));
                    out.push(']');
                    i += end + 1;
                } else {
                    out.push_str("\\[");
                }
            }
            c => out.push_str(&regex::escape(&c.to_string())),
        }
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docstrings_come_from_the_first_statement() {
        assert_eq!(
            module_docstring("#! /usr/bin/env python\n\"\"\"\nHello.\n\"\"\"\nx = 1\n").as_deref(),
            Some("\nHello.\n")
        );
        assert_eq!(module_docstring("'one' ; x").as_deref(), Some("one"));
        assert_eq!(module_docstring("x = 1\n\"\"\"late\"\"\"\n"), None);
        assert_eq!(module_docstring("r'a\\nb'").as_deref(), Some("a\\nb"));
        assert_eq!(module_docstring("\"a\\nb\"").as_deref(), Some("a\nb"));
        assert_eq!(module_docstring("\"unterminated\nx"), None);
    }

    /// `register plugins` reads the version a team terminal's publish reads (the server's
    /// `webterm::plugin_package` tests hold the same sources and versions).
    #[test]
    fn register_plugins_reads_the_version_a_terminal_publish_reads() {
        let dir = tempfile::tempdir().unwrap();
        for (source, version) in [
            ("__version__ = '1.0'  # bump on release\n", Some("1.0")),
            ("__version__ = 'a=b'\n", None),
            ("__version__ = 2\n", Some("2")),
        ] {
            std::fs::write(dir.path().join("meter.py"), source).unwrap();
            let (read, _) = plugin_metadata(&[dir.path().to_path_buf()], "meter");
            assert_eq!(read.as_deref(), version, "{source}");
        }
    }

    /// `PathSpec.from_lines('gitwildmatch', [pattern]).match_file(path)` (pathspec 1.1.1).
    #[test]
    fn gitignore_patterns_match_like_pathspec() {
        let cases: &[(&str, &str, bool)] = &[
            ("*.log", "a/b/x.log", true),
            ("*.log", "x.log", true),
            ("*.log", "x.logx", false),
            ("__pycache__/", "__pycache__/x.pyc", true),
            ("__pycache__/", "pkg/__pycache__/x.pyc", true),
            ("__pycache__/", "__pycache__", false),
            ("/build", "pkg/build/x", false),
            ("/build", "build/x", true),
            ("/build", "build", true),
            ("docs/*.md", "docs/a.md", true),
            ("docs/*.md", "x/docs/a.md", false),
            ("docs/*.md", "docs/a/b.md", false),
            ("a/**/b", "a/x/y/b", true),
            ("a/**/b", "a/b", true),
            ("a/**/b", "a/b/c", true),
            ("**/foo", "x/foo", true),
            ("**/foo", "foo", true),
            ("foo/**", "foo/bar", true),
            ("foo/**", "foo", false),
            ("*.py[co]", "x.pyc", true),
            ("*.py[co]", "x.pyd", false),
            ("?.txt", "a.txt", true),
            ("?.txt", "ab.txt", false),
            (".pyc", "a.pyc", false),
            (".pyc", ".pyc", true),
            (".git", "a/.git/config", true),
            (".git", ".gitignore", false),
            ("eggs/", "x/eggs/y", true),
            ("data/", "data", false),
            ("!x", "x", false),
            ("foo", "foo/bar/baz", true),
            ("foo", "a/foo", true),
            ("a/b", "a/b", true),
            ("a/b", "c/a/b", false),
            ("a/b/", "a/b/c", true),
            ("*", "x", true),
            ("*", "a/b", true),
            ("**", "a/b", true),
            ("[!a]x", "bx", true),
            ("[!a]x", "ax", false),
            ("\\#x", "#x", true),
            ("x*y", "xaby", true),
            ("x*y", "x/y", false),
        ];
        for (pattern, path, expected) in cases {
            let matched =
                GitPattern::new(pattern).is_some_and(|p| p.include && p.regex.is_match(path));
            assert_eq!(matched, *expected, "{pattern:?} on {path:?}");
        }
        assert!(GitPattern::new("# comment").is_none());
    }
}
