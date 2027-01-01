//! `bootstrap plugins`, the interactive plugin scaffold, ported from
//! `meerschaum/actions/bootstrap.py::_bootstrap_plugins` and `meerschaum/plugins/bootstrap.py`.
//!
//! The text the wizard writes is `bootstrap_templates.json`, generated from v4's
//! `FEATURE_LINES` / `IMPORTS_LINES` / `FEATURE_CHOICES` by
//! `scripts/rust/gen_bootstrap_templates.py`; `str.format` is reproduced by [`py_format`].
//!
//! # Differences from v4
//!
//! - Asking for an action name with `MRSM_NOASK` set ends with an error instead of looping
//!   forever on the empty answer.
//! - A failing `uninstall plugin <name> -f` of an existing plugin is reported with its own
//!   message and ends the wizard, as v4's returned tuple does.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use meerschaum_core::SuccessTuple;
use serde_json::Value as Json;

use crate::builtin::{ActionError, ActionResult};
use crate::dispatch::Runtime;
use crate::format::{OptionsArgs, TupleArgs};
use crate::value::{ArgsMap, PyValue};

use super::ask::{Ask, ask, choose, eof};
use super::lifecycle::plugin_installed;
use super::plugin_admin::edit_file;
use super::{check_noask, flag, info, print_tuple, warn, words, yes_no};

mod rust;
use rust::{Scaffold, rust_package, rust_plugin_name, rust_scaffold};

const TEMPLATES: &str = include_str!("bootstrap_templates.json");

fn templates() -> &'static Json {
    static PARSED: OnceLock<Json> = OnceLock::new();
    PARSED.get_or_init(|| serde_json::from_str(TEMPLATES).expect("bootstrap_templates.json"))
}

fn line(group: &str, key: &str) -> &'static str {
    templates()[group][key].as_str().unwrap_or_default()
}

/// The `(index, description)` features offered.
fn feature_choices() -> Vec<(String, String)> {
    templates()["feature_choices"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .map(|item| {
                    (
                        item[0].as_str().unwrap_or_default().to_string(),
                        item[1].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `template.format(**labels)`: `{name}` is replaced, `{{` and `}}` are literal braces.
pub fn py_format(template: &str, labels: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                out.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                out.push('}');
            }
            '{' => {
                let mut name = String::new();
                for next in chars.by_ref() {
                    if next == '}' {
                        break;
                    }
                    name.push(next);
                }
                match labels.iter().find(|(k, _)| *k == name) {
                    Some((_, value)) => out.push_str(value),
                    None => out.push_str(&format!("{{{name}}}")),
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// `bootstrap plugins [names]`: create plugin source files from a few answers.
pub fn bootstrap_plugins(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let dirs = rt.config().paths().plugins_dirs.clone();
    for dir in &dirs {
        if !dir.exists() {
            let create = yes_no(
                rt,
                &format!("Create path '{}'?", dir.display()),
                "y",
                false,
                false,
            )?;
            if !create {
                return Ok(SuccessTuple::fail(
                    "Create missing plugins paths before bootstrapping.",
                ));
            }
            if let Err(e) = std::fs::create_dir_all(dir) {
                return Err(ActionError::new("OSError", e.to_string()));
            }
        }
    }
    let mut action = words(args, "action");
    if action.is_empty() {
        action = vec![ask(rt, "Enter the name of your new plugin:", &Ask::new())?];
    }
    for name in action {
        let result = bootstrap_plugin(args, rt, &name)?;
        if !result.success {
            return Ok(result);
        }
    }
    Ok(SuccessTuple::success())
}

fn clear_screen(rt: &mut Runtime<'_>, args: &ArgsMap) {
    crate::shell::clear_screen(rt, flag(args, "debug"));
}

/// `bootstrap_plugin(plugin_name)`.
fn bootstrap_plugin(args: &ArgsMap, rt: &mut Runtime<'_>, plugin_name: &str) -> ActionResult {
    // The name becomes `<plugins>/<name>.py` or `<plugins>/<name>.rs`.
    if let Err(message) = super::plugin_files::validate_plugin_name(plugin_name) {
        return Ok(SuccessTuple::fail(message));
    }
    let plugins_dir = plugins_dir_path(rt)?;
    clear_screen(rt, args);
    info(
        rt,
        "Answer the questions below to pick out features.\n    \
         See the Writing Plugins guide for documentation:\n    \
         https://meerschaum.io/reference/plugins/writing-plugins/ for documentation.\n",
    );

    if plugin_installed(rt, args, plugin_name) {
        warn(rt, &format!("Plugin '{plugin_name}' is already installed!"));
        let uninstall = yes_no(
            rt,
            &format!("Do you want to first uninstall '{plugin_name}'?"),
            "n",
            false,
            false,
        )?;
        if !uninstall {
            return Ok(SuccessTuple::fail(format!(
                "Plugin '{plugin_name}' already exists."
            )));
        }
        let mut uninstall_args = ArgsMap::new();
        uninstall_args.insert("action".into(), PyValue::str_list(&[plugin_name]));
        uninstall_args.insert("force".into(), PyValue::Bool(true));
        let result = super::plugin_admin::uninstall_plugins(&uninstall_args, rt)?;
        if !result.success {
            return Ok(result);
        }
        clear_screen(rt, args);
    }

    let language = choose(
        rt,
        "Which language would you like to use for your plugin?",
        &["Python".into(), "Rust".into()],
        Some("Python"),
        true,
    )?;
    let rust = language.as_deref() == Some("Rust");
    if rust && let Err(message) = rust_plugin_name(plugin_name) {
        return Ok(SuccessTuple::fail(message));
    }
    clear_screen(rt, args);
    let package = choose_packaging(rt, plugin_name, rust)?;
    clear_screen(rt, args);
    let features = choose_features(rt)?;
    clear_screen(rt, args);

    let mut action_name = String::new();
    if features.iter().any(|f| f == "action") {
        action_name = get_action_name(rt)?;
        clear_screen(rt, args);
    }

    let mut dt_col = None;
    if features.iter().any(|f| f == "fetch") {
        dt_col = get_dt_col_name(rt);
        clear_screen(rt, args);
    }

    let answers = PluginAnswers {
        name: plugin_name.to_string(),
        rust,
        package,
        features,
        action: action_name,
        dt_col,
    };
    let files = plugin_files(&answers)?;
    if package {
        let directory = plugins_dir.join(plugin_name);
        if directory.exists() {
            return Ok(SuccessTuple::fail(format!(
                "Directory '{}' already exists.",
                directory.display()
            )));
        }
    }
    for (relative, text) in &files {
        let path = plugins_dir.join(relative);
        let written = match path.parent() {
            Some(parent) => std::fs::create_dir_all(parent),
            None => Ok(()),
        }
        .and_then(|_| std::fs::write(&path, text));
        if let Err(e) = written {
            return Ok(SuccessTuple::fail(format!(
                "Failed to write file '{}':\n{e}",
                path.display()
            )));
        }
    }
    // The file to edit: the module or the crate's `src/lib.rs` (the last file written).
    let plugin_path = plugins_dir.join(&files[files.len() - 1].0);
    let created = if package {
        plugins_dir.join(plugin_name)
    } else {
        plugin_path.clone()
    };

    clear_screen(rt, args);
    print_tuple(
        rt,
        &SuccessTuple::ok(format!(
            "Successfully created {} '{}'.",
            if package { "package" } else { "file" },
            created.display()
        )),
        TupleArgs::default(),
    );
    let opened = ask(
        rt,
        &format!("Press [Enter] to edit plugin '{plugin_name}', [CTRL+C] to skip."),
        &Ask::new().no_icon(),
    );
    if opened.is_err() {
        return Ok(SuccessTuple::success());
    }
    edit_file(rt, &plugin_path)?;
    Ok(SuccessTuple::success())
}

/// Everything a new plugin's files depend on: the wizard's answers (or the web console's New
/// plugin form).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PluginAnswers {
    /// The plugin's name (its module, crate, connector type and page path).
    pub name: String,
    /// Rust (`true`) or Python.
    pub rust: bool,
    /// A package directory (`true`) or a single file.
    pub package: bool,
    /// The feature keys picked (see [`plugin_feature_choices`]).
    pub features: Vec<String>,
    /// The action's name, subactions joined with `_` (when `action` is picked).
    pub action: String,
    /// The datetime column of `fetch` (when `fetch` is picked), `None` to skip.
    pub dt_col: Option<String>,
}

impl PluginAnswers {
    fn has(&self, feature: &str) -> bool {
        self.features.iter().any(|f| f == feature)
    }
}

/// The languages `bootstrap plugins` offers, the first being the default.
pub const LANGUAGES: [&str; 2] = ["Python", "Rust"];

/// The feature picked when none is chosen.
pub const DEFAULT_FEATURE: &str = "fetch";

/// The features offered: `(key, description)`, in the wizard's order.
pub fn plugin_feature_choices() -> Vec<(String, String)> {
    feature_choices()
}

/// The packaging choices for `name`: `(single file, package)`, as the wizard words them.
pub fn packaging_choices(name: &str, rust: bool) -> (String, String) {
    if rust {
        (
            format!("Single file ({name}.rs)"),
            format!("Package ({name}/Cargo.toml)"),
        )
    } else {
        (
            format!("Single file ({name}.py)"),
            format!("Package ({name}/__init__.py)"),
        )
    }
}

/// The Python module `bootstrap plugins` writes (v4's `FEATURE_LINES` and `IMPORTS_LINES`).
fn python_module(answers: &PluginAnswers) -> String {
    let plugin_name = answers.name.as_str();
    let capitalized = {
        let first = plugin_name
            .to_lowercase()
            .split(['-', '_'])
            .next()
            .unwrap_or_default()
            .to_string();
        let mut chars = first.chars();
        chars
            .next()
            .map(|c| c.to_uppercase().collect::<String>() + chars.as_str())
            .unwrap_or_default()
    };
    let lower = plugin_name.to_lowercase();
    let action_spaces = answers.action.replace('_', " ");
    let dt_col_name = quoted_dt_col_name(answers.dt_col.as_deref());
    let labels: Vec<(&str, &str)> = vec![
        ("plugin_name", plugin_name),
        ("plugin_name_capitalized", &capitalized),
        ("plugin_name_lower", &lower),
        ("action_name", &answers.action),
        ("action_spaces", &action_spaces),
        ("dt_col_name", &dt_col_name),
    ];
    let has = |feature: &str| answers.has(feature);
    let imports = |key: &str| py_format(line("imports_lines", key), &labels);
    let feature = |key: &str| py_format(line("feature_lines", key), &labels);

    let mut body = String::new();
    body.push_str(&feature("header"));
    body.push_str(&imports("stdlib"));
    body.push_str(&imports("default"));
    if has("connector") && !has("instance-connector") {
        body.push_str(&imports("connector"));
    }
    if has("instance-connector") {
        body.push_str(&imports("instance-connector"));
    }
    if has("action") {
        body.push_str(&imports("action"));
    }
    if has("api") && has("web") {
        body.push_str(&imports("api+web"));
    } else if has("api") {
        body.push_str(&imports("api"));
    } else if has("web") {
        body.push_str(&imports("web"));
    }
    body.push('\n');
    body.push_str(&feature("default"));
    body.push_str(&feature("setup"));
    if has("fetch") {
        body.push_str(&feature("register"));
        body.push_str(&feature("fetch"));
    }
    if has("connector") && !has("instance-connector") {
        body.push_str(&feature("connector"));
    }
    if has("instance-connector") {
        body.push_str(&feature("instance-connector"));
    }
    if has("action") {
        body.push_str(&feature("action"));
    }
    if has("api") {
        body.push_str(&feature("api"));
    }
    if has("web") {
        body.push_str(&feature("web"));
    }
    body.trim_end().to_string()
}

/// The files of a new plugin, `(path relative to its plugins directory, contents)`; the last
/// is the one to edit (the module, or a Rust crate's `src/lib.rs`).
pub fn plugin_files(answers: &PluginAnswers) -> Result<Vec<(PathBuf, String)>, ActionError> {
    let plugin_name = answers.name.as_str();
    let scaffold = Scaffold {
        name: plugin_name,
        features: &answers.features,
        action: &answers.action,
        dt_col: answers.dt_col.as_deref(),
    };
    Ok(match (answers.rust, answers.package) {
        (false, false) => vec![(format!("{plugin_name}.py").into(), python_module(answers))],
        (false, true) => vec![(
            PathBuf::from(plugin_name).join("__init__.py"),
            python_module(answers),
        )],
        (true, false) => vec![(
            format!("{plugin_name}.rs").into(),
            rust_scaffold(&scaffold)?.trim_end().to_string(),
        )],
        (true, true) => rust_package(&scaffold)?
            .into_iter()
            .map(|(path, text)| (PathBuf::from(plugin_name).join(path), text))
            .collect(),
    })
}

/// Whether any plugins directory already holds a plugin (or anything else) named `name`: a
/// `<name>.py` or `<name>.rs` file, or a `<name>` entry of any kind.
pub fn plugin_name_taken(dirs: &[PathBuf], name: &str) -> bool {
    dirs.iter().any(|dir| {
        [
            dir.join(name),
            dir.join(format!("{name}.py")),
            dir.join(format!("{name}.rs")),
        ]
        .iter()
        .any(|path| path.symlink_metadata().is_ok())
    })
}

/// What [`create_plugin`] wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedPlugin {
    /// The plugin: its single file or its package directory.
    pub path: PathBuf,
    /// The files written, in order.
    pub files: Vec<PathBuf>,
    /// The file to edit (the module, or a Rust crate's `src/lib.rs`).
    pub edit: PathBuf,
}

/// `bootstrap plugins` without questions (the web console's New plugin): the same checks of
/// the name, the features and the action, and the same files, written into `directory` (one
/// of `dirs`). A plugin of that name in any plugins directory is refused (the wizard offers to
/// uninstall it first), and nothing that exists is ever overwritten.
pub fn create_plugin(
    dirs: &[PathBuf],
    directory: &Path,
    answers: &PluginAnswers,
) -> Result<CreatedPlugin, String> {
    let name = answers.name.as_str();
    super::plugin_files::validate_plugin_name(name)?;
    if !dirs.iter().any(|dir| dir == directory) {
        return Err(format!(
            "'{}' is not one of the plugins directories.",
            directory.display()
        ));
    }
    if plugin_name_taken(dirs, name) {
        return Err(format!("Plugin '{name}' already exists."));
    }
    if answers.rust {
        rust_plugin_name(name)?;
    }
    let choices = feature_choices();
    if answers.features.is_empty()
        || answers
            .features
            .iter()
            .any(|feature| !choices.iter().any(|(key, _)| key == feature))
    {
        return Err("Please pick a valid choice.".into());
    }
    let mut answers = answers.clone();
    answers.action = answers.action.trim().replace(' ', "_");
    if answers.has("action") && answers.action.is_empty() {
        return Err("Please enter an action.".into());
    }
    if !answers.has("action") {
        answers.action.clear();
    }
    let fetch = answers.has("fetch");
    answers.dt_col = answers.dt_col.take().filter(|dt| fetch && !dt.is_empty());
    let files = plugin_files(&answers).map_err(|e| e.message)?;

    std::fs::create_dir_all(directory).map_err(|e| {
        format!(
            "Failed to create the plugins directory '{}':\n{e}",
            directory.display()
        )
    })?;
    let plugin_path = if answers.package {
        let package = directory.join(name);
        // `create_dir` (not `_all`): a directory made meanwhile is refused, never reused.
        if let Err(e) = std::fs::create_dir(&package) {
            return Err(if e.kind() == std::io::ErrorKind::AlreadyExists {
                format!("Directory '{}' already exists.", package.display())
            } else {
                format!("Failed to write file '{}':\n{e}", package.display())
            });
        }
        package
    } else {
        directory.join(&files[0].0)
    };
    let mut written = Vec::new();
    for (relative, text) in &files {
        let path = directory.join(relative);
        let result = match path.parent() {
            Some(parent) => std::fs::create_dir_all(parent),
            None => Ok(()),
        }
        .and_then(|_| {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()
        });
        if let Err(e) = result {
            // Leave nothing half-made: the package directory (made above) or the files written.
            if answers.package {
                let _ = std::fs::remove_dir_all(&plugin_path);
            } else if e.kind() != std::io::ErrorKind::AlreadyExists {
                let _ = std::fs::remove_file(&path);
            }
            return Err(if e.kind() == std::io::ErrorKind::AlreadyExists {
                format!("Plugin '{name}' already exists.")
            } else {
                format!("Failed to write file '{}':\n{e}", path.display())
            });
        }
        written.push(path);
    }
    let edit = written
        .last()
        .cloned()
        .unwrap_or_else(|| plugin_path.clone());
    Ok(CreatedPlugin {
        path: plugin_path,
        files: written,
        edit,
    })
}

/// `_get_plugins_dir_path()`.
fn plugins_dir_path(rt: &mut Runtime<'_>) -> Result<PathBuf, ActionError> {
    let dirs = rt.config().paths().plugins_dirs.clone();
    match dirs.len() {
        0 => Err(ActionError::new(
            "OSError",
            "No plugin dir path could be found.",
        )),
        1 => Ok(dirs[0].clone()),
        _ => {
            let shown: Vec<String> = dirs
                .iter()
                .map(|d| d.to_string_lossy().into_owned())
                .collect();
            let chosen = choose(
                rt,
                "In which directory do you want to write your plugin?",
                &shown,
                Some(&shown[0]),
                true,
            )?;
            Ok(PathBuf::from(chosen.unwrap_or_else(|| shown[0].clone())))
        }
    }
}

/// `choose(..., FEATURE_CHOICES.items(), default='fetch', multiple=True, as_indices=True)`:
/// the keys of the features picked, by number or key, separated by commas.
fn choose_features(rt: &mut Runtime<'_>) -> Result<Vec<String>, ActionError> {
    let choices = feature_choices();
    let question = "Which of the following features would you like to add to your plugin?\n    Enter your choices, separated by ','.\n";
    let default = "fetch";
    let noask = check_noask(rt, false);
    let digits = choices.len().to_string().len();
    let options: Vec<String> = choices
        .iter()
        .enumerate()
        .map(|(i, (_, text))| {
            let ix = (i + 1).to_string();
            format!("  {ix}. {}{text}\n", " ".repeat(digits - ix.len()))
        })
        .collect();
    let default_number = choices
        .iter()
        .position(|(key, _)| key == default)
        .map(|i| (i + 1).to_string())
        .unwrap_or_default();
    loop {
        let text = rt.with_formatter(|f| {
            f.print_options(
                &options,
                &OptionsArgs {
                    header: Some(String::new()),
                    ..OptionsArgs::default()
                },
            )
        });
        rt.print(&text);
        let mut prompt = Ask::new().noask(noask).default(default_number.clone());
        prompt.default_label = Some(default.to_string());
        let mut answer = ask(rt, question, &prompt)?;
        if answer.is_empty() {
            answer = default.to_string();
        }
        let answers: Vec<String> = answer
            .split(',')
            .map(|a| a.trim().to_string())
            .filter(|a| !a.is_empty())
            .collect();
        let mut picked: Vec<String> = Vec::new();
        for item in &answers {
            let key = choices
                .iter()
                .find(|(_, text)| text == item)
                .map(|(key, _)| key.clone())
                .or_else(|| {
                    item.parse::<usize>()
                        .ok()
                        .filter(|n| *n >= 1 && n.to_string() == *item)
                        .and_then(|n| choices.get(n - 1))
                        .map(|(key, _)| key.clone())
                })
                .unwrap_or_else(|| item.clone());
            if choices.iter().any(|(k, _)| *k == key) {
                picked.push(key);
            }
        }
        if picked.len() != answers.len() {
            warn(rt, "Please pick a valid choice.");
            if noask {
                return Err(eof());
            }
            continue;
        }
        if !picked.is_empty() {
            return Ok(picked);
        }
    }
}

/// `_get_action_name()`: subactions are separated by spaces, joined with underscores.
fn get_action_name(rt: &mut Runtime<'_>) -> Result<String, ActionError> {
    loop {
        let answer = ask(
            rt,
            "What is name of your action?\n    (separate subactions with spaces, e.g. `sing song`):",
            &Ask::new(),
        )?
        .replace(' ', "_");
        if !answer.is_empty() {
            return Ok(answer);
        }
        warn(rt, "Please enter an action.");
        if check_noask(rt, false) {
            return Err(eof());
        }
    }
}

/// `_get_quoted_dt_col_name()`'s question: the datetime column, `None` to skip.
fn get_dt_col_name(rt: &mut Runtime<'_>) -> Option<String> {
    ask(
        rt,
        "Enter the datetime column name ([CTRL+C] to skip):",
        &Ask::new(),
    )
    .ok()
    .filter(|name| !name.is_empty())
}

/// The datetime column as a Python string literal (`None` to skip).
fn quoted_dt_col_name(name: Option<&str>) -> String {
    match name {
        None => "None".into(),
        Some(name) if name.contains(['"', '\'']) => format!("\"\"\"{name}\"\"\""),
        Some(name) => format!("\"{name}\""),
    }
}

/// Single-file module (default) or a package directory: `<name>/__init__.py` for Python, a
/// Cargo crate (`plugin.toml`, `Cargo.toml`, `src/lib.rs`) for Rust.
fn choose_packaging(rt: &mut Runtime<'_>, name: &str, rust: bool) -> Result<bool, ActionError> {
    let (single, package) = packaging_choices(name, rust);
    let choice = choose(
        rt,
        "How would you like to package your plugin?",
        &[single.clone(), package.clone()],
        Some(&single),
        true,
    )?;
    Ok(choice.as_deref() == Some(package.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_like_python() {
        let labels = [("plugin_name", "demo")];
        assert_eq!(
            py_format("{{'a': {plugin_name}}} }}", &labels),
            "{'a': demo} }"
        );
        assert_eq!(py_format("no braces", &labels), "no braces");
    }

    #[test]
    fn every_template_formats() {
        let labels = [
            ("plugin_name", "demo"),
            ("plugin_name_capitalized", "Demo"),
            ("plugin_name_lower", "demo"),
            ("action_name", "sing_song"),
            ("action_spaces", "sing song"),
            ("dt_col_name", "\"dt\""),
        ];
        let lines = templates()["feature_lines"].as_object().unwrap();
        for (key, text) in lines {
            let out = py_format(text.as_str().unwrap(), &labels);
            assert!(!out.contains("{plugin_name"), "{key}: {out}");
        }
        assert_eq!(feature_choices().len(), 6);
    }

    fn answers(name: &str, rust: bool, package: bool, features: &[&str]) -> PluginAnswers {
        PluginAnswers {
            name: name.into(),
            rust,
            package,
            features: features.iter().map(|f| f.to_string()).collect(),
            action: "sing song".into(),
            dt_col: Some("ts".into()),
        }
    }

    #[test]
    fn create_plugin_writes_the_wizards_files() {
        let dir = tempfile::tempdir().unwrap();
        let dirs = vec![dir.path().to_path_buf()];
        let cases = [
            (
                "py_single",
                false,
                false,
                vec!["py_single.py"],
                "py_single.py",
            ),
            (
                "py_pkg",
                false,
                true,
                vec!["py_pkg/__init__.py"],
                "py_pkg/__init__.py",
            ),
            (
                "rs_single",
                true,
                false,
                vec!["rs_single.rs"],
                "rs_single.rs",
            ),
            (
                "rs-pkg",
                true,
                true,
                vec![
                    "rs-pkg/plugin.toml",
                    "rs-pkg/Cargo.toml",
                    "rs-pkg/src/lib.rs",
                ],
                "rs-pkg/src/lib.rs",
            ),
        ];
        for (name, rust, package, files, edit) in cases {
            let answers = answers(name, rust, package, &["fetch", "action"]);
            let created = create_plugin(&dirs, dir.path(), &answers).unwrap();
            let written: Vec<String> = created
                .files
                .iter()
                .map(|p| {
                    p.strip_prefix(dir.path())
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/")
                })
                .collect();
            assert_eq!(written, files, "{name}");
            assert_eq!(created.edit, dir.path().join(edit), "{name}");
            // The same text as the wizard (the action's spaces joined with `_`).
            let mut expected = answers.clone();
            expected.action = "sing_song".into();
            for (relative, text) in plugin_files(&expected).unwrap() {
                assert_eq!(
                    std::fs::read_to_string(dir.path().join(relative)).unwrap(),
                    text
                );
            }
        }
        let python = std::fs::read_to_string(dir.path().join("py_single.py")).unwrap();
        assert!(python.contains("sing_song"), "{python}");
        assert!(python.contains("\"ts\""), "{python}");
    }

    #[test]
    fn create_plugin_refuses_what_the_wizard_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let dirs = vec![dir.path().to_path_buf(), other.path().to_path_buf()];
        let create = |answers: &PluginAnswers| create_plugin(&dirs, dir.path(), answers);
        for invalid in ["", "../escape", "a/b", ".hidden", "mrsm", "a\\b"] {
            let err = create(&answers(invalid, false, false, &["fetch"])).unwrap_err();
            assert_eq!(err, format!("Invalid plugin name: '{invalid}'"));
        }
        assert!(
            create(&answers("2nd", true, false, &["fetch"]))
                .unwrap_err()
                .starts_with("Rust plugin names must start with a letter")
        );
        assert_eq!(
            create(&answers("demo", false, false, &[])).unwrap_err(),
            "Please pick a valid choice."
        );
        assert_eq!(
            create(&answers("demo", false, false, &["fetch", "bogus"])).unwrap_err(),
            "Please pick a valid choice."
        );
        let mut no_action = answers("demo", false, false, &["action"]);
        no_action.action = "  ".into();
        assert_eq!(create(&no_action).unwrap_err(), "Please enter an action.");
        let mut bad_action = answers("demo", true, false, &["action"]);
        bad_action.action = "fetch".into();
        assert!(
            create(&bad_action)
                .unwrap_err()
                .contains("plugin function name")
        );
        assert!(
            create(&answers("sql", true, false, &["connector"]))
                .unwrap_err()
                .contains("connector type")
        );
        // A plugin of that name in any plugins directory, in either language or layout.
        std::fs::write(other.path().join("taken.rs"), "fn setup() {}").unwrap();
        std::fs::create_dir(dir.path().join("folder")).unwrap();
        std::fs::write(dir.path().join("module.py"), "keep = True\n").unwrap();
        for name in ["taken", "folder", "module"] {
            for rust in [false, true] {
                for package in [false, true] {
                    assert_eq!(
                        create(&answers(name, rust, package, &["fetch"])).unwrap_err(),
                        format!("Plugin '{name}' already exists.")
                    );
                }
            }
        }
        assert_eq!(
            std::fs::read_to_string(dir.path().join("module.py")).unwrap(),
            "keep = True\n"
        );
        // Only a configured plugins directory.
        let elsewhere = tempfile::tempdir().unwrap();
        assert!(
            create_plugin(
                &dirs,
                elsewhere.path(),
                &answers("demo", false, false, &["fetch"])
            )
            .unwrap_err()
            .contains("is not one of the plugins directories")
        );
        // Nothing was written by the refusals.
        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, ["folder", "module.py"]);
    }

    #[test]
    fn create_plugin_makes_a_missing_plugins_directory() {
        let dir = tempfile::tempdir().unwrap();
        let plugins = dir.path().join("plugins");
        let created = create_plugin(
            std::slice::from_ref(&plugins),
            &plugins,
            &answers("fresh", false, false, &["web"]),
        )
        .unwrap();
        assert_eq!(created.path, plugins.join("fresh.py"));
        assert!(created.path.is_file());
    }

    #[test]
    fn packaging_choices_match_the_wizard() {
        assert_eq!(
            packaging_choices("demo", false),
            (
                "Single file (demo.py)".to_string(),
                "Package (demo/__init__.py)".to_string()
            )
        );
        assert_eq!(
            packaging_choices("demo", true),
            (
                "Single file (demo.rs)".to_string(),
                "Package (demo/Cargo.toml)".to_string()
            )
        );
        assert_eq!(LANGUAGES, ["Python", "Rust"]);
        assert_eq!(plugin_feature_choices()[0].0, DEFAULT_FEATURE);
    }
}
