//! Dispatch native actions and resolve aliases and fallback subactions.
//! The API, flush, rollback and listing actions live in their respective submodules.
//!
//! - [`run`]: the entry point `dispatch::run_action` calls for any function name [`handles`]
//!   accepts: `login`, `os`, `sql`, `stack`, `api`, `bootstrap`, the connector, token, cache and
//!   index actions, `show schedules|targets|tokens`, `start connectors|gui` and the main
//!   actions' `choose_subaction`.
//! - [`choose_subaction`]: v4's fallback for a main action (`drop`, `show`, ...) whose word did
//!   not resolve to a subaction function (an unknown word, an alias like `drop index`).

use meerschaum_core::SuccessTuple;
use meerschaum_core::value::Value;

use crate::builtin::{ActionError, ActionResult};
use crate::dispatch::Runtime;
use crate::format::rich::console::{Group, Overflow, Renderable};
use crate::format::rich::table::{Column, HEAVY_HEAD, Table};
use crate::format::{OptionsArgs, TupleArgs};
use crate::value::{ArgsMap, PyValue};

use super::pipes::{hydrate, pipe_keys, pipe_meta, pipe_str, selected_pipes};
use super::show::dumps;
use super::{flag, info, plural, print_tuple, session, warn, words, yes_no};

mod api;
mod flush;
mod rollback;
mod show;

pub use api::{api, api_start};
pub use flush::{drop_indices, flush_indices, flush_pipes};
pub use rollback::rollback_config;
pub use show::{show_schedules, show_targets};

/// Every function name [`run`] implements.
const FUNCTIONS: &[&str] = &[
    "login",
    "os",
    "sql",
    "stack",
    "api",
    "_api_start",
    "_bootstrap_connectors",
    "_bootstrap_pipes",
    "_bootstrap_jobs",
    "_clear_cache",
    "_delete_cache",
    "_delete_config",
    "_delete_connectors",
    "_copy_connectors",
    "_register_connectors",
    "_register_tokens",
    "_edit_tokens",
    "_delete_tokens",
    "_edit_definition",
    "_show_tokens",
    "_show_schedules",
    "_show_targets",
    "_start_connectors",
    "_start_gui",
    "_show_daemons",
    "_start_daemons",
    "_stop_daemons",
    "_restart_daemons",
    "_drop_indices",
    "_flush_indices",
    "_flush_pipes",
];

/// The main actions that dispatch through `choose_subaction` and their options (`name`,
/// `function`), including v4's aliases.
pub const MAINS: &[(&str, &[(&str, &str)])] = &[
    ("analyze", &[("pipes", "_analyze_pipes")]),
    (
        "attach",
        &[("jobs", "_attach_jobs"), ("logs", "_attach_logs")],
    ),
    (
        "bootstrap",
        &[
            ("pipes", "_bootstrap_pipes"),
            ("connectors", "_bootstrap_connectors"),
            ("plugins", "_bootstrap_plugins"),
            ("jobs", "_bootstrap_jobs"),
            ("teams", "_bootstrap_teams"),
        ],
    ),
    (
        "clear",
        &[("pipes", "_clear_pipes"), ("cache", "_clear_cache")],
    ),
    ("compress", &[("pipes", "_compress_pipes")]),
    (
        "copy",
        &[("pipes", "_copy_pipes"), ("connectors", "_copy_connectors")],
    ),
    ("decompress", &[("pipes", "_decompress_pipes")]),
    ("deduplicate", &[("pipes", "_deduplicate_pipes")]),
    (
        "delete",
        &[
            ("config", "_delete_config"),
            ("pipes", "_delete_pipes"),
            ("plugins", "_delete_plugins"),
            ("users", "_delete_users"),
            ("teams", "_delete_teams"),
            ("secrets", "_delete_secrets"),
            ("tokens", "_delete_tokens"),
            ("connectors", "_delete_connectors"),
            ("jobs", "_delete_jobs"),
            ("venvs", "_delete_venvs"),
            ("cache", "_delete_cache"),
        ],
    ),
    (
        "drop",
        &[
            ("pipes", "_drop_pipes"),
            ("indices", "_drop_indices"),
            ("index", "_drop_indices"),
            ("indexes", "_drop_indices"),
        ],
    ),
    (
        "edit",
        &[
            ("config", "_edit_config"),
            ("pipes", "_edit_pipes"),
            ("definition", "_edit_definition"),
            ("users", "_edit_users"),
            ("teams", "_edit_teams"),
            ("plugins", "_edit_plugins"),
            ("jobs", "_edit_jobs"),
            ("tokens", "_edit_tokens"),
        ],
    ),
    (
        "flush",
        &[
            ("pipes", "_flush_pipes"),
            ("indices", "_flush_indices"),
            ("index", "_flush_indices"),
            ("indexes", "_flush_indices"),
        ],
    ),
    ("index", &[("pipes", "_index_pipes")]),
    ("lock", &[("pipes", "_lock_pipes")]),
    (
        "install",
        &[
            ("plugins", "_install_plugins"),
            ("packages", "_install_packages"),
            ("required", "_install_required"),
            ("drivers", "_install_drivers"),
        ],
    ),
    ("partition", &[("pipes", "_partition_pipes")]),
    ("pause", &[("jobs", "_pause_jobs")]),
    ("plan", &[("pipes", "_plan_pipes")]),
    ("prune", &[("venvs", "_prune_venvs")]),
    ("publish", &[("dashboards", "_publish_dashboards")]),
    ("withdraw", &[("dashboards", "_withdraw_dashboards")]),
    ("rename", &[("pipes", "_rename_pipes")]),
    ("reconcile", &[("runs", "_reconcile_runs")]),
    ("abandon", &[("runs", "_abandon_runs")]),
    (
        "register",
        &[
            ("pipes", "_register_pipes"),
            ("plugins", "_register_plugins"),
            ("users", "_register_users"),
            ("teams", "_register_teams"),
            ("secrets", "_register_secrets"),
            ("connectors", "_register_connectors"),
            ("tokens", "_register_tokens"),
        ],
    ),
    (
        "restart",
        &[("jobs", "_restart_jobs"), ("daemons", "_restart_daemons")],
    ),
    ("setup", &[("plugins", "_setup_plugins")]),
    (
        "show",
        &[
            ("actions", "_show_actions"),
            ("pipes", "_show_pipes"),
            ("config", "_show_config"),
            ("environment", "_show_environment"),
            ("version", "_show_version"),
            ("connectors", "_show_connectors"),
            ("arguments", "_show_arguments"),
            ("data", "_show_data"),
            ("columns", "_show_columns"),
            ("rowcounts", "_show_rowcounts"),
            ("sizes", "_show_sizes"),
            ("partitions", "_show_partitions"),
            ("plugins", "_show_plugins"),
            ("packages", "_show_packages"),
            ("help", "_show_help"),
            ("users", "_show_users"),
            ("teams", "_show_teams"),
            ("secrets", "_show_secrets"),
            ("jobs", "_show_jobs"),
            ("logs", "_show_logs"),
            ("tags", "_show_tags"),
            ("targets", "_show_targets"),
            ("schedules", "_show_schedules"),
            ("venvs", "_show_venvs"),
            ("tokens", "_show_tokens"),
            ("daemons", "_show_daemons"),
            ("dashboards", "_show_dashboards"),
            ("graph", "_show_graph"),
            ("runs", "_show_runs"),
            ("drivers", "_show_drivers"),
        ],
    ),
    (
        "start",
        &[
            ("api", "_start_api"),
            ("executor", "_start_executor"),
            ("jobs", "_start_jobs"),
            ("gui", "_start_gui"),
            ("webterm", "_start_webterm"),
            ("connectors", "_start_connectors"),
            ("pipeline", "_start_pipeline"),
            ("daemons", "_start_daemons"),
            ("mcp", "_start_mcp"),
        ],
    ),
    (
        "stop",
        &[
            ("jobs", "_stop_jobs"),
            ("daemons", "_stop_daemons"),
            ("pipelines", "_stop_pipelines"),
        ],
    ),
    ("sync", &[("pipes", "_sync_pipes")]),
    ("tag", &[("pipes", "_tag_pipes")]),
    ("unlock", &[("pipes", "_unlock_pipes")]),
    ("vacuum", &[("pipes", "_vacuum_pipes")]),
];

/// Whether [`run`] implements the function (`dispatch::run_action` calls it before the
/// worker fallback).
pub fn handles(function: &str) -> bool {
    FUNCTIONS.contains(&function) || MAINS.iter().any(|(main, _)| *main == function)
}

/// Run the function (`None` when it is not one of [`handles`]).
pub fn run(function: &str, args: &ArgsMap, rt: &mut Runtime<'_>) -> Option<ActionResult> {
    Some(match function {
        "login" => super::login::login(args, rt),
        "os" => super::os_sql_stack::os(args, rt),
        "sql" => super::os_sql_stack::sql(args, rt),
        "stack" => super::os_sql_stack::stack(args, rt),
        "api" => api(args, rt),
        "_api_start" => api_start(args, rt),
        "_bootstrap_connectors" => super::bootstrap::bootstrap_connectors(args, rt),
        "_bootstrap_pipes" => super::bootstrap::bootstrap_pipes(args, rt),
        "_bootstrap_jobs" => super::bootstrap::bootstrap_jobs(args, rt),
        "_clear_cache" | "_delete_cache" => super::cache::delete_cache(args, rt),
        "_delete_config" => super::connectors::delete_config(args, rt),
        "_delete_connectors" => super::connectors::delete_connectors(args, rt),
        "_copy_connectors" => super::connectors::copy_connectors(args, rt),
        "_register_connectors" => super::connectors::register_connectors(args, rt),
        "_register_tokens" => super::tokens::register_tokens(args, rt),
        "_edit_tokens" => super::tokens::edit_tokens(args, rt),
        "_delete_tokens" => super::tokens::delete_tokens(args, rt),
        "_edit_definition" => super::definition::edit_definition(args, rt),
        "_show_tokens" => super::tokens::show_tokens(args, rt),
        "_show_schedules" => show_schedules(args, rt),
        "_show_targets" => show_targets(args, rt),
        "_start_connectors" => super::connectors::start_connectors(args, rt),
        "_start_gui" => super::gui::start_gui(args, rt),
        "_show_daemons" => show_daemons(),
        "_start_daemons" | "_restart_daemons" => start_daemons(),
        "_stop_daemons" => stop_daemons(rt),
        "_drop_indices" => drop_indices(args, rt),
        "_flush_indices" => flush_indices(args, rt),
        "_flush_pipes" => flush_pipes(args, rt),
        main if MAINS.iter().any(|(m, _)| *m == main) => choose_subaction(main, args, rt),
        _ => return None,
    })
}

/// `choose_subaction(action, options)` for a main action function: run the option the first
/// word names (a `+s` plural is accepted), else list the options and fail.
pub fn choose_subaction(main: &str, args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let options = MAINS
        .iter()
        .find(|(m, _)| *m == main)
        .map(|(_, o)| *o)
        .unwrap_or(&[]);
    let mut action = words(args, "action");
    if action.is_empty() {
        action.push(String::new());
    }
    let choice = action[0].clone();
    let find = |word: &str| options.iter().find(|(name, _)| *name == word);
    let found = find(&choice).or_else(|| find(&format!("{choice}s")));
    let Some((_, function)) = found else {
        warn(rt, &format!("Cannot {main} '{choice}'. Choose one:"));
        let mut names: Vec<&str> = options.iter().map(|(n, _)| *n).collect();
        names.sort_unstable();
        let mut text = String::new();
        for option in names {
            text.push_str(&format!("  - {main} {option}\n"));
        }
        rt.print(&text);
        return Ok(SuccessTuple::fail(format!("Invalid choice '{choice}'.")));
    };
    let mut sub_args = args.clone();
    sub_args.insert("action".into(), PyValue::str_list(&action[1..]));
    if let Some(result) = run(function, &sub_args, rt) {
        return result;
    }
    if let Some(result) = super::run(function, &sub_args, rt) {
        return result;
    }
    Err(ActionError::new(
        "NotImplementedError",
        format!("`{main} {choice}` is not available."),
    ))
}

// --- the CLI daemons (`_internal/cli/workers.py`) -----------------------------------------------

/// The CLI daemons kept a Python interpreter warm between commands (`experimental:cli_daemon`).
/// `mrsm` is a native binary: there is nothing to keep warm, so none ever runs.
const NO_CLI_DAEMONS: &str =
    "The CLI daemons are not used in Meerschaum v5: actions run natively in `mrsm`.";

/// `show daemons`: with no workers v4 answers `No CLI daemons are running.`.
fn show_daemons() -> ActionResult {
    Ok(SuccessTuple::ok("No CLI daemons are running."))
}

/// `start daemons` / `restart daemons` (which is `start daemons --force`): v4 spawns the workers
/// after its lock and restart prompts, none of which can apply here.
fn start_daemons() -> ActionResult {
    Ok(SuccessTuple::fail(NO_CLI_DAEMONS))
}

/// `stop daemons`: with no workers v4 only recreates the (empty) CLI resources directory.
fn stop_daemons(rt: &mut Runtime<'_>) -> ActionResult {
    let path = rt.config().paths().path("CLI_RESOURCES_PATH");
    let cleaned = (|| -> std::io::Result<()> {
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        std::fs::create_dir_all(&path)
    })();
    Ok(match cleaned {
        Ok(()) => SuccessTuple::ok("Success"),
        Err(e) => SuccessTuple::fail(format!("Failed to clean up CLI resources directory.\n{e}")),
    })
}
