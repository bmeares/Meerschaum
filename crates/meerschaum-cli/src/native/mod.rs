//! The native instance and job actions (milestone 5.0.0b1, `docs/design/v5.0.0.md` §4.3):
//! `show`, `register`, `edit`, `delete`, `drop`, `clear`, `sync`, `verify`, `deduplicate`,
//! `index`, the maintenance family, `tag`, `copy` and the job actions, ported from
//! `meerschaum/actions/*.py` (v4.1.4) over the `InstanceConnector` trait and `meerschaum-jobs`.
//!
//! - [`session`](mod@session): the Tokio runtime and the instance / source connectors.
//! - [`compose_instance`]: the instance connector `mrsm compose` reads pipe registrations from.
//! - [`pipes`]: `get_pipes` and the pipe helpers the actions share.
//! - [`sync`]: the sync seam (`Pipe.sync` for `sql:` source pipes; the engine replaces it).
//! - [`show`], [`manage`], [`users`], [`maintenance`], [`jobs`]: the actions.
//! - [`teams`], [`access`]: teams, pipe access and locks; [`connector_mask`]: the
//!   secrets `show connectors` masks.
//! - [`lifecycle`], [`pip`], [`plugin_files`]: `setup plugins`, `install plugins|required|packages`.
//! - [`rich_json`]: `rich.json.JSON` (pipe attributes in `show pipes`).

pub mod access;
pub mod api_warnings;
pub mod ask;
pub mod bootstrap;
pub mod bootstrap_plugins;
pub mod cache;
pub mod compose_instance;
pub mod connector_mask;
pub mod connectors;
mod dashboards;
pub mod definition;
mod deletion;
pub mod doctor;
pub mod drivers;
pub mod editor;
pub mod engine_views;
pub mod extensions;
pub mod graph_plan;
pub mod gui;
pub mod install_target;
pub mod jobs;
pub mod jobs_laps;
pub mod lifecycle;
pub mod login;
pub mod maintenance;
pub mod manage;
mod metadata;
pub mod os_sql_stack;
pub mod packages;
mod packages_table;
pub mod pip;
pub mod pipeline_jobs;
pub mod pipelines;
pub mod pipes;
pub mod plugin_admin;
pub mod plugin_files;
pub mod reconcile_runs;
pub mod remote_jobs;
pub mod residual;
pub mod rich_json;
mod secrets;
pub mod self_upgrade;
pub mod session;
pub mod show;
pub mod stack_readonly;
pub mod stack_secrets;
pub mod subactions;
pub mod sync;
pub mod team_setup;
pub mod teams;
pub mod terminal;
mod terminal_requests;
pub mod tokens;
pub mod upgrade_postgres;
pub mod users;
pub mod venv_admin;
pub mod venvs;
pub mod verify;
pub mod verify_plan;
pub mod verify_schema;

use meerschaum_core::value::{Map, Value};
use meerschaum_core::{SuccessTuple, static_config};

use crate::builtin::ActionError;
use crate::dispatch::Runtime;
use crate::format::TupleArgs;
use crate::format::rich::pretty::PyObj;
use crate::value::{ArgsMap, PyValue};

pub use session::{Instance, Session, TeamBinding, TeamLookup};
/// The engine registry builder (native connectors, worker pool, native plugins), for hosts
/// such as `meerschaum-py`: `meerschaum_cli::native::engine_registry(..)`, or
/// `registry_with(.., RegistryOptions { overrides, .. })` with the host's own connectors.
pub use sync::engine::{
    EngineRegistry, RegistryOptions, build as build_engine, registry as engine_registry,
    registry_with,
};

use crate::builtin::ActionResult;

/// Run a native instance or job action by its v4 function name (`None` when the action is not
/// native).
pub fn run(function: &str, args: &ArgsMap, rt: &mut Runtime<'_>) -> Option<ActionResult> {
    // `watch` and its full-screen views (`crate::tui`).
    if let Some(result) = crate::tui::watch::run(function, args, rt) {
        return Some(result);
    }
    Some(match function {
        "_sync_pipeline" => sync::sync_pipeline(args, rt),
        "_show_pipelines" => pipelines::run("show", args, rt),
        "_analyze_pipelines" => pipelines::run("analyze", args, rt),
        "_register_pipelines" => pipelines::run("register", args, rt),
        "_bootstrap_pipelines" => pipelines::run("bootstrap", args, rt),
        "_bootstrap_teams" => team_setup::bootstrap_teams(args, rt),
        "_edit_pipelines" => pipelines::run("edit", args, rt),
        "_plan_pipelines" => pipelines::run("plan", args, rt),
        "_sync_pipelines" => pipelines::run("sync", args, rt),
        "_delete_pipelines" => pipelines::run("delete", args, rt),
        "_drop_pipelines" => pipelines::run("drop", args, rt),
        "_clear_pipelines" => pipelines::run("clear", args, rt),
        "_copy_pipelines" => pipelines::run("copy", args, rt),

        "_show_pipes" => show::show_pipes(args, rt),
        "_show_connectors" => show::show_connectors(args, rt),
        "_show_columns" => show::show_columns(args, rt),
        "_show_rowcounts" => show::show_rowcounts(args, rt),
        "_show_data" => show::show_data(args, rt),
        "_show_users" => users::show_users(args, rt),
        "_register_secrets" | "_show_secrets" | "_delete_secrets" => {
            secrets::run(function, args, rt)
        }
        "_show_teams" => teams::show_teams(args, rt),
        "_show_dashboards" => dashboards::show_dashboards(args, rt),
        "_publish_dashboards" => dashboards::publish_dashboards(args, rt),
        "_withdraw_dashboards" => dashboards::withdraw_dashboards(args, rt),
        "_show_sizes" => show::show_sizes(args, rt),
        "_show_partitions" => show::show_partitions(args, rt),
        "_show_tags" => show::show_tags(args, rt),
        "_show_venvs" => venvs::show_venvs(args, rt),
        "_prune_venvs" => venvs::prune_venvs(args, rt),
        "_setup_plugins" => lifecycle::setup_plugins(args, rt),
        "_install_plugins" => lifecycle::install_plugins(args, rt),
        "_install_drivers" => drivers::install_drivers(args, rt),
        "_uninstall_drivers" => drivers::uninstall_drivers(args, rt),
        "_show_drivers" => drivers::show_drivers(args, rt),
        "_show_completions" => crate::completions::install::show_completions(args, rt),
        "_install_completions" => crate::completions::install::install_completions(args, rt),
        "_uninstall_completions" => crate::completions::install::uninstall_completions(args, rt),
        "_install_required" => lifecycle::install_required(args, rt),
        "_install_packages" => lifecycle::install_packages(args, rt),
        "_upgrade_meerschaum" | "_upgrade_packages" | "_upgrade_plugins" => {
            venvs::upgrade(function, args, rt)
        }
        "_upgrade_extensions" => extensions::upgrade_extensions(args, rt),
        "_upgrade_postgres" => upgrade_postgres::upgrade_postgres(args, rt),
        "_backup_postgres" => upgrade_postgres::backup_postgres(args, rt),
        "_restore_postgres" => upgrade_postgres::restore_postgres(args, rt),
        "backup" | "restore" => subactions::choose_subaction(function, args, rt),
        // Plugins, packages and venvs.
        "_bootstrap_plugins" => bootstrap_plugins::bootstrap_plugins(args, rt),
        "_uninstall_plugins" => plugin_admin::uninstall_plugins(args, rt),
        "_uninstall_packages" => packages::uninstall_packages(args, rt),
        "_delete_plugins" => plugin_admin::delete_plugins(args, rt),
        "_delete_venvs" => venv_admin::delete_venvs(args, rt),
        "_edit_plugins" => plugin_admin::edit_plugins(args, rt),
        "_show_packages" => packages::show_packages(args, rt),
        "_verify_packages" => packages::verify_packages(args, rt),
        "_verify_plugins" => plugin_admin::verify_plugins(args, rt),
        "_verify_venvs" => venv_admin::verify_venvs(args, rt),
        "_start_worker" => subactions::start_worker(args, rt),
        "uninstall" | "verify" | "upgrade" => subactions::choose_subaction(function, args, rt),
        "_show_jobs" => jobs::show_jobs(args, rt),
        "_show_logs" | "_attach_logs" => jobs::show_logs(args, rt),
        "_register_pipes" => manage::register_pipes(args, rt),
        "_register_users" => users::register_users(args, rt),
        "_register_teams" => teams::register_teams(args, rt),
        "_register_plugins" => manage::register_plugins(args, rt),
        "_edit_pipes" => manage::edit_pipes(args, rt),
        "_edit_users" => users::edit_users(args, rt),
        "_edit_teams" => teams::edit_teams(args, rt),
        "_delete_pipes" => manage::delete_pipes(args, rt),
        "_delete_users" => users::delete_users(args, rt),
        "_delete_teams" => teams::delete_teams(args, rt),
        "_delete_jobs" => jobs::delete_jobs(args, rt),
        "_drop_pipes" => manage::drop_pipes(args, rt),
        "_clear_pipes" => manage::clear_pipes(args, rt),
        "_tag_pipes" => manage::tag_pipes(args, rt),
        "_lock_pipes" => access::lock_pipes(args, rt),
        "_unlock_pipes" => access::unlock_pipes(args, rt),
        "_index_pipes" => manage::index_pipes(args, rt),
        "_copy_pipes" => manage::copy_pipes(args, rt),
        "_rename_pipes" => manage::rename_pipes(args, rt),
        "_sync_pipes" => sync::sync_pipes(args, rt),
        "_plan_pipes" => engine_views::plan_pipes(args, rt),
        "doctor" => doctor::doctor(args, rt),
        "_show_graph" => engine_views::show_graph(args, rt),
        "_show_runs" => engine_views::show_runs(args, rt),
        "_reconcile_runs" => reconcile_runs::reconcile_runs(args, rt),
        "_abandon_runs" => reconcile_runs::abandon_runs(args, rt),
        "_verify_pipes" => sync::sync_pipes_with(args, rt, sync::LapMethod::Verify),
        "_verify_rowcounts" => {
            let mut a = args.clone();
            a.insert("check_rowcounts_only".into(), PyValue::Bool(true));
            sync::sync_pipes_with(&a, rt, sync::LapMethod::Verify)
        }
        "_verify_schemas" => verify_schema::verify_schemas(args, rt),
        "_deduplicate_pipes" => sync::sync_pipes_with(args, rt, sync::LapMethod::Deduplicate),
        "_vacuum_pipes" => maintenance::vacuum_pipes(args, rt),
        "_analyze_pipes" => maintenance::analyze_pipes(args, rt),
        "_compress_pipes" => maintenance::compress_pipes(args, rt),
        "_decompress_pipes" => maintenance::decompress_pipes(args, rt),
        "_partition_pipes" => maintenance::partition_pipes(args, rt),
        "_start_jobs" => jobs::start_jobs(args, rt),
        "_stop_jobs" => jobs::stop_jobs(args, rt),
        "_start_pipelines" => pipeline_jobs::start(args, rt),
        "_stop_pipelines" => pipeline_jobs::stop(args, rt),
        "_pause_jobs" => jobs::pause_jobs(args, rt),
        "_restart_jobs" => jobs::restart_jobs(args, rt),
        "_attach_jobs" => jobs::attach_jobs(args, rt),
        "_edit_jobs" => jobs::edit_jobs(args, rt),
        _ => return None,
    })
}

/// Whether a flag is set.
pub fn flag(args: &ArgsMap, key: &str) -> bool {
    args.get(key).is_some_and(PyValue::is_truthy)
}

/// A string argument (`None` when unset).
pub fn string(args: &ArgsMap, key: &str) -> Option<String> {
    match args.get(key) {
        None | Some(PyValue::None) => None,
        Some(v) => Some(v.py_str()),
    }
}

/// A list of strings.
pub fn words(args: &ArgsMap, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(PyValue::as_list)
        .map(|l| l.iter().map(PyValue::py_str).collect())
        .unwrap_or_default()
}

/// The parsed action and its positional arguments.
pub(crate) fn action_words(args: &ArgsMap) -> Vec<String> {
    words(args, "action")
}

/// An integer argument.
pub fn int(args: &ArgsMap, key: &str) -> Option<i64> {
    match args.get(key) {
        Some(PyValue::Int(i)) => i64::try_from(*i).ok(),
        Some(PyValue::Float(f)) => Some(*f as i64),
        Some(PyValue::Str(s)) => s.trim().parse().ok(),
        _ => None,
    }
}

/// A float argument.
pub fn float(args: &ArgsMap, key: &str) -> Option<f64> {
    match args.get(key) {
        Some(PyValue::Int(i)) => Some(*i as f64),
        Some(PyValue::Float(f)) => Some(*f),
        Some(PyValue::Str(s)) => s.trim().parse().ok(),
        _ => None,
    }
}

/// A parsed argument as a core [`Value`] (JSON-like; datetimes become ISO strings).
pub fn py_to_value(v: &PyValue) -> Value {
    match v {
        PyValue::None => Value::Null,
        PyValue::Bool(b) => Value::Bool(*b),
        PyValue::Int(i) => i64::try_from(*i)
            .map(Value::Int)
            .unwrap_or_else(|_| Value::Str(i.to_string())),
        PyValue::Float(f) => Value::Float(*f),
        PyValue::Str(s) => Value::Str(s.clone()),
        PyValue::List(l) | PyValue::Tuple(l) | PyValue::Set(l) => {
            Value::List(l.iter().map(py_to_value).collect())
        }
        PyValue::Dict(d) => Value::Map(
            d.iter()
                .map(|(k, v)| (k.py_str(), py_to_value(v)))
                .collect(),
        ),
        other => Value::Str(other.py_str()),
    }
}

/// `params` as a core map (`None` when unset).
pub fn params(args: &ArgsMap) -> Option<Map> {
    match args.get("params") {
        Some(PyValue::Dict(_)) => args.get("params").map(py_to_value).map(|v| v.to_map()),
        _ => None,
    }
}

/// The session (built on first use).
pub fn session(rt: &mut Runtime<'_>) -> Session {
    rt.native.get_or_insert_with(Session::new).clone()
}

/// `mrsm_instance`, else `meerschaum:instance`.
pub fn instance_keys(args: &ArgsMap, rt: &mut Runtime<'_>) -> String {
    string(args, "mrsm_instance").unwrap_or_else(|| {
        rt.config()
            .get(&["meerschaum", "instance"])
            .map(|v| v.py_str())
            .unwrap_or_else(|| "sql:main".into())
    })
}

/// `parse_instance_keys(mrsm_instance)`.
pub fn get_instance(args: &ArgsMap, rt: &mut Runtime<'_>) -> Result<Instance, ActionError> {
    let keys = instance_keys(args, rt);
    let session = session(rt);
    session.instance(&keys, rt.config())
}

/// `print_tuple(tup, **kw)` to stdout.
pub fn print_tuple(rt: &mut Runtime<'_>, tup: &SuccessTuple, args: TupleArgs) {
    let text = rt.with_formatter(|f| f.print_tuple(tup, args));
    rt.print(&text);
}

/// `info(msg)` (stdout).
pub fn info(rt: &mut Runtime<'_>, msg: &str) {
    let text = rt.with_formatter(|f| f.info(msg, true));
    rt.print(&text);
}

/// `warn(msg, stack=False)` (stderr).
pub fn warn(rt: &mut Runtime<'_>, msg: &str) {
    // Styled by stderr's own terminal check (`Runtime::err_settings`).
    let text = rt.with_err_formatter(|f| f.warn(msg));
    rt.eprint(&text);
}

/// `pprint(obj, nopretty=...)`.
pub fn pprint(rt: &mut Runtime<'_>, obj: &PyObj, nopretty: bool) {
    let text = rt.with_formatter(|f| f.pprint(obj, nopretty));
    rt.print(&text);
}

/// `check_noask(noask)`: `MRSM_NOASK` flips `noask` on.
pub fn check_noask(rt: &Runtime<'_>, noask: bool) -> bool {
    if noask {
        return true;
    }
    let var = &static_config().environment.noask;
    (rt.env)(var).is_some_and(|v| matches!(v.to_lowercase().as_str(), "1" | "true"))
}

/// The text `prompt()` prints for `question`: the icon, the first line styled, a trailing space.
pub fn question_text(rt: &mut Runtime<'_>, question: &str, icon: bool) -> String {
    rt.with_formatter(|f| {
        let mut lines = question.splitn(2, '\n');
        let first = lines.next().unwrap_or_default().to_string();
        let other = lines.next().unwrap_or_default().to_string();
        let (first, other) = if f.settings.ansi {
            let style = f.formatting_str(&["question", "ansi", "rich", "style"]);
            (
                f.fill_ansi(&f.highlight_pipes(&first), &style),
                f.highlight_pipes(&other),
            )
        } else {
            (first, other)
        };
        let icon_str = f.formatting_str(&["question", f.charset(), "icon"]);
        let mut q = if icon && !icon_str.is_empty() {
            format!(" {icon_str} ")
        } else {
            String::new()
        };
        q.push_str(&first);
        if !other.is_empty() {
            q.push('\n');
            q.push_str(&other);
        }
        if !crate::format::remove_ansi(&q).ends_with(' ') {
            q.push(' ');
        }
        q
    })
}

/// `prompt(question, icon=..., noask=...)`: v4 prints nothing and returns `''` when `noask`.
pub fn prompt(rt: &mut Runtime<'_>, question: &str, icon: bool, noask: bool) -> Option<String> {
    if check_noask(rt, noask) {
        return Some(String::new());
    }
    let q = question_text(rt, question, icon);
    crate::format::progress::suspend();
    // Inside a job on a system where the supervisor cannot see the wait (not Linux), the
    // prompt announces it (`input.stdin.block`) for `attach`.
    let announced = meerschaum_jobs::stdin_watch::announce_wait();
    let answer = rt.host.read_line_interruptible(&q);
    drop(announced);
    crate::format::progress::resume(true);
    if terminal::take_interrupt() {
        std::panic::resume_unwind(Box::new(crate::shell::interrupt::Interrupted));
    }
    answer
}

/// `yes_no(question, default=..., yes=..., noask=...)`: closed input raises `EOFError` like
/// `prompt_toolkit.prompt`.
pub fn yes_no(
    rt: &mut Runtime<'_>,
    question: &str,
    default: &str,
    yes: bool,
    noask: bool,
) -> Result<bool, ActionError> {
    let default = if yes { "y" } else { default };
    let noask = yes || check_noask(rt, noask);
    let ending = format!(
        " [{}]",
        ["y", "n"]
            .iter()
            .map(|o| if *o == default {
                o.to_uppercase()
            } else {
                o.to_string()
            })
            .collect::<Vec<_>>()
            .join("/")
    );
    loop {
        let answer = match prompt(rt, &format!("{question}{ending}"), true, noask) {
            Some(a) => a,
            None => {
                rt.print("\n");
                return Err(ActionError::new("EOFError", ""));
            }
        };
        let answer = if answer.is_empty() {
            default.to_string()
        } else {
            answer
        };
        let lower = answer.to_lowercase();
        if lower == "y" || lower == "n" {
            return Ok(lower == "y");
        }
        warn(rt, "Please enter a valid reponse.");
    }
}

/// `"s"` unless `n == 1`.
pub fn plural(n: usize) -> &'static str {
    if n != 1 { "s" } else { "" }
}

/// `items_str(items, quotes=..., and_=..., and_str=...)` (`meerschaum/utils/misc.py`).
pub fn items_str_with(items: &[String], quotes: bool, and_: bool, and_str: &str) -> String {
    if items.is_empty() {
        return String::new();
    }
    let q = if quotes { "'" } else { "" };
    let a = if and_ { and_str } else { "" };
    if items.len() == 1 {
        return format!("{q}{}{q}", items[0]);
    }
    if items.len() == 2 {
        return format!("{q}{}{q} {a} {q}{}{q}", items[0], items[1]);
    }
    let sep = format!("{q}, {q}");
    let mut out = format!("{q}{}{q}", items[..items.len() - 1].join(&sep));
    out.push(',');
    out.push(' ');
    out.push_str(a);
    if and_ {
        out.push(' ');
    }
    out.push_str(&format!("{q}{}{q}", items[items.len() - 1]));
    out
}

/// `items_str(items)`.
pub fn items_str(items: &[String]) -> String {
    items_str_with(items, true, true, "and")
}
