//! `upgrade extensions` (v5): bring a PostgreSQL instance's extensions to the versions its server
//! ships, and the one-line hints `stack up`, `upgrade meerschaum` and `start api` print when an
//! extension lags.
//!
//! Docker runs `/docker-entrypoint-initdb.d` only on an empty volume, so after an image pull a
//! database keeps the extension versions it was created with (TimescaleDB keeps loading its old
//! library; the HA image still ships it). The status and the updates are
//! `meerschaum_connector_sql::extensions`: every update runs as the FIRST statement of its own new
//! session (TimescaleDB refuses `ALTER EXTENSION timescaledb UPDATE` in a session that loaded the
//! old library). The target is the instance (`-i`); further databases on the same server are
//! named as action words (`upgrade extensions template1 postgres`), never all of them implicitly.
//! On the stack's own database (`sql:main` with a stack in this root) and as a superuser, the
//! stack's `TIMESCALEDB_TELEMETRY: 'off'` is applied (the image's setup script never ran under
//! the stack's directory mount), and `pg_stat_statements` may be added to
//! `shared_preload_libraries` (a separate question, default no; `-y` / `--force` apply it,
//! `--noask` keeps the default; it takes effect after a restart of the database, which is never
//! done here). After a TimescaleDB update
//! there, the stack's running `api` and `grafana` are restarted (their pooled sessions keep the
//! old library).

use std::time::Duration;

use meerschaum_connector_sql::extensions::{
    self, DatabaseStatus, PlannedUpdate, TELEMETRY_OFF_STATEMENTS, UNSCHEDULE_TELEMETRY_JOB,
    UpdateKind,
};
use meerschaum_connector_sql::uri::ConnectionSpec;
use meerschaum_core::SuccessTuple;

use crate::builtin::ActionResult;
use crate::dispatch::Runtime;
use crate::format::rich::console::{Overflow, Renderable};
use crate::format::rich::table::{Column, HEAVY_HEAD, Table};
use crate::value::{ArgsMap, PyValue};

use super::session::{Session, split_keys, sql_spec};
use super::{flag, info, instance_keys, plural, session, warn, words, yes_no};
mod stack;
pub use stack::{is_stack_instance, stack_candidate, stack_service_container};

/// How long reading one database's extensions may take in the action.
const ACTION_TIMEOUT: Duration = Duration::from_secs(15);

/// How long a hint may wait for the database (a hint never slows its host action down more).
pub const HINT_TIMEOUT: Duration = Duration::from_secs(2);

/// The config path of the stack database's telemetry switch.
const TELEMETRY_KEYS: &[&str] = &[
    "stack",
    "docker-compose.yaml",
    "services",
    "db",
    "environment",
    "TIMESCALEDB_TELEMETRY",
];

/// `type:label` with the default label.
fn full_keys(keys: &str) -> String {
    let (typ, label) = split_keys(keys);
    format!("{typ}:{label}")
}

/// The connection spec of `keys` when it is a `sql:` connector of a flavor with extensions.
fn postgres_spec(rt: &mut Runtime<'_>, keys: &str) -> Result<Option<ConnectionSpec>, String> {
    let (typ, label) = split_keys(keys);
    if typ != "sql" {
        return Ok(None);
    }
    let spec = sql_spec(&label, rt.config()).map_err(|e| e.message.trim().to_string())?;
    Ok(extensions::supports_extensions(spec.flavor).then_some(spec))
}

/// What to do about a planned `pg_stat_statements` preload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreloadDecision {
    /// `-y` / `--force`: apply it without asking.
    Apply,
    /// Interactive: ask the separate question (default no).
    Ask,
    /// `--noask` / `MRSM_NOASK`: the default answer (no); print the SQL and the restart command.
    Skip,
}

/// The preload rule (user decision, 2026-10-18): `-y` / `--force` apply it, `--noask` keeps the
/// default (no), an interactive run asks (default no). `yes` includes `--force`; `noask`
/// includes `MRSM_NOASK`. `-y` wins over `--noask`, as in `yes_no`.
pub fn preload_decision(yes: bool, noask: bool) -> PreloadDecision {
    if yes {
        PreloadDecision::Apply
    } else if noask {
        PreloadDecision::Skip
    } else {
        PreloadDecision::Ask
    }
}

thread_local! {
    /// Set while `upgrade mrsm` brings the stack up and makes its own offer: `stack up` then
    /// leaves the hint to it (one line, not two).
    static SUPPRESS_STACK_HINT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `f` with the `stack up` hint suppressed.
pub fn without_stack_hint<T>(f: impl FnOnce() -> T) -> T {
    SUPPRESS_STACK_HINT.with(|c| c.set(true));
    let out = f();
    SUPPRESS_STACK_HINT.with(|c| c.set(false));
    out
}

/// Whether `stack up` should print its hint (not inside [`without_stack_hint`]).
pub fn stack_hint_enabled() -> bool {
    !SUPPRESS_STACK_HINT.with(|c| c.get())
}

/// Whether the stack config turns TimescaleDB's telemetry off (`TIMESCALEDB_TELEMETRY: 'off'`).
pub fn stack_telemetry_off(rt: &mut Runtime<'_>) -> bool {
    rt.config()
        .get(TELEMETRY_KEYS)
        .is_some_and(|v| v.py_str().trim().eq_ignore_ascii_case("off"))
}

/// The hint for one database's status: `None` when nothing can be updated.
pub fn hint_text(status: &DatabaseStatus, keys: &str) -> Option<String> {
    let lagging: Vec<String> = status
        .extensions
        .iter()
        .filter(|e| e.updatable())
        .map(|e| {
            format!(
                "{} {} -> {}",
                e.name,
                e.installed,
                e.available.as_deref().unwrap_or_default()
            )
        })
        .collect();
    if lagging.is_empty() {
        return None;
    }
    Some(format!(
        "Extensions in database '{}' are older than the server's ({}). \
         Run `mrsm upgrade extensions -i {}` to update them.",
        status.database,
        lagging.join(", "),
        full_keys(keys)
    ))
}

/// The hint for a connection spec, read within `timeout` (errors are swallowed: `None`).
pub fn spec_hint(
    session: &Session,
    spec: &ConnectionSpec,
    keys: &str,
    timeout: Duration,
) -> Option<String> {
    if !extensions::supports_extensions(spec.flavor) {
        return None;
    }
    // The bound also covers a runtime that is slow to schedule the probe.
    let status = session
        .block_on(async {
            tokio::time::timeout(
                timeout + Duration::from_millis(200),
                extensions::status(spec, None, timeout),
            )
            .await
        })
        .ok()?
        .ok()??;
    hint_text(&status, keys)
}

/// The hint for the instance `keys` (`None` for anything but a reachable PostgreSQL instance
/// with a lagging extension). Never fails and never waits longer than about `timeout`.
pub fn lag_hint(rt: &mut Runtime<'_>, keys: &str, timeout: Duration) -> Option<String> {
    let spec = postgres_spec(rt, keys).ok()??;
    let session = super::session(rt);
    spec_hint(&session, &spec, keys, timeout)
}

/// One row of the plan table.
struct PlanRow {
    database: String,
    extension: String,
    installed: String,
    available: String,
    statement: String,
}

fn render_plan(rt: &mut Runtime<'_>, rows: &[PlanRow], nopretty: bool) {
    if nopretty {
        let mut out = String::new();
        for r in rows {
            out.push_str(&format!(
                "{}\t{}\t{}\t{}\t{}\n",
                r.database, r.extension, r.installed, r.available, r.statement
            ));
        }
        rt.print(&out);
        return;
    }
    let text =
        rt.with_formatter(|f| {
            let mut table = Table::new();
            table.box_chars = Some(HEAVY_HEAD);
            table.show_lines = true;
            table.header_style = crate::format::rich::style::StyleRef::Name("bold".into());
            for header in [
                "Database",
                "Extension",
                "Installed",
                "Available",
                "Statement",
            ] {
                table.add_column(Column {
                    header: crate::format::rich::text::Text::plain_text(header),
                    overflow: Overflow::Fold,
                    ..Column::default()
                });
            }
            for r in rows {
                let cell = |s: &str| {
                    Some(Box::new(crate::format::rich::text::Text::plain_text(s))
                        as Box<dyn Renderable>)
                };
                table.add_row(vec![
                    cell(&r.database),
                    cell(&r.extension),
                    cell(&r.installed),
                    cell(&r.available),
                    cell(&r.statement),
                ]);
            }
            f.console().print(&table)
        });
    rt.print(&text);
}

fn update_rows(update: &PlannedUpdate) -> Vec<PlanRow> {
    update
        .extensions
        .iter()
        .enumerate()
        .map(|(i, e)| PlanRow {
            database: update.database.clone(),
            extension: e.name.clone(),
            installed: e.installed.clone(),
            available: e.available.clone().unwrap_or_default(),
            // The PostGIS family shares one call: show it once.
            statement: if i == 0 {
                update.statement.clone()
            } else {
                "(same call)".into()
            },
        })
        .collect()
}

/// The server-level changes for the stack's database.
#[derive(Debug, Default)]
struct ServerPlan {
    /// The current `timescaledb.telemetry_level` when it must be turned off.
    telemetry_from: Option<String>,
    /// The databases (with TimescaleDB) whose telemetry job is unscheduled.
    telemetry_databases: Vec<String>,
    /// `ALTER SYSTEM SET shared_preload_libraries = ...` adding `pg_stat_statements`.
    preload: Option<String>,
}

/// What the stack's database needs at the server level (`stack_db`: the target is the stack's
/// database; `telemetry_off`: the stack config asks for it). Only for a superuser.
fn server_plan(statuses: &[DatabaseStatus], stack_db: bool, telemetry_off: bool) -> ServerPlan {
    let mut plan = ServerPlan::default();
    let Some(first) = statuses.first() else {
        return plan;
    };
    if !stack_db || !first.superuser {
        return plan;
    }
    if telemetry_off && let Some(on) = statuses.iter().find(|s| extensions::telemetry_on(s)) {
        plan.telemetry_from = on.telemetry_level.clone();
        plan.telemetry_databases = statuses
            .iter()
            .filter(|s| s.extension("timescaledb").is_some())
            .map(|s| s.database.clone())
            .collect();
    }
    if statuses
        .iter()
        .any(DatabaseStatus::pg_stat_statements_unloaded)
        && let Some(libs) = first.preload_libraries()
    {
        plan.preload = extensions::preload_statement(&libs, "pg_stat_statements");
    }
    plan
}

/// The databases to visit: the instance's own, then each named one (deduplicated).
fn target_databases(spec: &ConnectionSpec, named: &[String]) -> Vec<Option<String>> {
    let mut out: Vec<Option<String>> = vec![None];
    let own = spec.database.clone();
    let mut seen: Vec<String> = own.iter().cloned().collect();
    for name in named.iter().map(|n| n.trim()).filter(|n| !n.is_empty()) {
        if seen.iter().any(|s| s == name) {
            continue;
        }
        seen.push(name.to_string());
        out.push(Some(name.to_string()));
    }
    out
}

/// `upgrade extensions [databases ...] [-i <instance>]`.
pub fn upgrade_extensions(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let keys = full_keys(&instance_keys(args, rt));
    let yes = flag(args, "yes") || flag(args, "force");
    let noask = flag(args, "noask");
    let nopretty = flag(args, "nopretty");
    let spec = match postgres_spec(rt, &keys) {
        Ok(Some(spec)) => spec,
        Ok(None) => {
            return Ok(SuccessTuple::ok(format!(
                "Nothing to update: '{keys}' is not a PostgreSQL instance, so it has no \
                 extensions."
            )));
        }
        Err(e) => return Ok(SuccessTuple::fail(e)),
    };
    let session = super::session(rt);
    let mut failures: Vec<String> = Vec::new();
    let mut statuses: Vec<DatabaseStatus> = Vec::new();
    for database in target_databases(&spec, &words(args, "action")) {
        let label = database
            .clone()
            .or_else(|| spec.database.clone())
            .unwrap_or_default();
        match session.block_on(extensions::status(
            &spec,
            database.as_deref(),
            ACTION_TIMEOUT,
        )) {
            Ok(Some(status)) => statuses.push(status),
            Ok(None) => {}
            Err(e) => failures.push(format!("Could not read the extensions of '{label}': {e}")),
        }
    }
    if statuses.is_empty() {
        return Ok(SuccessTuple::fail(failures.join("\n")));
    }

    let stack_db = is_stack_instance(rt, &keys);
    let telemetry_off = stack_telemetry_off(rt);
    let server = server_plan(&statuses, stack_db, telemetry_off);
    let updates: Vec<PlannedUpdate> = statuses.iter().flat_map(extensions::plan).collect();
    let mut skipped: Vec<String> = Vec::new();
    for status in &statuses {
        for e in extensions::not_updatable(status) {
            skipped.push(format!(
                "'{}' in '{}': no update path from {} to {} on this server.",
                e.name,
                status.database,
                e.installed,
                e.available.as_deref().unwrap_or_default()
            ));
        }
    }

    let mut rows: Vec<PlanRow> = updates.iter().flat_map(update_rows).collect();
    if let Some(from) = &server.telemetry_from {
        rows.push(PlanRow {
            database: "(server)".into(),
            extension: "timescaledb.telemetry_level".into(),
            installed: from.clone(),
            available: "off".into(),
            statement: TELEMETRY_OFF_STATEMENTS.join("\n"),
        });
        for database in &server.telemetry_databases {
            rows.push(PlanRow {
                database: database.clone(),
                extension: "timescaledb (telemetry job)".into(),
                installed: "scheduled".into(),
                available: "unscheduled".into(),
                statement: UNSCHEDULE_TELEMETRY_JOB.into(),
            });
        }
    }
    for line in &skipped {
        warn(rt, &format!("Skipping {line}"));
    }
    let databases: Vec<String> = statuses
        .iter()
        .map(|s| format!("'{}'", s.database))
        .collect();
    if rows.is_empty() && server.preload.is_none() {
        let mut message = format!(
            "Every extension is up to date in {} on '{keys}'.",
            databases.join(", ")
        );
        if !skipped.is_empty() {
            message = format!("Nothing to update on '{keys}' ({} skipped).", skipped.len());
        }
        if !failures.is_empty() {
            return Ok(SuccessTuple::fail(format!(
                "{message}\n{}",
                failures.join("\n")
            )));
        }
        return Ok(SuccessTuple::ok(message));
    }

    let mut run_main = false;
    if !rows.is_empty() {
        render_plan(rt, &rows, nopretty);
        run_main = yes_no(
            rt,
            &format!("Update the extensions above on '{keys}'?"),
            "y",
            yes,
            noask,
        )?;
    }
    let mut run_preload = false;
    if let Some(statement) = &server.preload {
        let decision = preload_decision(yes, super::check_noask(rt, noask));
        if decision == PreloadDecision::Apply {
            run_preload = true;
        } else if decision == PreloadDecision::Ask {
            info(
                rt,
                &format!(
                    "`pg_stat_statements` is installed but not in `shared_preload_libraries`, \
                     so its view cannot be read. Adding it takes effect after \
                     `mrsm stack restart db`:\n{statement}"
                ),
            );
            run_preload = yes_no(
                rt,
                "Add `pg_stat_statements` to `shared_preload_libraries`?",
                "n",
                false,
                false,
            )?;
        } else {
            info(
                rt,
                &format!(
                    "`pg_stat_statements` is installed but not in `shared_preload_libraries`, \
                     so its view cannot be read. Not changing it (`--noask` keeps the default \
                     answer, no): to preload it, run as a superuser:\n{statement}\n\
                     then restart the database: `mrsm stack restart db`."
                ),
            );
        }
    }
    if !run_main && !run_preload {
        if rows.is_empty() {
            return Ok(SuccessTuple::ok(format!(
                "Every extension is up to date in {} on '{keys}'; \
                 `shared_preload_libraries` was not changed.",
                databases.join(", ")
            )));
        }
        return Ok(SuccessTuple::fail("Nothing was updated."));
    }

    let mut updated = 0usize;
    let mut timescaledb_updated = false;
    let mut failed_updates: Vec<(String, String)> = Vec::new();
    if run_main {
        for update in &updates {
            match session.block_on(extensions::apply(&spec, update)) {
                Ok(()) => {
                    if update.kind == UpdateKind::Timescaledb {
                        timescaledb_updated = true;
                    }
                }
                Err(e) => {
                    failed_updates.push((update.database.clone(), update.name().to_string()));
                    failures.push(format!(
                        "Failed to update '{}' in '{}': {}\n    Run as a superuser or the \
                     extension's owner, connected to database '{}':\n    {}",
                        update.name(),
                        update.database,
                        e.to_string().trim(),
                        update.database,
                        update.statement
                    ))
                }
            }
        }
        if server.telemetry_from.is_some() {
            for statement in TELEMETRY_OFF_STATEMENTS {
                if let Err(e) =
                    session.block_on(extensions::run_first_statement(&spec, None, statement))
                {
                    failures.push(format!(
                        "Failed to run `{statement}`: {}",
                        e.to_string().trim()
                    ));
                }
            }
            for database in &server.telemetry_databases {
                if let Err(e) = session.block_on(extensions::run_first_statement(
                    &spec,
                    Some(database),
                    UNSCHEDULE_TELEMETRY_JOB,
                )) {
                    failures.push(format!(
                        "Failed to unschedule the telemetry job in '{database}': {}",
                        e.to_string().trim()
                    ));
                }
            }
        }
    }
    let mut preload_done = false;
    if run_preload && let Some(statement) = &server.preload {
        match session.block_on(extensions::run_first_statement(&spec, None, statement)) {
            Ok(()) => {
                preload_done = true;
                info(
                    rt,
                    "Added `pg_stat_statements` to `shared_preload_libraries`. It takes effect \
                     after the database restarts: run `mrsm stack restart db`.",
                );
            }
            Err(e) => failures.push(format!(
                "Failed to add `pg_stat_statements` to `shared_preload_libraries`: {}",
                e.to_string().trim()
            )),
        }
    }

    // Count what the databases report now (an update that ran but left a version behind is a
    // failure too).
    if run_main {
        for update in &updates {
            let after = session.block_on(extensions::status(
                &spec,
                Some(&update.database),
                ACTION_TIMEOUT,
            ));
            let Ok(Some(after)) = after else {
                continue;
            };
            if failed_updates.contains(&(update.database.clone(), update.name().to_string())) {
                continue;
            }
            for e in &update.extensions {
                match after.extension(&e.name) {
                    Some(now) if !now.lags() => updated += 1,
                    Some(now) => failures.push(format!(
                        "'{}' in '{}' is still {} (the server ships {}).",
                        e.name,
                        update.database,
                        now.installed,
                        now.available.as_deref().unwrap_or_default()
                    )),
                    None => {}
                }
            }
        }
    }

    if timescaledb_updated {
        // The stack's services that hold pooled sessions (which keep the old library loaded).
        let restart_stack = stack_db && is_stack_instance(rt, &keys);
        for (service, label) in [("api", "API"), ("grafana", "Grafana")] {
            if restart_stack && stack_service_container(rt, service, true) {
                info(
                    rt,
                    &format!(
                        "Restarting the stack's {label} so its sessions load the new \
                         TimescaleDB version."
                    ),
                );
                super::packages::run_stack(rt, &["restart", service], flag(args, "debug"));
            }
        }
        info(
            rt,
            "TimescaleDB was updated: restart long-running jobs and API servers that use this \
             database elsewhere, so their sessions load the new version.",
        );
    }

    let failed = failures.len();
    let mut summary = format!(
        "Updated {updated} extension{}, failed {failed}, skipped {} on '{keys}'.",
        plural(updated),
        skipped.len()
    );
    if server.telemetry_from.is_some() && run_main {
        summary.push_str("\nTimescaleDB telemetry is off.");
    }
    if preload_done {
        summary.push_str("\n`pg_stat_statements` is preloaded after `mrsm stack restart db`.");
    }
    if failures.is_empty() {
        Ok(SuccessTuple::ok(summary))
    } else {
        Ok(SuccessTuple::fail(format!(
            "{summary}\n{}",
            failures.join("\n")
        )))
    }
}

/// The `extensions` checks of `mrsm doctor` for one database's status (`Ok(None)`: not a
/// PostgreSQL instance). `stack_db`: the instance is the stack's database; `telemetry_off`: the
/// stack config sets `TIMESCALEDB_TELEMETRY: 'off'`.
pub fn doctor_checks(
    status: &Result<Option<DatabaseStatus>, String>,
    keys: &str,
    stack_db: bool,
    telemetry_off: bool,
) -> Vec<super::doctor::Check> {
    use super::doctor::Check;
    const G: &str = "extensions";
    let keys = full_keys(keys);
    let command = format!("mrsm upgrade extensions -i {keys}");
    let status = match status {
        Ok(Some(status)) => status,
        Ok(None) => {
            return vec![Check::skip(
                G,
                "postgresql",
                format!("'{keys}' is not a PostgreSQL instance"),
            )];
        }
        Err(e) => {
            return vec![Check::warn(
                G,
                "postgresql",
                format!("could not read the extensions of '{keys}': {e}"),
                "check that the database is reachable, then run `mrsm doctor` again",
            )];
        }
    };
    let mut checks = Vec::new();
    let lagging: Vec<String> = status
        .extensions
        .iter()
        .filter(|e| e.updatable())
        .map(|e| {
            format!(
                "{} {} -> {}",
                e.name,
                e.installed,
                e.available.as_deref().unwrap_or_default()
            )
        })
        .collect();
    if lagging.is_empty() {
        let names: Vec<&str> = status.extensions.iter().map(|e| e.name.as_str()).collect();
        checks.push(Check::pass(
            G,
            "versions",
            format!(
                "every extension in '{}' is at the server's version ({})",
                status.database,
                names.join(", ")
            ),
        ));
    } else {
        checks.push(Check::warn(
            G,
            "versions",
            format!(
                "older than the server's in '{}': {}",
                status.database,
                lagging.join(", ")
            ),
            command.clone(),
        ));
    }
    for e in extensions::not_updatable(status) {
        checks.push(Check::warn(
            G,
            e.name.clone(),
            format!(
                "installed {} but the server ships {} with no update path",
                e.installed,
                e.available.as_deref().unwrap_or_default()
            ),
            "install an image that ships an update path for this version",
        ));
    }
    if stack_db && telemetry_off && status.extension("timescaledb").is_some() {
        if extensions::telemetry_on(status) {
            checks.push(Check::warn(
                G,
                "telemetry",
                format!(
                    "timescaledb.telemetry_level is '{}' although the stack config sets \
                     TIMESCALEDB_TELEMETRY: 'off'",
                    status.telemetry_level.as_deref().unwrap_or_default()
                ),
                command.clone(),
            ));
        } else {
            checks.push(Check::pass(G, "telemetry", "TimescaleDB telemetry is off"));
        }
    }
    if status.pg_stat_statements_unloaded() {
        let fix = if stack_db {
            format!("{command} (then `mrsm stack restart db`)")
        } else {
            "add pg_stat_statements to shared_preload_libraries and restart the server".into()
        };
        checks.push(Check::warn(
            G,
            "pg_stat_statements",
            "installed but not in shared_preload_libraries, so its view cannot be read",
            fix,
        ));
    }
    checks
}

/// Arguments for running `upgrade extensions` from another action.
pub fn upgrade_args(keys: &str, yes: bool, noask: bool, debug: bool) -> ArgsMap {
    let mut args = ArgsMap::new();
    args.insert("action".into(), PyValue::str_list(&[] as &[String]));
    args.insert("mrsm_instance".into(), PyValue::Str(keys.to_string()));
    args.insert("yes".into(), PyValue::Bool(yes));
    args.insert("noask".into(), PyValue::Bool(noask));
    args.insert("debug".into(), PyValue::Bool(debug));
    args
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_connector_sql::extensions::ExtensionStatus;

    pub(super) fn ext(name: &str, installed: &str, available: &str) -> ExtensionStatus {
        ExtensionStatus {
            name: name.into(),
            installed: installed.into(),
            available: Some(available.into()),
            schema: None,
            owner: None,
            owned: true,
            update_path: (installed != available).then_some(true),
        }
    }

    pub(super) fn status(db: &str, extensions: Vec<ExtensionStatus>) -> DatabaseStatus {
        DatabaseStatus {
            database: db.into(),
            server_version_num: 180006,
            server_version: "18.6".into(),
            current_user: "u".into(),
            superuser: true,
            shared_preload_libraries: Some("timescaledb,pg_textsearch".into()),
            telemetry_level: Some("basic".into()),
            extensions,
        }
    }

    #[test]
    fn hint_names_the_lagging_extensions_and_the_command() {
        let s = status(
            "meerschaum",
            vec![
                ext("timescaledb", "2.29.2", "2.30.2"),
                ext("postgis", "3.6.4", "3.6.4"),
            ],
        );
        let hint = hint_text(&s, "sql").unwrap();
        assert!(hint.contains("timescaledb 2.29.2 -> 2.30.2"), "{hint}");
        assert!(!hint.contains("postgis"), "{hint}");
        assert!(
            hint.contains("`mrsm upgrade extensions -i sql:main`"),
            "{hint}"
        );
    }

    #[test]
    fn no_hint_when_nothing_can_be_updated() {
        let s = status("db", vec![ext("timescaledb", "2.30.2", "2.30.2")]);
        assert_eq!(hint_text(&s, "sql:main"), None);
        let mut e = ext("timescaledb", "2.31.0", "2.30.2");
        e.update_path = Some(false);
        assert_eq!(hint_text(&status("db", vec![e]), "sql:main"), None);
    }

    #[test]
    fn server_plan_only_for_the_stack_db_and_a_superuser() {
        let s = vec![
            status(
                "meerschaum",
                vec![
                    ext("timescaledb", "2.30.2", "2.30.2"),
                    ext("pg_stat_statements", "1.12", "1.12"),
                ],
            ),
            status("template1", vec![]),
        ];
        let p = server_plan(&s, true, true);
        assert_eq!(p.telemetry_from.as_deref(), Some("basic"));
        assert_eq!(p.telemetry_databases, vec!["meerschaum".to_string()]);
        assert_eq!(
            p.preload.as_deref(),
            Some(
                "ALTER SYSTEM SET shared_preload_libraries = 'timescaledb', 'pg_textsearch', \
                 'pg_stat_statements';"
            )
        );
        // Not the stack's database: nothing at the server level.
        let p = server_plan(&s, false, true);
        assert!(p.telemetry_from.is_none() && p.preload.is_none());
        // The stack config does not ask for telemetry off.
        assert!(server_plan(&s, true, false).telemetry_from.is_none());
        // Not a superuser.
        let mut s2 = s.clone();
        s2[0].superuser = false;
        let p = server_plan(&s2, true, true);
        assert!(p.telemetry_from.is_none() && p.preload.is_none());
        // Already off.
        let mut s3 = s.clone();
        s3[0].telemetry_level = Some("off".into());
        assert!(server_plan(&s3, true, true).telemetry_from.is_none());
    }

    #[test]
    fn doctor_warns_on_lag_telemetry_and_preload() {
        use crate::native::doctor::Status;
        let s = status(
            "meerschaum",
            vec![
                ext("timescaledb", "2.29.2", "2.30.2"),
                ext("pg_stat_statements", "1.12", "1.12"),
            ],
        );
        let checks = doctor_checks(&Ok(Some(s.clone())), "sql:main", true, true);
        let by = |name: &str| checks.iter().find(|c| c.name == name).unwrap().clone();
        assert_eq!(by("versions").status, Status::Warn);
        assert_eq!(
            by("versions").fix.as_deref(),
            Some("mrsm upgrade extensions -i sql:main")
        );
        assert_eq!(by("telemetry").status, Status::Warn);
        assert_eq!(by("pg_stat_statements").status, Status::Warn);
        // Not the stack's database: no telemetry check.
        let checks = doctor_checks(&Ok(Some(s.clone())), "sql:other", false, true);
        assert!(checks.iter().all(|c| c.name != "telemetry"));
        // Up to date, telemetry off, preloaded: all pass.
        let mut ok = status("meerschaum", vec![ext("timescaledb", "2.30.2", "2.30.2")]);
        ok.telemetry_level = Some("off".into());
        let checks = doctor_checks(&Ok(Some(ok)), "sql:main", true, true);
        assert!(
            checks.iter().all(|c| c.status == Status::Pass),
            "{checks:?}"
        );
        // Not PostgreSQL / unreachable.
        assert_eq!(
            doctor_checks(&Ok(None), "sql:local", false, false)[0].status,
            Status::Skip
        );
        assert_eq!(
            doctor_checks(&Err("timeout".into()), "sql:main", true, true)[0].status,
            Status::Warn
        );
    }

    #[test]
    fn yes_applies_the_preload_noask_skips_it_interactive_asks() {
        // `-y` (and `--force`, which the action folds into `yes`).
        assert_eq!(preload_decision(true, false), PreloadDecision::Apply);
        // `--noask` / `MRSM_NOASK`: the default answer, no.
        assert_eq!(preload_decision(false, true), PreloadDecision::Skip);
        // Interactive: the separate question (default no).
        assert_eq!(preload_decision(false, false), PreloadDecision::Ask);
        // `-y` wins over `--noask`, as in `yes_no`.
        assert_eq!(preload_decision(true, true), PreloadDecision::Apply);
    }

    #[test]
    fn the_stack_hint_can_be_suppressed() {
        assert!(stack_hint_enabled());
        let inside = without_stack_hint(stack_hint_enabled);
        assert!(!inside);
        assert!(stack_hint_enabled());
    }

    #[test]
    fn targets_the_own_database_then_named_ones_once() {
        let spec =
            ConnectionSpec::from_uri("postgresql://u:p@localhost:5432/meerschaum", None, None)
                .unwrap();
        let named = vec![
            "template1".to_string(),
            "meerschaum".to_string(),
            "template1".to_string(),
            "postgres".to_string(),
        ];
        assert_eq!(
            target_databases(&spec, &named),
            vec![None, Some("template1".into()), Some("postgres".into())]
        );
        assert_eq!(target_databases(&spec, &[]), vec![None]);
    }
}
