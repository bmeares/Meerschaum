//! Team identity and sandbox checks for the handshake and the latest reports for status.

use super::Hello;
use std::path::Path;

/// The capability a worker that can run an isolated team's code reports in its `hello` (5.1).
pub const TEAM_SCOPE_CAPABILITY: &str = "team_scope";
/// The variable naming the fingerprint of an isolated team's configuration in its processes.
pub const TEAM_FINGERPRINT_VAR: &str = "MRSM_TEAM_FINGERPRINT";

/// What a worker started for an isolated team reports in its `hello` (5.1), read back from the
/// configuration it loaded.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TeamReport {
    /// The team it was started for (`MRSM_TEAM_SCOPE`).
    pub team: String,
    /// The fingerprint of the configuration it was given (`MRSM_TEAM_FINGERPRINT`).
    pub fingerprint: String,
    /// The configuration file it read (`MRSM_CONFIG_FILE`).
    pub config_file: String,
    /// The connectors (`type:label`) its loaded configuration defines.
    pub connectors: Vec<String>,
    /// Its filesystem sandbox (5.1), applied at start-up before any plugin was imported; `None`
    /// when it reported none (not started under one, or an older package).
    pub sandbox: Option<meerschaum_core::team_scope::sandbox::Report>,
}

/// What a worker must prove before it serves an isolated team (5.1): a worker that does not
/// report [`TEAM_SCOPE_CAPABILITY`] (an older `meerschaum` package, which would ignore the team's
/// configuration and load the default connectors), reports another team or configuration, or
/// defines a connector outside the team's set is stopped before it receives any call.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TeamExpectation {
    /// The team.
    pub team: String,
    /// The fingerprint of the team's configuration (empty: not checked).
    pub fingerprint: String,
    /// The connectors the team may have.
    pub connectors: std::collections::BTreeSet<String>,
    /// The filesystem sandbox the worker must report (5.1; `None`: not checked, the `off` mode).
    /// In `require` mode a worker whose report is missing, not enforced or whose canary read
    /// succeeded is stopped; in `auto` mode one that is not enforced is accepted (with a warning,
    /// once per reason) but one that claims enforcement without denying the canary is stopped.
    pub sandbox: Option<meerschaum_core::team_scope::sandbox::Mode>,
}

impl TeamExpectation {
    /// The expectation of a process started for an isolated team (a team job's `mrsm`: its
    /// `MRSM_TEAM_SCOPE` is set): its workers must load the same team's configuration and define
    /// no connector its own configuration does not. `None` in any other process.
    pub fn from_process_env() -> Option<TeamExpectation> {
        static EXPECTED: std::sync::OnceLock<Option<TeamExpectation>> = std::sync::OnceLock::new();
        EXPECTED
            .get_or_init(|| {
                let team = std::env::var(meerschaum_core::team_scope::TEAM_SCOPE_VAR)
                    .ok()
                    .filter(|t| !t.trim().is_empty())?;
                let mut options = meerschaum_core::config::ConfigOptions::from_process();
                options.allow_writes = false;
                let connectors = meerschaum_core::Config::new(options)
                    .ok()
                    .and_then(|config| config.get(&["meerschaum", "connectors"]))
                    .map(|v| defined_connectors(&v.to_map()))
                    .unwrap_or_default();
                Some(TeamExpectation {
                    team,
                    fingerprint: std::env::var(TEAM_FINGERPRINT_VAR).unwrap_or_default(),
                    connectors,
                    sandbox: meerschaum_core::team_scope::sandbox::mode_from_env(),
                })
            })
            .clone()
    }

    /// `Err` (why, and the fix) unless `hello` proves the worker loaded this team's configuration.
    pub fn check(&self, hello: &Hello, python: &Path) -> Result<(), String> {
        let version = meerschaum_core::python_guard::expected_version();
        let Some(report) = &hello.team_scope else {
            if !hello
                .capabilities
                .iter()
                .any(|c| c == TEAM_SCOPE_CAPABILITY)
            {
                return Err(format!(
                    "The Python worker for the isolated team '{team}' was stopped before running \
                     any of the team's code: its `meerschaum` package ({found}, at `{python}`) \
                     predates team-scoped workers and would not apply the team's configuration (it \
                     would load the default connectors). Install `meerschaum>={version}` in that \
                     interpreter (`{python} -m pip install 'meerschaum=={version}'`) or set \
                     MRSM_PYTHON to an interpreter that has it.",
                    team = self.team,
                    found = if hello.meerschaum.is_empty() {
                        "an unknown version"
                    } else {
                        hello.meerschaum.as_str()
                    },
                    python = python.display(),
                ));
            }
            return Err(format!(
                "The Python worker for the isolated team '{}' was stopped before running any of \
                 the team's code: it did not report the team's configuration (was it started \
                 without `MRSM_TEAM_SCOPE`?).",
                self.team
            ));
        };
        let refuse = |why: String| {
            Err(format!(
                "The Python worker for the isolated team '{}' was stopped before running any of \
                 the team's code: {why}.",
                self.team
            ))
        };
        if report.team != self.team {
            return refuse(format!("it loaded the scope of team '{}'", report.team));
        }
        if !self.fingerprint.is_empty() && report.fingerprint != self.fingerprint {
            return refuse("it loaded another version of the team's configuration".into());
        }
        let outside: Vec<&String> = report
            .connectors
            .iter()
            .filter(|k| !self.connectors.contains(*k))
            .collect();
        if !outside.is_empty() {
            return refuse(format!(
                "its configuration defines connectors the team was not given ({})",
                outside
                    .iter()
                    .map(|k| k.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if let Some(mode) = self.sandbox {
            use meerschaum_core::team_scope::sandbox::{Mode, Report};
            let sandbox = report.sandbox.clone().unwrap_or_else(|| {
                Report::not_enforced(
                    mode,
                    format!(
                        "the worker reported no sandbox (its `meerschaum` package, {}, at `{}`, \
                         may predate it)",
                        if hello.meerschaum.is_empty() {
                            "an unknown version"
                        } else {
                            hello.meerschaum.as_str()
                        },
                        python.display()
                    ),
                )
            });
            // The server's mode decides, whatever the worker says it ran in.
            let judged = Report {
                mode: if mode == Mode::Off {
                    mode
                } else {
                    mode.stricter(sandbox.mode)
                },
                ..sandbox.clone()
            };
            if let Err(why) = judged.verdict() {
                return refuse(why);
            }
            record_sandbox(&self.team, &sandbox);
        }
        Ok(())
    }
}

/// The last sandbox report of each isolated team's workers in this process (5.1), for status.
static SANDBOX_REPORTS: std::sync::Mutex<
    std::collections::BTreeMap<String, meerschaum_core::team_scope::sandbox::Report>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

fn record_sandbox(team: &str, report: &meerschaum_core::team_scope::sandbox::Report) {
    if !report.enforced {
        static WARNED: std::sync::Mutex<std::collections::BTreeSet<String>> =
            std::sync::Mutex::new(std::collections::BTreeSet::new());
        let reason = report.reason.clone().unwrap_or_default();
        if WARNED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(reason.clone())
        {
            tracing::warn!(
                "Isolated teams' workers run without the filesystem sandbox \
                 (`system.engine.python_team_sandbox: auto`): {reason}. They can read whatever \
                 the server's operating-system user can read."
            );
        }
    }
    SANDBOX_REPORTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(team.to_string(), report.clone());
}

/// The last sandbox report of each isolated team whose worker started in this process (5.1).
pub fn sandbox_reports()
-> std::collections::BTreeMap<String, meerschaum_core::team_scope::sandbox::Report> {
    SANDBOX_REPORTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// The connectors (`type:label`, not `default`) a `meerschaum:connectors` map defines.
pub fn defined_connectors(connectors: &meerschaum_core::Map) -> std::collections::BTreeSet<String> {
    connectors
        .iter()
        .flat_map(|(typ, labels)| {
            labels
                .to_map()
                .into_iter()
                .filter(|(label, attrs)| label != "default" && attrs.truthy())
                .map(|(label, _)| format!("{typ}:{label}"))
                .collect::<Vec<_>>()
        })
        .collect()
}
