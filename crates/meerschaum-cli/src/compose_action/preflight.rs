//! Read-only Syncing Engine preflight planning, coverage accounting, banner rendering, and
//! fail-closed `--fail-on-flush` gating for `mrsm compose explain`.

use std::collections::BTreeSet;

use meerschaum_compose::lint::Severity;
use meerschaum_compose::pipes::ProjectConfig;
use meerschaum_compose::project::Host;
use meerschaum_compose::subactions::{ComposeArgs, ComposeOutput, ExplainModel};
use meerschaum_core::SuccessTuple;
use serde::Serialize;

use crate::format::Formatter;
use crate::format::rich::panel::Panel;
use crate::format::rich::text::Text;

/// Per-project preflight outcome for `compose explain`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ProjectPreflightStatus {
    Planned,
    Empty,
    Failed,
}

impl ProjectPreflightStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Empty => "empty",
            Self::Failed => "failed",
        }
    }
}

/// Typed failure kind recorded during `compose explain` preflight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[allow(dead_code)]
enum PreflightErrorKind {
    ConfigError,
    UnreachableInstance,
    RegistryError,
    DependencyCycle,
    GraphError,
    StateReadError,
    MissingCoverage,
}

impl PreflightErrorKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::ConfigError => "config_error",
            Self::UnreachableInstance => "unreachable_instance",
            Self::RegistryError => "registry_error",
            Self::DependencyCycle => "dependency_cycle",
            Self::GraphError => "graph_error",
            Self::StateReadError => "state_read_error",
            Self::MissingCoverage => "missing_coverage",
        }
    }
}

/// One typed error discovered while preflight-planning a Compose project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct PreflightError {
    project: String,
    instance: String,
    kind: PreflightErrorKind,
    cause: String,
}

/// Structured Compose lint finding (serialized in `compose explain --nopretty`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct PreflightLintFinding {
    code: String,
    severity: &'static str,
    location: String,
    message: String,
}

/// Coverage, findings, and Syncing Engine plan for a single explained Compose project.
#[derive(Debug, Clone, Serialize)]
struct ProjectPreflight {
    project: String,
    default_instance: String,
    status: ProjectPreflightStatus,
    eligible_count: usize,
    planned_count: usize,
    unplanned_count: usize,
    temporary_count: usize,
    eligible_pipes: Vec<meerschaum_engine::PipeRef>,
    planned_pipes: Vec<meerschaum_engine::PipeRef>,
    unplanned_pipes: Vec<meerschaum_engine::PipeRef>,
    blocking_flushes: Vec<meerschaum_engine::PipeRef>,
    definition_changes: Vec<meerschaum_engine::PipeRef>,
    errors: Vec<PreflightError>,
    plan: Option<meerschaum_engine::Plan>,
}

/// Top-level structured preflight report emitted by `compose explain --nopretty` and enforced by
/// `compose explain --fail-on-flush` / `--fail-on-rebuild`.
#[derive(Debug, Clone, Serialize)]
pub(super) struct ExplainPreflightReport {
    pub(super) ok: bool,
    fail_on_flush: bool,
    eligible_count: usize,
    planned_count: usize,
    unplanned_count: usize,
    blocking_flush_count: usize,
    definition_changed_count: usize,
    tree_errors: Vec<PreflightLintFinding>,
    lint: Vec<PreflightLintFinding>,
    projects: Vec<ProjectPreflight>,
}

/// Read-only `StateSource` for Compose preflight: answers empty state for absent local
/// SQLite/GeoPackage files without touching disk, and delegates all other instances to live
/// `InstanceState`.
struct PreflightState {
    live: meerschaum_engine::InstanceState,
    absent_instances: BTreeSet<String>,
    empty: meerschaum_engine::MemoryState,
}

impl meerschaum_engine::StateSource for PreflightState {
    async fn watermark(
        &self,
        node: &meerschaum_engine::PipeRef,
    ) -> Result<Option<meerschaum_core::success::Bound>, meerschaum_engine::StateError> {
        if self.absent_instances.contains(node.instance_keys()) {
            self.empty.watermark(node).await
        } else {
            self.live.watermark(node).await
        }
    }

    async fn oldest_watermark(
        &self,
        node: &meerschaum_engine::PipeRef,
    ) -> Result<Option<meerschaum_core::success::Bound>, meerschaum_engine::StateError> {
        if self.absent_instances.contains(node.instance_keys()) {
            self.empty.oldest_watermark(node).await
        } else {
            self.live.oldest_watermark(node).await
        }
    }

    async fn definition_hash(
        &self,
        node: &meerschaum_engine::PipeRef,
    ) -> Result<Option<String>, meerschaum_engine::StateError> {
        if self.absent_instances.contains(node.instance_keys()) {
            self.empty.definition_hash(node).await
        } else {
            self.live.definition_hash(node).await
        }
    }

    async fn cursor(
        &self,
        state_instance: &str,
        parent: &meerschaum_engine::PipeRef,
        child: &meerschaum_engine::PipeRef,
    ) -> Result<Option<meerschaum_engine::EdgeCursor>, meerschaum_engine::StateError> {
        if self.absent_instances.contains(state_instance) {
            self.empty.cursor(state_instance, parent, child).await
        } else {
            self.live.cursor(state_instance, parent, child).await
        }
    }

    async fn ledger_after(
        &self,
        state_instance: &str,
        parent: &meerschaum_engine::PipeRef,
        after_seq: i64,
    ) -> Result<Vec<meerschaum_engine::LedgerEntry>, meerschaum_engine::StateError> {
        if self.absent_instances.contains(state_instance) {
            self.empty
                .ledger_after(state_instance, parent, after_seq)
                .await
        } else {
            self.live
                .ledger_after(state_instance, parent, after_seq)
                .await
        }
    }

    async fn latest_seq(
        &self,
        state_instance: &str,
        parent: &meerschaum_engine::PipeRef,
    ) -> Result<Option<i64>, meerschaum_engine::StateError> {
        if self.absent_instances.contains(state_instance) {
            self.empty.latest_seq(state_instance, parent).await
        } else {
            self.live.latest_seq(state_instance, parent).await
        }
    }
}

fn overlay_proposed_pipes(
    records: &mut Vec<meerschaum_engine::PipeRecord>,
    plannable_refs: &mut Vec<meerschaum_engine::PipeRef>,
    instance_keys: &str,
    pipes: &[&meerschaum_compose::subactions::ExplainPipe],
) {
    for pipe in pipes {
        let mut rec = meerschaum_engine::PipeRecord::new(
            instance_keys,
            &pipe.connector,
            &pipe.metric,
            pipe.location.as_deref(),
        );
        rec.parameters = pipe.local.clone();
        let pref = rec.pipe_ref();
        if let Some(slot) = records.iter_mut().find(|r| r.pipe_ref() == pref) {
            *slot = rec;
        } else {
            records.push(rec);
        }
        if !plannable_refs.contains(&pref) {
            plannable_refs.push(pref);
        }
    }
}

fn cycle_instance_label(path: &[meerschaum_engine::PipeRef], default_instance: &str) -> String {
    let mut instances: Vec<&str> = Vec::new();
    for pref in path {
        let inst = pref.instance_keys();
        if !inst.is_empty() && !instances.contains(&inst) {
            instances.push(inst);
        }
    }
    if instances.is_empty() {
        default_instance.to_string()
    } else {
        instances.join(", ")
    }
}

fn preflight_one_project(
    host: &Host,
    project: &meerschaum_compose::Project,
    model: &ExplainModel,
    compose_args: &ComposeArgs,
) -> ProjectPreflight {
    let project_name = model.project_name.clone();
    let default_instance = model.default_instance.clone();

    let mut temporary_count = 0usize;
    let mut eligible_pipes: Vec<meerschaum_engine::PipeRef> = Vec::new();
    for explain_inst in &model.instances {
        for pipe in &explain_inst.pipes {
            if pipe.temporary {
                temporary_count += 1;
            } else {
                let pref = meerschaum_engine::PipeRef::new(
                    &explain_inst.keys,
                    &pipe.connector,
                    &pipe.metric,
                    pipe.location.as_deref(),
                );
                if !eligible_pipes.contains(&pref) {
                    eligible_pipes.push(pref);
                }
            }
        }
    }

    if eligible_pipes.is_empty() {
        return ProjectPreflight {
            project: project_name,
            default_instance,
            status: ProjectPreflightStatus::Empty,
            eligible_count: 0,
            planned_count: 0,
            unplanned_count: 0,
            temporary_count,
            eligible_pipes,
            planned_pipes: Vec::new(),
            unplanned_pipes: Vec::new(),
            blocking_flushes: Vec::new(),
            definition_changes: Vec::new(),
            errors: Vec::new(),
            plan: None,
        };
    }

    let eligible_count = eligible_pipes.len();
    let pc = match ProjectConfig::new(host, project) {
        Ok(pc) => pc,
        Err(err) => {
            return ProjectPreflight {
                project: project_name.clone(),
                default_instance: default_instance.clone(),
                status: ProjectPreflightStatus::Failed,
                eligible_count,
                planned_count: 0,
                unplanned_count: eligible_count,
                temporary_count,
                eligible_pipes: eligible_pipes.clone(),
                planned_pipes: Vec::new(),
                unplanned_pipes: eligible_pipes,
                blocking_flushes: Vec::new(),
                definition_changes: Vec::new(),
                errors: vec![PreflightError {
                    project: project_name,
                    instance: default_instance,
                    kind: PreflightErrorKind::ConfigError,
                    cause: err.message,
                }],
                plan: None,
            };
        }
    };

    let config = pc.registry();
    let engine_config =
        meerschaum_engine::EngineConfig::from_config(config, Some(&config.paths().root_dir));
    let sess = crate::native::Session::new();
    let mut registry = meerschaum_engine::StaticRegistry::new();
    let mut records: Vec<meerschaum_engine::PipeRecord> = Vec::new();
    let mut plannable_refs: Vec<meerschaum_engine::PipeRef> = Vec::new();
    let mut absent_instances: BTreeSet<String> = BTreeSet::new();
    let mut failed_instances: BTreeSet<String> = BTreeSet::new();
    let mut home_instance: Option<String> = None;
    let mut errors: Vec<PreflightError> = Vec::new();

    for explain_inst in &model.instances {
        let eligible_inst_pipes: Vec<_> = explain_inst
            .pipes
            .iter()
            .filter(|pipe| !pipe.temporary)
            .collect();
        if eligible_inst_pipes.is_empty() {
            continue;
        }
        if explain_inst.unreachable_error.is_some()
            || eligible_inst_pipes
                .iter()
                .any(|pipe| pipe.instance_unreachable)
        {
            let cause = explain_inst
                .unreachable_error
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("instance '{}' is unreachable", explain_inst.keys));
            errors.push(PreflightError {
                project: project_name.clone(),
                instance: explain_inst.keys.clone(),
                kind: PreflightErrorKind::UnreachableInstance,
                cause,
            });
            failed_instances.insert(explain_inst.keys.clone());
            continue;
        }
        if crate::native::compose_instance::is_absent_sqlite_instance(config, &explain_inst.keys) {
            absent_instances.insert(explain_inst.keys.clone());
            overlay_proposed_pipes(
                &mut records,
                &mut plannable_refs,
                &explain_inst.keys,
                &eligible_inst_pipes,
            );
            continue;
        }
        let inst = match sess.instance(&explain_inst.keys, config) {
            Ok(inst) => inst,
            Err(err) => {
                errors.push(PreflightError {
                    project: project_name.clone(),
                    instance: explain_inst.keys.clone(),
                    kind: PreflightErrorKind::RegistryError,
                    cause: err.message,
                });
                failed_instances.insert(explain_inst.keys.clone());
                continue;
            }
        };
        if home_instance.is_none() {
            home_instance = Some(explain_inst.keys.clone());
        }
        registry = registry.with_instance(&explain_inst.keys, inst.conn());
        let one =
            meerschaum_engine::StaticRegistry::new().with_instance(&explain_inst.keys, inst.conn());
        match sess.block_on(meerschaum_engine::engine::fetch_records(
            &one,
            &engine_config.defaults,
            &explain_inst.keys,
            &meerschaum_connector::PipesKeysQuery::default(),
        )) {
            Ok(existing) => records.extend(existing),
            Err(err) => {
                errors.push(PreflightError {
                    project: project_name.clone(),
                    instance: explain_inst.keys.clone(),
                    kind: PreflightErrorKind::RegistryError,
                    cause: err,
                });
                failed_instances.insert(explain_inst.keys.clone());
                continue;
            }
        }
        overlay_proposed_pipes(
            &mut records,
            &mut plannable_refs,
            &explain_inst.keys,
            &eligible_inst_pipes,
        );
    }

    if plannable_refs.is_empty() {
        sess.shutdown();
        return ProjectPreflight {
            project: project_name,
            default_instance,
            status: ProjectPreflightStatus::Failed,
            eligible_count,
            planned_count: 0,
            unplanned_count: eligible_count,
            temporary_count,
            eligible_pipes: eligible_pipes.clone(),
            planned_pipes: Vec::new(),
            unplanned_pipes: eligible_pipes,
            blocking_flushes: Vec::new(),
            definition_changes: Vec::new(),
            errors,
            plan: None,
        };
    }

    let graph_options = meerschaum_engine::GraphOptions {
        defaults: engine_config.defaults.clone(),
        implicit_edges: engine_config.implicit_edges,
        default_backtrack_minutes: engine_config.default_backtrack_minutes as f64,
    };
    let graph = meerschaum_engine::Graph::build(records, &graph_options);
    let selection = meerschaum_engine::Selection::refs(plannable_refs).with_graph(true);
    let sub = match meerschaum_engine::Pipeline::new(selection).resolve(&graph) {
        Ok(sub) => sub,
        Err(err) => {
            let (kind, instance, cause) = match err {
                meerschaum_engine::GraphError::Cycle { ref path } => (
                    PreflightErrorKind::DependencyCycle,
                    cycle_instance_label(path, &default_instance),
                    err.to_string(),
                ),
            };
            errors.push(PreflightError {
                project: project_name.clone(),
                instance,
                kind,
                cause,
            });
            sess.shutdown();
            return ProjectPreflight {
                project: project_name,
                default_instance,
                status: ProjectPreflightStatus::Failed,
                eligible_count,
                planned_count: 0,
                unplanned_count: eligible_count,
                temporary_count,
                eligible_pipes: eligible_pipes.clone(),
                planned_pipes: Vec::new(),
                unplanned_pipes: eligible_pipes,
                blocking_flushes: Vec::new(),
                definition_changes: Vec::new(),
                errors,
                plan: None,
            };
        }
    };

    let live = meerschaum_engine::InstanceState::new(
        std::sync::Arc::new(registry),
        home_instance.as_deref().unwrap_or(&default_instance),
    );
    live.register_pipes(graph.nodes().map(|node| {
        (
            meerschaum_engine::PipeRef::from_pipe(&node.pipe),
            node.pipe.clone(),
        )
    }));
    let state = PreflightState {
        live,
        absent_instances,
        empty: meerschaum_engine::MemoryState::default(),
    };
    let plan_opts = meerschaum_engine::PlanOptions {
        interactive: false,
        foreground: false,
        yes: compose_args.yes || compose_args.force,
        auto_flush: engine_config.auto_flush,
        flush_swap: engine_config.flush_swap,
        skip_flush: false,
        inclusive_cap: engine_config.inclusive_cap,
        ..Default::default()
    };
    let plan = sess.block_on(meerschaum_engine::plan(&graph, &sub, &state, &plan_opts));
    sess.shutdown();

    let planned_set: BTreeSet<&meerschaum_engine::PipeRef> =
        plan.nodes.iter().map(|n| &n.pipe_ref).collect();
    let mut planned_pipes = Vec::new();
    let mut unplanned_pipes = Vec::new();
    for pref in &eligible_pipes {
        if planned_set.contains(pref) {
            planned_pipes.push(pref.clone());
        } else {
            unplanned_pipes.push(pref.clone());
            if !failed_instances.contains(pref.instance_keys()) {
                errors.push(PreflightError {
                    project: project_name.clone(),
                    instance: pref.instance_keys().to_string(),
                    kind: PreflightErrorKind::MissingCoverage,
                    cause: format!(
                        "{} was not included in the Syncing Engine plan",
                        pref.label()
                    ),
                });
            }
        }
    }

    let mut blocking_flushes = Vec::new();
    let mut definition_changes = Vec::new();
    for node in &plan.nodes {
        if node.is_blocking_flush() {
            blocking_flushes.push(node.pipe_ref.clone());
        }
        if node.definition_changed {
            definition_changes.push(node.pipe_ref.clone());
        }
        if node.has_unplannable_state() {
            errors.push(PreflightError {
                project: project_name.clone(),
                instance: node.pipe_ref.instance_keys().to_string(),
                kind: PreflightErrorKind::StateReadError,
                cause: format!(
                    "{}: {}",
                    node.pipe_ref.label(),
                    node.unplannable_state_reasons().join("; ")
                ),
            });
        }
    }

    let planned_count = planned_pipes.len();
    let unplanned_count = unplanned_pipes.len();
    let status = if !errors.is_empty() || !unplanned_pipes.is_empty() {
        ProjectPreflightStatus::Failed
    } else {
        ProjectPreflightStatus::Planned
    };

    ProjectPreflight {
        project: project_name,
        default_instance,
        status,
        eligible_count,
        planned_count,
        unplanned_count,
        temporary_count,
        eligible_pipes,
        planned_pipes,
        unplanned_pipes,
        blocking_flushes,
        definition_changes,
        errors,
        plan: Some(plan),
    }
}

/// Run a read-only Syncing Engine preflight for every explained Compose project using the
/// proposed pipe definitions against live instance state (without writing to `mrsm_pipes`,
/// pipe tables, or absent local SQLite/GeoPackage files).
pub(super) fn compose_explain_preflight(
    host: &Host,
    output: &ComposeOutput,
    compose_args: &ComposeArgs,
) -> ExplainPreflightReport {
    let lint: Vec<PreflightLintFinding> = output
        .lint
        .iter()
        .map(|f| PreflightLintFinding {
            code: f.code.to_string(),
            severity: match f.severity {
                Severity::Warning => "warning",
                Severity::Info => "info",
            },
            location: f.location.clone(),
            message: f.message.clone(),
        })
        .collect();
    let mut tree_errors: Vec<PreflightLintFinding> = lint
        .iter()
        .filter(|f| {
            matches!(
                f.code.as_str(),
                "include-load-failed" | "duplicate-project-name"
            )
        })
        .cloned()
        .collect();
    if output.projects.len() != output.explain_models.len() {
        tree_errors.push(PreflightLintFinding {
            code: "project-model-mismatch".to_string(),
            severity: "warning",
            location: "compose".to_string(),
            message: format!(
                "Compose produced {} project(s) but {} explain model(s); preflight cannot verify full coverage.",
                output.projects.len(),
                output.explain_models.len()
            ),
        });
    }

    let projects: Vec<ProjectPreflight> = output
        .projects
        .iter()
        .zip(output.explain_models.iter())
        .map(|(project, model)| preflight_one_project(host, project, model, compose_args))
        .collect();

    let eligible_count: usize = projects.iter().map(|p| p.eligible_count).sum();
    let planned_count: usize = projects.iter().map(|p| p.planned_count).sum();
    let unplanned_count: usize = projects.iter().map(|p| p.unplanned_count).sum();
    let blocking_flush_count: usize = projects.iter().map(|p| p.blocking_flushes.len()).sum();
    let definition_changed_count: usize = projects.iter().map(|p| p.definition_changes.len()).sum();
    let ok = tree_errors.is_empty()
        && blocking_flush_count == 0
        && unplanned_count == 0
        && projects
            .iter()
            .all(|p| p.status != ProjectPreflightStatus::Failed && p.errors.is_empty());

    ExplainPreflightReport {
        ok,
        fail_on_flush: compose_args.fail_on_flush,
        eligible_count,
        planned_count,
        unplanned_count,
        blocking_flush_count,
        definition_changed_count,
        tree_errors,
        lint,
        projects,
    }
}

/// Render the prominent preflight banner after `compose explain` in pretty mode whenever any
/// project has a blocking flush, definition change, preflight error, or tree error — or when
/// `--fail-on-flush` is active (showing per-project coverage).
pub(super) fn render_preflight_banner(
    f: &Formatter<'_>,
    report: &ExplainPreflightReport,
) -> Option<String> {
    use meerschaum_engine::Action;

    let mut lines = Vec::new();
    let multi = report.projects.len() > 1;
    if report.fail_on_flush {
        for proj in &report.projects {
            let temp_suffix = if proj.temporary_count > 0 {
                format!(", {} temporary", proj.temporary_count)
            } else {
                String::new()
            };
            lines.push(format!(
                "Coverage: {} ({}: {}/{} eligible pipe{} planned{temp_suffix})",
                proj.project,
                proj.status.as_str(),
                proj.planned_count,
                proj.eligible_count,
                if proj.eligible_count == 1 { "" } else { "s" },
            ));
        }
    }
    for tree_err in &report.tree_errors {
        lines.push(format!(
            "[PREFLIGHT ERROR] [{}] {}: {}",
            tree_err.code, tree_err.location, tree_err.message
        ));
    }
    for proj in &report.projects {
        let prefix = if multi {
            format!("[{}] ", proj.project)
        } else {
            String::new()
        };
        for err in &proj.errors {
            lines.push(format!(
                "[PREFLIGHT ERROR] {} ({}): {}",
                err.project, err.instance, err.cause
            ));
        }
        if let Some(plan) = &proj.plan {
            for node in &plan.nodes {
                let label = node.pipe_ref.label();
                if node.is_blocking_flush() {
                    if node.action == Action::FlushPending {
                        lines.push(format!("{prefix}[FLUSH PENDING] {label}: {}", node.reason));
                    } else {
                        lines.push(format!("{prefix}[FLUSH] {label}: {}", node.reason));
                    }
                } else if node.definition_changed {
                    let detail = if !node.warnings.is_empty() {
                        node.warnings.join("; ")
                    } else {
                        "its definition changed: syncing forward with the new definition without resyncing history; existing rows will not be resynced".to_string()
                    };
                    lines.push(format!("{prefix}[DEFINITION CHANGED] {label}: {detail}"));
                }
            }
        }
    }
    if lines.is_empty() {
        return None;
    }
    let body = lines.join("\n");
    let mut panel = Panel::new(Box::new(Text::plain_text(&body)));
    panel.title = Some(Text::new("Syncing Engine Preflight", "bold yellow"));
    Some(format!("\n{}", f.console().print(&panel)))
}

/// Build the fail-closed `SuccessTuple` for `compose explain --fail-on-flush` / `--fail-on-rebuild`.
pub(super) fn preflight_gate_result(report: &ExplainPreflightReport) -> SuccessTuple {
    use meerschaum_engine::Action;

    if !report.fail_on_flush || report.ok {
        return SuccessTuple::success();
    }
    let mut items = Vec::new();
    for tree_err in &report.tree_errors {
        items.push(format!(
            "[PREFLIGHT ERROR] [{}] {}: {}",
            tree_err.code, tree_err.location, tree_err.message
        ));
    }
    for proj in &report.projects {
        for err in &proj.errors {
            items.push(format!(
                "[PREFLIGHT ERROR] {} ({}) [{}]: {}",
                err.project,
                err.instance,
                err.kind.as_str(),
                err.cause
            ));
        }
        if let Some(plan) = &proj.plan {
            for node in &plan.nodes {
                if node.is_blocking_flush() {
                    let tag = if node.action == Action::FlushPending {
                        "FLUSH PENDING"
                    } else {
                        "FLUSH"
                    };
                    items.push(format!(
                        "[{tag}] {} ({}): {} ({})",
                        proj.project,
                        node.pipe_ref.instance_keys(),
                        node.pipe_ref.label(),
                        node.action.name()
                    ));
                }
            }
        }
    }
    if items.is_empty() {
        items.push(format!(
            "{} eligible pipe(s) were not planned.",
            report.unplanned_count
        ));
    }
    SuccessTuple::fail(format!(
        "Blocked by --fail-on-flush:\n  - {}",
        items.join("\n  - ")
    ))
}
