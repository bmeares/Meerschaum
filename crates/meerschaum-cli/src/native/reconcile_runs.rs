//! `mrsm reconcile runs` and `mrsm abandon run <id>`: finalize detached engine runs whose owning
//! process is provably gone, while refusing live or unprovable runs.

use std::sync::Arc;

use meerschaum_core::SuccessTuple;
use meerschaum_engine::{
    DEFAULT_STALE_AFTER, EngineConfig, ReconcileAction, ReconcileOptions, ReconcileReport,
    StaticRegistry, reconcile_runs as engine_reconcile_runs,
};

use crate::builtin::ActionResult;
use crate::dispatch::Runtime;
use crate::format::progress::Progress;
use crate::value::ArgsMap;

use super::{flag, get_instance, info, plural, session, warn, words};

fn emit_report(
    rt: &mut Runtime<'_>,
    report: &ReconcileReport,
    nopretty: bool,
    explicit_ids: bool,
) -> SuccessTuple {
    let finalized = report.finalized_count();
    let would_finalize = report.would_finalize_count();
    let refused = report.refused_count();
    let errors = report.error_count();

    let success = errors == 0 && (!explicit_ids || refused == 0);
    let summary = if report.runs.is_empty() {
        format!("No unfinished engine runs found on '{}'.", report.instance)
    } else if report.dry_run {
        format!(
            "Dry run on '{}': {} run{} would be finalized, {} refused/live, {} error{}.",
            report.instance,
            would_finalize,
            plural(would_finalize),
            refused,
            errors,
            plural(errors),
        )
    } else {
        format!(
            "Reconciled engine runs on '{}': {} finalized, {} refused/live, {} error{}.",
            report.instance,
            finalized,
            refused,
            errors,
            plural(errors),
        )
    };

    if nopretty {
        let payload = serde_json::json!({
            "success": success,
            "message": summary,
            "report": report,
        });
        rt.print(&format!("{payload}\n"));
        return SuccessTuple {
            success,
            message: summary,
        };
    }

    if report.runs.is_empty() {
        info(rt, &summary);
        return SuccessTuple {
            success,
            message: summary,
        };
    }

    let heading = if report.dry_run {
        format!(
            "Detached run preview on '{}' (dry run — no changes written):\n",
            report.instance
        )
    } else {
        format!("Engine run reconciliation on '{}':\n", report.instance)
    };
    rt.print(&heading);

    for run in &report.runs {
        let tag = match run.action {
            ReconcileAction::Finalized => "FINALIZED",
            ReconcileAction::WouldFinalize => "WOULD FINALIZE",
            ReconcileAction::RefusedLive => "REFUSED (LIVE)",
            ReconcileAction::SkippedAlreadyFinished => "ALREADY FINISHED",
            ReconcileAction::NotFound => "NOT FOUND",
            ReconcileAction::Error => "ERROR",
        };
        let holder = if run.holder.is_empty() {
            String::new()
        } else {
            format!(" [holder: {}]", run.holder)
        };
        let extras = match run.action {
            ReconcileAction::Finalized => format!(
                " ({} node{} updated, {} lease{} released)",
                run.nodes_updated,
                plural(run.nodes_updated),
                run.leases_released,
                plural(run.leases_released),
            ),
            ReconcileAction::WouldFinalize => format!(
                " ({} pending node{} would be marked failed)",
                run.nodes_updated,
                plural(run.nodes_updated),
            ),
            _ => String::new(),
        };
        rt.print(&format!(
            "  [{tag}] {}{holder}{extras}\n    {}\n",
            run.run_id, run.message
        ));
    }

    if !success {
        warn(rt, &summary);
    }
    SuccessTuple {
        success,
        message: summary,
    }
}

fn run_reconcile(args: &ArgsMap, rt: &mut Runtime<'_>, require_ids: bool) -> ActionResult {
    let nopretty = flag(args, "nopretty");
    let dry_run = flag(args, "dry")
        || flag(args, "dry_run")
        || words(args, "sub_args").iter().any(|w| w == "--dry");

    let run_ids: Vec<String> = words(args, "action")
        .into_iter()
        .filter(|w| !w.is_empty())
        .collect();
    if require_ids && run_ids.is_empty() {
        let msg = "Provide at least one run ID (for example: `mrsm abandon run <run_id>`), \
                   or run `mrsm reconcile runs --dry` to inspect all unfinished runs.";
        if nopretty {
            rt.print(&format!(
                "{}\n",
                serde_json::json!({ "success": false, "message": msg })
            ));
        }
        return Ok(SuccessTuple::fail(msg));
    }

    let inst = match get_instance(args, rt) {
        Ok(inst) => inst,
        Err(err) => {
            if nopretty {
                rt.print(&format!(
                    "{}\n",
                    serde_json::json!({ "success": false, "message": err.message })
                ));
                return Ok(SuccessTuple::fail(err.message));
            }
            return Err(err);
        }
    };
    let sess = session(rt);
    let progress = Progress::start(rt, args, "Inspecting unfinished engine runs");
    // Scope the registry strictly to the selected target instance so aliased restores
    // (`-i sql:restore`) and API instances (`-i api:main`) always check and release leases on
    // `inst` itself, never resolving another configured database from local config.
    let home = inst.keys();
    let registry = Arc::new(StaticRegistry::new().with_instance(&home, inst.conn()));
    let root_dir = rt.config().paths().root_dir;
    let mut config = EngineConfig::from_config(rt.config(), Some(&root_dir));
    config.home_instance = home;
    let explicit_ids = !run_ids.is_empty();
    let opts = ReconcileOptions {
        run_ids,
        dry_run,
        stale_after: DEFAULT_STALE_AFTER,
        reason: None,
    };

    let result = sess.block_on(engine_reconcile_runs(registry, config, &opts));
    drop(progress);
    match result {
        Ok(report) => Ok(emit_report(rt, &report, nopretty, explicit_ids)),
        Err(error) => {
            if nopretty {
                rt.print(&format!(
                    "{}\n",
                    serde_json::json!({ "success": false, "message": error })
                ));
            }
            Ok(SuccessTuple::fail(error))
        }
    }
}

/// `mrsm reconcile runs [RUN_ID ...] [--dry] [--nopretty] [-i INSTANCE]`.
pub fn reconcile_runs(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    run_reconcile(args, rt, false)
}

/// `mrsm abandon run <RUN_ID> [RUN_ID ...] [--dry] [--nopretty] [-i INSTANCE]`.
pub fn abandon_runs(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    run_reconcile(args, rt, true)
}
