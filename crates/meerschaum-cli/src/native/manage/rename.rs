//! `mrsm rename pipe` (plural alias `mrsm rename pipes`): atomically rename a single registered
//! Pipe's keys and optionally its physical target table on the same Instance.

use meerschaum_connector::{RenamePipeReport, RenamePipeRequest};
use meerschaum_core::SuccessTuple;

use crate::builtin::ActionResult;
use crate::dispatch::Runtime;
use crate::value::{ArgsMap, PyValue};

use super::super::pipes::{Selection, get_pipes, hydrate};
use super::super::{flag, get_instance, session, string, words};

fn emit_report(rt: &mut Runtime<'_>, report: &RenamePipeReport, nopretty: bool) -> SuccessTuple {
    if nopretty {
        let json = serde_json::to_string_pretty(report).unwrap_or_else(|e| {
            serde_json::json!({
                "success": false,
                "message": format!("Failed to serialize rename report: {e}")
            })
            .to_string()
        });
        rt.print(&format!("{json}\n"));
        return SuccessTuple {
            success: report.success,
            message: report.message.clone(),
        };
    }

    let heading = if report.dry_run {
        "Pipe rename preview (dry run — no changes written):"
    } else if report.success {
        "Pipe rename summary:"
    } else {
        "Pipe rename refused:"
    };
    let mut lines = vec![heading.to_string()];
    if !report.old_ref.is_empty() || !report.new_ref.is_empty() {
        lines.push(format!(
            "  Keys:   {} -> {}",
            report.old_ref, report.new_ref
        ));
    }
    if let Some(pid) = &report.pipe_id {
        lines.push(format!("  ID:     {pid} (preserved)"));
    }
    if !report.old_target.is_empty() || !report.new_target.is_empty() {
        if report.old_target == report.new_target {
            lines.push(format!("  Target: {} (unchanged)", report.new_target));
        } else {
            lines.push(format!(
                "  Target: {} -> {}",
                report.old_target, report.new_target
            ));
        }
    }
    if !report.ddl.is_empty() {
        lines.push("  DDL:".to_string());
        for stmt in &report.ddl {
            lines.push(format!("    {stmt}"));
        }
    }
    if !report.state_tables.is_empty() {
        lines.push("  State tables:".to_string());
        for tbl in &report.state_tables {
            lines.push(format!("    {}: {} row(s)", tbl.table, tbl.rows));
        }
    }
    if !report.references.is_empty() {
        lines.push("  Remaining references (not automatically rewritten):".to_string());
        for rf in &report.references {
            lines.push(format!(
                "    [{}] {} ({})",
                rf.kind,
                rf.reference,
                rf.fields.join(", ")
            ));
        }
    }
    if lines.len() > 1 {
        rt.print(&format!("{}\n", lines.join("\n")));
    }

    SuccessTuple {
        success: report.success,
        message: report.message.clone(),
    }
}

fn error_report(dry_run: bool, message: impl Into<String>) -> RenamePipeReport {
    RenamePipeReport {
        success: false,
        message: message.into(),
        dry_run,
        pipe_id: None,
        old_ref: String::new(),
        new_ref: String::new(),
        old_target: String::new(),
        new_target: String::new(),
        ddl: Vec::new(),
        state_tables: Vec::new(),
        references: Vec::new(),
    }
}

/// `rename pipe` / `rename pipes`.
pub fn rename_pipes(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let nopretty = flag(args, "nopretty");
    // `--dry` is a compose option that arrives in `sub_args` for non-compose actions; `--dry-run`
    // arrives in `args["dry_run"]`.
    let dry_run = flag(args, "dry")
        || flag(args, "dry_run")
        || words(args, "sub_args").iter().any(|w| w == "--dry");

    let target_values = words(args, "targets");
    let target = match target_values.as_slice() {
        [] => None,
        [single] => Some(single.clone()),
        _ => {
            let report = error_report(
                dry_run,
                "`--target` accepts a single destination table name when renaming a pipe.",
            );
            return Ok(emit_report(rt, &report, nopretty));
        }
    };

    let connector_keys = string(args, "to_connector");
    let metric_key = string(args, "to_metric");
    let location_key = match args.get("to_location") {
        None => None,
        Some(PyValue::None) => Some(None),
        Some(v) => {
            let raw = v.py_str();
            if raw.is_empty() || matches!(raw.as_str(), "None" | "[None]" | "null") {
                Some(None)
            } else {
                Some(Some(raw))
            }
        }
    };

    let inst = match get_instance(args, rt) {
        Ok(inst) => inst,
        Err(err) => {
            if nopretty {
                let report = error_report(dry_run, err.message);
                return Ok(emit_report(rt, &report, true));
            }
            return Err(err);
        }
    };

    let sel = Selection::from_args(args);
    let mut matched = match get_pipes(rt, &inst, &sel) {
        Ok(pipes) => pipes,
        Err(err) => {
            if nopretty {
                let report = error_report(dry_run, err.message);
                return Ok(emit_report(rt, &report, true));
            }
            return Err(err);
        }
    };

    if matched.is_empty() {
        let report = error_report(
            dry_run,
            "No registered pipe matched the provided selectors (`-c`, `-m`, `-l`, `-i`).",
        );
        return Ok(emit_report(rt, &report, nopretty));
    }
    if matched.len() > 1 {
        let preview: Vec<String> = matched
            .iter()
            .take(5)
            .map(|sp| sp.pipe.pipe_ref())
            .collect();
        let more = if matched.len() > 5 {
            format!(" (and {} more)", matched.len() - 5)
        } else {
            String::new()
        };
        let report = error_report(
            dry_run,
            format!(
                "`rename pipe` requires selectors matching exactly one registered pipe, \
                 but matched {} pipes: {}{more}. Narrow the selection with `-c`, `-m`, `-l`.",
                matched.len(),
                preview.join(", ")
            ),
        );
        return Ok(emit_report(rt, &report, nopretty));
    }

    let mut sp = matched.remove(0);
    hydrate(rt, &inst, &mut sp);

    let request = RenamePipeRequest {
        connector_keys,
        metric_key,
        location_key,
        target,
        dry_run,
    };

    let sess = session(rt);
    let report = match sess.block_on(inst.conn().rename_pipe(&sp.pipe, &request)) {
        Ok(report) => report,
        Err(err) => RenamePipeReport {
            success: false,
            message: err.to_string(),
            dry_run,
            pipe_id: sp.id.as_ref().map(ToString::to_string),
            old_ref: sp.pipe.pipe_ref(),
            new_ref: String::new(),
            old_target: sp
                .pipe
                .target(None)
                .unwrap_or_else(|_| sp.pipe.target_legacy()),
            new_target: request.target.unwrap_or_else(|| {
                sp.pipe
                    .target(None)
                    .unwrap_or_else(|_| sp.pipe.target_legacy())
            }),
            ddl: Vec::new(),
            state_tables: Vec::new(),
            references: Vec::new(),
        },
    };

    Ok(emit_report(rt, &report, nopretty))
}
