//! Consent guards, interactive `[y/n/a]` flush prompts, `flush_pending` reporting, and
//! best-effort definition-hash recording (ADR 0013).

use std::io::Write;
use std::sync::Arc;

use meerschaum_core::Pipe;
use meerschaum_engine::engine::ConfirmFn;
use meerschaum_engine::{
    FlushDecision, InstanceState, PendingFlush, PipeRef, Plan, RunOptions, StateWriter,
    StaticRegistry, definition_hash,
};

use crate::dispatch::Runtime;
use crate::value::ArgsMap;

use super::super::{Instance, Session, flag, plural, warn};

/// Whether the current invocation is an interactive foreground terminal session (eligible to prompt
/// for clearing-flush approval). Jobs (`MRSM_DAEMON_ID` / `MRSM_JOB_RESULT_PATH`),
/// `MRSM_NONINTERACTIVE`, `--noask`, and non-TTY stdin all return `false`.
pub(in crate::native) fn is_foreground_with(
    args: &ArgsMap,
    env: impl Fn(&str) -> Option<String>,
    stdin_tty: bool,
) -> bool {
    let in_job = env(crate::env::DAEMON_ID).is_some_and(|v| !v.is_empty())
        || env(meerschaum_jobs::supervisor::RESULT_PATH_ENV).is_some_and(|v| !v.is_empty());
    !in_job
        && !crate::env::noninteractive(&env)
        && !flag(args, "noninteractive")
        && !flag(args, "noask")
        && stdin_tty
}

/// [`is_foreground_with`] for a live CLI [`Runtime`].
pub(in crate::native) fn is_foreground(args: &ArgsMap, rt: &Runtime<'_>) -> bool {
    is_foreground_with(args, rt.env, rt.host.is_stdin_tty())
}

/// Format the interactive foreground confirmation prompt listing every pipe awaiting flush
/// approval.
pub(in crate::native) fn format_flush_prompt(plan: &Plan) -> String {
    let pending: Vec<_> = plan
        .nodes
        .iter()
        .filter(|n| n.requires_confirmation)
        .collect();
    let mut text = format!(
        "\n{} pipe{} require{} confirmation to flush after a definition change:\n",
        pending.len(),
        plural(pending.len()),
        if pending.len() == 1 { "s" } else { "" },
    );
    for node in &pending {
        let reason = node
            .reason
            .trim_end_matches("(approve it, or pass --yes)")
            .trim();
        if reason.is_empty() {
            text.push_str(&format!("  - {}\n", node.pipe_ref.label()));
        } else {
            text.push_str(&format!("  - {}: {reason}\n", node.pipe_ref.label()));
        }
    }
    text.push_str(
        "Flush these pipes? [y]es (flush) / [n]o (keep pending) / [a]ccept (keep data, clear pending) [n]: ",
    );
    text
}

/// Parse an interactive `[y/n/a]` answer (defaulting to `KeepPending`).
pub(in crate::native) fn parse_flush_decision(answer: Option<&str>) -> FlushDecision {
    match answer.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("y" | "yes") => FlushDecision::Flush,
        Some("a" | "accept") => FlushDecision::AcceptDefinition,
        _ => FlushDecision::KeepPending,
    }
}

/// Build the interactive terminal confirmation callback for foreground runs without `--yes`.
pub(in crate::native) fn terminal_confirm_fn() -> ConfirmFn {
    Arc::new(|plan: &Plan| {
        let prompt = format_flush_prompt(plan);
        let answer = if std::io::IsTerminal::is_terminal(&std::io::stdin()) {
            let ans = crate::native::terminal::read_prefilled(&prompt, "");
            if crate::native::terminal::take_interrupt() {
                return FlushDecision::KeepPending;
            }
            ans
        } else {
            let _ = write!(std::io::stderr(), "{prompt}");
            let _ = std::io::stderr().flush();
            let mut line = String::new();
            match std::io::stdin().read_line(&mut line) {
                Ok(0) | Err(_) => None,
                Ok(_) => Some(line.trim_end_matches(['\n', '\r']).to_string()),
            }
        };
        parse_flush_decision(answer.as_deref())
    })
}

/// Populate `foreground`, `skip_flush`, `interactive`, and `confirm` on `opts`.
pub(in crate::native) fn apply_flush_options(
    opts: &mut RunOptions,
    args: &ArgsMap,
    rt: &Runtime<'_>,
    allow_foreground: bool,
) {
    opts.skip_flush = flag(args, "skip_flush");
    let fg = allow_foreground && is_foreground(args, rt);
    opts.foreground = fg;
    if fg && !opts.yes {
        opts.interactive = true;
        opts.confirm = Some(match rt.host.line_reader() {
            Some(reader) => Arc::new(move |plan: &Plan| {
                let prompt = format_flush_prompt(plan);
                let answer = reader(&prompt);
                parse_flush_decision(answer.as_deref())
            }),
            None => terminal_confirm_fn(),
        });
    } else {
        opts.interactive = false;
        opts.confirm = None;
    }
}

/// Say which pipes a run did not sync because their definition changed under an opted-in flush
/// policy and nobody approved the flush: never a silent stop. Pretty mode warns; `--nopretty`
/// prints one `flush_pending:` line per pipe (and the way out) on stdout so a script or a job log
/// sees it too.
pub(in crate::native) fn report_flush_pending(
    rt: &mut Runtime<'_>,
    pending: &[PendingFlush],
    nopretty: bool,
) {
    if pending.is_empty() {
        return;
    }
    let how = PendingFlush::HOW_TO_APPROVE;
    if nopretty {
        let mut text = String::new();
        for p in pending {
            text.push_str(&format!(
                "flush_pending: {}: {}\n",
                p.pipe_ref.label(),
                p.reason
            ));
        }
        text.push_str(&format!("flush_pending: {how}\n"));
        rt.print(&text);
        return;
    }
    let mut text = format!(
        "{} pipe{} {} NOT synced: the definition changed and the flush needs approval.",
        pending.len(),
        plural(pending.len()),
        if pending.len() == 1 { "was" } else { "were" }
    );
    for p in pending {
        text.push_str(&format!("\n  - {}: {}", p.pipe_ref.label(), p.reason));
    }
    text.push_str(&format!("\n{how}"));
    warn(rt, &text);
}

/// Best-effort write of a pipe's current `v3:` definition hash to engine state (`mrsm:engine_state`)
/// after a repairing `verify pipes`, bounded `sync pipes`, or atomic `flush pipes`. Never fails
/// the caller when engine state is unavailable or read-only.
pub(in crate::native) fn record_definition_hash_best_effort(
    session: &Session,
    inst: &Instance,
    pipe: &Pipe,
) {
    if meerschaum_core::team_scope::sandbox::is_native_api() {
        return;
    }
    let inst_keys = pipe.instance_keys();
    let registry = Arc::new(StaticRegistry::new().with_instance(inst_keys, inst.conn()));
    let state = InstanceState::new(registry, inst_keys);
    let pipe_ref = PipeRef::from_pipe(pipe);
    let hash = definition_hash(pipe.raw_parameters());
    let _ = session.block_on(state.put_definition_hash(&pipe_ref, &hash));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::PyValue;

    #[test]
    fn foreground_guard_rejects_jobs_noninteractive_noask_and_non_tty() {
        let empty = ArgsMap::new();
        assert!(is_foreground_with(&empty, |_| None, true));
        assert!(!is_foreground_with(&empty, |_| None, false));
        assert!(!is_foreground_with(
            &empty,
            |k| (k == "MRSM_DAEMON_ID").then(|| "job-1".into()),
            true,
        ));
        assert!(!is_foreground_with(
            &empty,
            |k| (k == "MRSM_JOB_RESULT_PATH").then(|| "/path/result.json".into()),
            true,
        ));
        assert!(!is_foreground_with(
            &empty,
            |k| (k == "MRSM_NONINTERACTIVE").then(|| "true".into()),
            true,
        ));

        let mut noask = ArgsMap::new();
        noask.insert("noask".into(), PyValue::Bool(true));
        assert!(!is_foreground_with(&noask, |_| None, true));

        let mut noninteractive = ArgsMap::new();
        noninteractive.insert("noninteractive".into(), PyValue::Bool(true));
        assert!(!is_foreground_with(&noninteractive, |_| None, true));
    }

    #[test]
    fn parse_flush_decision_handles_yes_no_accept_and_defaults() {
        assert_eq!(parse_flush_decision(Some("y")), FlushDecision::Flush);
        assert_eq!(parse_flush_decision(Some("YES")), FlushDecision::Flush);
        assert_eq!(
            parse_flush_decision(Some("a")),
            FlushDecision::AcceptDefinition
        );
        assert_eq!(
            parse_flush_decision(Some(" Accept ")),
            FlushDecision::AcceptDefinition
        );
        assert_eq!(parse_flush_decision(Some("n")), FlushDecision::KeepPending);
        assert_eq!(parse_flush_decision(Some("")), FlushDecision::KeepPending);
        assert_eq!(parse_flush_decision(None), FlushDecision::KeepPending);
        assert_eq!(
            parse_flush_decision(Some("other")),
            FlushDecision::KeepPending
        );
    }
}
