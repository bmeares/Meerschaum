//! Prompt for job names and commands and create or edit the selected jobs.

use super::{
    ActionError, ActionResult, ArgsMap, Ask, OptionsArgs, PyValue, Runtime, SuccessTuple, ask,
    clear_screen_if_enabled, eof, flag, info, items_str, string, warn, words, yes_no,
};

/// `bootstrap jobs [names ...]`.
pub fn bootstrap_jobs(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let mut action = words(args, "action");
    if action.is_empty() {
        action = vec![ask(
            rt,
            "What is the name of the job you'd like to create?",
            &Ask::new(),
        )?];
    }
    let exec_keys = string(args, "executor_keys");
    let ctx = crate::native::jobs::jobs_context(rt);
    let debug = flag(args, "debug");
    for name in &action {
        clear_screen_if_enabled(rt, debug);
        let mut existing = meerschaum_jobs::Job::new(
            name,
            None,
            meerschaum_jobs::job::JobOptions {
                executor_keys: exec_keys.clone(),
                ..Default::default()
            },
            &ctx,
        )
        .map_err(|e| ActionError::new("ValueError", e.to_string()))?;
        if existing.exists() {
            let mut edit_args = args.clone();
            edit_args.insert(
                "action".into(),
                PyValue::str_list(std::slice::from_ref(name)),
            );
            let Some(result) = crate::native::run("_edit_jobs", &edit_args, rt) else {
                return Ok(SuccessTuple::fail(
                    "Editing existing jobs is not available in this build.",
                ));
            };
            let edited = result?;
            if !edited.success {
                return Ok(edited);
            }
            continue;
        }
        info(
            rt,
            &format!(
                "Editing arguments for job '{name}'.\n    Press [Esc + Enter] to submit, [CTRL + C] to exit.\n\n    Tip: join actions with `+`, add flags for the whole chain after `:`.\n    https://meerschaum.io/reference/actions/#chaining-actions\n"
            ),
        );
        let text = match rt.host.read_multiline("") {
            Some(t) => t,
            None => return Err(eof()),
        };
        let words_in = crate::shlex::split(&text).map_err(|e| ActionError::new("ValueError", e))?;
        let (new_sysargs, chain_args) = crate::sysargs::split_pipeline_sysargs(&words_in);
        let chained = crate::sysargs::split_chained_sysargs(&new_sysargs)
            .map_err(|e| ActionError::new(&e.class, e.message))?;
        clear_screen_if_enabled(rt, debug);
        if chained.len() > 1 {
            let steps: Vec<String> = chained.iter().map(|s| crate::shlex::join(s)).collect();
            let opts = OptionsArgs {
                header: Some(format!("Steps in Job '{name}':")),
                number_options: true,
                nopretty: flag(args, "nopretty"),
                ..OptionsArgs::default()
            };
            let printed = rt.with_formatter(|f| f.print_options(&steps, &opts));
            rt.print(&printed);
        } else {
            let header = rt.with_formatter(|f| f.make_header(&format!("Action for Job '{name}':")));
            rt.print(&format!(
                "\n{header}\n{}\n",
                crate::shlex::join(&new_sysargs)
            ));
        }
        if !chain_args.is_empty() {
            let header = rt.with_formatter(|f| f.make_header("Chain Arguments:"));
            rt.print(&format!(
                "\n{header}\n{}\n\n",
                crate::shlex::join(&chain_args)
            ));
        }
        if !yes_no(
            rt,
            &format!(
                "Are you sure you want to create job '{name}' with the above arguments?\n    The job will be started if you continue."
            ),
            "n",
            flag(args, "yes"),
            flag(args, "noask"),
        )? {
            return Ok(SuccessTuple::ok("Nothing was changed."));
        }
        let mut job = meerschaum_jobs::Job::from_sysargs_str(
            name,
            &text,
            meerschaum_jobs::job::JobOptions {
                executor_keys: exec_keys.clone(),
                ..Default::default()
            },
            &ctx,
        )
        .map_err(|e| ActionError::new("ValueError", e.to_string()))?;
        for w in std::mem::take(&mut job.warnings) {
            warn(rt, &w);
        }
        let started = job.start();
        // What creating the job warned about (a systemd unit without a pinned interpreter).
        crate::native::jobs::emit_job_warnings(rt, &mut job);
        if !started.success {
            return Ok(started);
        }
    }
    Ok(SuccessTuple::ok(format!(
        "Successfully bootstrapped job{} {}.",
        crate::native::plural(action.len()),
        items_str(&action)
    )))
}
