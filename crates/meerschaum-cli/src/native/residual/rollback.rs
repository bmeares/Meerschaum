//! Restore configuration keys from backups selected at the prompt.

use super::{
    ActionResult, ArgsMap, Runtime, SuccessTuple, TupleArgs, flag, info, print_tuple, warn, words,
    yes_no,
};

/// `edit config <keys> --rollback`: restore keys from their most recent backups.
pub fn rollback_config(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let noask = flag(args, "noask");
    let mut action = words(args, "action");
    if action.is_empty() {
        let keys = crate::builtin::possible_config_keys(rt);
        let backed_up: Vec<String> = keys
            .into_iter()
            .filter(|k| {
                !rt.config()
                    .with_state(|s| s.list_config_backups(k))
                    .is_empty()
            })
            .collect();
        if backed_up.is_empty() {
            return Ok(SuccessTuple::fail("No configuration backups exist yet."));
        }
        let first = backed_up[0].clone();
        let chosen = crate::native::ask::choose(
            rt,
            "Choose a configuration file to roll back:",
            &backed_up,
            Some(&first),
            true,
        )?;
        action = vec![chosen.unwrap_or(first)];
    }
    let (mut successes, mut fails) = (0usize, 0usize);
    for key in &action {
        let backups = rt.config().with_state(|s| s.list_config_backups(key));
        let Some(latest) = backups.first().cloned() else {
            warn(rt, &format!("No configuration backups found for '{key}'."));
            fails += 1;
            continue;
        };
        let name = latest
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !noask
            && !yes_no(
                rt,
                &format!(
                    "Restore '{key}' from backup '{name}'? The current file will itself be backed up first."
                ),
                "y",
                false,
                noask,
            )?
        {
            info(rt, &format!("Skipped rolling back '{key}'."));
            continue;
        }
        let (success, message) = rt
            .config()
            .with_state(|s| s.restore_config_backup(key, Some(&latest), 0));
        print_tuple(rt, &SuccessTuple { success, message }, TupleArgs::default());
        if success {
            successes += 1;
        } else {
            fails += 1;
        }
    }
    Ok(if fails > 0 && successes == 0 {
        SuccessTuple::fail(format!("Failed to roll back {fails} config key(s)."))
    } else if fails > 0 {
        SuccessTuple::ok(format!(
            "Rolled back {successes} config key(s); {fails} failed."
        ))
    } else if successes == 0 {
        SuccessTuple::fail("No configuration keys were rolled back.")
    } else {
        SuccessTuple::ok(format!("Rolled back {successes} config key(s)."))
    })
}
