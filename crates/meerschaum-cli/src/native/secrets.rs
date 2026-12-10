//! Local CLI management of an isolated team's named credentials over its API.
use std::io::{IsTerminal, Read};

use super::{
    ask::{Ask, ask},
    flag, instance_keys, session, string, words,
};
use crate::{builtin::ActionResult, dispatch::Runtime, value::ArgsMap};
use meerschaum_connector_api::{APIConnector, client::SecretOperation};
use meerschaum_core::{
    SuccessTuple,
    team_secrets::{MAX_VALUE_BYTES, valid_name},
};

fn read_value(file: Option<String>, rt: &mut Runtime<'_>, noask: bool) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    if let Some(file) = file {
        let reader: Box<dyn Read> = if file == "-" {
            Box::new(std::io::stdin())
        } else {
            Box::new(std::fs::File::open(file).map_err(|_| "Could not open the credential file.")?)
        };
        reader
            .take(MAX_VALUE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "Could not read the credential input.")?;
    } else if !noask && std::io::stdin().is_terminal() {
        bytes = ask(rt, "Secret value:", &Ask::new().password())
            .map_err(|_| "Input cancelled.")?
            .into_bytes();
    } else {
        return Err("Supply --file PATH or --file - for standard input.".into());
    }
    if bytes.len() > MAX_VALUE_BYTES {
        return Err("Credential exceeds 64 KiB.".into());
    }
    Ok(bytes)
}

pub(super) fn run(kind: &str, args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let keys = instance_keys(args, rt);
    let Some(label) = keys.strip_prefix("api:") else {
        return Ok(SuccessTuple::fail(
            "Select the remote API with -i api:LABEL.",
        ));
    };
    let parts = words(args, "action");
    let list = kind == "_show_secrets";
    if parts.len() != if list { 1 } else { 2 } || !list && !valid_name(&parts[1]) {
        return Ok(SuccessTuple::fail(
            "Specify TEAM for listing, or TEAM NAME to save or delete.",
        ));
    }
    let api = match APIConnector::from_config(rt.config(), label) {
        Ok(api) => api,
        Err(_) => {
            return Ok(SuccessTuple::fail(
                "Could not load the selected API connector.",
            ));
        }
    };
    let operation = match kind {
        "_show_secrets" => SecretOperation::List,
        "_delete_secrets" => SecretOperation::Remove(parts[1].clone()),
        _ => match read_value(string(args, "file"), rt, flag(args, "noask")) {
            Ok(value) => SecretOperation::Save(parts[1].clone(), value),
            Err(reason) => return Ok(SuccessTuple::fail(reason)),
        },
    };
    match session(rt).block_on(api.manage_team_secret(&parts[0], operation)) {
        Ok(names) => {
            for name in names {
                rt.print(&format!("{name}\n"));
            }
            Ok(SuccessTuple::ok(match kind {
                "_show_secrets" => "Listed team credential names.",
                "_delete_secrets" => "Credential removed.",
                _ => "Credential saved.",
            }))
        }
        Err(reason) => Ok(SuccessTuple::fail(reason)),
    }
}
