//! What the server's plugin runs share, whoever asks for them: a team terminal's install request
//! (`webterm::plugin_requests`, ADR 0015) and the console's plugin actions
//! (`POST /execute/plugins/{name}`). The rule refusal, the console's run record, the environment
//! of a run that reads this server's repository, and whether the host's plugins directories hold
//! a plugin.

use std::path::PathBuf;

use meerschaum_core::plugin_unpack;
use meerschaum_core::{Map, Value};

use crate::AppState;
use crate::auth;

/// Why a member may not manage plugins (the console's `MANAGE_REFUSAL`).
pub const MANAGE_REFUSAL: &str = "Only administrators and team plugin managers can manage plugins.";

/// A plugin action the console offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PluginAction {
    Install,
    Reinstall,
    Update,
    Uninstall,
    Build,
}

impl PluginAction {
    /// The action of its console name.
    pub(crate) fn parse(text: &str) -> Option<PluginAction> {
        Some(match text {
            "install" => PluginAction::Install,
            "reinstall" => PluginAction::Reinstall,
            "update" => PluginAction::Update,
            "uninstall" => PluginAction::Uninstall,
            "build" => PluginAction::Build,
            _ => return None,
        })
    }

    /// Its console name (the run record's `action`).
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            PluginAction::Install => "install",
            PluginAction::Reinstall => "reinstall",
            PluginAction::Update => "update",
            PluginAction::Uninstall => "uninstall",
            PluginAction::Build => "build",
        }
    }
}

/// The console's `mrsm_execution` record of a plugin run (`origin: console_plugins`), which the
/// console's runs table and `plugin_run_record` read. `unpack` marks an unpack install
/// ([`plugin_unpack`]): it depends on the member's teams, not on the action.
pub(crate) fn console_run_record(
    owner: &str,
    plugin: &str,
    action: PluginAction,
    unpack: bool,
) -> Map {
    let mut record: Map = [
        ("kind", Value::Str("temporary_execution".into())),
        ("origin", Value::Str("console_plugins".into())),
        ("owner", Value::Str(owner.into())),
        ("run_id", Value::Str(uuid::Uuid::new_v4().to_string())),
        ("plugin", Value::Str(plugin.into())),
        ("action", Value::Str(action.as_str().into())),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect();
    if unpack {
        record.insert("unpack".into(), Value::Bool(true));
    }
    record
}

/// The environment of `username`'s unpack install of `name`: [`plugin_unpack::ENV_VAR`] and
/// this server's repository ([`repository_env`]) with a [`plugin_unpack::TOKEN_MINUTES`] bearer.
pub(crate) async fn unpack_env(
    state: &AppState,
    username: &str,
    name: &str,
) -> Result<Vec<(String, String)>, String> {
    Ok(vec![
        (plugin_unpack::ENV_VAR.to_string(), name.to_string()),
        repository_env(state, username, plugin_unpack::TOKEN_MINUTES).await?,
    ])
}

/// [`plugin_unpack::REPOSITORY_VAR`]: this server's internal URL and, unless `--no-auth`, a
/// bearer of `username` that may only read plugins, for `minutes`.
pub(crate) async fn repository_env(
    state: &AppState,
    username: &str,
    minutes: i64,
) -> Result<(String, String), String> {
    let url = crate::tls::internal_url(&state.config);
    let repository = if state.config.no_auth {
        serde_json::json!({ "uri": url })
    } else {
        serde_json::json!({ "uri": url, "api_key": bearer(state, username, minutes).await? })
    };
    Ok((
        plugin_unpack::REPOSITORY_VAR.to_string(),
        repository.to_string(),
    ))
}

/// A bearer of `username` that may only read plugins, for `minutes`.
async fn bearer(state: &AppState, username: &str, minutes: i64) -> Result<String, String> {
    let failed = || "Could not authorize the install.".to_string();
    let Some(auth::Principal::User(user)) = auth::load_user(state, username)
        .await
        .map_err(|_| failed())?
    else {
        return Err(failed());
    };
    let credential = auth::user_credential(state, &user)
        .await
        .map_err(|_| failed())?
        .ok_or_else(failed)?;
    let expires = chrono::Utc::now() + chrono::Duration::minutes(minutes);
    let claims: Map = [
        ("sub", Value::Str(username.into())),
        (
            "scopes",
            Value::List(vec![Value::Str("plugins:read".into())]),
        ),
        ("type", Value::Null),
        ("exp", Value::Int(expires.timestamp())),
        (auth::PRINCIPAL_CLAIM, Value::Str("user".into())),
        (auth::CREDENTIAL_CLAIM, Value::Str(credential)),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect();
    Ok(auth::jwt_encode(&claims, state.secret()))
}

/// Whether one of the host's `plugins_dirs` holds plugin `name` (a package `<name>`, a module
/// `<name>.py` or a native plugin `<name>.rs`), as an entry of any kind: a link counts as itself
/// and is never followed, so a dangling or hostile link still claims the name. `Err` is an entry
/// that could not be read.
pub(crate) fn installed_on_host(plugins_dirs: &[PathBuf], name: &str) -> std::io::Result<bool> {
    for dir in plugins_dirs {
        for entry in [name.to_string(), format!("{name}.py"), format!("{name}.rs")] {
            match std::fs::symlink_metadata(dir.join(entry)) {
                Ok(_) => return Ok(true),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(false)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_plugin_on_the_host_is_any_entry_of_its_name_links_unfollowed() {
        let dir = tempfile::tempdir().unwrap();
        let dirs = [dir.path().to_path_buf()];
        assert!(!installed_on_host(&dirs, "gauge").unwrap());
        for entry in ["gauge", "gauge.py", "gauge.rs"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(entry), "").unwrap();
            assert!(installed_on_host(&[dir.path().to_path_buf()], "gauge").unwrap());
        }
        // A dangling link still claims the name.
        std::os::unix::fs::symlink(dir.path().join("missing"), dir.path().join("gauge.py"))
            .unwrap();
        assert!(installed_on_host(&dirs, "gauge").unwrap());
        assert!(!installed_on_host(&dirs, "meter").unwrap());
    }
}
