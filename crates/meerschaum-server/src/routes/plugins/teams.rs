//! The teams a member's plugins belong to: a plugin published over the API is recorded for the
//! member's writing team, and taken off their teams when deleted (the console's `claim_plugin`
//! and `release_plugin` in `meerschaum/api/dash/_plugins/_lifecycle.py`).

use meerschaum_core::access::{self as rules, TEAM_PLUGINS_ATTRIBUTE, Team};

use crate::access::Access;
use crate::error::ApiError;
use crate::state::AppState;

/// One change of a team's `plugins` at a time on this server (each is a read, then a write).
static EDITS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `403` for a walled-off caller whose teams may not write plugins: the repository would hide
/// the plugin from its own author. Administrators and the open side publish as before.
pub(super) fn check_may_write(caller: &Access) -> Result<(), ApiError> {
    if caller.manages_every_plugin()
        || !caller.principal.is_isolated()
        || rules::can_write_plugins(&caller.principal)
    {
        return Ok(());
    }
    Err(ApiError::new(
        403,
        "None of your teams may write plugins (`plugins_write`). An administrator can turn it \
         on for your team.",
    ))
}

/// The caller's isolated teams that may write plugins, their primary team first (an open team's
/// `plugins` gates nothing, so it is never changed).
fn writing_teams(caller: &Access) -> Vec<&Team> {
    let mut teams: Vec<&Team> = caller
        .team_records
        .iter()
        .filter(|team| team.is_isolated() && team.may_write_plugins())
        .collect();
    teams.sort_by_key(|team| !rules::same_team(Some(&team.name), Some(&caller.primary_team)));
    teams
}

/// The team a walled-off caller's new plugins are recorded for: their primary team if it may
/// write plugins, else the first of their teams that may (`None` for administrators, for the open
/// side, who see every plugin, and for a caller none of whose teams may).
pub(crate) fn writing_team(caller: &Access) -> Option<String> {
    if caller.manages_every_plugin() || !caller.principal.is_isolated() {
        return None;
    }
    writing_teams(caller).first().map(|team| team.name.clone())
}

/// Store `team` with `plugins` as its `plugins` list.
async fn store(state: &AppState, mut team: Team, plugins: &[String]) -> Result<(), String> {
    team.set_names(TEAM_PLUGINS_ATTRIBUTE, plugins);
    let res = state.instance().edit_team(&team).await;
    if !res.success {
        return Err(res.message);
    }
    super::super::teams::forget(state);
    Ok(())
}

/// Add the plugin `name` to the `plugins` of `team` (read now; nothing changes when it is
/// listed already).
pub(crate) async fn claim(state: &AppState, team: &str, name: &str) -> Result<(), String> {
    let _edit = EDITS.lock().await;
    let record = state
        .instance()
        .get_team(team)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Team '{team}' does not exist."))?;
    let mut plugins = record.granted_plugins();
    if plugins.iter().any(|listed| listed == name) {
        return Ok(());
    }
    plugins.push(name.to_string());
    store(state, record, &plugins).await
}

/// Check that `name` is not a foreign installed or team-granted plugin before an isolated member
/// registers and claims a free name in the repository.
pub(super) async fn check_not_foreign(
    state: &AppState,
    caller: &Access,
    name: &str,
) -> Result<(), ApiError> {
    if caller.manages_every_plugin() || !caller.principal.is_isolated() {
        return Ok(());
    }
    if caller.principal.grants.plugins.contains(name) {
        return Ok(());
    }
    let unpacked = meerschaum_core::plugin_unpack::unpacked_plugins_dir(&state.config.root_dir);
    let installed = state
        .config
        .plugins_dirs
        .iter()
        .chain(std::iter::once(&unpacked))
        .any(|dir| {
            std::fs::symlink_metadata(dir.join(name)).is_ok()
                || std::fs::symlink_metadata(dir.join(format!("{name}.py"))).is_ok()
                || std::fs::symlink_metadata(dir.join(format!("{name}.rs"))).is_ok()
        });
    if installed {
        return Err(ApiError::new(
            403,
            format!(
                "Plugin '{name}' is already installed on this server and belongs to another team."
            ),
        ));
    }
    let teams = state
        .instance()
        .get_teams()
        .await
        .map_err(|e| ApiError::exception("get_teams", e))?;
    if teams
        .iter()
        .any(|team| team.granted_plugins().iter().any(|p| p == name))
    {
        return Err(ApiError::new(
            403,
            format!("Plugin '{name}' is already granted to another team."),
        ));
    }
    Ok(())
}

/// Undo a completed [`release`] (best-effort rollback when deleting the registry row fails).
pub(super) async fn restore_released(state: &AppState, previous: &[(String, Vec<String>)]) {
    if previous.is_empty() {
        return;
    }
    let _edit = EDITS.lock().await;
    for (team_name, plugins) in previous.iter().rev() {
        if let Ok(Some(record)) = state.instance().get_team(team_name).await {
            let _ = store(state, record, plugins).await;
        }
    }
}

/// Take the plugin `name` off the `plugins` of every isolated team of the caller that may write
/// plugins (read now), so a later plugin of that name is not granted to it. Administrators change
/// no team. If any team edit fails after earlier edits succeeded, the earlier edits are rolled
/// back before returning the error. Returns the prior plugin lists of every modified team so the
/// caller can roll back if a subsequent deletion step fails.
pub(super) async fn release(
    state: &AppState,
    caller: &Access,
    name: &str,
) -> Result<Vec<(String, Vec<String>)>, String> {
    if caller.manages_every_plugin() {
        return Ok(Vec::new());
    }
    let _edit = EDITS.lock().await;
    let mut modified: Vec<(String, Vec<String>)> = Vec::new();
    for team in writing_teams(caller) {
        let current = match state.instance().get_team(&team.name).await {
            Ok(Some(current)) => current,
            Ok(None) => continue,
            Err(e) => {
                rollback_locked(state, &modified).await;
                return Err(format!("team '{}': {e}", team.name));
            }
        };
        let plugins = current.granted_plugins();
        if !current.is_isolated()
            || !current.may_write_plugins()
            || !plugins.iter().any(|listed| listed == name)
        {
            continue;
        }
        let kept: Vec<String> = plugins
            .iter()
            .filter(|p| p.as_str() != name)
            .cloned()
            .collect();
        if let Err(e) = store(state, current, &kept).await {
            rollback_locked(state, &modified).await;
            return Err(format!("team '{}': {e}", team.name));
        }
        modified.push((team.name.clone(), plugins));
    }
    Ok(modified)
}

async fn rollback_locked(state: &AppState, modified: &[(String, Vec<String>)]) {
    for (team_name, plugins) in modified.iter().rev() {
        if let Ok(Some(record)) = state.instance().get_team(team_name).await {
            let _ = store(state, record, plugins).await;
        }
    }
}
