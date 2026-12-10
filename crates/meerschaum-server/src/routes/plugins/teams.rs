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

/// Take the plugin `name` off the `plugins` of every isolated team of the caller that may write
/// plugins (read now), so a later plugin of that name is not granted to it. Administrators change
/// no team. The error names the team still listing it.
pub(super) async fn release(state: &AppState, caller: &Access, name: &str) -> Result<(), String> {
    if caller.manages_every_plugin() {
        return Ok(());
    }
    let _edit = EDITS.lock().await;
    for team in writing_teams(caller) {
        let current = match state.instance().get_team(&team.name).await {
            Ok(Some(current)) => current,
            Ok(None) => continue,
            Err(e) => return Err(format!("team '{}': {e}", team.name)),
        };
        let plugins = current.granted_plugins();
        if !current.is_isolated()
            || !current.may_write_plugins()
            || !plugins.iter().any(|listed| listed == name)
        {
            continue;
        }
        let kept: Vec<String> = plugins.into_iter().filter(|p| p != name).collect();
        store(state, current, &kept)
            .await
            .map_err(|e| format!("team '{}': {e}", team.name))?;
    }
    Ok(())
}
