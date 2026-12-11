//! The teams a member's plugins belong to: a plugin published over the API is recorded for the
//! member's writing team, and taken off their teams when deleted (the console's `claim_plugin`
//! and `release_plugin` in `meerschaum/api/dash/_plugins/_lifecycle.py`).

use meerschaum_core::access::{self as rules, TEAM_PLUGINS_ATTRIBUTE, Team};

use crate::access::Access;
use crate::error::ApiError;
use crate::state::AppState;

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

/// Whether `name` is already installed on disk in any configured `plugins_dirs` or
/// `<root>/team_plugins`. Returns `Err` on non-`NotFound` I/O errors so unreadable directories
/// fail closed.
fn installed_on_disk(state: &AppState, name: &str) -> Result<bool, String> {
    let unpacked = meerschaum_core::plugin_unpack::unpacked_plugins_dir(&state.config.root_dir);
    for dir in state
        .config
        .plugins_dirs
        .iter()
        .chain(std::iter::once(&unpacked))
    {
        for candidate in [
            dir.join(name),
            dir.join(format!("{name}.py")),
            dir.join(format!("{name}.rs")),
        ] {
            match std::fs::symlink_metadata(&candidate) {
                Ok(_) => return Ok(true),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(format!(
                        "Could not inspect plugin directory '{}': {e}",
                        dir.display()
                    ));
                }
            }
        }
    }
    Ok(false)
}

/// Add the plugin `name` to the `plugins` of `team` under the shared team-edit lock,
/// revalidating under that same lock that `team` still exists, `username` is still a member,
/// `team` is isolated with `plugins_write`, and claiming `name` does not violate foreign/shared
/// or installed-on-disk plugin rules (preventing a concurrent admin revocation or membership
/// removal between pre-check and commit from being silently undone).
pub(super) async fn claim_checked(
    state: &AppState,
    username: &str,
    team: &str,
    name: &str,
    is_new: bool,
) -> Result<(), String> {
    let _edit = super::super::teams::lock_edits().await;
    let teams = state
        .instance()
        .get_teams()
        .await
        .map_err(|e| e.to_string())?;
    let mut record: Option<Team> = None;
    let mut other_team_has_name = false;
    for current in teams {
        if rules::same_team(Some(&current.name), Some(team)) {
            record = Some(current);
        } else if current
            .granted_plugins()
            .iter()
            .any(|listed| listed == name)
        {
            other_team_has_name = true;
        }
    }
    let record = record.ok_or_else(|| format!("Team '{team}' does not exist."))?;
    if !record.is_isolated() || !record.may_write_plugins() {
        return Err(format!("Team '{team}' may not write plugins."));
    }
    if record.role_of(username).is_none() {
        return Err(format!(
            "User '{username}' is no longer a member of team '{team}'."
        ));
    }
    let mut plugins = record.granted_plugins();
    if plugins.iter().any(|listed| listed == name) {
        if is_new && other_team_has_name {
            return Err(format!(
                "Plugin '{name}' is already granted to another team."
            ));
        }
        return Ok(());
    }
    if other_team_has_name {
        return Err(format!(
            "Plugin '{name}' is already granted to another team."
        ));
    }
    if is_new && installed_on_disk(state, name)? {
        return Err(format!(
            "Plugin '{name}' is already installed on this server and is not granted to team \
             '{team}'."
        ));
    }
    plugins.push(name.to_string());
    store(state, record, &plugins).await
}

/// Check that registering or republishing `name` will not claim a foreign installed or
/// team-granted plugin into `writing_team(caller)`.
///
/// Authority is bound to `writing_team(caller)` (the destination team that would receive the
/// claim), never the union of all of the caller's teams:
/// - For a new registry row (`is_new == true`): refuse (`403`) if any other team lists `name`,
///   or if `name` is already installed on disk (`plugins_dirs` or `team_plugins`) and the
///   destination writing team does not already list `name`.
/// - For a republish by the existing owner (`is_new == false`): if the destination writing team
///   already lists `name`, `claim` is a no-op (`Ok`); otherwise refuse (`403`) if any other team
///   lists `name` so switching writing teams cannot spread a plugin grant across teams.
pub(super) async fn check_claim_allowed(
    state: &AppState,
    caller: &Access,
    name: &str,
    is_new: bool,
) -> Result<(), ApiError> {
    if caller.manages_every_plugin() || !caller.principal.is_isolated() {
        return Ok(());
    }
    let destination = writing_team(caller);
    let teams = state
        .instance()
        .get_teams()
        .await
        .map_err(|e| ApiError::exception("get_teams", e))?;
    let mut destination_has_name = false;
    let mut other_team_has_name = false;
    for team in &teams {
        if !team.granted_plugins().iter().any(|p| p == name) {
            continue;
        }
        if destination
            .as_deref()
            .is_some_and(|dest| rules::same_team(Some(&team.name), Some(dest)))
        {
            destination_has_name = true;
        } else {
            other_team_has_name = true;
        }
    }
    if !is_new && destination_has_name {
        return Ok(());
    }
    if other_team_has_name {
        return Err(ApiError::new(
            403,
            format!("Plugin '{name}' is already granted to another team."),
        ));
    }
    if destination_has_name || !is_new {
        return Ok(());
    }
    if installed_on_disk(state, name).map_err(|e| ApiError::new(500, e))? {
        return Err(ApiError::new(
            403,
            format!(
                "Plugin '{name}' is already installed on this server and is not granted to your \
                 team."
            ),
        ));
    }
    Ok(())
}

/// Guard holding the team-plugin edit lock across [`release_locked`] and the subsequent registry
/// deletion so concurrent edits cannot interleave and a failed delete can undo only this
/// deletion's grant removal against each team's current plugin list.
pub(super) struct ReleaseGuard {
    _lock: tokio::sync::OwnedMutexGuard<()>,
    released_teams: Vec<String>,
}

impl ReleaseGuard {
    /// The teams [`release_locked`] released the plugin from.
    pub(super) fn released_teams(&self) -> &[String] {
        &self.released_teams
    }

    /// Re-add `name` to each team that [`release_locked`] modified, preserving any other plugins
    /// on those teams. Returns `Err` listing any team whose grant could not be restored.
    pub(super) async fn restore(self, state: &AppState, name: &str) -> Result<(), String> {
        let mut errors = Vec::new();
        for team_name in self.released_teams.iter().rev() {
            match state.instance().get_team(team_name).await {
                Ok(Some(record)) => {
                    let mut plugins = record.granted_plugins();
                    if !plugins.iter().any(|listed| listed == name) {
                        plugins.push(name.to_string());
                        if let Err(e) = store(state, record, &plugins).await {
                            errors.push(format!("team '{team_name}': {e}"));
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => errors.push(format!("team '{team_name}': {e}")),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

/// Take the plugin `name` off the `plugins` of every isolated team of the caller that may write
/// plugins (read now), while holding the team-plugin edit lock until the returned [`ReleaseGuard`]
/// is dropped or rolled back via [`ReleaseGuard::restore`]. Administrators change no team.
pub(super) async fn release_locked(
    state: &AppState,
    caller: &Access,
    name: &str,
) -> Result<ReleaseGuard, String> {
    let lock = super::super::teams::lock_edits().await;
    if caller.manages_every_plugin() {
        return Ok(ReleaseGuard {
            _lock: lock,
            released_teams: Vec::new(),
        });
    }
    let mut released_teams: Vec<String> = Vec::new();
    for team in writing_teams(caller) {
        let current = match state.instance().get_team(&team.name).await {
            Ok(Some(current)) => current,
            Ok(None) => continue,
            Err(e) => {
                let guard = ReleaseGuard {
                    _lock: lock,
                    released_teams,
                };
                let rollback = guard.restore(state, name).await;
                return Err(format_release_error(&team.name, &e.to_string(), rollback));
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
            let guard = ReleaseGuard {
                _lock: lock,
                released_teams,
            };
            let rollback = guard.restore(state, name).await;
            return Err(format_release_error(&team.name, &e, rollback));
        }
        released_teams.push(team.name.clone());
    }
    Ok(ReleaseGuard {
        _lock: lock,
        released_teams,
    })
}

fn format_release_error(team: &str, err: &str, rollback: Result<(), String>) -> String {
    match rollback {
        Ok(()) => format!("team '{team}': {err}"),
        Err(rb) => format!("team '{team}': {err} (rollback also failed: {rb})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use meerschaum_connector::InstanceConnector;
    use meerschaum_connector_sql::SqlConnector;
    use meerschaum_connector_sql::uri::ConnectionSpec;
    use meerschaum_core::Value;
    use meerschaum_core::access::TeamRole;

    use crate::config::ServerConfig;

    #[tokio::test]
    async fn claim_checked_refuses_revoked_installed_plugin_and_removed_member() {
        let dir = tempfile::tempdir().unwrap();
        let plugins_dir = dir.path().join("plugins");
        std::fs::create_dir_all(&plugins_dir).unwrap();
        std::fs::write(plugins_dir.join("installed_only.py"), "VALUE = 1\n").unwrap();

        let mut cfg = ServerConfig::for_root("sql:main", dir.path());
        cfg.plugins_dirs = vec![plugins_dir];
        let db = dir.path().join("instance.sqlite");
        let spec =
            ConnectionSpec::from_uri(&format!("sqlite:///{}", db.display()), Some("main"), None)
                .unwrap();
        let instance: Arc<dyn InstanceConnector> =
            Arc::new(SqlConnector::connect("main", spec).await.unwrap());
        let mut lena = meerschaum_core::users::User::new("lena", Some("pw"));
        assert!(instance.register_user(&mut lena).await.success);
        let mut lab = Team::new("Lab");
        lab.add_member("lena", TeamRole::Member);
        lab.attributes.insert("isolated".into(), Value::Bool(true));
        lab.attributes
            .insert("plugins_write".into(), Value::Bool(true));
        assert!(instance.register_team(&mut lab).await.success);
        let state = AppState::builder(cfg, instance.clone()).build().unwrap();

        // 1. Sole grant to an installed plugin was revoked before claim_checked acquired lock.
        let err = claim_checked(&state, "lena", "Lab", "installed_only", true)
            .await
            .expect_err("must refuse re-granting an installed plugin whose grant was revoked");
        assert!(err.contains("already installed"), "{err}");
        assert!(
            instance
                .get_team("Lab")
                .await
                .unwrap()
                .unwrap()
                .granted_plugins()
                .is_empty()
        );

        // 2. Publisher was removed from Lab before claim_checked acquired lock.
        let err = claim_checked(&state, "former_member", "Lab", "brand_new", true)
            .await
            .expect_err("must refuse claiming into a team the caller no longer belongs to");
        assert!(err.contains("no longer a member"), "{err}");
        assert!(
            instance
                .get_team("Lab")
                .await
                .unwrap()
                .unwrap()
                .granted_plugins()
                .is_empty()
        );

        // 3. Unreadable plugins directory fails closed instead of treating the name as absent.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let locked_dir = state.config.plugins_dirs[0].clone();
            std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o000)).unwrap();
            // Skip only if running as root (CAP_DAC_OVERRIDE bypasses 0o000).
            if std::fs::symlink_metadata(locked_dir.join("unreadable_probe.py"))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied)
            {
                let err = claim_checked(&state, "lena", "Lab", "unreadable_probe", true)
                    .await
                    .expect_err("unreadable plugin directory must fail closed");
                assert!(err.contains("Could not inspect"), "{err}");
            }
            std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        // 4. Current member claiming a fresh unregistered/uninstalled plugin succeeds.
        claim_checked(&state, "lena", "Lab", "brand_new", true)
            .await
            .unwrap();
        assert_eq!(
            instance
                .get_team("Lab")
                .await
                .unwrap()
                .unwrap()
                .granted_plugins(),
            vec!["brand_new"]
        );
    }

    #[tokio::test]
    async fn team_register_waits_for_pending_edit_lock() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = ServerConfig::for_root("sql:main", dir.path());
        cfg.no_auth = true;
        let db = dir.path().join("instance.sqlite");
        let spec =
            ConnectionSpec::from_uri(&format!("sqlite:///{}", db.display()), Some("main"), None)
                .unwrap();
        let instance: Arc<dyn InstanceConnector> =
            Arc::new(SqlConnector::connect("main", spec).await.unwrap());
        let state = AppState::builder(cfg, instance.clone()).build().unwrap();
        let app = crate::app(state);

        let guard = super::super::super::teams::lock_edits().await;
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_flag = done.clone();
        let handle = tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri("/teams/Recreated/register")
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            done_flag.store(true, std::sync::atomic::Ordering::SeqCst);
            resp.status()
        });

        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert!(
            !done.load(std::sync::atomic::Ordering::SeqCst),
            "POST /teams/{{name}}/register must block while lock_edits() is held"
        );
        assert!(instance.get_team("Recreated").await.unwrap().is_none());

        drop(guard);
        let status = handle.await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert!(instance.get_team("Recreated").await.unwrap().is_some());
    }
}
