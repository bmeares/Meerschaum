//! Resolve credentials, effective permissions and the acting team for a request.

use super::Access;
use super::rules::{self, EVERYONE, Role, TeamRole};
use crate::auth::{self, Principal as AuthPrincipal, Scopes};
use crate::error::ApiError;
use crate::state::AppState;
use axum::http::HeaderMap;
use meerschaum_connector::InstanceConnector;
use meerschaum_core::Map;
use meerschaum_core::users::User;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long the identity behind a credential (type, attributes, teams) is reused.
pub const IDENTITY_TTL: Duration = Duration::from_secs(5);

/// Who a credential belongs to, as read from the instance.
#[derive(Debug, Clone)]
pub(super) struct Identity {
    username: String,
    user_type: Option<String>,
    attributes: Option<Map>,
    teams: Vec<(String, TeamRole)>,
    /// The records of the teams the user is in (their attributes carry the team's grants).
    records: Vec<rules::Team>,
}

/// The server's default role (`api:permissions:default_role`, as [`crate::config`] resolved it).
pub fn default_role(state: &AppState) -> Role {
    Role::parse(&state.config.default_role).unwrap_or(rules::DEFAULT_ROLE)
}

/// The scopes a credential grants, as a list: a JWT's `scopes` string claim (an instance quirk)
/// holds the permissions it contains; a legacy spelling ([`rules::LEGACY_SPELLINGS`]) also grants the
/// current one.
pub(crate) fn granted_list(granted: &Scopes) -> Vec<String> {
    let out = match granted {
        Scopes::List(l) => l.clone(),
        Scopes::Str(s) => {
            let mut out: Vec<String> = rules::ALL_PERMISSIONS
                .iter()
                .filter(|p| s.contains(**p))
                .map(|p| p.to_string())
                .collect();
            if s.contains('*') {
                out.push(rules::ALL_SCOPE.into());
            }
            out
        }
    };
    rules::credential_scopes(&out)
}

/// `effective ∩ granted`: what a credential may do for its owner ([`rules::token_permissions`]:
/// lists written before 5.0 keep what they allowed). `*` on either side keeps the other side
/// whole: a `*` credential holds its owner's permissions (a plugin's own scopes included), and
/// an owner with `*` among their permissions lends a credential every scope it lists.
pub fn intersect(effective: &rules::Permissions, granted: &Scopes) -> rules::Permissions {
    rules::credential_permissions(effective, &granted_list(granted))
}

/// A user's effective permissions ([`rules::user_permissions`]), with `*` added for an
/// administrator and kept when a user's own permissions list it: they pass the checks of
/// plugins' own scopes too (as in v4), and their credentials keep every scope they list.
pub fn user_permissions(
    user_type: Option<&str>,
    attributes: Option<&Map>,
    default_role: Role,
) -> rules::Permissions {
    rules::credential_owner_permissions(user_type, attributes, default_role)
}

/// The teams of `username` on `conn` with their roles (Everyone included).
pub async fn user_teams(
    conn: &Arc<dyn InstanceConnector>,
    username: &str,
) -> Result<Vec<(String, TeamRole)>, meerschaum_connector::ConnectorError> {
    let mut teams = conn.get_user_teams(username).await?;
    if !teams.iter().any(|(t, _)| rules::is_everyone(Some(t))) {
        teams.insert(0, (EVERYONE.to_string(), TeamRole::Member));
    }
    Ok(teams)
}

fn identity_unavailable(e: impl std::fmt::Display) -> ApiError {
    auth::scopes_unavailable(e)
}

/// Read the identity of a user (type, attributes, teams), with the cache (`fresh`: read it from
/// the instance, and keep it for the next requests).
async fn user_identity(
    state: &AppState,
    username: &str,
    fresh: bool,
) -> Result<Identity, ApiError> {
    let key = format!("user:{username}");
    if !fresh && let Some(identity) = cached_identity(state, &key) {
        return Ok(identity);
    }
    let conn = state.instance();
    let mut user = User::new(username, None);
    user.instance_keys = Some(conn.connector_keys());
    let user_type = conn
        .get_user_type(&user)
        .await
        .map_err(identity_unavailable)?;
    let attributes = conn
        .get_user_attributes(&user)
        .await
        .map_err(identity_unavailable)?;
    // One read of the teams: the user's roles in them, and the records of their own teams.
    let all_teams = conn.get_teams().await.map_err(identity_unavailable)?;
    let mut teams: Vec<(String, TeamRole)> = all_teams
        .iter()
        .filter_map(|t| t.role_of(username).map(|role| (t.name.clone(), role)))
        .collect();
    if !teams.iter().any(|(t, _)| rules::is_everyone(Some(t))) {
        teams.insert(0, (EVERYONE.to_string(), TeamRole::Member));
    }
    let records = all_teams
        .into_iter()
        .filter(|t| !t.is_everyone() && t.role_of(username).is_some())
        .collect();
    let identity = Identity {
        username: username.to_string(),
        user_type,
        attributes,
        teams,
        records,
    };
    store_identity(state, key, identity.clone());
    Ok(identity)
}

fn cached_identity(state: &AppState, key: &str) -> Option<Identity> {
    let cache = state
        .access_cache()
        .identities
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache
        .get(key)
        .filter(|(at, _)| at.elapsed() < IDENTITY_TTL)
        .map(|(_, identity)| identity.clone())
}

fn store_identity(state: &AppState, key: String, identity: Identity) {
    let mut cache = state
        .access_cache()
        .identities
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if cache.len() > 4096 {
        cache.retain(|_, (at, _)| at.elapsed() < IDENTITY_TTL);
    }
    cache.insert(key, (Instant::now(), identity));
}

/// The identity a token acts as: its owner's (`None` for an unowned token). A token whose owner
/// no longer exists is refused.
async fn token_identity(
    state: &AppState,
    token: &meerschaum_connector::TokenModel,
    fresh: bool,
) -> Result<Option<Identity>, ApiError> {
    let Some(user_id) = token.user_id.clone().filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let username = state
        .instance()
        .get_username(&user_id)
        .await
        .map_err(identity_unavailable)?
        .map(|v| v.py_str());
    let Some(username) = username else {
        return Err(ApiError::unauthorized(
            "Invalid or revoked token.",
            Some("Bearer"),
        ));
    };
    user_identity(state, &username, fresh).await.map(Some)
}

/// The access of a principal whose credential grants `granted`, from an identity read at most
/// [`IDENTITY_TTL`] ago.
pub async fn access_of(
    state: &AppState,
    principal: AuthPrincipal,
    granted: &Scopes,
) -> Result<Access, ApiError> {
    access_of_with(state, principal, granted, false).await
}

/// [`access_of`] from an identity read now (`503` when it cannot be read): what a login, a new
/// credential and running actions are decided on.
pub async fn access_of_fresh(
    state: &AppState,
    principal: AuthPrincipal,
    granted: &Scopes,
) -> Result<Access, ApiError> {
    access_of_with(state, principal, granted, true).await
}

async fn access_of_with(
    state: &AppState,
    principal: AuthPrincipal,
    granted: &Scopes,
    fresh: bool,
) -> Result<Access, ApiError> {
    if let AuthPrincipal::Execution(identity) = &principal {
        let identity = if fresh {
            Box::pin(crate::executor::callbacks::load_identity(
                state,
                identity.grant.id,
                identity.grant.launch_id,
            ))
            .await?
        } else {
            (**identity).clone()
        };
        return Ok(crate::executor::callbacks::access(&identity, granted));
    }
    let identity = match &principal {
        AuthPrincipal::User(user) => Some(user_identity(state, &user.username, fresh).await?),
        AuthPrincipal::Token(token) => token_identity(state, token, fresh).await?,
        AuthPrincipal::Execution(_) => unreachable!("Execution principals resolved above"),
    };
    let (username, is_admin, permissions, teams, attributes, records) = match identity {
        Some(identity) => {
            let mut effective = user_permissions(
                identity.user_type.as_deref(),
                identity.attributes.as_ref(),
                default_role(state),
            );
            // What their teams add to their role (a team's `plugins_write`: the plugin
            // scopes), before the credential's own scopes narrow it.
            let primary = rules::primary_team(identity.attributes.as_ref(), &identity.teams);
            let team_grants =
                rules::TeamGrants::of(&identity.teams, &identity.records, Some(&primary));
            effective.extend(
                rules::team_granted_permissions(&team_grants)
                    .iter()
                    .map(|p| p.to_string()),
            );
            (
                identity.username,
                rules::is_admin_type(identity.user_type.as_deref()),
                intersect(&effective, granted),
                identity.teams,
                identity.attributes,
                identity.records,
            )
        }
        // An unowned token (made locally): its own scopes (`*` kept: every scope, a plugin's
        // too), in Everyone only.
        None => {
            let list = granted_list(granted);
            let mut permissions = rules::scopes_to_permissions(&list);
            if list.iter().any(|s| s.trim() == rules::ALL_SCOPE) {
                permissions.insert(rules::ALL_SCOPE.to_string());
            }
            (
                String::new(),
                false,
                permissions,
                vec![(EVERYONE.to_string(), TeamRole::Member)],
                None,
                Vec::new(),
            )
        }
    };
    let primary_team = rules::primary_team(attributes.as_ref(), &teams);
    let grants = rules::TeamGrants::of(&teams, &records, Some(&primary_team));
    let mut access = Access {
        auth: Some(principal),
        credential: None,
        principal: rules::Principal {
            username,
            is_admin,
            permissions,
            teams,
            grants: rules::TeamGrants::default(),
            team_boundary: None,
        },
        primary_team,
        attributes,
        no_auth: false,
        team_records: records,
        api_execution: state.actions.api_execution(),
    };
    access.apply_grants(grants);
    Ok(access)
}

/// Resolve the access of a request (`401` without valid credentials, `503` when they cannot be
/// read). Under `--no-auth`: [`Access::everything`].
pub async fn resolve(state: &AppState, headers: &HeaderMap) -> Result<Access, ApiError> {
    if let Some(access) = crate::executor::callbacks::current(headers) {
        return Ok(access);
    }
    if state.config.no_auth {
        return Ok(Access::everything());
    }
    let principal = auth::load_user_or_token(state, headers).await?;
    let granted = auth::granted_scopes(state, headers, &principal).await?;
    let mut access = access_of(state, principal, &granted).await?;
    if matches!(access.auth, Some(AuthPrincipal::User(_))) {
        access.credential = auth::bound_credential(state, headers);
    }
    if !matches!(access.auth, Some(AuthPrincipal::Execution(_)))
        && let Some(key) = scope_key(headers)
    {
        let mut scopes = state
            .access_cache()
            .scopes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if scopes.len() > 4096 {
            scopes.retain(|_, (at, _)| at.elapsed() < IDENTITY_TTL);
        }
        scopes.insert(key, (Instant::now(), access.clone()));
    }
    Ok(access)
}

fn scope_key(headers: &HeaderMap) -> Option<[u8; 32]> {
    use sha2::Digest;
    let value = headers.get(axum::http::header::AUTHORIZATION)?;
    Some(sha2::Sha256::digest(value.as_bytes()).into())
}

/// Whose teams decide the instance of a request, before its handler authorizes it: the access
/// resolved for the request's credential at most [`IDENTITY_TTL`] ago, else resolved now (once
/// per credential and window, so a handler's own check is not doubled on every request). `None`
/// without credentials, with invalid ones (the handler answers that) and under `--no-auth`.
///
/// This only chooses and refuses instances ([`crate::routes::Ctx::instance_keys`]); every
/// handler still authorizes the request itself.
pub async fn instance_scope(state: &AppState, headers: &HeaderMap) -> Option<Access> {
    if let Some(access) = crate::executor::callbacks::current(headers) {
        return Some(access);
    }
    if state.config.no_auth {
        return None;
    }
    let key = scope_key(headers)?;
    let cached = state
        .access_cache()
        .scopes
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .filter(|(at, _)| at.elapsed() < IDENTITY_TTL)
        .map(|(_, access)| access.clone());
    match cached {
        Some(access) => Some(access),
        None => resolve(state, headers).await.ok(),
    }
}

/// The isolated team `access` acts for when Python code runs on its behalf (5.1), for an object
/// of `object_team` (a pipe's or a job's team; `None`: no object): see [`Access::acting_team`].
pub fn acting_for(
    state: &AppState,
    access: &Access,
    object_team: Option<&str>,
) -> Option<Arc<meerschaum_connector::acting_team::ActingTeam>> {
    let team = access.acting_team(object_team)?;
    Some(Arc::new(meerschaum_connector::acting_team::ActingTeam::of(
        &team,
        &state.connectors(),
    )))
}

/// Run every request of a caller who acts for an isolated team inside that team's scope
/// ([`meerschaum_connector::acting_team`]), so the Python code it starts runs in the team's own
/// workers (5.1). Other requests run as before.
pub async fn acting_team_layer(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let caller = instance_scope(&state, req.headers()).await.map(Arc::new);
    let acting = caller
        .as_ref()
        .and_then(|access| acting_for(&state, access, None));
    crate::executor::context::scope(
        caller,
        meerschaum_connector::acting_team::scope(acting, next.run(req)),
    )
    .await
}

/// Why a request may not reach the Python API host (5.1): the host's `meerschaum` package
/// predates the lookup check for isolated teams ([`crate::proxy::HostProxy::guards_teams`]), an
/// isolated team is recorded, and the request may act for one: a bearer credential of a caller
/// who acts for an isolated team, or a console session (the server cannot tell whose it is
/// without the host). Such a host would serve those requests without the check, so they are
/// refused (`503`) with the cause and the fix. `None`: forward as before (an up-to-date host, no
/// isolated team, an anonymous request, or a caller who does not act for an isolated team).
pub async fn outdated_host_refusal(
    state: &AppState,
    headers: &HeaderMap,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse;
    let host = state.host.as_ref()?;
    if !meerschaum_core::team_scope::isolated_teams_recorded(&state.config.root_dir) {
        return None;
    }
    // A host that does not answer is refused too: whether it would check is unknown.
    if host.guards_teams(state.secret()).await == Some(true) {
        return None;
    }
    let bearer = headers.contains_key(axum::http::header::AUTHORIZATION);
    let session = headers
        .get_all(axum::http::header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|cookie| {
            cookie
                .split(';')
                .any(|pair| pair.split('=').next().map(str::trim) == Some("mrsm-session-id"))
        });
    let acts_for_team = if bearer {
        match instance_scope(state, headers).await {
            Some(access) => acting_for(state, &access, None).is_some(),
            // Invalid credentials: the host answers them as it always did (no team).
            None => false,
        }
    } else {
        false
    };
    if !(acts_for_team || session) {
        return None;
    }
    Some(
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "The API host's Python package `meerschaum` predates the lookup check for isolated \
                 teams, so plugin routes and pages are not served to requests that may act for \
                 one. Install `meerschaum>={}` in the API server's Python environment (or set \
                 MRSM_PYTHON to an interpreter that has it) and restart the server.",
                meerschaum_core::python_guard::expected_version()
            ),
        )
            .into_response(),
    )
}

/// Resolve the access of a request and require `scopes` (see [`Access::require`]).
pub async fn require(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
) -> Result<Access, ApiError> {
    require_with_aliases(state, headers, scopes, &[]).await
}

/// Resolve a request's current identity without the identity cache, then require its scopes.
pub async fn require_fresh(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
) -> Result<Access, ApiError> {
    let mut caller = if state.config.no_auth {
        Access::everything()
    } else {
        let principal = auth::load_user_or_token_fresh(state, headers).await?;
        match principal {
            AuthPrincipal::Execution(identity) => {
                // The fresh loader just completed live grant/origin/team validation. Its
                // remaining projection must not await or reuse request-local cached access.
                // Re-decode here so a bearer expiring during that load is still refused.
                let granted = auth::bearer_scopes(state, headers)?;
                crate::executor::callbacks::access(&identity, &granted)
            }
            principal => {
                let granted = auth::granted_scopes(state, headers, &principal).await?;
                access_of_fresh(state, principal, &granted).await?
            }
        }
    };
    if matches!(caller.auth, Some(AuthPrincipal::User(_))) {
        caller.credential = auth::bound_credential(state, headers);
    }
    caller.require(scopes, &[])?;
    Ok(caller)
}

/// [`require`] with legacy spellings.
pub async fn require_with_aliases(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
    aliases: &[(&str, &str)],
) -> Result<Access, ApiError> {
    let access = resolve(state, headers).await?;
    access.require(scopes, aliases)?;
    Ok(access)
}

/// Resolve supplied credentials; the legacy SDK's `Bearer None` means anonymous.
/// All other invalid credentials are refused, including on public routes.
pub async fn resolve_optional(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<Access>, ApiError> {
    if state.config.no_auth {
        return Ok(Some(Access::everything()));
    }
    if headers
        .get(axum::http::header::AUTHORIZATION)
        .is_none_or(|value| value.as_bytes() == b"Bearer None")
    {
        return Ok(None);
    }
    resolve(state, headers).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_are_capped_by_their_owners_permissions() {
        let editor = Role::Editor.permissions();
        let all = Scopes::List(vec!["*".into()]);
        assert_eq!(intersect(&editor, &all), editor);
        let narrow = Scopes::List(vec!["pipes:read".into(), "actions:execute".into()]);
        assert_eq!(
            intersect(&editor, &narrow).into_iter().collect::<Vec<_>>(),
            vec!["pipes:read".to_string()]
        );
        // `pipes:write` in a list written before 5.0 still registers pipes.
        let legacy = Scopes::List(vec!["pipes:write".into()]);
        assert!(intersect(&editor, &legacy).contains("pipes:register"));
        let text = Scopes::Str("[\"pipes:read\"]".into());
        assert_eq!(
            intersect(&editor, &text).into_iter().collect::<Vec<_>>(),
            vec!["pipes:read".to_string()]
        );
    }
}
