//! Teams over HTTP (the access model), in the `users` route group and the v5 shape
//! (`{"success", "message", ...}`, [`crate::envelope`]). Teams live on the server's instance (its
//! user store) like users and tokens ([`meerschaum_connector::teams`]).
//!
//! | Route | Scopes | Who | What it does |
//! |---|---|---|---|
//! | `GET /teams` | `users:read` | anyone | Every team (`teams`): Everyone first, then by name (a walled-off caller: their own teams) |
//! | `GET /teams/{name}` | `users:read` | anyone | One team (`team`); `?counts=true` adds its `pipes` and `jobs` counts |
//! | `POST /teams/{name}/register` | `users:write` | administrators | A new team (`members`, `managers`, `attributes`; `adopt` to take a connector reserved for that name) |
//! | `PATCH /teams/{name}/edit` | `users:write` | administrators; the team's managers for members | Change members (`members`, `add_members`, `remove_members`), `managers`, `attributes` |
//! | `PATCH /teams/{name}/edit/{id}` | `users:write` | As for edit | Require the existing UUID at storage time |
//! | `POST /teams/{name}/rename` | `users:write` | administrators | Rename (`{"name": new}`, `adopt`): in its pipes, saved Pipelines, primary teams, jobs and connector reservations too |
//! | `DELETE /teams/{name}/delete` | `users:write` | administrators | Delete: its pipes, saved Pipelines and jobs move to Everyone (its Grafana organization and connector reservations are retired) |
//!
//! A team is `{"id", "name", "members": {username: "member" | "manager"}, "managers": [...],
//! "attributes": {...}}` (managers are members too). The built-in team Everyone has every user
//! as a member; its record lists only the users with a role of their own (its managers); it
//! cannot be registered, renamed or deleted. A team's managers add and remove its members but
//! neither choose its managers nor change its attributes. A team's `attributes` hold its settings
//! (`isolated`, `instance`, `connectors`, `plugins`, `plugins_write`, `database`, `grafana`): its
//! members and administrators read them; nobody else does.

mod secrets;

use std::sync::{Arc, LazyLock};

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::routing::{delete, get, patch, post};
use meerschaum_core::Map;
use meerschaum_core::access::{Team, TeamRole};
use serde_json::{Map as JsonMap, Value as Json, json};

use super::{Ctx, body_bytes};
use crate::access::{self, Access, rules};
use crate::config::ServerConfig;
use crate::envelope;
use crate::error::{ApiError, ApiResult};
use crate::json::{from_core, to_core};
use crate::state::AppState;

/// Register the teams routes (part of the `users` group).
pub fn routes(app: Router<AppState>, _cfg: &ServerConfig) -> Router<AppState> {
    secrets::routes(app)
        .route("/teams", get(list))
        .route("/teams/{name}", get(detail))
        .route("/teams/{name}/register", post(register))
        .route("/teams/{name}/edit", patch(edit))
        .route("/teams/{name}/edit/{id}", patch(edit_existing))
        .route("/teams/{name}/rename", post(rename))
        .route("/teams/{name}/delete", delete(remove))
}

/// A team as JSON: [`Team::to_value`] plus its `managers`.
pub fn team_json(team: &Team) -> Json {
    let mut out = from_core(&team.to_value());
    if let Some(o) = out.as_object_mut() {
        o.insert("managers".into(), json!(team.managers()));
        o.insert("everyone".into(), json!(team.is_everyone()));
    }
    out
}

fn failed(context: &str, e: impl std::fmt::Display) -> ApiError {
    ApiError::exception(context, e)
}

async fn json_body(body: Body, limit: Option<usize>) -> Result<Json, ApiError> {
    let body = super::pipes::parse_json_body(&body_bytes(body, limit).await?)?
        .unwrap_or(Json::Object(JsonMap::new()));
    if !body.is_object() {
        return Err(ApiError::new(
            400,
            "The request body must be a JSON object.",
        ));
    }
    Ok(body)
}

fn names(body: &Json, key: &str) -> Result<Option<Vec<String>>, ApiError> {
    match body.get(key) {
        None | Some(Json::Null) => Ok(None),
        Some(Json::Array(items)) => Ok(Some(
            items
                .iter()
                .map(|i| match i {
                    Json::String(s) => Ok(s.trim().to_string()),
                    other => Err(ApiError::new(
                        400,
                        format!("`{key}` must be a list of usernames, got {other}."),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect(),
        )),
        Some(Json::String(s)) => Ok(Some(
            s.split(',')
                .map(|n| n.trim().to_string())
                .filter(|n| !n.is_empty())
                .collect(),
        )),
        Some(other) => Err(ApiError::new(
            400,
            format!("`{key}` must be a list of usernames, got {other}."),
        )),
    }
}

fn attributes(body: &Json) -> Result<Option<Map>, ApiError> {
    match body.get("attributes") {
        None | Some(Json::Null) => Ok(None),
        Some(Json::Object(o)) => Ok(Some(to_core(&Json::Object(o.clone())).to_map())),
        Some(other) => Err(ApiError::new(
            400,
            format!("`attributes` must be a dictionary, got {other}."),
        )),
    }
}

/// A connector reserved for a team named `name` that does not exist (a deleted or renamed team's,
/// or one written by hand) is not handed to a new team of that name, nor to a team renamed to it,
/// unless an administrator asks for it (`"adopt": true`).
fn refuse_reserved(state: &AppState, name: &str, body: &Json) -> Result<(), ApiError> {
    if body.get("adopt").and_then(Json::as_bool) == Some(true) {
        return Ok(());
    }
    let reserved = meerschaum_core::access::reserved_for(&state.connectors(), name);
    if reserved.is_empty() {
        return Ok(());
    }
    Err(ApiError::new(
        409,
        format!(
            "The connector{} {} {} reserved for a team named '{name}' that does not exist (it \
             may hold another team's data). Give the team another name, remove the connector's \
             `teams`, or send `\"adopt\": true` to let the team use it.",
            if reserved.len() == 1 { "" } else { "s" },
            reserved.join(", "),
            if reserved.len() == 1 { "is" } else { "are" },
        ),
    ))
}

async fn team_or_404(state: &AppState, name: &str) -> Result<Team, ApiError> {
    state
        .instance()
        .get_team(name)
        .await
        .map_err(|e| failed("get_team", e))?
        .ok_or_else(|| ApiError::new(404, format!("Team '{name}' does not exist.")))
}

fn require_admin(caller: &Access, what: &str) -> Result<(), ApiError> {
    if caller.no_auth || rules::can_administer_teams(&caller.principal) {
        return Ok(());
    }
    Err(ApiError::new(
        403,
        format!("Only administrators may {what}."),
    ))
}

/// A team as `caller` may read it: its settings (`attributes`: the database, connectors and
/// plugins it was given) are for its members and administrators.
fn visible_team(caller: &Access, mut team: Team) -> Team {
    let privileged = caller.no_auth || caller.is_admin();
    let member = !team.is_everyone() && caller.in_team(Some(&team.name));
    if !(privileged || member) {
        team.attributes = Map::new();
    }
    team
}

/// After a change of teams: who is in which team is read again.
pub(crate) fn forget(state: &AppState) {
    state.invalidate_team_access();
    let events = state.team_events.clone();
    tokio::spawn(async move {
        if let Err(error) = events.changed().await {
            tracing::warn!("{error}");
        }
    });
}

async fn list(ctx: Ctx) -> ApiResult {
    let caller = access::require(&ctx.state, &ctx.headers, &["users:read"]).await?;
    let mut teams = ctx
        .state
        .instance()
        .get_teams()
        .await
        .map_err(|e| failed("get_teams", e))?;
    // A walled-off caller sees their own teams only.
    teams.retain(|team| rules::can_see_team(&caller.principal, &team.name));
    let teams: Vec<Team> = teams
        .into_iter()
        .map(|team| visible_team(&caller, team))
        .collect();
    let n = teams.len();
    Ok(envelope::ok_with(
        format!("Found {n} team{}.", if n == 1 { "" } else { "s" }),
        "teams",
        Json::Array(teams.iter().map(team_json).collect()),
    ))
}

async fn detail(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    let caller = access::require(&ctx.state, &ctx.headers, &["users:read"]).await?;
    let team = team_or_404(&ctx.state, &name).await?;
    if !rules::can_see_team(&caller.principal, &team.name) {
        return Err(ApiError::new(404, format!("Team '{name}' does not exist.")));
    }
    let team = visible_team(&caller, team);
    let mut fields = JsonMap::new();
    fields.insert("team".into(), team_json(&team));
    if ctx.query.bool("counts", false)? {
        // What deleting the team would move to Everyone: its pipes and jobs (administrators see
        // every count; others count only what they can see).
        let conn = ctx.state.instance();
        let pipes = meerschaum_connector::teams::team_pipes(conn.as_ref(), &team.name)
            .await
            .map_err(|e| failed("team_pipes", e))?;
        let pipe_access = caller.for_instance(&ctx.state, &conn.connector_keys());
        let visible = pipes
            .iter()
            .filter(|p| pipe_access.can_see(p.raw_parameters()))
            .count();
        fields.insert("pipes".into(), json!(visible));
        fields.insert(
            "jobs".into(),
            json!(if caller.in_team(Some(&team.name)) {
                ctx.state.jobs.team_jobs(&team.name).await.len()
            } else {
                0
            }),
        );
    }
    Ok(envelope::ok(format!("Team '{}'.", team.name), fields))
}

async fn register(ctx: Ctx, Path(name): Path<String>, body: Body) -> ApiResult {
    let caller = access::require(&ctx.state, &ctx.headers, &["users:write"]).await?;
    let body = json_body(body, ctx.state.config.limits.body).await?;
    require_admin(&caller, "create teams")?;
    let valid = rules::valid_team_name(&name);
    if !valid.success {
        return Err(ApiError::new(400, valid.message));
    }
    let mut team = Team::new(&name);
    for member in names(&body, "members")?.unwrap_or_default() {
        team.add_member(&member, TeamRole::Member);
    }
    for manager in names(&body, "managers")?.unwrap_or_default() {
        team.add_member(&manager, TeamRole::Manager);
    }
    if let Some(attrs) = attributes(&body)? {
        team.attributes = attrs;
    }
    let _edit = lock_edits().await;
    let conn = ctx.state.instance();
    if conn
        .get_team(&name)
        .await
        .map_err(|e| failed("get_team", e))?
        .is_some()
    {
        return Err(ApiError::new(409, format!("Team '{name}' already exists.")));
    }
    refuse_reserved(&ctx.state, &name, &body)?;
    let res = conn.register_team(&mut team).await;
    forget(&ctx.state);
    if !res.success {
        return Err(ApiError::new(400, res.message));
    }
    let team = team_or_404(&ctx.state, &name).await?;
    Ok(envelope::ok_with(res.message, "team", team_json(&team)))
}

/// Serializes team record mutations across `/teams/*` and `/plugins/*` so concurrent reads and
/// writes (including delete rollback) cannot overwrite each other.
static TEAM_EDITS: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

/// Acquire the same edit lock before snapshotting and publishing credential eligibility.
pub async fn lock_edits() -> tokio::sync::OwnedMutexGuard<()> {
    TEAM_EDITS.clone().lock_owned().await
}

async fn edit(ctx: Ctx, Path(name): Path<String>, body: Body) -> ApiResult {
    edit_team(ctx, name, None, body).await
}

async fn edit_existing(
    ctx: Ctx,
    Path((name, id)): Path<(String, String)>,
    body: Body,
) -> ApiResult {
    edit_team(ctx, name, Some(id), body).await
}

async fn edit_team(ctx: Ctx, name: String, expected_id: Option<String>, body: Body) -> ApiResult {
    let caller = access::require(&ctx.state, &ctx.headers, &["users:write"]).await?;
    let body = json_body(body, ctx.state.config.limits.body).await?;
    let _edit = lock_edits().await;
    let mut team = team_or_404(&ctx.state, &name).await?;
    let admin = caller.no_auth || rules::can_administer_teams(&caller.principal);
    if !admin && !rules::can_manage_team(&caller.principal, &team.name) {
        return Err(ApiError::new(
            403,
            format!(
                "Only administrators and the managers of team '{}' may change it.",
                team.name
            ),
        ));
    }
    if expected_id
        .as_ref()
        .is_some_and(|id| Some(id) != team.id.as_ref())
    {
        return Err(ApiError::new(
            409,
            "The team identity changed before the edit.",
        ));
    }
    if let Some(expected) = body.get("expected_team_id")
        && (expected.as_str().is_none() || expected.as_str() != team.id.as_deref())
    {
        return Err(ApiError::new(
            409,
            "The team identity changed before the edit.",
        ));
    }
    let prior = if expected_id.is_some() {
        let original = body
            .get("expected_record")
            .and_then(|raw| Team::from_value(&to_core(raw)))
            .ok_or_else(|| {
                ApiError::new(400, "A conditional team edit requires the original record.")
            })?;
        if original != team {
            return Err(ApiError::new(
                409,
                "The team record changed before the edit.",
            ));
        }
        Some(original)
    } else {
        None
    };
    let managers = names(&body, "managers")?;
    let new_attributes = attributes(&body)?;
    if !admin && (managers.is_some() || new_attributes.is_some()) {
        return Err(ApiError::new(
            403,
            "A team's managers add and remove its members; only administrators choose its \
             managers or change its attributes.",
        ));
    }
    let old_managers = team.managers();
    if let Some(members) = names(&body, "members")? {
        // The full list of members (managers stay managers unless `managers` says otherwise).
        if team.is_everyone() {
            return Err(ApiError::new(
                400,
                "Every user is a member of Everyone: change its `managers` instead.",
            ));
        }
        let keep: Vec<String> = members;
        for name in team.member_names().iter().filter(|n| !keep.contains(n)) {
            if !admin && old_managers.contains(name) {
                return Err(ApiError::new(
                    403,
                    format!("Only administrators may remove the manager '{name}'."),
                ));
            }
            team.remove_member(name);
        }
        for name in keep {
            if team.role_of(&name).is_none() {
                team.add_member(&name, TeamRole::Member);
            }
        }
    }
    for name in names(&body, "add_members")?.unwrap_or_default() {
        if team.is_everyone() {
            continue;
        }
        if !team.members.contains_key(&name) {
            team.add_member(&name, TeamRole::Member);
        }
    }
    for name in names(&body, "remove_members")?.unwrap_or_default() {
        if !admin && old_managers.contains(&name) {
            return Err(ApiError::new(
                403,
                format!("Only administrators may remove the manager '{name}'."),
            ));
        }
        team.remove_member(&name);
    }
    if let Some(managers) = managers {
        for (name, role) in team.members.iter_mut() {
            if *role == TeamRole::Manager && !managers.contains(name) {
                *role = TeamRole::Member;
            }
        }
        if team.is_everyone() {
            team.members.retain(|_, role| *role == TeamRole::Manager);
        }
        for manager in managers {
            team.add_member(&manager, TeamRole::Manager);
        }
    }
    if let Some(attrs) = new_attributes {
        team.attributes = attrs;
    }
    let res = if let Some(prior) = prior {
        ctx.state.instance().edit_existing_team(&prior, &team).await
    } else {
        ctx.state.instance().edit_team(&team).await
    };
    forget(&ctx.state);
    if !res.success {
        return Err(ApiError::new(400, res.message));
    }
    let team = team_or_404(&ctx.state, &name).await?;
    Ok(envelope::ok_with(res.message, "team", team_json(&team)))
}

async fn rename(ctx: Ctx, Path(name): Path<String>, body: Body) -> ApiResult {
    let caller = access::require(&ctx.state, &ctx.headers, &["users:write"]).await?;
    let body = json_body(body, ctx.state.config.limits.body).await?;
    require_admin(&caller, "rename teams")?;
    let Some(new_name) = body
        .get("name")
        .or_else(|| body.get("new_name"))
        .and_then(Json::as_str)
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(str::to_string)
    else {
        return Err(ApiError::new(400, "Give the team's new `name`."));
    };
    let edit_guard = lock_edits().await;
    let team = team_or_404(&ctx.state, &name).await?;
    if !meerschaum_core::access::same_team(Some(&team.name), Some(&new_name))
        && ctx
            .state
            .instance()
            .get_team(&new_name)
            .await
            .map_err(|e| failed("get_team", e))?
            .is_none()
    {
        refuse_reserved(&ctx.state, &new_name, &body)?;
    }
    let res = ctx
        .state
        .instance()
        .rename_team(&team.name, &new_name)
        .await;
    forget(&ctx.state);
    if !res.success {
        return Err(ApiError::new(400, res.message));
    }
    let jobs = ctx.state.jobs.retag_team(&team.name, Some(&new_name)).await;
    let renamed = team_or_404(&ctx.state, &new_name).await?;
    drop(edit_guard);
    // The team's Grafana organization follows (best effort, outside the edit lock).
    let followed = ctx.state.team_events.renamed(&renamed, &team.name).await;
    let mut fields = JsonMap::new();
    fields.insert("team".into(), team_json(&renamed));
    fields.insert("jobs".into(), json!(jobs));
    if let Err(note) = followed {
        fields.insert("notes".into(), json!([note]));
    }
    Ok(envelope::ok(res.message, fields))
}

async fn remove(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    let caller = access::require(&ctx.state, &ctx.headers, &["users:write"]).await?;
    require_admin(&caller, "delete teams")?;
    let edit_guard = lock_edits().await;
    let team = team_or_404(&ctx.state, &name).await?;
    if team.is_everyone() {
        return Err(ApiError::new(
            400,
            "Everyone is the built-in team of every user and cannot be deleted.",
        ));
    }
    let res = ctx.state.instance().delete_team(&team.name).await;
    forget(&ctx.state);
    if !res.success {
        return Err(ApiError::new(400, res.message));
    }
    let retirement = if let Some(id) = team
        .id
        .as_deref()
        .and_then(|value| uuid::Uuid::parse_str(value).ok())
    {
        let store = meerschaum_core::team_secrets::Store::for_root(&ctx.state.config.root_dir);
        meerschaum_connector::team_secret_catalog::retire_deleted(
            ctx.state.instance().as_ref(),
            &store,
            id,
        )
        .await
    } else {
        Ok(())
    };
    if let Err(meerschaum_connector::team_secret_catalog::RetirementError::Unconfirmed(error)) =
        &retirement
    {
        tracing::error!(%error, "Could not confirm team deletion");
        return Err(ApiError::unavailable(
            "Team credential cleanup requires a confirmed deletion.",
        ));
    }
    let jobs = ctx.state.jobs.retag_team(&team.name, None).await;
    drop(edit_guard);
    // The team's Grafana organization is retired (best effort, outside the edit lock).
    let followed = ctx.state.team_events.deleted(&team).await;

    if let Err(error) = retirement {
        tracing::error!(%error, "Could not clean up credentials of a deleted team");
        return Err(ApiError::unavailable(
            "Team deleted; credential cleanup requires operator attention.",
        ));
    }
    let mut fields = JsonMap::new();
    fields.insert("jobs".into(), json!(jobs));
    if let Err(note) = followed {
        fields.insert("notes".into(), json!([note]));
    }
    Ok(envelope::ok(res.message, fields))
}

/// A user's teams as JSON (`[{"name", "role"}]`, Everyone first).
pub fn user_teams_json(teams: &[(String, TeamRole)]) -> Json {
    Json::Array(
        teams
            .iter()
            .map(|(name, role)| json!({"name": name, "role": role.name()}))
            .collect(),
    )
}

/// A map of usernames to their teams, from every team (one read).
pub fn teams_by_user(teams: &[Team]) -> indexmap::IndexMap<String, Vec<(String, TeamRole)>> {
    let mut out: indexmap::IndexMap<String, Vec<(String, TeamRole)>> = indexmap::IndexMap::new();
    for team in teams {
        for (user, role) in &team.members {
            out.entry(user.clone())
                .or_default()
                .push((team.name.clone(), *role));
        }
    }
    out
}

/// `teams` with Everyone first (a member unless its record says manager).
pub fn with_everyone(mut teams: Vec<(String, TeamRole)>) -> Vec<(String, TeamRole)> {
    if !teams.iter().any(|(t, _)| rules::is_everyone(Some(t))) {
        teams.insert(0, (rules::EVERYONE.to_string(), TeamRole::Member));
    }
    teams
}
