//! Authenticated management of named team secrets. The route can return names only.
//! A browser sends the value directly here without passing it through a Dash callback.
use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderValue, Uri, header};
use axum::routing::{get, put};
use meerschaum_core::access::TeamRole;
use meerschaum_core::team_secrets::{MAX_VALUE_BYTES, Store, valid_name};
use serde_json::json;
use uuid::Uuid;

use super::{Ctx, body_bytes, team_or_404};
use crate::auth::Principal;
use crate::error::{ApiError, ApiResult};
use crate::sse::StreamAuth;
use crate::state::AppState;

pub(super) fn routes(app: Router<AppState>) -> Router<AppState> {
    app.route("/teams/{team}/secrets", get(list))
        .route("/teams/{team}/secrets/{name}", put(save).delete(remove))
}

struct Audit<'a> {
    operation: &'static str,
    team: &'a str,
    name: Option<&'a str>,
    actor: Option<String>,
    id: Option<Uuid>,
}

impl<'a> Audit<'a> {
    fn new(operation: &'static str, team: &'a str, name: Option<&'a str>) -> Self {
        Self {
            operation,
            team,
            name: name.filter(|name| valid_name(name)),
            actor: None,
            id: None,
        }
    }

    fn finish(self, result: ApiResult) -> ApiResult {
        let status = match &result {
            Ok(response) => response.status(),
            Err(error) => error.status,
        };
        let metadata = json!({
            "actor": self.actor, "team": self.team, "team_id": self.id, "operation": self.operation,
            "name": self.name, "status": status.as_u16(),
        });
        tracing::info!(target: "meerschaum_server::credential_audit", "Team credential audit {metadata}");
        result
    }
}

async fn manager(ctx: &Ctx, audit: &mut Audit<'_>, write: bool) -> Result<Uuid, ApiError> {
    let team_name = audit.team;
    if ctx.state.config.no_auth {
        return Err(ApiError::new(403, "Team secrets require authentication."));
    }
    if !ctx.headers.contains_key(header::AUTHORIZATION) {
        let same_site = ctx
            .headers
            .get("sec-fetch-site")
            .is_some_and(|v| v == "same-origin");
        let origin = ctx
            .headers
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<Uri>().ok());
        let host = ctx.headers.get(header::HOST).and_then(|v| v.to_str().ok());
        let mismatched_team = ctx
            .headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|cookie| cookie.trim().strip_prefix("mrsm-team="))
            .map(crate::native::percent_decode)
            .any(|selected| {
                !selected.trim().is_empty() && !selected.trim().eq_ignore_ascii_case(team_name)
            });
        if mismatched_team
            || !same_site
            || (write
                && !origin.as_ref().is_some_and(|uri| {
                    let secure = uri.scheme_str() == Some("https");
                    let local = uri.host().is_some_and(|h| {
                        h == "localhost"
                            || h.trim_matches(['[', ']'])
                                .parse::<std::net::IpAddr>()
                                .is_ok_and(|ip| ip.is_loopback())
                    });
                    (secure || (local && uri.scheme_str() == Some("http")))
                        && uri.authority().is_some_and(|a| Some(a.as_str()) == host)
                }))
        {
            return Err(ApiError::new(
                403,
                "A same-origin console request is required.",
            ));
        }
    }
    let auth = StreamAuth::open(
        &ctx.state,
        &ctx.headers,
        ctx.state.engine_streams.browser_auth(),
    )
    .await
    .map_err(|_| ApiError::unauthorized("Console authentication failed.", None))?;
    let permission = if write { "users:write" } else { "users:read" };
    let caller = crate::access::require_fresh(&ctx.state, auth.headers(), &[]).await?;
    let username = caller
        .username()
        .filter(|_| {
            matches!(
                caller.auth,
                Some(Principal::User(_)) | Some(Principal::Token(_))
            )
        })
        .ok_or_else(|| ApiError::new(403, "A personal management credential is required."))?;
    audit.actor = Some(username.to_owned());
    caller.require(&[permission], &[])?;
    let team = team_or_404(&ctx.state, team_name).await?;
    if !caller.principal.permits_team(Some(&team.name))
        || team.role_of(username) != Some(TeamRole::Manager)
        || !team.is_isolated()
    {
        return Err(ApiError::new(404, "Isolated team unavailable."));
    }
    let id = team
        .id
        .as_deref()
        .and_then(|id| Uuid::parse_str(id).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| ApiError::new(409, "Team secrets require a registered team ID."))?;
    audit.id = Some(id);
    Ok(id)
}

enum Operation {
    List,
    Replace(String, bytes::Bytes),
    Delete(String, bool),
}

async fn execute(ctx: &Ctx, id: Uuid, operation: Operation) -> ApiResult {
    let root = ctx.state.config.root_dir.clone();
    let enrolled = meerschaum_connector::team_secret_catalog::verify(
        ctx.state.instance().as_ref(),
        &Store::for_root(&root),
        false,
    )
    .await
    .map_err(|_| ApiError::unavailable("Credential catalog unavailable."))?;
    if !enrolled && matches!(operation, Operation::Replace(..)) {
        return Err(ApiError::unavailable("Credential catalog unavailable."));
    }
    let result = tokio::task::spawn_blocking(move || {
        let store = Store::for_root(&root);
        match operation {
            Operation::List => store
                .names(id)
                .map(|names| crate::envelope::ok_with("Team secret names.", "names", json!(names))),
            Operation::Replace(name, bytes) => {
                let result = store.put(id, &name, &bytes);
                result.map(|_| crate::envelope::ok("Credential saved.", Default::default()))
            }
            Operation::Delete(name, eligible) => {
                let result = if eligible {
                    store.remove(id, &name)
                } else {
                    store.remove_withdrawn(id, &name)
                };
                result.map(|_| crate::envelope::ok("Credential removed.", Default::default()))
            }
        }
    })
    .await
    .map_err(|_| ApiError::internal())?;
    let mut response = result.map_err(|e| match e.kind() {
        std::io::ErrorKind::InvalidInput => ApiError::new(400, "Invalid credential request."),
        _ => ApiError::unavailable("Team credential storage is unavailable."),
    })?;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

async fn list(ctx: Ctx, Path(team): Path<String>) -> ApiResult {
    let mut audit = Audit::new("list", &team, None);
    let result = async {
        let _team_edit = super::lock_edits().await;
        let id = manager(&ctx, &mut audit, false).await?;
        execute(&ctx, id, Operation::List).await
    }
    .await;
    audit.finish(result)
}

async fn save(ctx: Ctx, Path((team, name)): Path<(String, String)>, body: Body) -> ApiResult {
    let mut audit = Audit::new("replace", &team, Some(&name));
    let result = save_value(&ctx, &mut audit, &name, body).await;
    audit.finish(result)
}

async fn save_value(ctx: &Ctx, audit: &mut Audit<'_>, name: &str, body: Body) -> ApiResult {
    if !valid_name(name) {
        return Err(ApiError::new(400, "Invalid credential name."));
    }
    if !ctx
        .headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|v| v == "application/octet-stream")
    {
        return Err(ApiError::new(415, "Send an application/octet-stream body."));
    }
    let original = manager(ctx, audit, true).await?;
    let actor = audit.actor.clone();
    let value = body_bytes(body, Some(MAX_VALUE_BYTES)).await?;
    let _team_edit = super::lock_edits().await;
    let id = manager(ctx, audit, true).await?;
    if original != id || actor != audit.actor {
        return Err(ApiError::new(
            409,
            "The team or manager changed during upload.",
        ));
    }
    let selected = team_or_404(&ctx.state, audit.team).await?;
    if !ctx.state.actions.host_credentials_eligible(&selected)
        || !crate::team_execution::status(&ctx.state, &selected)
            .await
            .available
    {
        return Err(ApiError::new(
            409,
            "Team credentials require enforced host Team execution.",
        ));
    }
    execute(ctx, id, Operation::Replace(name.to_owned(), value)).await
}

async fn remove(ctx: Ctx, Path((team, name)): Path<(String, String)>) -> ApiResult {
    let mut audit = Audit::new("delete", &team, Some(&name));
    let result = async {
        if !valid_name(&name) {
            return Err(ApiError::new(400, "Invalid credential name."));
        }
        let _team_edit = super::lock_edits().await;
        let id = manager(&ctx, &mut audit, true).await?;
        let selected = team_or_404(&ctx.state, &team).await?;
        let eligible = ctx.state.actions.host_credentials_eligible(&selected)
            && crate::team_execution::status(&ctx.state, &selected)
                .await
                .available;
        execute(&ctx, id, Operation::Delete(name.clone(), eligible)).await
    }
    .await;
    audit.finish(result)
}
