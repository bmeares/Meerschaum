//! Authorize console sessions and external shares and forward requests to Grafana.

use super::GrafanaProxy;
use super::client::is_admin_login;
use super::headers::{forwarded_headers, reqwest_headers, response_headers};
use super::organizations::recorded_orgs;
use super::settings::{PATH, USER_HEADER};
use super::users::GrafanaUser;
use super::{publishing, sharing};
use crate::WebState;
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::any;
use meerschaum_core::access::{self, TeamRole};
use std::sync::Arc;
use std::time::Duration;

/// Construct the [`meerschaum_server::backends::DashboardPublisher`] backed by `proxy`.
pub(crate) fn dashboard_publisher(
    server: meerschaum_server::AppState,
    proxy: Arc<GrafanaProxy>,
) -> Arc<dyn meerschaum_server::backends::DashboardPublisher> {
    publishing::publisher(server, proxy)
}

/// Register `/grafana` and `/grafana/*` when `api:grafana` is enabled, plus the Bearer-auth
/// dashboard management JSON routes (which answer `404` when Grafana is disabled).
pub(crate) fn routes(router: Router<WebState>, state: &WebState) -> Router<WebState> {
    if state.grafana.is_none() {
        return router
            .route(
                "/grafana/dashboards",
                axum::routing::get(publishing::handle_disabled_api),
            )
            .route(
                "/grafana/dashboards/{uid}/publish",
                axum::routing::post(publishing::handle_disabled_api),
            )
            .route(
                "/grafana/dashboards/{uid}",
                axum::routing::delete(publishing::handle_disabled_api),
            );
    }
    router
        .route(PATH, any(forward))
        .route(&format!("{PATH}/"), any(forward))
        .route(&format!("{PATH}/{{*rest}}"), any(forward))
}

/// What the browser is told when Grafana cannot be used (the reason is logged for the
/// administrator).
const UNAVAILABLE: &str = "Grafana is not available right now. Try again in a moment.";

fn unavailable(message: &str) -> Response {
    (StatusCode::BAD_GATEWAY, message.to_string()).into_response()
}

fn to_login() -> Response {
    Redirect::to("/dash/login").into_response()
}

/// The user of the request's console session, as Grafana should see them (`Ok(None)`: signed
/// out).
async fn grafana_user(
    state: &WebState,
    headers: &HeaderMap,
) -> Result<Option<GrafanaUserTeams>, Box<Response>> {
    let data = match crate::session(state, headers).await {
        Ok(data) => data,
        Err(StatusCode::SERVICE_UNAVAILABLE) => {
            return Err(Box::new(StatusCode::SERVICE_UNAVAILABLE.into_response()));
        }
        Err(_) => return Ok(None),
    };
    let username = match crate::bound_username(&state.server, &data).await {
        Ok(Some(username)) => username,
        Ok(None) => return Ok(None),
        Err(e) => return Err(Box::new(e.into_response())),
    };
    let conn = state.server.instance();
    let busy = |_| Box::new(StatusCode::SERVICE_UNAVAILABLE.into_response());
    let mut user = meerschaum_core::users::User::new(&username, None);
    user.instance_keys = Some(conn.connector_keys());
    let user_type = conn.get_user_type(&user).await.map_err(busy)?;
    let attributes = conn.get_user_attributes(&user).await.map_err(busy)?;
    let records = conn.get_teams().await.map_err(busy)?;
    let user_teams: Vec<(String, TeamRole)> = records
        .iter()
        .filter_map(|team| {
            team.role_of(&username)
                .map(|role| (team.name.clone(), role))
        })
        .collect();
    let primary = access::primary_team(attributes.as_ref(), &user_teams);
    let is_admin = state.server.config.no_auth || access::is_admin_type(user_type.as_deref());
    Ok(Some(GrafanaUserTeams {
        user: GrafanaUser::new(&username, is_admin, &user_teams, &records, &primary),
        team_orgs: recorded_orgs(&records)
            .into_iter()
            .map(|(_, org)| org)
            .collect(),
    }))
}

struct GrafanaUserTeams {
    user: GrafanaUser,
    team_orgs: Vec<i64>,
}

/// Whether a signed-in user may be named to Grafana: never as Grafana's administrator login
/// (compared without case, as Grafana does) unless they are a Meerschaum administrator.
pub fn may_sign_in_as(username: &str, is_admin: bool, admin_user: &str) -> bool {
    is_admin || !is_admin_login(username, admin_user)
}

async fn forward(State(state): State<WebState>, mut req: Request) -> Response {
    let Some(proxy) = state.grafana.clone() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if publishing::matches_api_request(&req) {
        let mut response = publishing::handle_api(&state, req).await;
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
            .headers_mut()
            .insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
        return response;
    }
    if publishing::matches_path(req.uri().path()) {
        let mut response = publishing::handle(&state, req).await.into_response();
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
            .headers_mut()
            .insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
        return response;
    }
    let external = sharing::external(&req);
    let who = if external {
        None
    } else {
        match grafana_user(&state, req.headers()).await {
            Ok(who) => who,
            Err(resp) => return *resp,
        }
    };
    let client = match &proxy.client {
        Ok(client) => client,
        Err(e) => {
            tracing::warn!("The Grafana integration is inactive: {e}");
            return match who {
                Some(_) => unavailable(UNAVAILABLE),
                None => to_login(),
            };
        }
    };
    let is_upgrade = req.headers().contains_key(header::UPGRADE);
    let headers = match who {
        None if external => sharing::public_headers(req.headers()),
        // Signed out: Grafana's own anonymous access, when it has any, without any identity.
        None => match client.anonymous_policy().await {
            Ok(policy) if policy.enabled => {
                forwarded_headers(req.headers(), is_upgrade, &policy.cookie_names)
            }
            Ok(_) => return to_login(),
            Err(e) => {
                tracing::warn!("{e}");
                return to_login();
            }
        },
        Some(who) => {
            if !may_sign_in_as(
                &who.user.username,
                who.user.is_admin,
                &client.settings().admin_user,
            ) {
                return (
                    StatusCode::FORBIDDEN,
                    "This account cannot be signed in to Grafana.",
                )
                    .into_response();
            }
            if !proxy.is_synced(&who.user) {
                if let Err(e) = client.sync_user(&who.user, &who.team_orgs).await {
                    tracing::warn!("{e}");
                    return unavailable(UNAVAILABLE);
                }
                proxy.mark_synced(who.user.clone());
            }
            let mut headers = forwarded_headers(req.headers(), is_upgrade, &[]);
            let Ok(username) = HeaderValue::from_str(&who.user.username) else {
                return unavailable("This username cannot be sent to Grafana.");
            };
            headers.insert(HeaderName::from_static(USER_HEADER), username);
            headers
        }
    };
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| PATH.to_string());
    let client_upgrade = is_upgrade.then(|| hyper::upgrade::on(&mut req));
    let method = req.method().clone();
    let has_body = !matches!(
        method,
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    );
    let mut upstream = client
        .http
        .request(method, format!("{}{path_and_query}", client.settings.url))
        .headers(reqwest_headers(&headers));
    if external {
        upstream = upstream.timeout(Duration::from_secs(60));
        if has_body {
            let body = match sharing::query_body(req.into_body()).await {
                Ok(body) => body,
                Err(code) => return code.into_response(),
            };
            upstream = upstream.body(body);
        }
    } else if has_body {
        upstream = upstream.body(reqwest::Body::wrap_stream(
            req.into_body().into_data_stream(),
        ));
    }
    let resp = match upstream.send().await {
        Ok(resp) => resp,
        Err(_) => return unavailable("Grafana is not reachable."),
    };
    let status =
        StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let switching = status == StatusCode::SWITCHING_PROTOCOLS;
    let mut out_headers = response_headers(resp.headers(), switching);
    if external {
        out_headers.remove(header::SET_COOKIE);
    }
    if switching {
        let Some(client_upgrade) = client_upgrade else {
            return unavailable("Grafana answered an upgrade nobody asked for.");
        };
        tokio::spawn(async move {
            let (Ok(client), Ok(mut server)) = (client_upgrade.await, resp.upgrade().await) else {
                return;
            };
            let mut client = hyper_util::rt::TokioIo::new(client);
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
        });
        let mut out = Response::new(Body::empty());
        *out.status_mut() = status;
        *out.headers_mut() = out_headers;
        return out;
    }
    let mut out = Response::new(Body::from_stream(resp.bytes_stream()));
    *out.status_mut() = status;
    *out.headers_mut() = out_headers;
    out
}
