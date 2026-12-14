//! **Internal crate** of [Meerschaum](https://meerschaum.io): its API may change in any minor
//! release. Depend on the [`meerschaum`](https://docs.rs/meerschaum) crate instead.
//!
//! What the Rust server serves of the web console. The console itself is the Plotly Dash app of
//! the Python package, mounted by the API host (design decision D21): the server proxies `/dash`
//! to it, or shows a pointer page when it is not installed (`meerschaum_server::web`). This crate
//! keeps the parts that stay in Rust:
//!
//! - the web terminal: `/webterm/{session_id}` (the page the console's iframe embeds), its
//!   websocket `/websocket/{session_id}` (`meerschaum_server::webterm`, the PTY bridge) and the
//!   vendored xterm.js bundle at `/webterm/assets/{name}`, authenticated through the console's
//!   session store ([`sessions`]);
//! - the job-log stream `GET /logs/{name}/stream` (Server-Sent Events) that follows jobs started
//!   by `POST /execute`, authenticated by bearer token or console session (`stream`);
//! - console-session authentication for the server's run event stream
//!   `GET /engine/runs/{run_id}/events/stream`, which the Pipelines page follows (`engine_auth`);
//! - native (Rust source) plugin pages as HTML fragments for the Dash console
//!   (`/_mrsm/native-pages`, [`native_pages`]).
//!
//! Compose with [`app`] (or [`router`] + `meerschaum_server::app_with_mcp_and_console`).
#![deny(unsafe_code)]
mod assets;
mod engine_auth;
mod extension_pages;
pub mod grafana;
pub mod native_pages;
pub mod sessions;
mod stream;
pub mod webterm;

/// The server's in-memory test instance, for this crate's unit tests: shared from the server's
/// test suite rather than copied, and test-only, so the published crate never compiles it.
#[cfg(test)]
#[path = "../../meerschaum-server/tests/common/memory.rs"]
mod test_memory;
pub use native_pages::{PageContent, PageHandler, PluginPage};
pub use webterm::{ShellCommand, WebtermSettings};

use axum::{
    Router,
    http::{HeaderMap, StatusCode, header},
    routing::{get, post},
};
use meerschaum_core::Map;
use meerschaum_server::mcp::federation::{TOKEN_CLAIM, TOKEN_HEADER};
use meerschaum_server::{AppState, auth};
use serde_json::{Value as Json, json};
use sessions::{COOKIE, SessionStore};
use std::sync::Arc;

/// What the console routes need.
#[derive(Clone)]
pub struct WebConfig {
    /// The console's session store, shared with the Python console (the `mrsm-session-id`
    /// cookie's rows): authenticates the terminal and the log stream.
    pub sessions: Arc<dyn SessionStore>,
    /// The web terminal (`/webterm/{session_id}`, `/websocket/{session_id}`); `None` serves none.
    pub webterm: Option<WebtermSettings>,
    /// Native plugin pages, served as fragments at `/_mrsm/native-pages`.
    pub pages: Vec<PluginPage>,
}

impl WebConfig {
    /// Prefer the configured cache connector over the instance fallback.
    pub fn with_cache(mut self, cache: &meerschaum_connector_valkey::ValkeyConnector) -> Self {
        self.sessions = Arc::new(sessions::ValkeySessions(cache.backend().clone()));
        self
    }

    /// Sessions in the server's own instance (the `mrsm_sessions` pipe), no terminal, no pages.
    pub fn for_state(state: &AppState) -> Self {
        Self {
            sessions: Arc::new(sessions::InstanceSessions::new(state.instance())),
            webterm: None,
            pages: vec![],
        }
    }
}

#[derive(Clone)]
pub(crate) struct WebState {
    pub server: AppState,
    pub config: WebConfig,
    /// The open job-log streams.
    pub streams: meerschaum_server::sse::StreamSlots,
    /// Console session authentication for SSE streams.
    pub browser_auth: Arc<dyn meerschaum_server::sse::BrowserAuth>,
    /// The Grafana proxy (`api:grafana`), when enabled.
    pub grafana: Option<Arc<grafana::GrafanaProxy>>,
}

/// Whether the request carries the host's internal token.
fn internal_host(state: &WebState, headers: &HeaderMap) -> bool {
    let token = headers
        .get(TOKEN_HEADER)
        .or_else(|| headers.get(header::AUTHORIZATION))
        .and_then(|v| v.to_str().ok())
        .map(|v| v.strip_prefix("Bearer ").unwrap_or(v));
    token
        .and_then(|t| auth::jwt_decode(t, state.server.secret(), chrono::Utc::now()).ok())
        .is_some_and(|claims| claims.get(TOKEN_CLAIM).and_then(Json::as_str) == Some("mcp"))
}

/// A console upload has committed its grant. Acknowledge only after the API has
/// published the catalog's scopes. The host supplies no team, paths or grants.
async fn refresh_team_scopes(
    axum::extract::State(state): axum::extract::State<WebState>,
    headers: HeaderMap,
) -> StatusCode {
    if !internal_host(&state, &headers) {
        return StatusCode::FORBIDDEN;
    }
    // Finish the pass even if the uploading browser disconnects. Probes may have
    // read the previous scope while it ran, so invalidate them after publication.
    let published = tokio::spawn(async move {
        let result = state.server.team_events.changed().await;
        state.server.invalidate_team_access();
        result
    })
    .await
    .unwrap_or_else(|error| Err(error.to_string()));
    match published {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => {
            tracing::warn!(%error, "Could not refresh team scopes after a console upload");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

/// The API and the web routes in one router.
pub fn app(state: AppState, config: WebConfig) -> Result<Router, String> {
    let console = router(state.clone(), config)?;
    Ok(meerschaum_server::app_with_console(state, console))
}

/// The routes this crate serves, exact paths only (never a fallback: that is the server's, which
/// proxies `/dash/*` to the Python API host).
pub fn router(server: AppState, config: WebConfig) -> Result<Router, String> {
    if server.config.no_dash {
        return Ok(Router::new());
    }
    let grafana = grafana::GrafanaProxy::from_state(&server);
    let dashboards = grafana
        .as_ref()
        .map(|proxy| grafana::dashboard_publisher(server.clone(), proxy.clone()));
    let webterm = webterm::config(&server, &config).map(|wt| wt.with_dashboards(dashboards));
    let server_state = server.clone();
    let browser_auth: Arc<dyn meerschaum_server::sse::BrowserAuth> = Arc::new(
        engine_auth::ConsoleSessionAuth::new(config.sessions.clone()),
    );
    // The Pipelines page follows live runs (`/engine/runs/{run_id}/events/stream`) by cookie.
    server.engine_streams.set_browser_auth(browser_auth.clone());
    let state = WebState {
        server,
        config: config.clone(),
        streams: meerschaum_server::sse::StreamSlots::new("log streams"),
        browser_auth,
        grafana,
    };
    let mut router = Router::new().route("/_mrsm/team-scopes/refresh", post(refresh_team_scopes));
    // The job-log stream follows the `jobs` route group, like `/logs/{name}`.
    if state.server.config.route_group_is_allowed("jobs") {
        router = router.route("/logs/{name}/stream", get(stream::logs));
        // `POST /execute` names the stream only when it is served.
        state.server.mark_log_stream_served();
    }
    router = native_pages::routes(router, &config.pages)?;
    router = grafana::routes(router, &state);
    if state.server.config.route_group_is_allowed("plugins") {
        router = extension_pages::routes(router);
    }
    let mut router = router.with_state(state);
    // The terminal's own routes (`/webterm/{session_id}`, `/websocket/{session_id}`) and its
    // assets, independent of the `dash` route group (as in v4).
    if let Some(webterm) = webterm {
        router = router.merge(meerschaum_server::webterm::routes(
            server_state.clone(),
            webterm,
        ));
        for asset in assets::ASSETS {
            router = router.route(
                &format!("/webterm/assets/{}", asset.name),
                get(assets::serve),
            );
        }
    }
    // These routes are merged next to the API's, which rate limits every route it serves
    // (`api:permissions:rate_limits`): the log stream and the terminal pass through it too.
    Ok(router.layer(axum::middleware::from_fn_with_state(
        server_state,
        meerschaum_server::routes::rate_limit,
    )))
}

pub(crate) fn cookie(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|item| {
            let (key, value) = item.trim().split_once('=')?;
            (key == COOKIE && uuid::Uuid::parse_str(value).is_ok()).then(|| value.into())
        })
}

/// The session behind the request's cookie, with a `username`; the status to answer otherwise
/// (`401`: none or unknown, `503`: the store failed). Never a redirect: the callers are
/// `EventSource` streams, which cannot follow one to a login page.
pub(crate) async fn session_from(
    sessions: &dyn SessionStore,
    headers: &HeaderMap,
) -> Result<Json, StatusCode> {
    let Some(id) = cookie(headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    match sessions.get(&id).await {
        Ok(Some(data)) if data["username"].is_string() => Ok(data),
        Ok(_) => Err(StatusCode::UNAUTHORIZED),
        Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

pub(crate) async fn session(state: &WebState, headers: &HeaderMap) -> Result<Json, StatusCode> {
    session_from(state.config.sessions.as_ref(), headers).await
}

/// The bound user principal a console session names while it carries the user's current
/// credential (`auth::load_from_bound_subject`); `None` for a session of nobody, of a deleted
/// user, or one made before a password change or a re-registration.
pub(crate) async fn bound_user_principal(
    server: &AppState,
    data: &Json,
) -> Result<Option<(String, auth::Principal)>, meerschaum_server::error::ApiError> {
    let Some(username) = data["username"].as_str().filter(|u| !u.is_empty()) else {
        return Ok(None);
    };
    Ok(
        auth::load_from_bound_subject(server, username, Some("user"), data["credential"].as_str())
            .await?
            .and_then(|principal| {
                principal
                    .as_user()
                    .is_some()
                    .then(|| (username.to_string(), principal))
            }),
    )
}

/// The user a console session names while it carries the user's current credential
/// (`auth::load_from_bound_subject`); `None` for a session of nobody, of a deleted user, or one
/// made before a password change or a re-registration. Under `--no-auth`, the session's name.
pub(crate) async fn bound_username(
    server: &AppState,
    data: &Json,
) -> Result<Option<String>, meerschaum_server::error::ApiError> {
    let Some(username) = data["username"].as_str().filter(|u| !u.is_empty()) else {
        return Ok(None);
    };
    if server.config.no_auth {
        return Ok(Some(username.to_string()));
    }
    Ok(bound_user_principal(server, data)
        .await?
        .map(|(username, _)| username))
}

/// How long a bearer minted for a console session lives, in seconds.
pub(crate) const CONSOLE_BEARER_SECONDS: i64 = 60;

/// Request headers carrying a bearer token that lives `lifetime` seconds for the user of a
/// console session, so that the API's own authorization (user existence, scopes, admin,
/// credential binding) applies to what the session does.
pub(crate) async fn api_headers_for(
    server: &AppState,
    data: &Json,
    lifetime: i64,
) -> Result<HeaderMap, StatusCode> {
    let mut headers = HeaderMap::new();
    if server.config.no_auth {
        return Ok(headers);
    }
    let login = || StatusCode::UNAUTHORIZED;
    // The session must carry its user's current credential (a re-registered username or a
    // changed password ends it); the bearer minted for it carries the same.
    let credential = data["credential"].as_str();
    let (username, principal) = match bound_user_principal(server, data).await {
        Ok(Some(bound)) => bound,
        Ok(None) => return Err(login()),
        // A failed read refuses (fail closed).
        Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };
    // A failed scope read refuses the request (fail closed), it never grants every scope.
    let mut scopes = auth::principal_scopes(server, &principal)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if let Some(user) = principal.as_user() {
        if server
            .instance()
            .get_user_id(user)
            .await
            .ok()
            .flatten()
            .is_none()
        {
            return Err(login());
        }
        if server
            .instance()
            .get_user_type(user)
            .await
            .ok()
            .flatten()
            .as_deref()
            == Some("admin")
        {
            scopes = vec!["*".into()];
        }
    }
    let mut claims: Map = serde_json::from_value(json!({
        "sub": username,
        "scopes": scopes,
        "exp": chrono::Utc::now().timestamp() + lifetime,
        (auth::PRINCIPAL_CLAIM): "user",
    }))
    .expect("claims");
    if let Some(credential) = credential.filter(|_| principal.as_user().is_some()) {
        claims.insert(
            auth::CREDENTIAL_CLAIM.into(),
            meerschaum_core::Value::Str(credential.to_string()),
        );
    }
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", auth::jwt_encode(&claims, server.secret()))
            .parse()
            .expect("JWT header"),
    );
    Ok(headers)
}
