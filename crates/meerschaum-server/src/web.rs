//! Boundaries needed when composing the console with the API, and the Dash console's entry
//! (`/dash`, `/dash/*`): the Python API host serves the console (D21); the server proxies to it
//! when it mounted it and shows a static pointer page otherwise.
use crate::AppState;
use crate::host::ConsoleStatus;
use axum::{
    body::Body,
    extract::{Request, State},
    http::{Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};

pub(crate) fn session_target(target: &str) -> bool {
    target
        .rsplit('.')
        .next()
        .unwrap_or(target)
        .trim_matches(['"', '\'', '`', '[', ']'])
        .eq_ignore_ascii_case("mrsm_sessions")
}
fn decode(segment: &str) -> String {
    // URI path '+' is literal, unlike form/query '+'.
    meerschaum_connector_api::wire::parse_query(&format!("key={}", segment.replace('+', "%2B")))
        .into_iter()
        .next()
        .map(|(_, value)| value)
        .unwrap_or_default()
}
/// The session table is internal, just like the users table. Protect both an existing alias
/// and an attempted registration/edit targeting it. Internal connector calls bypass HTTP.
pub async fn protect_sessions(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let parts: Vec<_> = req.uri().path().split('/').map(str::to_owned).collect();
    if parts.len() < 5 || parts[1] != "pipes" {
        return next.run(req).await;
    }
    // On a private server, unauthenticated requests will be rejected with 401 by the route:
    // do not load catalogs or read bodies before authentication runs.
    if state.config.private
        && !state.config.no_auth
        && !req
            .headers()
            .contains_key(axum::http::header::AUTHORIZATION)
    {
        return next.run(req).await;
    }
    let ck = decode(&parts[2]);
    let mk = decode(&parts[3]);
    let lk = decode(&parts[4]);
    let norm_lk = crate::state::normalize_location(Some(&lk));
    // Fast static check for a default target spelling `mrsm_sessions` without touching the DB.
    if let Ok(candidate) = meerschaum_core::Pipe::builder(&ck, &mk)
        .location(norm_lk.as_deref())
        .build()
        && candidate
            .target(None)
            .is_ok_and(|target| session_target(&target))
    {
        return (StatusCode::FORBIDDEN, "The session table is internal.").into_response();
    }
    let query = crate::query::Query::parse(req.uri().query());
    let instance = query.opt_str("instance_keys");
    // Check the in-memory pipe cache first so warm requests never hit the database here. On a
    // cold catalog, fall back to a keyed single-pipe lookup instead of scanning all pipes.
    let resolved = match state
        .cached_pipe_lookup(&ck, &mk, Some(&lk), instance.as_deref())
        .await
    {
        crate::state::CachedPipeLookup::Hit(cached)
            if cached.is_fresh(state.config.attributes_cache_seconds) =>
        {
            Some(cached)
        }
        crate::state::CachedPipeLookup::Hit(_) => state
            .get_pipe(&ck, &mk, Some(&lk), instance.as_deref(), false)
            .await
            .ok(),
        crate::state::CachedPipeLookup::Miss => None,
        crate::state::CachedPipeLookup::Cold => state
            .get_pipe(&ck, &mk, Some(&lk), instance.as_deref(), true)
            .await
            .ok(),
    };
    if let Some(pipe) = resolved
        && pipe
            .pipe
            .target(None)
            .is_ok_and(|target| session_target(&target))
    {
        return (StatusCode::FORBIDDEN, "The session table is internal.").into_response();
    }
    if matches!(*req.method(), Method::POST | Method::PATCH)
        && parts.get(5).is_some_and(|p| p == "register" || p == "edit")
    {
        let (head, body) = req.into_parts();
        // Read here, before the route's own limit applies: bounded by the same allowance.
        let bytes = match crate::routes::body_bytes(body, state.config.limits.body).await {
            Ok(b) => b,
            Err(error) => return error.into_response(),
        };
        if let Ok(parameters) = serde_json::from_slice::<serde_json::Value>(&bytes)
            && ["target", "target_name", "target_table"]
                .iter()
                .any(|key| parameters[*key].as_str().is_some_and(session_target))
        {
            return (StatusCode::FORBIDDEN, "The session table is internal.").into_response();
        }
        req = Request::from_parts(head, Body::from(bytes));
    }
    next.run(req).await
}

/// Whether `path` belongs to the console: `/dash` and everything under `/dash/`.
pub fn is_console_path(path: &str) -> bool {
    path == "/dash" || path.starts_with("/dash/")
}

/// The pointer page: what `/dash` shows when this server has no console to serve (no Python
/// package with the `dash` extra, a host that did not mount it, `mrsm` standalone). `reason`
/// says why (escaped here).
pub fn pointer_page(reason: &str) -> String {
    let reason = reason
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;");
    format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
<meta name=\"color-scheme\" content=\"light dark\"><title>Meerschaum</title>\
<style>body{{font-family:system-ui,sans-serif;max-width:40rem;margin:4rem auto;padding:0 1rem;line-height:1.5}}\
code{{background:rgba(127,127,127,.2);padding:.1rem .35rem;border-radius:.25rem}}\
small{{opacity:.7}}</style></head><body>\
<h1>Meerschaum</h1>\
<p>The web console comes with the Python package: <code>pip install meerschaum[dash]</code></p>\
<p>This server runs without it. The API is available (<a href=\"/docs\">/docs</a>).</p>\
<p><small>{reason}</small></p>\
</body></html>"
    )
}

/// `/dash` while the API host is starting: it reloads until the console answers.
const STARTING_PAGE: &str = "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta http-equiv=\"refresh\" content=\"5\"><title>Meerschaum</title></head>\
<body><p>The web console is starting.</p></body></html>";

/// Serve a console path: proxy to the API host when it mounted the Dash console, else the
/// pointer page (`200` for `/dash` and `/dash/`, `404` below them). Everything about the
/// request reaches the host unchanged, so the Dash app sees the paths it was mounted at.
pub async fn console_entry(state: AppState, req: Request) -> Response {
    let path = crate::routes::decoded_path(req.uri().path()).into_owned();
    if state.config.no_dash {
        let mut resp = crate::error::ApiError::not_found().into_response();
        resp.extensions_mut().insert(crate::routes::Unmatched);
        return resp;
    }
    let status = match &state.host {
        Some(host) => host.console(state.secret()).await,
        None => ConsoleStatus::Unavailable("this server has no Python API host".into()),
    };
    match (status, &state.host) {
        (ConsoleStatus::Mounted, Some(host)) => {
            // 5.1: a host that would serve an isolated team's session without its check does
            // not.
            if let Some(refused) = crate::access::outdated_host_refusal(&state, req.headers()).await
            {
                return refused;
            }
            host.forward(req).await
        }
        // The host has not answered yet (it is starting): nothing was remembered, so a retry
        // asks it again.
        (ConsoleStatus::Unavailable(_), Some(host))
            if host.is_active() && matches!(host.console_status(), ConsoleStatus::Unknown) =>
        {
            let mut resp = (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::response::Html(STARTING_PAGE),
            )
                .into_response();
            let headers = resp.headers_mut();
            headers.insert(
                axum::http::header::RETRY_AFTER,
                axum::http::HeaderValue::from_static("5"),
            );
            headers.insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            );
            resp
        }
        (status, _) => {
            let reason = match status {
                ConsoleStatus::Unavailable(reason) => reason,
                _ => String::new(),
            };
            let root = matches!(path.as_str(), "/dash" | "/dash/");
            let mut resp = if root {
                axum::response::Html(pointer_page(&reason)).into_response()
            } else {
                StatusCode::NOT_FOUND.into_response()
            };
            resp.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            );
            resp
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::get;
    use meerschaum_connector_sql::SqlConnector;
    use std::sync::Arc;
    use tower::ServiceExt;

    #[tokio::test]
    async fn protect_sessions_skips_db_for_unauthenticated_private_and_warm_cache_requests() {
        let root = tempfile::tempdir().unwrap();
        let conn = Arc::new(
            SqlConnector::from_uri("main", "sqlite:///:memory:")
                .await
                .unwrap(),
        );
        let pipe = meerschaum_core::Pipe::builder("sql:src", "metric")
            .instance("sql:main")
            .build()
            .unwrap();
        assert!(conn.register_pipe(&pipe).await.success);

        // Private server without Authorization: protect_sessions must not query the DB.
        let mut private_cfg = crate::ServerConfig::for_root("sql:main", root.path());
        private_cfg.private = true;
        private_cfg.no_auth = false;
        let private_state = AppState::builder(private_cfg, conn.clone())
            .build()
            .unwrap();
        let private_app = Router::new()
            .route(
                "/pipes/{ck}/{mk}/{lk}/data",
                get(|| async { StatusCode::UNAUTHORIZED }),
            )
            .layer(axum::middleware::from_fn_with_state(
                private_state,
                protect_sessions,
            ));

        conn.enable_query_log();
        let resp = private_app
            .oneshot(
                Request::get("/pipes/sql:src/metric/None/data")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert!(
            conn.take_query_log().is_empty(),
            "unauthenticated request on private server must not hit DB in protect_sessions"
        );

        // Warm catalog cache: protect_sessions reuses the cached handle with zero DB queries.
        let mut open_cfg = crate::ServerConfig::for_root("sql:main", root.path());
        open_cfg.no_auth = true;
        let open_state = AppState::builder(open_cfg, conn.clone()).build().unwrap();
        let _ = open_state.pipes(None, false).await.unwrap();
        let open_app = Router::new()
            .route(
                "/pipes/{ck}/{mk}/{lk}/data",
                get(|| async { StatusCode::OK }),
            )
            .layer(axum::middleware::from_fn_with_state(
                open_state,
                protect_sessions,
            ));

        conn.enable_query_log();
        let resp = open_app
            .oneshot(
                Request::get("/pipes/sql:src/metric/None/data")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            conn.take_query_log().is_empty(),
            "warm cached pipe must not hit DB in protect_sessions"
        );
    }
}
