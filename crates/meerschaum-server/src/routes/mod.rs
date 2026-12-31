//! The HTTP routes (`meerschaum/api/routes/*`), grouped by the route groups that
//! `api:permissions:routes:allowlist` restricts (`api/routes/__init__.py`).
//!
//! `/login` is served unless explicitly disabled. Unmatched requests fall through to the extension-host proxy
//! (§7.3) when one is configured, else `404 {"detail": "Not Found"}`.
//!
//! Every route's request body is bounded by its `api:limits` allowance before anything reads it
//! ([`BodyClass`], [`limit_body`]); requests forwarded to the API host have their own
//! (`proxy_bytes`, [`crate::proxy`]).

use axum::Router;
use axum::body::Body;
use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::config::BodyLimits;
use crate::error::ApiError;
use crate::query::Query;
use crate::state::AppState;

pub mod actions;
pub mod connectors;
pub mod docs;
pub mod engine;
pub mod execute;
pub mod extensions;
pub mod graph_batch;
pub mod graph_plan;
pub mod jobs;
pub mod login;
pub mod metrics;
pub mod misc;
pub mod pipe_access;
pub mod pipelines;
pub mod pipes;
pub mod plugins;
pub mod source_fetch;
pub mod sync_status;
pub mod teams;
pub mod tokens;
pub mod users;
pub mod version;

/// The core route groups `api:permissions:routes:allowlist` may restrict, plus the v5 `engine`
/// group. Each name matches a module of `meerschaum.api.routes`.
pub const CORE_ROUTE_GROUPS: &[&str] = &[
    "actions",
    "connectors",
    "index",
    "jobs",
    "misc",
    "pipes",
    "pipelines",
    "plugins",
    "tokens",
    "users",
    "version",
    "engine",
];

/// The path the API host routes a request on: `path` percent-decoded once, as uvicorn decodes it
/// (`urllib.parse.unquote`; invalid UTF-8 becomes U+FFFD). The server's own routes match the
/// path as sent, but a request no route matches goes to the host, which serves `/%64ocs` as
/// `/docs`. So every decision about such a request (its route group, its path-prefix rate
/// limit, whether it may be forwarded) is made on this path, never on the encoded spelling.
pub fn decoded_path(path: &str) -> std::borrow::Cow<'_, str> {
    if path.contains('%') {
        std::borrow::Cow::Owned(crate::native::percent_decode(path))
    } else {
        std::borrow::Cow::Borrowed(path)
    }
}

/// The route group of a request path (for rate limits and the allowlist), classified on the
/// [`decoded_path`].
pub fn route_group_of(path: &str) -> &'static str {
    let path = decoded_path(path);
    let first = path.trim_start_matches('/').split('/').next().unwrap_or("");
    match first {
        "" => "index",
        "pipes" | "metadata" => "pipes",
        "pipelines" => "pipelines",
        "actions" | "execute" => "actions",
        "connectors" => "connectors",
        "jobs" | "logs" => "jobs",
        "users" | "teams" => "users",
        "tokens" => "tokens",
        "plugins" => "plugins",
        "version" => "version",
        "login" => "login",
        "engine" => "engine",
        "info" | "chaining" | "healthcheck" | "favicon.ico" | "id" => "misc",
        "docs" | "redoc" | "openapi.json" => "docs",
        "mcp" => "mcp",
        "webterm" | "websocket" => "webterm",
        "_mrsm" => "internal",
        _ if first.starts_with("jobs") => "jobs",
        _ => "other",
    }
}

/// The parts of a request every handler needs: the state, the headers and the query.
#[derive(Clone)]
pub struct Ctx {
    /// The server state.
    pub state: AppState,
    /// The request headers.
    pub headers: HeaderMap,
    /// The query parameters.
    pub query: Query,
    /// The default instance of the caller's team ([`Ctx::scope_instance`]), used when the
    /// request names none.
    team_instance: std::sync::OnceLock<String>,
    engine_selection: std::sync::OnceLock<engine::selection::SelectedEngine>,
}

impl Ctx {
    pub(crate) fn selected_engine(
        &self,
        caller: &crate::access::Access,
    ) -> Result<engine::selection::SelectedEngine, ApiError> {
        if let Some(selected) = self.engine_selection.get() {
            return Ok(selected.clone());
        }
        let selected =
            self.state
                .selected_engines
                .select(self, caller, &self.state.self_api_bindings)?;
        let _ = self.engine_selection.set(selected.clone());
        Ok(self.engine_selection.get().cloned().unwrap_or(selected))
    }
    /// `instance_keys` (`Optional[str] = None`): the request's, else the default instance of the
    /// caller's team ([`Ctx::scope_instance`], applied when the request is read), else `None`
    /// (the server's own).
    pub fn instance_keys(&self) -> Option<String> {
        self.query
            .opt_str("instance_keys")
            .or_else(|| self.team_instance.get().cloned())
    }

    /// Apply the caller's teams to the request's instance: an instance the request names must be
    /// the server's own or one the caller's teams may use (`403`), and a request that names none
    /// uses the default instance of the caller's team, when it has one and the server serves it.
    pub fn scope_instance(&self, caller: &crate::access::Access) -> Result<(), ApiError> {
        if caller.no_auth || caller.is_admin() {
            return Ok(());
        }
        match self.query.opt_str("instance_keys") {
            Some(keys) => {
                let own = keys == self.state.config.instance_keys
                    || keys == self.state.instance().connector_keys();
                if !own && !crate::access::guard::may_use_connector(&self.state, caller, &keys) {
                    return Err(ApiError::new(
                        403,
                        format!("The instance '{keys}' is not available to your teams."),
                    ));
                }
            }
            None => {
                if let Some(keys) = &caller.principal.grants.instance
                    && self.state.get_api_connector(Some(keys)).is_ok()
                {
                    let _ = self.team_instance.set(keys.clone());
                }
            }
        }
        Ok(())
    }
}

impl FromRequestParts<AppState> for Ctx {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        let ctx = Ctx {
            state: state.clone(),
            headers: parts.headers.clone(),
            query: Query::parse(parts.uri.query()),
            team_instance: std::sync::OnceLock::new(),
            engine_selection: Default::default(),
        };
        // The request's instance follows the caller's teams (5.1), whatever order the handler
        // reads it and authorizes in. A request without valid credentials is the handler's to
        // refuse.
        if let Some(caller) = crate::access::instance_scope(state, &ctx.headers).await {
            ctx.scope_instance(&caller)?;
        }
        Ok(ctx)
    }
}

/// Marks a response produced by the router's fallback (no route matched).
#[derive(Debug, Clone, Copy)]
pub struct Unmatched;

async fn fallback(State(state): State<AppState>, req: Request) -> Response {
    let req = match extensions::api_fallback(state.clone(), req).await {
        std::ops::ControlFlow::Break(response) => return response,
        std::ops::ControlFlow::Continue(req) => req,
    };
    // The Dash console is the Python host's (D21): proxied when mounted, else the pointer page.
    if crate::web::is_console_path(&decoded_path(req.uri().path())) {
        return crate::web::console_entry(state, req).await;
    }
    if let Some(host) = state.host.clone()
        && host.is_active()
        && is_proxyable(&state.config, req.uri().path())
    {
        // 5.1: a host that would serve an isolated team's request without its check does not.
        if let Some(refused) = crate::access::outdated_host_refusal(&state, req.headers()).await {
            return refused;
        }
        return host.forward(req).await;
    }
    let mut resp = ApiError::not_found().into_response();
    resp.extensions_mut().insert(Unmatched);
    resp
}

async fn method_not_allowed() -> Response {
    ApiError::method_not_allowed().into_response()
}

/// The client address used as the rate-limit key: the peer (when known), or the first
/// untrusted `X-Forwarded-For` hop when the peer is in `forwarded_allow_ips`.
pub fn client_key(state: &AppState, req: &Request) -> String {
    let peer = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|c| c.0.ip().to_string());
    let trusted = |ip: &str| {
        state
            .config
            .forwarded_allow_ips
            .iter()
            .any(|p| p == "*" || p == ip)
    };
    let peer_trusted = peer.as_deref().is_none_or(trusted);
    if state.config.proxy_headers
        && peer_trusted
        && let Some(fwd) = req
            .headers()
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
    {
        let hops: Vec<&str> = fwd
            .split(',')
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .collect();
        if let Some(h) = hops.iter().rev().find(|h| !trusted(h)).or(hops.first()) {
            return (*h).to_string();
        }
    }
    peer.unwrap_or_else(|| "unknown".into())
}

/// The rate limiter as a middleware (`api:permissions:rate_limits`): the router applies it to
/// every route it serves, and the routes `meerschaum-web` merges in (the log stream, the
/// terminal) must pass through it too. A path-prefix key (`/my-plugin`) limits the paths under
/// it in one bucket per client; a route-group pattern limits each matching group. Both match the
/// [`decoded_path`], so an encoded spelling (`/my%2Dplugin`) counts against the same limit.
pub async fn rate_limit(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let path = decoded_path(req.uri().path());
    let group = route_group_of(&path);
    if let Some((bucket, limit)) = state.config.rate_limit_for_request(&path, group) {
        let key = client_key(&state, &req);
        if let Err(retry_after) = state.rate_limiter.check(&bucket, &key, limit) {
            let mut resp = ApiError::new(429, "Rate limit exceeded.").into_response();
            if let Ok(v) =
                axum::http::HeaderValue::from_str(&retry_after.as_secs().max(1).to_string())
            {
                resp.headers_mut().insert(header::RETRY_AFTER, v);
            }
            return resp;
        }
    }
    next.run(req).await
}

/// Whether an unmatched path may be proxied to the API host (§7.3): never the host's internal
/// routes (`/_mrsm/`), and never a core route group the allowlist removed, so that
/// `api:permissions:routes:allowlist` cannot be bypassed by a plugin serving the same path.
/// Decided on the [`decoded_path`]: the host would serve `/%64ocs` as `/docs`.
pub fn is_proxyable(cfg: &crate::config::ServerConfig, path: &str) -> bool {
    let path = decoded_path(path);
    let path = path.as_ref();
    if path.starts_with(crate::mcp::federation::INTERNAL_PREFIX) {
        return false;
    }
    // `--no-dash` serves no console and no plugin pages: nothing under `/dash` is forwarded.
    if cfg.no_dash && crate::web::is_console_path(path) {
        return false;
    }
    let group = route_group_of(path);
    // The terminal is served here or not at all (`--no-webterm`, `--no-dash`); the API host
    // no longer mounts it, so forwarding would only ask the host for a route it lacks.
    if group == "webterm" {
        return false;
    }
    // The public preset serves no API docs and only part of `misc`: the host's own routes must
    // not stand in for the server's.
    if (group == "docs" && !cfg.openapi_enabled) || (group == "misc" && !cfg.serves_full_misc()) {
        return false;
    }
    if cfg
        .routes_disabled
        .iter()
        .any(|p| crate::config::fnmatch(group, p))
    {
        return false;
    }
    let core = CORE_ROUTE_GROUPS.contains(&group) || group == "mcp";
    !(core && !cfg.route_group_is_allowed(group))
}

/// Registers one route group.
type AddRoutes = fn(Router<AppState>, &crate::config::ServerConfig) -> Router<AppState>;

/// Build the application router for a state (with the default MCP server).
pub fn router(state: AppState) -> Router {
    let mcp = std::sync::Arc::new(crate::mcp::McpServer::for_state(&state));
    router_with_mcp(state, mcp)
}

/// Build the application router with a configured MCP server (backend, federation).
pub fn router_with_mcp(state: AppState, mcp: std::sync::Arc<crate::mcp::McpServer>) -> Router {
    let cfg = state.config.clone();
    let mut app: Router<AppState> = Router::new();
    // Login is independent of the allowlist for compatibility; explicit disabling wins.
    if !cfg
        .routes_disabled
        .iter()
        .any(|p| crate::config::fnmatch("login", p))
    {
        app = login::routes(app);
    }
    execute::start_cleanup(&state);
    let groups: [(&str, AddRoutes); 19] = [
        ("actions", actions::routes),
        ("actions", execute::routes),
        ("connectors", connectors::routes),
        ("index", misc::index_routes),
        ("jobs", jobs::routes),
        ("misc", misc::routes),
        ("pipes", pipes::routes),
        ("pipes", source_fetch::routes),
        ("pipes", graph_plan::routes),
        ("pipes", graph_batch::routes),
        ("pipelines", pipelines::routes),
        ("plugins", plugins::routes),
        ("tokens", tokens::routes),
        ("users", users::routes),
        ("users", teams::routes),
        ("version", version::routes),
        ("engine", engine::routes),
        ("engine", sync_status::routes),
        ("engine", metrics::routes),
    ];
    for (group, add) in groups {
        if cfg.route_group_is_allowed(group) {
            app = add(app, &cfg);
        }
    }
    // Registered like v4: when `api:mcp:enabled` and the `mcp` group is allowed.
    if cfg.mcp.enabled && cfg.route_group_is_allowed("mcp") {
        app = crate::mcp::http::routes(app, mcp);
    }
    app = docs::routes(app, &cfg);
    // Each route's request body is bounded by its own allowance (`api:limits`, chosen per route,
    // so a smaller default never caps a larger allowance such as pipe data) before anything
    // reads it. A route layer: requests no route matches are the API host proxy's to limit.
    if app.has_routes() {
        app = app.route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            limit_body,
        ));
        // Plugin and proxy routes handle their own content encodings.
        app = app.route_layer(axum::middleware::from_fn(
            crate::compression::upload::negotiate,
        ));
    }
    // The host mounts `/static` too (`meerschaum.api`, and the Dash console's own files): when a
    // host runs, its mount answers it (the server never shadows it); else the server serves the
    // directory itself, as v4 did.
    if let Some(static_path) = cfg.static_path.clone()
        && !state.host.as_ref().is_some_and(|host| host.is_active())
    {
        app = app.nest_service("/static", tower_http::services::ServeDir::new(static_path));
    }
    app.layer(axum::middleware::from_fn_with_state(
        state.clone(),
        crate::access::acting_team_layer,
    ))
    .layer(axum::middleware::from_fn_with_state(
        state.clone(),
        crate::web::protect_sessions,
    ))
    .fallback(fallback)
    .method_not_allowed_fallback(method_not_allowed)
    .layer(axum::middleware::from_fn_with_state(
        state.clone(),
        rate_limit,
    ))
    .layer(axum::middleware::from_fn_with_state(
        state.clone(),
        crate::executor::callbacks::guard,
    ))
    // Outside the rest: the v5-only routes answer every error (the rate limiter's too) in one shape.
    .layer(axum::middleware::from_fn_with_state(
        state.clone(),
        crate::envelope::v5_errors,
    ))
    // Around everything: it sees each response as the client would have got it.
    .layer(axum::middleware::from_fn_with_state(
        std::sync::Arc::new(crate::compression::CompressedAssets::default()),
        crate::compression::respond,
    ))
    .with_state(state)
}

/// The pipe data sync route (`POST`), the one route with `api:limits:data_bytes`.
pub const PIPE_DATA_ROUTE: &str = "/pipes/{connector_keys}/{metric_key}/{location_key}/data";

/// Which allowance a route's request body has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyClass {
    /// `api:limits:auth_bytes`: `/login`, `/users/register`, `/tokens/*`.
    Auth,
    /// `api:limits:body_bytes`: every other route (JSON and form bodies, `/execute`, MCP).
    Body,
    /// `api:limits:data_bytes`: pipe data sync ([`PIPE_DATA_ROUTE`]).
    Data,
    /// A fixed limit of the route's own: the engine routes ([`engine::ENGINE_BODY_LIMIT`]) and
    /// plugin uploads ([`plugins::ARCHIVE_MAX_BYTES`]).
    Fixed(usize),
}

impl BodyClass {
    /// The allowance of a `method` request to the route registered as `route` (its pattern).
    pub fn of(method: &Method, route: &str) -> BodyClass {
        if route == meerschaum_connector_api::routes::LOGIN
            || route == "/users/register"
            || route == "/tokens"
            || route.starts_with("/tokens/")
        {
            BodyClass::Auth
        } else if route == PIPE_DATA_ROUTE && *method == Method::POST {
            BodyClass::Data
        } else if route == source_fetch::ROUTE {
            BodyClass::Fixed(meerschaum_connector_api::source_fetch::MAX_REQUEST_BYTES)
        } else if route.starts_with("/engine/") {
            BodyClass::Fixed(engine::ENGINE_BODY_LIMIT)
        } else if matches!(
            route,
            "/plugins/{name}" | "/plugins/{name}/artifacts/{target}"
        ) && *method == Method::POST
        {
            BodyClass::Fixed(plugins::ARCHIVE_MAX_BYTES)
        } else {
            BodyClass::Body
        }
    }

    /// The limit of this allowance (`None`: no limit, `null` in the config).
    pub fn limit(self, limits: &BodyLimits) -> Option<usize> {
        match self {
            BodyClass::Auth => limits.auth,
            BodyClass::Body => limits.body,
            BodyClass::Data => limits.data,
            BodyClass::Fixed(limit) => Some(limit),
        }
    }
}

/// `413` for a body over `limit` bytes.
pub fn body_too_large(limit: usize) -> ApiError {
    ApiError::new(
        413,
        format!(
            "The request body is larger than this route accepts ({limit} bytes, `api:limits`)."
        ),
    )
}

/// Whether `error` (or an error it wraps) is a body read stopped by a length limit.
pub fn exceeded_length_limit(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if error.is::<http_body_util::LengthLimitError>() {
            return true;
        }
        current = error.source();
    }
    false
}

/// The length a request says its body has: `Content-Length`, or what the body itself knows.
fn declared_length(req: &Request) -> u64 {
    use axum::body::HttpBody as _;
    let header = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0);
    header.max(req.body().size_hint().lower())
}

/// Apply `limit` to a request before anything reads its body: a declared length over it is
/// refused at once (`413`, nothing is read), and the body is capped at `limit`, so a chunked body
/// fails when it streams past it ([`body_bytes`] answers `413`). Nothing is buffered here.
pub fn limit_request(req: Request, limit: Option<usize>) -> Result<Request, ApiError> {
    let Some(limit) = limit else {
        return Ok(req);
    };
    if declared_length(&req) > limit as u64 {
        return Err(body_too_large(limit));
    }
    Ok(req.map(|body| Body::new(http_body_util::Limited::new(body, limit))))
}

/// The route layer of [`BodyClass`]: each matched route's request body is limited by its own
/// allowance (`api:limits`) before its handler (and its authentication) runs.
pub async fn limit_body(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let class = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map_or(BodyClass::Body, |route| {
            BodyClass::of(req.method(), route.as_str())
        });
    match limit_request(req, class.limit(&state.config.limits)) {
        Ok(req) => next.run(req).await,
        Err(error) => error.into_response(),
    }
}

/// Read a request body to bytes (Starlette's `await request.body()`), at most `limit` bytes (the
/// route's `api:limits` allowance; `None` only when the operator set it to `null`): `413` past it,
/// whether the body declared its length or streams.
pub async fn body_bytes(body: Body, limit: Option<usize>) -> Result<bytes::Bytes, ApiError> {
    if let Some(limit) = limit {
        use axum::body::HttpBody as _;
        if body.size_hint().lower() > limit as u64 {
            return Err(body_too_large(limit));
        }
    }
    let max = limit.unwrap_or(usize::MAX);
    axum::body::to_bytes(body, max).await.map_err(|e| {
        if exceeded_length_limit(&e) {
            body_too_large(max)
        } else {
            ApiError::exception("Failed to read the request body", e)
        }
    })
}

/// Parse an `application/x-www-form-urlencoded` body into ordered pairs.
pub fn parse_form(body: &[u8]) -> Vec<(String, String)> {
    meerschaum_connector_api::wire::parse_query(&String::from_utf8_lossy(body))
}

/// The last value of a form field.
pub fn form_get<'a>(form: &'a [(String, String)], key: &str) -> Option<&'a str> {
    form.iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

/// Parse a form body that is either urlencoded or `multipart/form-data` (text fields only).
pub async fn read_form(headers: &HeaderMap, body: bytes::Bytes) -> Vec<(String, String)> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if ct.starts_with("multipart/form-data")
        && let Some(boundary) = ct.split("boundary=").nth(1)
    {
        return parse_multipart_text(&body, boundary.trim_matches('"'));
    }
    parse_form(&body)
}

fn parse_multipart_text(body: &[u8], boundary: &str) -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(body);
    let delim = format!("--{boundary}");
    let mut out = Vec::new();
    for part in text.split(&delim) {
        let part = part.trim_start_matches("\r\n");
        let Some((head, content)) = part.split_once("\r\n\r\n") else {
            continue;
        };
        let Some(name) = head
            .split(';')
            .map(str::trim)
            .find_map(|p| p.strip_prefix("name="))
        else {
            continue;
        };
        let name = name.split("\r\n").next().unwrap_or(name).trim_matches('"');
        out.push((
            name.to_string(),
            content.trim_end_matches("\r\n").to_string(),
        ));
    }
    out
}

/// A `Method` and `Uri` pair for logs (never with credentials).
pub fn describe(method: &Method, uri: &Uri) -> String {
    format!("{method} {}", uri.path())
}

/// `200` with an empty-bodied redirect (Starlette's `RedirectResponse`, 307).
pub fn redirect(url: &str) -> Response {
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(header::LOCATION, url.to_string())],
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups() {
        assert_eq!(route_group_of("/pipes/a/b/c/data"), "pipes");
        assert_eq!(route_group_of("/metadata"), "pipes");
        assert_eq!(route_group_of("/logs/x/ws"), "jobs");
        assert_eq!(route_group_of("/jobsx/prompt_kwargs"), "jobs");
        assert_eq!(route_group_of("/"), "index");
        assert_eq!(route_group_of("/favicon.ico"), "misc");
        assert_eq!(route_group_of("/plugin-route"), "other");
        assert_eq!(route_group_of("/mcp"), "mcp");
        assert_eq!(route_group_of("/_mrsm/host/mcp"), "internal");
    }

    #[test]
    fn encoded_paths_are_classified_like_the_decoded_path() {
        // The API host (uvicorn) routes on the percent-decoded path; so does every classification.
        assert_eq!(route_group_of("/%64ocs"), "docs");
        assert_eq!(route_group_of("/openapi%2Ejson"), "docs");
        assert_eq!(route_group_of("/r%65doc"), "docs");
        assert_eq!(route_group_of("/%70ipes%2Fa/b"), "pipes");
        assert_eq!(route_group_of("/%5Fmrsm/host/registry"), "internal");
        assert_eq!(route_group_of("/%6Aobsx"), "jobs");
        assert_eq!(decoded_path("/a%2Fb%20c%C3%A9"), "/a/b cé");
        // Decoded once, like `urllib.parse.unquote`: `%2564` is `%64`, not `d`.
        assert_eq!(decoded_path("/%2564ocs"), "/%64ocs");
        // A `%` that starts no escape stays; invalid UTF-8 becomes U+FFFD.
        assert_eq!(decoded_path("/100%"), "/100%");
        assert_eq!(decoded_path("/%zz%4"), "/%zz%4");
        assert_eq!(decoded_path("/%FF"), "/\u{FFFD}");
        assert!(matches!(
            decoded_path("/plain"),
            std::borrow::Cow::Borrowed("/plain")
        ));

        let root = tempfile::tempdir().unwrap();
        let mut cfg = crate::config::ServerConfig::for_root("sql:main", root.path());
        assert!(!is_proxyable(&cfg, "/%5Fmrsm/host/registry"));
        assert!(!is_proxyable(&cfg, "/%77ebterm/x"));
        assert!(is_proxyable(&cfg, "/%64ocs"));
        cfg.routes_disabled = vec!["docs".into()];
        assert!(!is_proxyable(&cfg, "/%64ocs"));
        cfg.routes_disabled.clear();
        cfg.no_dash = true;
        assert!(!is_proxyable(&cfg, "/%64ash/pipes"));
        cfg.no_dash = false;
        cfg.public = true;
        cfg.openapi_enabled = false;
        for path in [
            "/%64ocs",
            "/openapi%2Ejson",
            "/r%65doc",
            "/%69nfo",
            "/%70ipes/keys",
        ] {
            assert!(!is_proxyable(&cfg, path), "{path}");
        }
        assert!(is_proxyable(&cfg, "/my%2Dplugin/x"));
        // The v5 routes' error shape follows the decoded path too.
        assert!(crate::envelope::is_v5_path("/%65ngine/runs"));
    }

    #[test]
    fn console_paths_are_proxyable_unless_no_dash() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = crate::config::ServerConfig::for_root("sql:main", root.path());
        assert!(crate::web::is_console_path("/dash"));
        assert!(crate::web::is_console_path("/dash/pipes"));
        assert!(!crate::web::is_console_path("/dashboard"));
        assert!(!crate::web::is_console_path("/dash-board/x"));
        assert!(is_proxyable(&cfg, "/dash/pipes"));
        // The host's internal routes and the terminal never go to the host.
        assert!(!is_proxyable(&cfg, "/_mrsm/host/status"));
        assert!(!is_proxyable(&cfg, "/webterm/abc"));
        cfg.no_dash = true;
        assert!(!is_proxyable(&cfg, "/dash"));
        assert!(!is_proxyable(&cfg, "/dash/pipes"));
        // Plugin routes are still the host's.
        assert!(is_proxyable(&cfg, "/plugin-route"));
    }

    #[test]
    fn multipart_text_fields() {
        let body = b"--XX\r\nContent-Disposition: form-data; name=\"username\"\r\n\r\nalice\r\n--XX\r\nContent-Disposition: form-data; name=\"password\"\r\n\r\np w\r\n--XX--\r\n";
        let f = parse_multipart_text(body, "XX");
        assert_eq!(form_get(&f, "username"), Some("alice"));
        assert_eq!(form_get(&f, "password"), Some("p w"));
    }
}
