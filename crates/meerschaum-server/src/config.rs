//! Server configuration: the `api:*` config keys, the `start api` flags, and the v5 renames.
//!
//! `api:uvicorn:*` keys are honored with a deprecation notice and mapped to `api:server:*`
//! (§11.2); `api:permissions:rate_limits` is new in v5 (§7.1).

use std::path::PathBuf;
use std::time::Duration;

use indexmap::IndexMap;
use meerschaum_core::config::paths::PathValue;
use meerschaum_core::{Config, Map, Value};

/// The `start api` flags (`meerschaum/actions/api.py`).
#[derive(Debug, Clone, Default)]
pub struct ServerFlags {
    /// `-i` / `--instance`: the instance keys (default `meerschaum:api_instance`).
    pub instance: Option<String>,
    /// `--host`.
    pub host: Option<String>,
    /// `-p` / `--port`.
    pub port: Option<u16>,
    /// `--production`.
    pub production: bool,
    /// `--secure`: only admins may execute actions (`api:permissions:actions:non_admin = false`).
    pub secure: bool,
    /// `--private`: require authentication on every endpoint.
    pub private: bool,
    /// `--no-auth` / `--insecure`.
    pub no_auth: bool,
    /// `--debug`.
    pub debug: bool,
    /// `--no-dash`.
    pub no_dash: bool,
    /// `--no-webterm`.
    pub no_webterm: bool,
    /// `--public`: the public preset (`api:permissions:preset: public`).
    pub public: bool,
    /// `--keyfile`: serve HTTPS with this private key (with `--certfile`; [`crate::tls`]). An
    /// empty value turns off a key set in the config.
    pub keyfile: Option<String>,
    /// `--certfile`: serve HTTPS with this certificate chain (with `--keyfile`).
    pub certfile: Option<String>,
}

/// A rate limit for one route group (`api:permissions:rate_limits:<group>`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateLimit {
    /// The number of requests allowed per window (the bucket size).
    pub requests: u32,
    /// The window.
    pub per: Duration,
}

/// The default `api:limits:auth_bytes`: `/login`, `/users/register` and `/tokens/*` (64 KiB).
pub const DEFAULT_AUTH_BYTES: usize = 64 * 1024;
/// The default `api:limits:body_bytes`: every other JSON or form body, `/execute` and MCP
/// (16 MiB).
pub const DEFAULT_BODY_BYTES: usize = 16 * 1024 * 1024;
/// The default `api:limits:data_bytes`: pipe data sync (`POST /pipes/{...}/data`, 1 GiB).
pub const DEFAULT_DATA_BYTES: usize = 1024 * 1024 * 1024;
/// The default `api:limits:proxy_bytes`: a request forwarded to the Python API host, Dash
/// callbacks included (16 MiB).
pub const DEFAULT_PROXY_BYTES: usize = 16 * 1024 * 1024;
/// The default `api:host:response_seconds`: how long the proxy waits for the API host to start
/// answering a request.
pub const DEFAULT_HOST_RESPONSE_SECONDS: u64 = 300;
/// The longest `api:host:response_seconds` (larger values are refused as overflowing).
const MAX_HOST_RESPONSE_SECONDS: f64 = 1e9;
/// The default `api:shutdown:grace_seconds`: how long a stopping server lets the requests in
/// progress finish. Under Docker's default stop timeout (10 s, then `SIGKILL`).
pub const DEFAULT_SHUTDOWN_GRACE_SECONDS: u64 = 8;

/// `api:limits` (new in v5; v4 had none): the largest request body each kind of route accepts,
/// enforced before the body is buffered (a declared `Content-Length` over the limit is refused at
/// once, a chunked body when it streams past it), with `413`. `None` is no limit: the key was set
/// to `null` on purpose. Response bodies, downloads and streams are never limited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyLimits {
    /// `auth_bytes`: `/login`, `/users/register` and `/tokens/*`.
    pub auth: Option<usize>,
    /// `body_bytes`: every other route's JSON or form body, `/execute` and MCP.
    pub body: Option<usize>,
    /// `data_bytes`: the authenticated pipe data sync route (`POST /pipes/{...}/data`), on
    /// both the wire and decoded bytes. Engine routes and plugin uploads keep their fixed limits.
    pub data: Option<usize>,
    /// `proxy_bytes`: a request forwarded to the Python API host (plugin routes, Dash callbacks),
    /// counted as it streams and never buffered.
    pub proxy: Option<usize>,
}

impl Default for BodyLimits {
    fn default() -> Self {
        BodyLimits {
            auth: Some(DEFAULT_AUTH_BYTES),
            body: Some(DEFAULT_BODY_BYTES),
            data: Some(DEFAULT_DATA_BYTES),
            proxy: Some(DEFAULT_PROXY_BYTES),
        }
    }
}

/// The keys of `api:limits`.
const LIMIT_KEYS: &[&str] = &["auth_bytes", "body_bytes", "data_bytes", "proxy_bytes"];

/// The largest float taken as a whole number of bytes (2^53, the last exactly representable).
const MAX_EXACT_FLOAT: f64 = 9_007_199_254_740_992.0;

/// One `api:limits` value: a whole number of bytes of at least 1 (an integer, a whole float such
/// as `1e9`, or digits in a string), or `null` for no limit. Anything else is an error, and the
/// server refuses to start: a typo never turns a limit off.
fn limit_bytes(
    key: &str,
    value: Option<&Value>,
    default: usize,
    errors: &mut Vec<String>,
) -> Option<usize> {
    let value = match value {
        None => return Some(default),
        Some(Value::Null) => return None,
        Some(value) => value,
    };
    let number = match value {
        Value::Int(n) => u64::try_from(*n).ok(),
        Value::Float(f)
            if f.is_finite() && f.fract() == 0.0 && *f >= 0.0 && *f <= MAX_EXACT_FLOAT =>
        {
            Some(*f as u64)
        }
        Value::Str(text)
            if !text.trim().is_empty() && text.trim().bytes().all(|b| b.is_ascii_digit()) =>
        {
            text.trim().parse::<u64>().ok()
        }
        _ => None,
    };
    match number
        .filter(|n| *n >= 1)
        .and_then(|n| usize::try_from(n).ok())
    {
        Some(bytes) => Some(bytes),
        None => {
            errors.push(format!(
                "`api:limits:{key}` must be a whole number of bytes of at least 1, or null for no \
                 limit; got {} ({}).",
                value.py_str(),
                value.type_name()
            ));
            Some(default)
        }
    }
}

/// `api:limits` ([`BodyLimits`]): defaults for missing keys; errors for unusable values.
pub fn parse_body_limits(
    limits: Option<&Value>,
    notices: &mut Vec<String>,
    errors: &mut Vec<String>,
) -> BodyLimits {
    let defaults = BodyLimits::default();
    let map = match limits {
        None | Some(Value::Null) => return defaults,
        Some(Value::Map(map)) => map,
        Some(other) => {
            errors.push(format!(
                "`api:limits` must be a mapping of {} to byte counts; got {}.",
                LIMIT_KEYS.join(", "),
                other.type_name()
            ));
            return defaults;
        }
    };
    let unknown: Vec<&str> = map
        .keys()
        .map(String::as_str)
        .filter(|key| !LIMIT_KEYS.contains(key))
        .collect();
    if !unknown.is_empty() {
        notices.push(format!(
            "Unknown key(s) in `api:limits`: {} (known: {}).",
            unknown.join(", "),
            LIMIT_KEYS.join(", ")
        ));
    }
    BodyLimits {
        auth: limit_bytes(
            "auth_bytes",
            map.get("auth_bytes"),
            DEFAULT_AUTH_BYTES,
            errors,
        ),
        body: limit_bytes(
            "body_bytes",
            map.get("body_bytes"),
            DEFAULT_BODY_BYTES,
            errors,
        ),
        data: limit_bytes(
            "data_bytes",
            map.get("data_bytes"),
            DEFAULT_DATA_BYTES,
            errors,
        ),
        proxy: limit_bytes(
            "proxy_bytes",
            map.get("proxy_bytes"),
            DEFAULT_PROXY_BYTES,
            errors,
        ),
    }
}

/// `api:host:response_seconds`: how long the proxy waits for the API host's response headers
/// (default [`DEFAULT_HOST_RESPONSE_SECONDS`]; `null`: no limit). A value that is not a positive
/// number of seconds is an error.
pub fn parse_host_response_timeout(
    value: Option<&Value>,
    errors: &mut Vec<String>,
) -> Option<Duration> {
    let default = Duration::from_secs(DEFAULT_HOST_RESPONSE_SECONDS);
    let value = match value {
        None => return Some(default),
        Some(Value::Null) => return None,
        Some(value) => value,
    };
    let seconds = match value {
        Value::Int(n) => Some(*n as f64),
        Value::Float(f) => Some(*f),
        Value::Str(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|s| s.is_finite() && *s > 0.0 && *s <= MAX_HOST_RESPONSE_SECONDS);
    match seconds {
        Some(seconds) => Some(Duration::from_secs_f64(seconds)),
        None => {
            errors.push(format!(
                "`api:host:response_seconds` must be a positive number of seconds, or null for no \
                 limit; got {} ({}).",
                value.py_str(),
                value.type_name()
            ));
            Some(default)
        }
    }
}

/// `api:shutdown:grace_seconds` (v5): how long a server told to stop (`SIGTERM` / `SIGINT`)
/// waits for the requests in progress (default [`DEFAULT_SHUTDOWN_GRACE_SECONDS`]; `0`: stop at
/// once, as before 5.0). A value that is not a number of seconds `>= 0` is an error.
pub fn parse_shutdown_grace(value: Option<&Value>, errors: &mut Vec<String>) -> Duration {
    let default = Duration::from_secs(DEFAULT_SHUTDOWN_GRACE_SECONDS);
    let map = match value {
        None | Some(Value::Null) => return default,
        Some(Value::Map(map)) => map,
        Some(other) => {
            errors.push(format!(
                "`api:shutdown` must be a mapping (`grace_seconds`); got {}.",
                other.type_name()
            ));
            return default;
        }
    };
    let value = match map.get("grace_seconds") {
        None | Some(Value::Null) => return default,
        Some(value) => value,
    };
    let seconds = match value {
        Value::Int(n) => Some(*n as f64),
        Value::Float(f) => Some(*f),
        Value::Str(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|s| s.is_finite() && *s >= 0.0 && *s <= MAX_HOST_RESPONSE_SECONDS);
    match seconds {
        Some(seconds) => Duration::from_secs_f64(seconds),
        None => {
            errors.push(format!(
                "`api:shutdown:grace_seconds` must be a number of seconds (0 or more); got {} \
                 ({}).",
                value.py_str(),
                value.type_name()
            ));
            default
        }
    }
}

/// The name of the public preset (`api:permissions:preset: public`, `start api --public`).
pub const PUBLIC_PRESET: &str = "public";

/// The core route groups the public preset keeps: `/version` and, of the `misc` group, only
/// `/healthcheck` and `/favicon.ico` (see [`ServerConfig::serves_full_misc`]). `/login` is served
/// unless explicitly disabled, as always; plugin routes and pages are not core groups.
pub const PUBLIC_ROUTE_GROUPS: &[&str] = &["version", "misc"];

/// The route groups a rate limit may name (`api:permissions:rate_limits:<group>`), besides glob
/// patterns over them and path prefixes (`/my-plugin`): the core groups and the groups of the
/// routes outside them ([`crate::routes::route_group_of`]).
pub const RATE_LIMIT_GROUPS: &[&str] = &[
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
    "login",
    "docs",
    "mcp",
    "webterm",
    "internal",
    "other",
];

/// The resolved server configuration.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// The instance keys served (`mrsm_instance`).
    pub instance_keys: String,
    /// The bind host (`api:server:host`, formerly `api:uvicorn:host`).
    pub host: String,
    /// The bind port.
    pub port: u16,
    /// `--production`.
    pub production: bool,
    /// `--private`.
    pub private: bool,
    /// `--no-auth`.
    pub no_auth: bool,
    /// `--debug` (registers `/id`).
    pub debug: bool,
    /// `--no-dash`.
    pub no_dash: bool,
    /// `--no-webterm` (also implied by `--no-auth`).
    pub no_webterm: bool,
    /// The Meerschaum version reported by `/version`, `/version/mrsm` and `/info`.
    pub version: String,
    /// `MRSM_SERVER_ID`.
    pub server_id: String,
    /// `api:permissions:registration:users` (default `false` since 5.0.0rc15: self-registration is
    /// off). While the user store has no users, registration is open anyway and the first
    /// account is an administrator (`POST /users/register`).
    pub registration_users: bool,
    /// The role of users without permissions of their own (`api:permissions:default_role`:
    /// `viewer`, `editor` or `operator`; default `editor`). Meerschaum 4's
    /// `api:permissions:actions:non_admin: true`, set in the config, makes it `operator` unless
    /// `default_role` names another role.
    pub default_role: String,
    /// `api:permissions:registration:pipes`.
    pub registration_pipes: bool,
    /// `api:permissions:registration:plugins`.
    pub registration_plugins: bool,
    /// `api:permissions:actions:non_admin` (forced `false` by `--secure`).
    pub actions_non_admin: bool,
    /// `system:api:permissions:actions:non_admin`, which `is_user_allowed_to_execute()` reads.
    ///
    /// PARITY: `core/User/__init__.py:44` reads a `system:` key that the default config does not
    /// define, so non-admin users and tokens are refused by the actions and jobs routes.
    pub system_actions_non_admin: bool,
    /// `api:permissions:chaining:child_apis`.
    pub chaining_child_apis: bool,
    /// `api:permissions:instances:allow_multiple_instances`.
    pub allow_multiple_instances: bool,
    /// `api:permissions:instances:allowed_instance_keys` (fnmatch patterns).
    pub allowed_instance_keys: Vec<String>,
    /// `api:permissions:routes:allowlist` (fnmatch patterns over route groups). A missing key
    /// (or `null`) means `['*']`; an explicitly empty list serves no core group.
    pub routes_allowlist: Vec<String>,
    /// Explicitly disabled route groups; overrides the allowlist, including login.
    pub routes_disabled: Vec<String>,
    /// The public preset (`api:permissions:preset: public` or `start api --public`): only
    /// `/login`, `/healthcheck`, `/version`, plugin routes and plugin pages are served. The
    /// allowlist's groups other than a bare `*` are served too, and `routes_disabled` still
    /// removes groups (see [`ServerConfig::route_group_is_allowed`]).
    pub public: bool,
    /// Whether `/openapi.json` is served (always, except under the public preset unless the
    /// `docs` group is allowlisted).
    pub openapi_enabled: bool,
    /// Automatic execution retention (success output, failure output, summaries), seconds.
    pub execution_retention: [u64; 3],
    /// `api:permissions:rate_limits` by route-group pattern or path prefix (keys starting with
    /// `/`), in config order (new in v5).
    pub rate_limits: IndexMap<String, RateLimit>,
    /// `api:permissions:log_streams:max`: log streams (`GET /logs/{name}/stream`) one server
    /// follows at once (new in v5; default 32). Each follows a job on a thread of its own.
    pub log_streams_max: usize,
    /// `api:permissions:log_streams:per_user`: the same, per user or token (default 4).
    pub log_streams_per_user: usize,
    /// `api:server:forwarded_allow_ips` (formerly `api:uvicorn:forwarded_allow_ips`).
    pub forwarded_allow_ips: Vec<String>,
    /// `api:server:proxy_headers`.
    pub proxy_headers: bool,
    /// `api:data:max_response_row_limit`.
    pub max_response_row_limit: i64,
    /// `api:data:chunks:ttl_seconds`.
    pub chunks_ttl_seconds: i64,
    /// Whether `/docs` and `/redoc` are served (`not production or docs_in_production`).
    pub docs_enabled: bool,
    /// `api:cache:session_expires_minutes`.
    pub session_expires_minutes: i64,
    /// `api:tokens:default_expiration_days`.
    pub token_default_expiration_days: i64,
    /// `pipes:attributes:local_cache_timeout_seconds`.
    pub attributes_cache_seconds: f64,
    /// `pipes:dtypes:columns_types_cache_seconds`.
    pub columns_types_cache_seconds: f64,
    /// `pipes:verify:chunk_minutes` defaults etc. for core `Pipe` construction.
    pub pipe_defaults: meerschaum_core::pipe::PipeDefaults,
    /// `meerschaum:connectors` (for `/connectors`).
    pub connectors: Map,
    /// `api:grafana` (the Grafana the console signs its users in to; empty when unset).
    pub grafana: Map,
    /// `API_SECRET_KEY_PATH`.
    pub secret_key_path: PathBuf,
    /// Where the generated password of Grafana's administrator is kept (`api:grafana` without
    /// `admin_password`): `.grafana_admin_password` beside the secret key.
    pub grafana_password_path: PathBuf,
    /// `PLUGINS_ARCHIVES_RESOURCES_PATH`.
    pub plugins_archives_path: PathBuf,
    /// Configured plugins directories (`MRSM_PLUGINS_DIR` / `<root>/plugins`).
    pub plugins_dirs: Vec<PathBuf>,
    /// `API_STATIC_PATH` (the Python package's static files), if known.
    pub static_path: Option<PathBuf>,
    /// The root directory (`MRSM_ROOT_DIR`).
    pub root_dir: PathBuf,
    /// Deprecation notices collected while resolving the config (logged at startup).
    pub notices: Vec<String>,
    /// `api:mcp` (the MCP server at `/mcp`, §7.2).
    pub mcp: crate::mcp::McpConfig,
    /// `api:webterm:tmux:enabled`: keep each user's terminal in a tmux session when tmux exists.
    pub webterm_tmux_enabled: bool,
    /// `api:webterm:tmux:session_suffix`: appended to the user name to name the tmux session.
    pub webterm_tmux_session_suffix: String,
    /// `api:webterm:tmux:config`: the tmux configuration file the terminal's tmux server starts
    /// with. `None` (the default) writes and uses Meerschaum's own file in the webterm resources
    /// directory (no status bar, mouse on, no plugins).
    pub webterm_tmux_config: Option<PathBuf>,
    /// `WEBTERM_INTERNAL_RESOURCES_PATH`: where the tmux path keeps the shell's environment file.
    pub webterm_resources_path: PathBuf,
    /// `system.engine.python_team_sandbox` (5.1): how isolated teams' processes are sandboxed.
    /// The web terminal runs without tmux only while an isolated team that may install plugins
    /// exists and Unix sockets are not denied to team code (the probe applies this mode).
    pub team_sandbox_mode: meerschaum_core::team_scope::sandbox::Mode,
    /// Trusted advertised main API origin for executor callbacks (`api.execution.callback_url`).
    pub execution_callback_url: Option<String>,
    /// The private key and certificate of HTTPS (`--keyfile` / `--certfile`,
    /// `api:server:ssl_keyfile` / `ssl_certfile`, 4.1's `api:uvicorn:ssl_*`); none: plain HTTP.
    pub tls: crate::tls::TlsSettings,
    /// Where the loopback-only plain listener of an HTTPS server listens, once
    /// [`crate::tls::prepare`] bound it: the Python API host calls the server back there.
    pub internal_addr: Option<std::net::SocketAddr>,
    /// `api:limits`: the largest request body of each kind of route ([`BodyLimits`]).
    pub limits: BodyLimits,
    /// `api:host:response_seconds`: how long a request forwarded to the API host may wait for
    /// its response headers (`504` after). `None`: no limit. Bodies, streams and websockets are
    /// never timed once the headers arrived.
    pub host_response_timeout: Option<Duration>,
    /// `api:shutdown:grace_seconds`: how long a stopping server drains the requests in progress
    /// (`0`: it stops at once).
    pub shutdown_grace: Duration,
    /// Configuration that cannot be used (an `api:limits` or `api:host` value that is not a
    /// number): the server refuses to start with these ([`crate::state::AppStateBuilder::build`]).
    pub errors: Vec<String>,
}

fn get<'a>(map: &'a Map, keys: &[&str]) -> Option<&'a Value> {
    let mut cur = map.get(*keys.first()?)?;
    for k in &keys[1..] {
        cur = cur.get(k)?;
    }
    Some(cur)
}

fn bool_at(map: &Map, keys: &[&str], default: bool) -> bool {
    match get(map, keys) {
        Some(Value::Null) | None => default,
        Some(v) => v.truthy(),
    }
}

fn int_at(map: &Map, keys: &[&str], default: i64) -> i64 {
    get(map, keys)
        .and_then(meerschaum_core::pyfmt::py_int)
        .unwrap_or(default)
}

fn float_at(map: &Map, keys: &[&str], default: f64) -> f64 {
    get(map, keys).and_then(Value::as_f64).unwrap_or(default)
}

fn str_list(v: Option<&Value>) -> Option<Vec<String>> {
    match v {
        Some(Value::List(items)) => Some(items.iter().map(Value::py_str).collect()),
        Some(Value::Str(s)) => Some(s.split(',').map(|p| p.trim().to_string()).collect()),
        _ => None,
    }
}

fn path_of(config: &Config, name: &str) -> Option<PathBuf> {
    match config.paths().get(name)? {
        PathValue::Path(p) => Some(p),
        PathValue::Name(n) => Some(PathBuf::from(n)),
    }
}

/// The spellings of a rate limit's two numbers: `requests` / `seconds`, or the
/// `max` / `window_seconds` some guides used.
const RATE_LIMIT_KEYS: &[&str] = &["requests", "seconds", "max", "window_seconds"];

/// A rate limit's number, if `v` is one (`10`, `10.0`, `"10"`).
fn rate_number(v: &Value) -> Option<f64> {
    match v {
        Value::Bool(_) => None,
        Value::Str(s) => s.trim().parse::<f64>().ok(),
        other => other.as_f64(),
    }
    .filter(|n| n.is_finite())
}

/// Whether a rate-limit key names something requests can be in: a path prefix (`/my-plugin`), a
/// glob pattern, or one of [`RATE_LIMIT_GROUPS`].
fn known_rate_limit_key(key: &str) -> bool {
    key.starts_with('/') || key.contains(['*', '?', '[']) || RATE_LIMIT_GROUPS.contains(&key)
}

/// `api:permissions:rate_limits`: `{<group pattern or /path>: {requests, seconds}}`, also spelled
/// `{max, window_seconds}`. Entries that cannot be used are skipped with one notice each that
/// names the entry, and so are unknown keys inside an entry.
pub fn parse_rate_limits(
    limits: Option<&Value>,
    notices: &mut Vec<String>,
) -> IndexMap<String, RateLimit> {
    let mut out = IndexMap::new();
    let entries = match limits {
        None | Some(Value::Null) => return out,
        Some(Value::Map(m)) => m,
        Some(other) => {
            notices.push(format!(
                "Ignoring `api:permissions:rate_limits`: expected a mapping of route groups to \
                 {{requests, seconds}}, got {}.",
                other.type_name()
            ));
            return out;
        }
    };
    let groups = RATE_LIMIT_GROUPS.join(", ");
    for (group, spec) in entries {
        let Value::Map(spec) = spec else {
            notices.push(format!(
                "Ignoring the rate limit for '{group}': expected {{requests: N, seconds: S}}, \
                 got {}.",
                spec.type_name()
            ));
            continue;
        };
        let unknown: Vec<&str> = spec
            .keys()
            .map(String::as_str)
            .filter(|k| !RATE_LIMIT_KEYS.contains(k))
            .collect();
        if !unknown.is_empty() {
            notices.push(format!(
                "Unknown key(s) {} in the rate limit for '{group}' (expected `requests` and \
                 `seconds`; `max` and `window_seconds` also work).",
                unknown
                    .iter()
                    .map(|k| format!("`{k}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        // `requests` / `seconds` win when both spellings are given.
        let pick = |a: &str, b: &str| spec.get(a).or_else(|| spec.get(b));
        let requests = pick("requests", "max");
        let seconds = pick("seconds", "window_seconds");
        let Some(requests_value) = requests else {
            notices.push(format!(
                "Ignoring the rate limit for '{group}': it has no `requests` (or `max`)."
            ));
            continue;
        };
        let requests = rate_number(requests_value).filter(|n| *n >= 1.0 && n.fract() == 0.0);
        let Some(requests) = requests else {
            notices.push(format!(
                "Ignoring the rate limit for '{group}': `requests` must be a whole number of at \
                 least 1, got {}.",
                requests_value.py_str()
            ));
            continue;
        };
        let seconds = match seconds {
            // A window of one minute when only the count is given (v5's default).
            None => 60.0,
            Some(v) => match rate_number(v).filter(|n| *n > 0.0) {
                Some(n) => n,
                None => {
                    notices.push(format!(
                        "Ignoring the rate limit for '{group}': `seconds` must be a positive \
                         number, got {}.",
                        v.py_str()
                    ));
                    continue;
                }
            },
        };
        if !known_rate_limit_key(group) {
            notices.push(format!(
                "The rate limit for '{group}' matches no route group (groups: {groups}; use a \
                 path such as '/my-plugin' for plugin routes)."
            ));
        }
        out.insert(
            group.clone(),
            RateLimit {
                requests: if requests >= f64::from(u32::MAX) {
                    u32::MAX
                } else {
                    requests as u32
                },
                // Bounded so `Duration::from_secs_f64` cannot overflow.
                per: Duration::from_secs_f64(seconds.min(1e9)),
            },
        );
    }
    out
}

/// `api:permissions:default_role` resolved by the access model's rule
/// ([`meerschaum_core::access::resolve_default_role`]): a role named there (`viewer`, `editor`,
/// `operator`); when it is not set, Meerschaum 4's `api:permissions:actions:non_admin: true` set
/// in the config means `operator` (non-administrators ran actions and opened the web terminal in
/// 4.1); else `editor`. A value that names no role is `viewer` (the fewest permissions), with a
/// notice.
pub fn resolve_default_role(cfg: &Map, notices: &mut Vec<String>) -> String {
    let configured = get(cfg, &["api", "permissions", "default_role"])
        .filter(|v| !v.is_null())
        .map(Value::py_str);
    let legacy = get(cfg, &["api", "permissions", "actions", "non_admin"])
        .filter(|v| !v.is_null())
        .map(Value::truthy);
    let role = meerschaum_core::access::resolve_default_role(configured.as_deref(), legacy);
    if let Some(text) = configured
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        && meerschaum_core::access::Role::parse(text)
            .is_none_or(|r| !meerschaum_core::access::Role::DEFAULTABLE.contains(&r))
    {
        notices.push(format!(
            "Unknown `api:permissions:default_role` '{text}' (use `viewer`, `editor` or \
             `operator`): users without permissions of their own get the role '{}'.",
            role.name()
        ));
    }
    role.name().to_string()
}

/// Expand a leading `~` of a configured path.
fn expand_home(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty())
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(path)
}

/// The v4 defaults of the `api:uvicorn` keys that moved to `api:server`.
const UVICORN_DEFAULTS: &[(&str, &str)] = &[
    ("host", "0.0.0.0"),
    ("port", "8000"),
    ("forwarded_allow_ips", "*"),
    ("proxy_headers", "True"),
];

/// The file (in `API_CONFIG_RESOURCES_PATH`) of the generated password of Grafana's
/// administrator (`meerschaum_web::grafana::ADMIN_PASSWORD_FILENAME`).
pub const GRAFANA_PASSWORD_FILENAME: &str = ".grafana_admin_password";

impl ServerConfig {
    /// Resolve the configuration from the config registry and the `start api` flags.
    pub fn from_config(config: &Config, flags: &ServerFlags) -> ServerConfig {
        let mut cfg = Map::new();
        for top in ["api", "meerschaum", "system", "pipes"] {
            if let Some(v) = config.get(&[top]) {
                cfg.insert(top.to_string(), v);
            }
        }
        let mut sc = ServerConfig::from_map(&cfg, flags);
        if let Some(p) = path_of(config, "API_SECRET_KEY_PATH") {
            sc.secret_key_path = p;
        }
        if let Some(p) = path_of(config, "API_CONFIG_RESOURCES_PATH") {
            sc.grafana_password_path = p.join(GRAFANA_PASSWORD_FILENAME);
        }
        if let Some(p) = path_of(config, "PLUGINS_ARCHIVES_RESOURCES_PATH") {
            sc.plugins_archives_path = p;
        }
        if let Some(p) = path_of(config, "WEBTERM_INTERNAL_RESOURCES_PATH") {
            sc.webterm_resources_path = p;
        }
        sc.static_path = path_of(config, "API_STATIC_PATH");
        sc.root_dir = config.paths().root_dir.clone();
        sc.plugins_dirs = config.paths().plugins_dirs.clone();
        sc.pipe_defaults = meerschaum_core::pipe::PipeDefaults::from_config(config);
        sc
    }

    /// Resolve the configuration from a config map (`{'api': ..., 'meerschaum': ..., ...}`).
    pub fn from_map(cfg: &Map, flags: &ServerFlags) -> ServerConfig {
        let mut notices = Vec::new();
        let mut errors = Vec::new();
        let execution_callback_url = match get(cfg, &["api", "execution", "callback_url"]) {
            None | Some(Value::Null) => None,
            Some(Value::Str(url)) => {
                if let Err(error) = crate::executor::environment::validate_callback_url(url) {
                    errors.push(error);
                }
                Some(url.clone())
            }
            Some(_) => {
                errors.push(
                    "`api:execution:callback_url` must be an HTTP or HTTPS API origin.".into(),
                );
                None
            }
        };
        let limits = parse_body_limits(get(cfg, &["api", "limits"]), &mut notices, &mut errors);
        let host_response_timeout = match get(cfg, &["api", "host"]) {
            None | Some(Value::Null) => Some(Duration::from_secs(DEFAULT_HOST_RESPONSE_SECONDS)),
            Some(Value::Map(host)) => {
                parse_host_response_timeout(host.get("response_seconds"), &mut errors)
            }
            Some(other) => {
                errors.push(format!(
                    "`api:host` must be a mapping (`response_seconds`); got {}.",
                    other.type_name()
                ));
                Some(Duration::from_secs(DEFAULT_HOST_RESPONSE_SECONDS))
            }
        };
        let shutdown_grace = parse_shutdown_grace(get(cfg, &["api", "shutdown"]), &mut errors);
        // `api:server:*` wins; `api:uvicorn:*` is honored with a deprecation notice when it
        // differs from the v4 default.
        let server_or_uvicorn = |key: &str, notices: &mut Vec<String>| -> Option<Value> {
            if let Some(v) = get(cfg, &["api", "server", key]) {
                return Some(v.clone());
            }
            let v = get(cfg, &["api", "uvicorn", key])?.clone();
            let default = UVICORN_DEFAULTS
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, d)| *d);
            if default.is_some_and(|d| d != v.py_str()) {
                notices.push(format!(
                    "The config key 'api:uvicorn:{key}' is deprecated; use 'api:server:{key}'."
                ));
            }
            Some(v)
        };
        let host = flags
            .host
            .clone()
            .or_else(|| server_or_uvicorn("host", &mut notices).map(|v| v.py_str()))
            .unwrap_or_else(|| "0.0.0.0".into());
        let port = flags
            .port
            .or_else(|| {
                server_or_uvicorn("port", &mut notices)
                    .and_then(|v| meerschaum_core::pyfmt::py_int(&v))
                    .and_then(|p| u16::try_from(p).ok())
            })
            .unwrap_or(8000);
        let forwarded_allow_ips = server_or_uvicorn("forwarded_allow_ips", &mut notices)
            .and_then(|v| str_list(Some(&v)))
            .unwrap_or_else(|| vec!["*".into()]);
        let proxy_headers = server_or_uvicorn("proxy_headers", &mut notices)
            .map(|v| v.truthy())
            .unwrap_or(true);

        let instance_keys = flags
            .instance
            .clone()
            .or_else(|| get(cfg, &["meerschaum", "api_instance"]).map(Value::py_str))
            .or_else(|| get(cfg, &["meerschaum", "instance"]).map(Value::py_str))
            .unwrap_or_else(|| "sql:main".into());

        let routes_allowlist = match get(cfg, &["api", "permissions", "routes", "allowlist"]) {
            None | Some(Value::Null) => vec!["*".to_string()],
            v => str_list(v).unwrap_or_default(),
        };

        let routes_disabled =
            str_list(get(cfg, &["api", "permissions", "routes", "disabled"])).unwrap_or_default();

        let rate_limits = parse_rate_limits(
            get(cfg, &["api", "permissions", "rate_limits"]),
            &mut notices,
        );

        // HTTPS: the flags, `api:server:ssl_*`, then 4.1's `api:uvicorn:ssl_*` (with a notice).
        let tls = crate::tls::TlsSettings::resolve(
            flags.keyfile.as_deref(),
            flags.certfile.as_deref(),
            cfg,
            &mut notices,
        );

        // The public preset: `api:permissions:preset: public` or `start api --public`.
        let public = flags.public
            || match get(cfg, &["api", "permissions", "preset"]) {
                None | Some(Value::Null) => false,
                Some(v) => {
                    let name = v.py_str();
                    let name = name.trim();
                    if name.eq_ignore_ascii_case(PUBLIC_PRESET) {
                        true
                    } else {
                        if !name.is_empty() {
                            notices.push(format!(
                                "Ignoring unknown `api:permissions:preset` '{name}' (the only \
                                 preset is '{PUBLIC_PRESET}')."
                            ));
                        }
                        false
                    }
                }
            };
        // Under the preset, an allowlisted group other than a bare `*` (the default) is
        // served in addition to the public ones.
        let preset_allows = |group: &str| {
            routes_allowlist
                .iter()
                .any(|p| p != "*" && fnmatch(group, p))
                && !routes_disabled.iter().any(|p| fnmatch(group, p))
        };

        let production = flags.production;
        let docs_enabled = (!production
            || bool_at(cfg, &["api", "endpoints", "docs_in_production"], true))
            && (!public || preset_allows("docs"));
        let openapi_enabled = !public || preset_allows("docs");
        let connectors = match get(cfg, &["meerschaum", "connectors"]) {
            Some(Value::Map(m)) => m.clone(),
            _ => Map::new(),
        };
        let server_id = std::env::var("MRSM_SERVER_ID").unwrap_or_else(|_| {
            meerschaum_core::users::generate_password(6).unwrap_or_else(|_| "server".into())
        });

        ServerConfig {
            instance_keys,
            host,
            port,
            production,
            private: flags.private,
            no_auth: flags.no_auth,
            debug: flags.debug,
            no_dash: flags.no_dash,
            // The public preset serves no terminal.
            no_webterm: flags.no_webterm || flags.no_auth || public,
            version: crate::VERSION.to_string(),
            server_id,
            // The public preset turns user registration off. Off by default since 5.0.0rc15 (the
            // first account of an empty user store is still created: `POST /users/register`).
            registration_users: !public
                && bool_at(cfg, &["api", "permissions", "registration", "users"], false),
            default_role: resolve_default_role(cfg, &mut notices),
            registration_pipes: bool_at(
                cfg,
                &["api", "permissions", "registration", "pipes"],
                true,
            ),
            registration_plugins: bool_at(
                cfg,
                &["api", "permissions", "registration", "plugins"],
                true,
            ),
            // PARITY: v4 has two keys. `api:permissions:actions:non_admin` (default true;
            // `start api --secure` sets it to false) gates `edit_pipe` (`api/routes/_pipes.py`) and
            // the terminal (`is_session_authenticated`, `api/dash/sessions.py`).
            actions_non_admin: !flags.secure
                && bool_at(cfg, &["api", "permissions", "actions", "non_admin"], true),
            // PARITY: `is_user_allowed_to_execute` (`core/User/__init__.py:44`, the `/actions` and
            // job routes) reads `system:api:permissions:actions:non_admin`, which v4's default
            // config does not define (`get_config` warns "Invalid keys" and returns `None`), so
            // non-admins are refused unless the key is set by hand. Same default here.
            system_actions_non_admin: bool_at(
                cfg,
                &["system", "api", "permissions", "actions", "non_admin"],
                false,
            ),
            chaining_child_apis: bool_at(
                cfg,
                &["api", "permissions", "chaining", "child_apis"],
                false,
            ),
            allow_multiple_instances: bool_at(
                cfg,
                &[
                    "api",
                    "permissions",
                    "instances",
                    "allow_multiple_instances",
                ],
                true,
            ),
            allowed_instance_keys: str_list(get(
                cfg,
                &["api", "permissions", "instances", "allowed_instance_keys"],
            ))
            .unwrap_or_else(|| vec!["*".into()]),
            routes_allowlist,
            routes_disabled,
            public,
            openapi_enabled,
            execution_retention: [
                ("success_seconds", 86400),
                ("failure_seconds", 604800),
                ("summary_seconds", 2592000),
            ]
            .map(|(key, default)| {
                get(cfg, &["api", "execute", "retention", key])
                    .and_then(meerschaum_core::pyfmt::py_int)
                    .and_then(|v| u64::try_from(v).ok())
                    .unwrap_or(default)
            }),
            rate_limits,
            log_streams_max: usize::try_from(int_at(
                cfg,
                &["api", "permissions", "log_streams", "max"],
                32,
            ))
            .unwrap_or(32)
            .max(1),
            log_streams_per_user: usize::try_from(int_at(
                cfg,
                &["api", "permissions", "log_streams", "per_user"],
                4,
            ))
            .unwrap_or(4)
            .max(1),
            forwarded_allow_ips,
            proxy_headers,
            max_response_row_limit: int_at(
                cfg,
                &["api", "data", "max_response_row_limit"],
                100_000,
            ),
            chunks_ttl_seconds: int_at(cfg, &["api", "data", "chunks", "ttl_seconds"], 1800),
            docs_enabled,
            session_expires_minutes: int_at(
                cfg,
                &["api", "cache", "session_expires_minutes"],
                43200,
            ),
            token_default_expiration_days: int_at(
                cfg,
                &["api", "tokens", "default_expiration_days"],
                366,
            ),
            attributes_cache_seconds: float_at(
                cfg,
                &["pipes", "attributes", "local_cache_timeout_seconds"],
                600.0,
            ),
            columns_types_cache_seconds: float_at(
                cfg,
                &["pipes", "dtypes", "columns_types_cache_seconds"],
                60.0,
            ),
            pipe_defaults: meerschaum_core::pipe::PipeDefaults::default(),
            connectors,
            grafana: match get(cfg, &["api", "grafana"]) {
                Some(Value::Map(m)) => m.clone(),
                _ => Map::new(),
            },
            secret_key_path: PathBuf::from("api/.api_secret_key"),
            grafana_password_path: PathBuf::from("api").join(GRAFANA_PASSWORD_FILENAME),
            plugins_archives_path: PathBuf::from("plugins/.archives"),
            plugins_dirs: Vec::new(),
            static_path: None,
            root_dir: PathBuf::from("."),
            notices,
            mcp: crate::mcp::McpConfig::from_map(cfg),
            webterm_tmux_enabled: bool_at(cfg, &["api", "webterm", "tmux", "enabled"], true),
            webterm_tmux_session_suffix: match get(
                cfg,
                &["api", "webterm", "tmux", "session_suffix"],
            ) {
                Some(Value::Null) | None => "_mrsm".into(),
                Some(v) => v.py_str(),
            },
            webterm_tmux_config: match get(cfg, &["api", "webterm", "tmux", "config"]) {
                Some(Value::Str(s)) if !s.trim().is_empty() => Some(expand_home(s.trim())),
                _ => None,
            },
            webterm_resources_path: PathBuf::from("internal/webterm"),
            team_sandbox_mode: meerschaum_core::team_scope::sandbox::Mode::from_value(get(
                cfg,
                &meerschaum_core::team_scope::sandbox::MODE_KEY,
            )),
            execution_callback_url,
            tls,
            internal_addr: None,
            limits,
            host_response_timeout,
            shutdown_grace,
            errors,
        }
    }

    /// A configuration for tests and embedding: defaults with the given instance keys and
    /// paths under `root`.
    pub fn for_root(instance_keys: &str, root: &std::path::Path) -> ServerConfig {
        let mut sc = ServerConfig::from_map(
            &Map::new(),
            &ServerFlags {
                instance: Some(instance_keys.to_string()),
                ..Default::default()
            },
        );
        let paths = meerschaum_core::config::paths::Paths::for_root(root);
        sc.secret_key_path = paths.path("API_SECRET_KEY_PATH");
        sc.grafana_password_path = paths
            .path("API_CONFIG_RESOURCES_PATH")
            .join(GRAFANA_PASSWORD_FILENAME);
        sc.plugins_archives_path = paths.path("PLUGINS_ARCHIVES_RESOURCES_PATH");
        sc.plugins_dirs = paths.plugins_dirs.clone();
        sc.webterm_resources_path = paths.path("WEBTERM_INTERNAL_RESOURCES_PATH");
        sc.root_dir = root.to_path_buf();
        sc
    }

    /// The startup warning for an API that gives a shell to anyone who can reach it, or `None`.
    ///
    /// Self-registration is off by default and the default role (`editor`) has no web terminal
    /// (`webterm:use`), so the defaults are quiet. With `api:permissions:registration:users` on,
    /// a self-registered account gets the default role: when that is `operator` (set, or implied
    /// by Meerschaum 4's `api:permissions:actions:non_admin: true`), anyone who can connect to an
    /// address other than loopback can register and open a shell. `--secure` and `--private`
    /// close it, as does either setting; with no console (`--no-dash`), `--no-webterm` or
    /// `--no-auth` there is no terminal at all.
    pub fn open_terminal_warning(&self) -> Option<String> {
        let terminal = !self.no_dash && !self.no_webterm && !self.no_auth;
        let shell_role = self.default_role == "operator";
        if !(terminal
            && self.registration_users
            && shell_role
            && self.actions_non_admin
            && !self.private)
            || self.is_loopback()
        {
            return None;
        }
        Some(format!(
            "Anyone who can reach {}:{} can register an account and open a shell: user registration (`api:permissions:registration:users`) is on and new users get the role 'operator' (`api:permissions:default_role`, or Meerschaum 4's `api:permissions:actions:non_admin: true`), which includes the web terminal. Start with `--secure` or `--private`, turn registration off, or set `api:permissions:default_role` to 'editor'.",
            self.host, self.port
        ))
    }

    /// The startup warning for `--no-auth` on an address other than loopback, or `None`: every
    /// route, `/actions` included, is then open to anyone who can connect (v4 behaves the same).
    pub fn open_no_auth_warning(&self) -> Option<String> {
        if !self.no_auth || self.is_loopback() {
            return None;
        }
        Some(format!(
            "`--no-auth` on {}:{}: authentication is off, so anyone who can reach this address can run actions and read and change data. Bind to 127.0.0.1 or drop `--no-auth`.",
            self.host, self.port
        ))
    }

    fn is_loopback(&self) -> bool {
        matches!(self.host.as_str(), "localhost" | "::1" | "[::1]") || self.host.starts_with("127.")
    }

    /// Whether a core route group is served (`route_group_is_allowed`).
    ///
    /// Under the public preset only [`PUBLIC_ROUTE_GROUPS`] are, plus the groups the allowlist
    /// names explicitly (any pattern but a bare `*`, the default); `routes_disabled` always wins.
    pub fn route_group_is_allowed(&self, group: &str) -> bool {
        if self.routes_disabled.iter().any(|p| fnmatch(group, p)) {
            return false;
        }
        if self.public {
            return PUBLIC_ROUTE_GROUPS.contains(&group) || self.preset_allowlisted(group);
        }
        self.routes_allowlist.iter().any(|p| fnmatch(group, p))
    }

    /// Under the public preset: whether the allowlist names `group` explicitly (a pattern other
    /// than a bare `*`) and it is not disabled.
    pub fn preset_allowlisted(&self, group: &str) -> bool {
        self.routes_allowlist
            .iter()
            .any(|p| p != "*" && fnmatch(group, p))
            && !self.routes_disabled.iter().any(|p| fnmatch(group, p))
    }

    /// Whether every route of the `misc` group is served: always, except under the public preset,
    /// which keeps only `/healthcheck` and `/favicon.ico` unless the allowlist names `misc`.
    pub fn serves_full_misc(&self) -> bool {
        !self.public || self.preset_allowlisted("misc")
    }

    /// The startup line of the public preset (what it serves), or `None` without it.
    pub fn preset_notice(&self) -> Option<String> {
        if !self.public {
            return None;
        }
        let extra: Vec<&str> = crate::routes::CORE_ROUTE_GROUPS
            .iter()
            .chain(["mcp", "docs"].iter())
            .copied()
            .filter(|g| !PUBLIC_ROUTE_GROUPS.contains(g) && self.preset_allowlisted(g))
            .collect();
        let mut line =
            "Public preset: serving only /login, /healthcheck, /version, plugin routes and \
             plugin pages; the web console, web terminal, actions, user registration and API docs \
             are off."
                .to_string();
        if !extra.is_empty() {
            line.push_str(&format!(
                " Also serving the allowlisted route groups: {}.",
                extra.join(", ")
            ));
        }
        Some(line)
    }

    /// The rate limit for a route group (the first matching pattern).
    pub fn rate_limit_for(&self, group: &str) -> Option<RateLimit> {
        self.rate_limits
            .iter()
            .find(|(pattern, _)| !pattern.starts_with('/') && fnmatch(group, pattern))
            .map(|(_, l)| *l)
    }

    /// The rate limit of a request and the bucket it counts against: the longest path-prefix key
    /// (`/my-plugin` matches `/my-plugin` and `/my-plugin/...`) wins, else the first route-group
    /// pattern matching `group`.
    pub fn rate_limit_for_request(&self, path: &str, group: &str) -> Option<(String, RateLimit)> {
        let by_path = self
            .rate_limits
            .iter()
            .filter(|(key, _)| key.starts_with('/'))
            .filter(|(key, _)| {
                let prefix = key.trim_end_matches('/');
                prefix.is_empty()
                    || path == prefix
                    || path
                        .strip_prefix(prefix)
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|(key, _)| key.trim_end_matches('/').len());
        if let Some((key, limit)) = by_path {
            return Some((key.clone(), *limit));
        }
        self.rate_limits
            .iter()
            .find(|(pattern, _)| !pattern.starts_with('/') && fnmatch(group, pattern))
            .map(|(_, l)| (group.to_string(), *l))
    }
}

/// Python's `fnmatch.fnmatchcase(name, pattern)`: `*`, `?`, `[seq]`, `[!seq]`.
pub fn fnmatch(name: &str, pattern: &str) -> bool {
    let n: Vec<char> = name.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    fn class_match(p: &[char], mut i: usize, c: char) -> Option<(bool, usize)> {
        // `i` points just past '['.
        let negate = p.get(i) == Some(&'!');
        if negate {
            i += 1;
        }
        let start = i;
        let mut matched = false;
        while i < p.len() {
            if p[i] == ']' && i > start {
                return Some((matched != negate, i + 1));
            }
            if i + 2 < p.len() && p[i + 1] == '-' && p[i + 2] != ']' {
                if p[i] <= c && c <= p[i + 2] {
                    matched = true;
                }
                i += 3;
            } else {
                if p[i] == c {
                    matched = true;
                }
                i += 1;
            }
        }
        None
    }
    fn rec(n: &[char], p: &[char]) -> bool {
        match p.first() {
            None => n.is_empty(),
            Some('*') => (0..=n.len()).any(|k| rec(&n[k..], &p[1..])),
            Some('?') => !n.is_empty() && rec(&n[1..], &p[1..]),
            Some('[') => match (n.first(), class_match(p, 1, *n.first().unwrap_or(&'\0'))) {
                (Some(_), Some((true, next))) => rec(&n[1..], &p[next..]),
                (Some(_), Some((false, _))) => false,
                (Some(c), None) => *c == '[' && rec(&n[1..], &p[1..]),
                (None, _) => false,
            },
            Some(c) => n.first() == Some(c) && rec(&n[1..], &p[1..]),
        }
    }
    rec(&n, &p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_registration_with_terminal_roles_warns_off_loopback() {
        let warn = |host: &str, secure: bool, private: bool, patch: &str| {
            let Value::Map(map) = Value::from_json_str(patch).unwrap() else {
                panic!("a map")
            };
            ServerConfig::from_map(
                &map,
                &ServerFlags {
                    host: Some(host.into()),
                    secure,
                    private,
                    ..Default::default()
                },
            )
            .open_terminal_warning()
        };
        // The defaults are quiet: registration is off and editors have no terminal.
        assert!(warn("0.0.0.0", false, false, "{}").is_none());
        let open = r#"{"api": {"permissions": {"registration": {"users": true}}}}"#;
        assert!(warn("0.0.0.0", false, false, open).is_none());
        // Open registration with operators by default (or Meerschaum 4's key) warns.
        for patch in [
            r#"{"api": {"permissions": {"registration": {"users": true}, "default_role": "operator"}}}"#,
            r#"{"api": {"permissions": {"registration": {"users": true}, "actions": {"non_admin": true}}}}"#,
        ] {
            for host in ["0.0.0.0", "::", "192.168.1.10", "example.test"] {
                let text = warn(host, false, false, patch).unwrap_or_else(|| panic!("{host}"));
                assert!(text.contains(host) && text.contains("--secure"), "{text}");
            }
            // Loopback binds, `--secure` and `--private` are quiet.
            for host in ["127.0.0.1", "127.0.1.1", "localhost", "::1"] {
                assert!(warn(host, false, false, patch).is_none(), "{host}");
            }
            assert!(warn("0.0.0.0", true, false, patch).is_none());
            assert!(warn("0.0.0.0", false, true, patch).is_none());
        }
        let terminals = r#"{"api": {"permissions": {"registration": {"users": true}, "default_role": "operator", "actions": {"non_admin": false}}}}"#;
        assert!(warn("0.0.0.0", false, false, terminals).is_none());
    }

    #[test]
    fn default_role_and_the_meerschaum_4_key() {
        let role = |patch: &str| {
            let sc = ServerConfig::from_map(&map(patch), &ServerFlags::default());
            (sc.default_role.clone(), sc.notices.clone())
        };
        assert_eq!(role("{}").0, "editor");
        assert_eq!(
            role(r#"{"api": {"permissions": {"default_role": "Viewer"}}}"#).0,
            "viewer"
        );
        // `actions:non_admin: true` set in the config (4.1's default, written to its config files)
        // keeps non-administrators' actions and terminal: `operator`.
        let legacy = r#"{"api": {"permissions": {"actions": {"non_admin": true}}}}"#;
        assert_eq!(role(legacy).0, "operator");
        // A role named there wins over the 4.1 key.
        let named = r#"{"api": {"permissions": {"default_role": "editor", "actions": {"non_admin": true}}}}"#;
        assert_eq!(role(named).0, "editor");
        let explicit = r#"{"api": {"permissions": {"default_role": "viewer", "actions": {"non_admin": true}}}}"#;
        assert_eq!(role(explicit).0, "viewer");
        let off = r#"{"api": {"permissions": {"actions": {"non_admin": false}}}}"#;
        assert_eq!(role(off).0, "editor");
        // A typo gives the fewest permissions, with a notice.
        let (unknown, notices) = role(r#"{"api": {"permissions": {"default_role": "root"}}}"#);
        assert_eq!(unknown, "viewer");
        assert!(notices.iter().any(|n| n.contains("'root'")), "{notices:?}");
        // Registration is off unless set.
        let sc = ServerConfig::from_map(&Map::new(), &ServerFlags::default());
        assert!(!sc.registration_users);
        let sc = ServerConfig::from_map(
            &map(r#"{"api": {"permissions": {"registration": {"users": true}}}}"#),
            &ServerFlags::default(),
        );
        assert!(sc.registration_users);
    }

    #[test]
    fn no_auth_off_loopback_warns() {
        let warn = |host: &str, no_auth: bool| {
            ServerConfig::from_map(
                &Map::new(),
                &ServerFlags {
                    host: Some(host.into()),
                    no_auth,
                    ..Default::default()
                },
            )
            .open_no_auth_warning()
        };
        let text = warn("0.0.0.0", true).unwrap();
        assert!(
            text.contains("--no-auth") && text.contains("0.0.0.0"),
            "{text}"
        );
        assert!(warn("127.0.0.1", true).is_none());
        assert!(warn("localhost", true).is_none());
        assert!(warn("0.0.0.0", false).is_none());
    }

    #[test]
    fn fnmatch_semantics() {
        assert!(fnmatch("pipes", "*"));
        assert!(fnmatch("pipes", "pi*"));
        assert!(!fnmatch("pipes", "jobs"));
        assert!(fnmatch("sql:main", "sql:*"));
        assert!(fnmatch("a", "[abc]"));
        assert!(!fnmatch("a", "[!abc]"));
        assert!(fnmatch("users", "u?ers"));
    }

    #[test]
    fn allowlist_and_renames() {
        let mut cfg = Map::new();
        let api: Value = serde_json::from_str(
            r#"{"permissions": {"routes": {"allowlist": []},
                "rate_limits": {"login": {"requests": 2, "seconds": 1}}},
               "uvicorn": {"forwarded_allow_ips": "10.0.0.1", "port": 8000}}"#,
        )
        .unwrap();
        cfg.insert("api".into(), api);
        let sc = ServerConfig::from_map(&cfg, &ServerFlags::default());
        assert!(!sc.route_group_is_allowed("pipes"));
        assert_eq!(sc.forwarded_allow_ips, vec!["10.0.0.1".to_string()]);
        assert_eq!(sc.notices.len(), 1);
        assert_eq!(sc.rate_limit_for("login").unwrap().requests, 2);
        assert!(sc.rate_limit_for("pipes").is_none());
        let sc = ServerConfig::from_map(&Map::new(), &ServerFlags::default());
        assert!(sc.route_group_is_allowed("pipes"));
        assert!(sc.notices.is_empty());
    }

    fn map(json: &str) -> Map {
        let Value::Map(m) = Value::from_json_str(json).unwrap() else {
            panic!("a map")
        };
        m
    }

    #[test]
    fn rate_limits_accept_both_spellings_and_warn_on_the_rest() {
        let sc = ServerConfig::from_map(
            &map(r#"{"api": {"permissions": {"rate_limits": {
                    "login": {"requests": 5, "seconds": 60},
                    "pipes": {"max": 100, "window_seconds": 10},
                    "jobs": {"requests": 3},
                    "/my-plugin": {"max": 2, "window_seconds": 1},
                    "users": {"requests": 4, "seconds": 2, "burst": 9},
                    "tokens": {"requests": 0, "seconds": 1},
                    "plugins": {"requests": "x", "seconds": 1},
                    "engine": {"requests": 2, "seconds": -1},
                    "connectors": 7,
                    "logins": {"requests": 1, "seconds": 1}
                }}}}"#),
            &ServerFlags::default(),
        );
        let login = sc.rate_limit_for("login").unwrap();
        assert_eq!((login.requests, login.per), (5, Duration::from_secs(60)));
        let pipes = sc.rate_limit_for("pipes").unwrap();
        assert_eq!((pipes.requests, pipes.per), (100, Duration::from_secs(10)));
        // A count without a window: one minute.
        assert_eq!(
            sc.rate_limit_for("jobs").unwrap().per,
            Duration::from_secs(60)
        );
        // An unknown key is a notice, the entry still applies.
        assert_eq!(sc.rate_limit_for("users").unwrap().requests, 4);
        for bad in ["tokens", "plugins", "engine", "connectors"] {
            assert!(sc.rate_limit_for(bad).is_none(), "{bad}");
        }
        let notices = sc.notices.join("\n");
        for needle in [
            "`burst` in the rate limit for 'users'",
            "'tokens'",
            "'plugins'",
            "'engine'",
            "'connectors'",
            "The rate limit for 'logins' matches no route group",
        ] {
            assert!(notices.contains(needle), "{needle}:\n{notices}");
        }
        assert!(!notices.contains("for 'pipes'"), "{notices}");
        assert!(!notices.contains("for '/my-plugin'"), "{notices}");
        assert!(!notices.contains("for 'jobs'"), "{notices}");
        // Path prefixes win over groups and match whole segments only.
        let (bucket, limit) = sc
            .rate_limit_for_request("/my-plugin/data", "other")
            .unwrap();
        assert_eq!((bucket.as_str(), limit.requests), ("/my-plugin", 2));
        assert!(sc.rate_limit_for_request("/my-plugins", "other").is_none());
        let (bucket, _) = sc.rate_limit_for_request("/pipes/a/b/c", "pipes").unwrap();
        assert_eq!(bucket, "pipes");
    }

    #[test]
    fn public_preset_serves_only_public_routes() {
        let public = |patch: &str, flag: bool| {
            ServerConfig::from_map(
                &map(patch),
                &ServerFlags {
                    public: flag,
                    ..Default::default()
                },
            )
        };
        for sc in [
            public(r#"{"api": {"permissions": {"preset": "public"}}}"#, false),
            public("{}", true),
            // The default allowlist (`['*']`) adds nothing.
            public(
                r#"{"api": {"permissions": {"routes": {"allowlist": ["*"]}}}}"#,
                true,
            ),
        ] {
            assert!(sc.public);
            for group in ["version", "misc"] {
                assert!(sc.route_group_is_allowed(group), "{group}");
            }
            for group in [
                "pipes",
                "actions",
                "jobs",
                "users",
                "tokens",
                "engine",
                "pipelines",
                "mcp",
                "index",
                "connectors",
                "plugins",
            ] {
                assert!(!sc.route_group_is_allowed(group), "{group}");
            }
            assert!(!sc.serves_full_misc());
            assert!(sc.no_webterm && !sc.registration_users);
            assert!(!sc.docs_enabled && !sc.openapi_enabled);
            assert!(sc.preset_notice().unwrap().contains("/healthcheck"));
        }
        // An explicit allowlist adds groups on top; `disabled` still removes them.
        let sc = public(
            r#"{"api": {"permissions": {"routes": {"allowlist": ["pipes", "docs", "misc"],
                "disabled": ["version"]}}}}"#,
            true,
        );
        assert!(sc.route_group_is_allowed("pipes"));
        assert!(!sc.route_group_is_allowed("version"));
        assert!(!sc.route_group_is_allowed("jobs"));
        assert!(sc.serves_full_misc() && sc.docs_enabled && sc.openapi_enabled);
        assert!(sc.preset_notice().unwrap().contains("pipes"));
        // An unknown preset is a notice; no preset is the usual server.
        let sc = public(r#"{"api": {"permissions": {"preset": "kiosk"}}}"#, false);
        assert!(!sc.public && sc.route_group_is_allowed("pipes"));
        assert!(sc.notices.iter().any(|n| n.contains("kiosk")));
        let sc = public("{}", false);
        assert!(!sc.public && sc.preset_notice().is_none() && sc.openapi_enabled);
    }

    #[test]
    fn tmux_config_path_is_optional() {
        let sc = ServerConfig::from_map(&Map::new(), &ServerFlags::default());
        assert!(sc.webterm_tmux_config.is_none());
        let sc = ServerConfig::from_map(
            &map(r#"{"api": {"webterm": {"tmux": {"config": "/etc/mrsm-tmux.conf"}}}}"#),
            &ServerFlags::default(),
        );
        assert_eq!(
            sc.webterm_tmux_config.as_deref(),
            Some(std::path::Path::new("/etc/mrsm-tmux.conf"))
        );
    }

    fn limits_of(
        api: serde_json::Value,
    ) -> (BodyLimits, Option<Duration>, Vec<String>, Vec<String>) {
        let map = serde_json::from_value::<Value>(serde_json::json!({ "api": api }))
            .unwrap()
            .to_map();
        let sc = ServerConfig::from_map(&map, &ServerFlags::default());
        (sc.limits, sc.host_response_timeout, sc.notices, sc.errors)
    }

    #[test]
    fn body_limits_default_and_take_byte_counts() {
        let (limits, response, _, errors) = limits_of(serde_json::json!({}));
        assert_eq!(limits, BodyLimits::default());
        assert_eq!(limits.auth, Some(64 * 1024));
        assert_eq!(limits.body, Some(16 * 1024 * 1024));
        assert_eq!(limits.data, Some(1024 * 1024 * 1024));
        assert_eq!(limits.proxy, Some(16 * 1024 * 1024));
        assert_eq!(response, Some(Duration::from_secs(300)));
        assert!(errors.is_empty(), "{errors:?}");

        let (limits, response, notices, errors) = limits_of(serde_json::json!({
            "limits": {"auth_bytes": null, "body_bytes": 1e6, "data_bytes": "2048", "typo_bytes": 1},
            "host": {"response_seconds": 2.5},
        }));
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(limits.auth, None, "null is no limit");
        assert_eq!(limits.body, Some(1_000_000));
        assert_eq!(limits.data, Some(2048));
        assert_eq!(limits.proxy, Some(DEFAULT_PROXY_BYTES));
        assert_eq!(response, Some(Duration::from_millis(2500)));
        assert!(
            notices.iter().any(|n| n.contains("typo_bytes")),
            "{notices:?}"
        );

        let (_, response, _, errors) =
            limits_of(serde_json::json!({"host": {"response_seconds": null}}));
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(response, None);
    }

    #[test]
    fn unusable_body_limits_are_errors_never_no_limit() {
        for (api, key) in [
            (
                serde_json::json!({"limits": {"auth_bytes": -1}}),
                "auth_bytes",
            ),
            (
                serde_json::json!({"limits": {"body_bytes": "16MiB"}}),
                "body_bytes",
            ),
            (
                serde_json::json!({"limits": {"data_bytes": 0}}),
                "data_bytes",
            ),
            (
                serde_json::json!({"limits": {"proxy_bytes": 1e300}}),
                "proxy_bytes",
            ),
            (
                serde_json::json!({"limits": {"proxy_bytes": 1.5}}),
                "proxy_bytes",
            ),
            (
                serde_json::json!({"limits": {"auth_bytes": true}}),
                "auth_bytes",
            ),
            (
                serde_json::json!({"limits": {"body_bytes": "99999999999999999999999"}}),
                "body_bytes",
            ),
            (serde_json::json!({"limits": "large"}), "api:limits"),
            (
                serde_json::json!({"host": {"response_seconds": -5}}),
                "response_seconds",
            ),
            (
                serde_json::json!({"host": {"response_seconds": 0}}),
                "response_seconds",
            ),
            (
                serde_json::json!({"host": {"response_seconds": "soon"}}),
                "response_seconds",
            ),
            (serde_json::json!({"host": "fast"}), "api:host"),
        ] {
            let (limits, _, _, errors) = limits_of(api.clone());
            assert!(errors.iter().any(|e| e.contains(key)), "{api}: {errors:?}");
            // The value in effect is never "no limit".
            assert!(
                limits.auth.is_some()
                    && limits.body.is_some()
                    && limits.data.is_some()
                    && limits.proxy.is_some(),
                "{api}"
            );
        }
    }
}
