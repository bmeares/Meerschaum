//! The `APIConnector` (`meerschaum/connectors/api/`): an HTTP client for a Meerschaum API
//! instance, speaking every route of §7.1 with the same paths, query parameters and bodies as the
//! v4 Python client.
//!
//! Requests are encoded the way `requests` encodes them (`params=` dicts with `None` dropped and
//! `str()` values, `json=` bodies with `json.dumps` default separators, `data=` strings without a
//! `Content-Type`), so a v4 server and the Rust server see identical requests.
//!
//! The client also keeps the per-pipe caches the Python `Pipe` object keeps between calls
//! (attributes for 600 s, `exists` for 60 s, columns types for 60 s), because the v4 client reads
//! `pipe.columns` / `pipe.dtypes` inside `sync_pipe` and `get_pipe_data` and those reads issue the
//! `/attributes`, `/exists` and `/columns/types` requests on a cache miss.

mod access;
mod actions;
pub mod authentication;
mod batch_sender;
mod chunked;
mod dashboards;
mod engine;
mod engine_target;
mod execution_alias;
mod graph_batch;
mod graph_plan;
mod instance;
mod jobs;
mod login;
mod misc;
mod pipes;
mod plugins;
mod request;
pub mod retry;
mod sync_metrics;
mod sync_status;
mod tokens;
mod upload;
pub mod uri;
mod users;
pub mod warnings;
mod wss;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::NaiveDateTime;
use indexmap::IndexMap;
use meerschaum_core::{Map, Value};

use crate::traits::{ConnectorError, ConnectorResult};

pub use crate::graph_batch::{
    BATCH_HEADER, BatchOutcome, BatchReceipt, BatchReply, BatchRequest, BatchSelector,
    GRAPH_BATCH_PATH, MAX_BATCH_REPLY, MAX_BATCH_REQUEST,
};
pub use crate::graph_plan::{
    GRAPH_PLAN_PATH, GraphBinding, GraphInstruction, GraphPlanReply, GraphPlanRequest,
    MAX_GRAPH_PLAN_BYTES,
};
pub use access::{PipeAccessInfo, SecretOperation, UserAccess, UserTeam};
pub use dashboards::{DashboardApiError, PublishOutcome, PublishedDashboard};
pub use engine::{EngineRunEventStream, FollowRunOptions};
pub use jobs::LogsMonitor;
mod log_channel;
pub use log_channel::{LogChannel, LogMessage};
mod socket;
mod source_replace;
pub use login::parse_expires;
pub use request::{ApiResponse, Body, Method, RequestOptions};
pub use socket::{AuthenticatedSocket, SocketMessage};

/// `pipes:attributes:local_cache_timeout_seconds`.
pub const ATTRIBUTES_CACHE_SECONDS: f64 = 600.0;
/// `pipes:sync:exists_cache_seconds`.
pub const EXISTS_CACHE_SECONDS: f64 = 60.0;
/// `pipes:dtypes:columns_types_cache_seconds`.
pub const COLUMNS_TYPES_CACHE_SECONDS: f64 = 60.0;
/// `pipes:static:static_schema_cache_seconds`.
pub const STATIC_SCHEMA_CACHE_SECONDS: f64 = 3600.0;
/// `system:connectors:sql:chunksize` (the default for `chunksize=-1`).
pub const DEFAULT_SYNC_CHUNKSIZE: i64 = 100_000;

#[derive(Debug, Default)]
pub(crate) struct AuthState {
    pub(crate) token: Option<String>,
    pub(crate) expires: Option<NaiveDateTime>,
    pub(crate) emitted_warning: bool,
    /// When a JWT the server refused was last dropped for a fresh login (at most one per
    /// [`RELOGIN_INTERVAL`]).
    pub(crate) relogged_at: Option<std::time::Instant>,
    /// When an implicit login (`token()`) last failed: none is tried again within
    /// [`RELOGIN_INTERVAL`] (stored credentials that no longer work never cause a login per
    /// request). An explicit `login()` always tries.
    pub(crate) login_failed_at: Option<std::time::Instant>,
    /// The last login never reached the server (connection refused, timed out): the request
    /// that needed the token fails with the same cause, so `token()` does not warn about the
    /// credentials (v4's `login()` raised there and printed nothing).
    pub(crate) login_unreachable: bool,
}

/// The least time between two fresh logins forced by refused JWTs: concurrent `401`s, or a
/// server that refuses every new JWT too, never turn into a storm of logins.
pub(crate) const RELOGIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Debug, Default, Clone)]
pub(crate) struct PipeCacheEntry {
    /// The instance's parameters and when they were fetched.
    pub(crate) attributes: Option<(Instant, Map)>,
    /// When `exists()` last returned `true`.
    pub(crate) exists: Option<Instant>,
    /// The columns types and when they were fetched (only non-empty results are cached).
    pub(crate) columns_types: Option<(Instant, IndexMap<String, String>)>,
}

/// A connection to a Meerschaum API instance.
#[derive(Clone)]
pub struct APIConnector {
    pub(crate) label: String,
    pub(crate) logical_identity: Option<(String, String)>,
    /// A credentialed Team worker addresses the upstream instance configured for its service.
    team_data_instance: bool,
    pub(crate) attributes: Map,
    /// `protocol://host[:port]`.
    pub url: String,
    pub(crate) http: reqwest::Client,
    /// The server URL that invited zstd pipe uploads, shared by clones of this client.
    upload_url: Arc<Mutex<Option<String>>>,
    pub(crate) request_authentication: Option<Arc<dyn authentication::RequestAuthentication>>,
    pub(crate) response_limit: Option<usize>,
    /// `false` when the `verify` attribute is `false` (HTTP and websocket TLS accept any certificate).
    pub(crate) verify: bool,
    pub(crate) auth: Arc<tokio::sync::Mutex<AuthState>>,
    /// One implicit login at a time (`token()`): the others wait, then use its JWT.
    pub(crate) login_gate: Arc<tokio::sync::Mutex<()>>,
    pub(crate) pipe_cache: Arc<Mutex<HashMap<String, PipeCacheEntry>>>,
    pub(crate) job_metadata_cache: Arc<Mutex<HashMap<String, (Instant, Map)>>>,
    pub(crate) timeout: Duration,
    /// `system:connectors:sql:chunksize` for `chunksize=-1`.
    pub sync_chunksize: i64,
}

impl std::fmt::Debug for APIConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("APIConnector")
            .field("label", &self.label)
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for APIConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.logical_identity {
            Some((typ, label)) => write!(f, "{typ}:{label}"),
            None => write!(f, "api:{}", self.label),
        }
    }
}

fn attr_str(v: &Value) -> String {
    meerschaum_core::pyfmt::py_str(v)
}

impl APIConnector {
    /// `OPTIONAL_ATTRIBUTES`.
    pub const OPTIONAL_ATTRIBUTES: &'static [&'static str] =
        &["port", "client_secret", "client_id", "api_key"];

    /// `APIConnector(label, **attributes)`: `uri`, or `host` (required) with `port`,
    /// `protocol`, `username` / `password`, `client_id` / `client_secret`, `api_key`,
    /// `instance_keys` and `verify`.
    pub fn new(label: Option<&str>, attributes: Map) -> ConnectorResult<APIConnector> {
        // 5.1: an unresolved secret reference fails here, naming the reference and the key.
        meerschaum_core::config::secrets::check_connector_attributes(
            "api",
            label.unwrap_or("main"),
            &attributes,
        )
        .map_err(ConnectorError::Invalid)?;
        let mut attributes = attributes;
        let mut label = label.map(String::from);
        if let Some(uri) = attributes.get("uri").map(attr_str) {
            let parsed = uri::from_uri_params(&uri, label.as_deref())?;
            if label.is_none() {
                label = parsed.get("label").map(attr_str);
            }
            for (k, v) in parsed {
                if k != "label" {
                    attributes.insert(k, v);
                }
            }
        }
        let label = label.unwrap_or_else(|| "main".into());
        if !attributes.contains_key("protocol") {
            let uri = attributes.get("uri").map(attr_str).unwrap_or_default();
            let protocol = if uri.starts_with("https") {
                "https"
            } else {
                "http"
            };
            attributes.insert("protocol".into(), Value::Str(protocol.into()));
        }
        if let Some(uri) = attributes.get("uri").map(attr_str) {
            let conn_attrs = uri::parse_uri(&uri)?;
            if !conn_attrs.contains_key("host") {
                return Err(ConnectorError::Invalid(format!(
                    "Invalid URI for 'api:{label}'."
                )));
            }
            for (k, v) in conn_attrs {
                attributes.insert(k, v);
            }
        } else if !attributes.contains_key("host") {
            return Err(ConnectorError::Invalid(format!(
                "Missing required attribute 'host' for connector 'api:{label}'."
            )));
        }
        let protocol = attributes.get("protocol").map(attr_str).unwrap_or_default();
        let host = attributes.get("host").map(attr_str).unwrap_or_default();
        let port = attributes
            .get("port")
            .filter(|p| p.truthy())
            .map(|p| format!(":{}", attr_str(p)))
            .unwrap_or_default();
        let url = format!("{protocol}://{host}{port}");
        meerschaum_core::dprint!(
            "Creating api:{label} ({url}, username={}).",
            attributes.get("username").map(attr_str).unwrap_or_default()
        );

        let verify = !matches!(attributes.get("verify"), Some(Value::Bool(false)));
        // A new connection fails after `connect_timeout` (the `connect_timeout` attribute,
        // `MRSM_CONNECT_TIMEOUT`, else 5 s) instead of waiting for the operating system; a refused
        // connection already fails at once (see `ApiConnector::connect_failure`).
        let connect_timeout = meerschaum_core::connect::connect_timeout(
            attributes.get("connect_timeout").map(attr_str).as_deref(),
        );
        let mut builder = reqwest::Client::builder().connect_timeout(connect_timeout);
        if !verify {
            builder = builder.danger_accept_invalid_certs(true);
        }
        let http = builder
            .build()
            .map_err(|e| ConnectorError::Backend(e.to_string()))?;
        let credential_file = match attributes.get("credential_file") {
            None => None,
            Some(Value::Str(path)) if !path.is_empty() => Some(std::path::PathBuf::from(path)),
            Some(_) => {
                return Err(ConnectorError::Invalid(
                    "An API credential_file must be a nonempty file path.".into(),
                ));
            }
        };
        let team_data_instance = attributes
            .get("instance_keys")
            .and_then(Value::as_str)
            .is_some_and(|keys| !keys.is_empty())
            && meerschaum_core::team_scope::source_namespace::launch()
                .map_err(ConnectorError::Invalid)?
                .is_some();
        let connector = APIConnector {
            label,
            team_data_instance,
            logical_identity: None,
            attributes,
            url,
            http,
            upload_url: Arc::default(),
            request_authentication: None,
            response_limit: None,
            verify,
            auth: Arc::new(tokio::sync::Mutex::new(AuthState::default())),
            login_gate: Arc::new(tokio::sync::Mutex::new(())),
            pipe_cache: Arc::new(Mutex::new(HashMap::new())),
            job_metadata_cache: Arc::new(Mutex::new(HashMap::new())),
            timeout: Duration::from_secs(crate::routes::DEFAULT_TIMEOUT_SECONDS),
            sync_chunksize: DEFAULT_SYNC_CHUNKSIZE,
        };
        match credential_file {
            Some(path) => connector.with_request_authentication(
                Arc::new(authentication::CredentialFile::new(path)),
                authentication::MAX_AUTHENTICATED_REQUEST_BYTES,
            ),
            None => Ok(connector),
        }
    }

    /// `APIConnector.from_uri(uri, label)`.
    pub fn from_uri(uri: &str, label: Option<&str>) -> ConnectorResult<APIConnector> {
        let mut attributes = Map::new();
        attributes.insert("uri".into(), Value::Str(uri.to_string()));
        APIConnector::new(label, attributes)
    }

    /// The attributes for `api:{label}` from the config registry (the `default` section patched
    /// with the label's section, as `Connector.__init__` does).
    pub fn from_config(
        config: &meerschaum_core::Config,
        label: &str,
    ) -> ConnectorResult<APIConnector> {
        if let Some(alias) = Self::execution_alias_from_config(config, &format!("api:{label}"))? {
            return Ok(alias);
        }
        let base = config
            .get(&["meerschaum", "connectors", "api", "default"])
            .map(|v| v.to_map())
            .unwrap_or_default();
        let specific = config
            .get(&["meerschaum", "connectors", "api", label])
            .map(|v| v.to_map())
            .unwrap_or_default();
        APIConnector::new(
            Some(label),
            meerschaum_core::value::apply_patch_maps(&base, &specific),
        )
    }

    /// The label.
    pub fn label(&self) -> &str {
        self.logical_identity
            .as_ref()
            .map_or(&self.label, |(_, label)| label)
    }

    /// The attributes.
    pub fn attributes(&self) -> &Map {
        &self.attributes
    }

    /// `protected: true` on this connector (an attribute, or `?protected=true` on its `uri`,
    /// whose query parameters become attributes): every write through it is refused unless
    /// writes to protected connectors are allowed (`--allow-protected`,
    /// `MRSM_ALLOW_PROTECTED=1`).
    pub fn is_protected(&self) -> bool {
        self.attributes
            .get(meerschaum_core::protected::PROTECTED_ATTRIBUTE)
            .is_some_and(meerschaum_core::protected::is_protected_attribute)
            || self
                .attributes
                .get("uri")
                .is_some_and(|uri| meerschaum_core::protected::uri_marks_protected(&attr_str(uri)))
    }

    pub(crate) fn attr(&self, key: &str) -> Option<String> {
        self.attributes.get(key).map(attr_str)
    }

    /// The `URI` property: `protocol://[username:password@]host[:port]`.
    pub fn uri(&self) -> String {
        let creds = match (self.attr("username"), self.attr("password")) {
            (Some(u), Some(p)) if !u.is_empty() && !p.is_empty() => format!("{u}:{p}@"),
            _ => String::new(),
        };
        let port = self
            .attributes
            .get("port")
            .filter(|p| p.truthy())
            .map(|p| format!(":{}", attr_str(p)))
            .unwrap_or_default();
        format!(
            "{}://{creds}{}{port}",
            self.attr("protocol").unwrap_or_default(),
            self.attr("host").unwrap_or_default()
        )
    }

    /// `instance_keys`: sent with pipe requests (`None` when unset).
    pub fn instance_keys(&self) -> Option<String> {
        self.attr("instance_keys")
    }

    /// Whether this connector signs in: a username and password, client credentials or an API
    /// key (anything else makes anonymous requests).
    pub fn has_credentials(&self) -> bool {
        let set = |key: &str| {
            self.attributes
                .get(key)
                .is_some_and(|v| v.truthy() && !attr_str(v).is_empty())
        };
        (set("username") && set("password"))
            || (set("client_id") && set("client_secret"))
            || set("api_key")
    }

    /// `login_scheme`: `password` (with a username), `client_credentials` (with a client ID),
    /// `api_key`, else `password`.
    pub fn login_scheme(&self) -> &'static str {
        if self.attributes.contains_key("username") {
            "password"
        } else if self.attributes.contains_key("client_id") {
            "client_credentials"
        } else if self.attributes.contains_key("api_key") {
            "api_key"
        } else {
            "password"
        }
    }

    /// The connection timeout of this connector's HTTP client.
    pub fn connect_timeout(&self) -> Duration {
        meerschaum_core::connect::connect_timeout(
            self.attributes
                .get("connect_timeout")
                .map(attr_str)
                .as_deref(),
        )
    }

    /// Describe a failed request when it failed while connecting: `api:main: cannot connect to
    /// localhost:8000 (connection refused). Is the API server running?`. `None` for any other
    /// failure (the server answered, or the request itself was malformed).
    pub(crate) fn connect_failure(&self, error: &reqwest::Error) -> Option<String> {
        use meerschaum_core::connect::{
            ConnectErrorKind, ConnectTarget, classify_text, connect_error,
        };
        if !error.is_connect() {
            return None;
        }
        let mut text = error.to_string();
        let mut source = std::error::Error::source(error);
        while let Some(s) = source {
            text.push_str(&format!(": {s}"));
            source = s.source();
        }
        let kind = if error.is_timeout() {
            ConnectErrorKind::Timeout
        } else {
            classify_text(&text).unwrap_or(ConnectErrorKind::Other)
        };
        let host = self.attr("host").unwrap_or_default();
        let address = match self.attributes.get("port").filter(|p| p.truthy()) {
            Some(port) => format!("{host}:{}", attr_str(port)),
            None => host,
        };
        let target = ConnectTarget {
            connector: format!("api:{}", self.label),
            address,
            user: self
                .attr("username")
                .or_else(|| self.attr("client_id"))
                .unwrap_or_default(),
            noun: "API server",
        };
        Some(connect_error(&target, kind, &text, self.connect_timeout()).to_string())
    }

    /// Set the request timeout (default `STATIC_CONFIG['api']['default_timeout']`, 600 s).
    pub fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
    }

    /// `Pipe._invalidate_cache()` for the client-side pipe caches.
    pub fn invalidate_pipe_cache(&self, pipe: &meerschaum_core::Pipe) {
        if let Ok(mut cache) = self.pipe_cache.lock() {
            cache.remove(&pipe.pipe_ref());
        }
    }
}
