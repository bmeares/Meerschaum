//! Shared server state: the instance connector(s), the secret key, the backends, and the shared
//! pipes dictionary (`meerschaum/api/__init__.py`: `get_api_connector`, `pipes`, `get_pipe`).
//!
//! The pipe cache keeps the v4 semantics (see `docs/agents/gotchas.md`, "Server and API connector"):
//! `get_pipe(refresh=false)` returns the *shared* handle from the pipes dictionary, so cache
//! entries (columns types) persist across requests until `DELETE .../cache` invalidates them;
//! `get_pipe(refresh=true)` returns a throwaway handle that is never stored.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use indexmap::IndexMap;
use meerschaum_connector::{InstanceConnector, PipeId, PipeKeysEntry, PipesKeysQuery};
use meerschaum_core::{Map, Pipe, Value};

use crate::auth;
use crate::backends::{
    ActionsBackend, EngineBackend, InstanceResolver, JobsBackend, MemoryEngine, NoActions,
    NoInstances, NoJobs, NoPipelines, PipelinesBackend,
};
use crate::config::{ServerConfig, fnmatch};
use crate::error::ApiError;
use crate::proxy::HostProxy;
use crate::ratelimit::RateLimiter;

/// A pipe as served by the API, with its per-object caches.
#[derive(Debug)]
pub struct PipeHandle {
    /// The pipe, with its parameters loaded from the instance.
    pub pipe: Pipe,
    created: Instant,
    columns_types: Mutex<Option<(Instant, IndexMap<String, String>)>>,
}

impl PipeHandle {
    pub(crate) fn new(pipe: Pipe) -> PipeHandle {
        PipeHandle {
            pipe,
            created: Instant::now(),
            columns_types: Mutex::new(None),
        }
    }

    /// The cached columns types, if fresher than `max_age_seconds`.
    pub fn cached_columns_types(&self, max_age_seconds: f64) -> Option<IndexMap<String, String>> {
        let guard = self.columns_types.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .as_ref()
            .filter(|(at, _)| at.elapsed().as_secs_f64() < max_age_seconds)
            .map(|(_, t)| t.clone())
    }

    /// Cache the columns types.
    pub fn cache_columns_types(&self, types: IndexMap<String, String>) {
        *self.columns_types.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now(), types));
    }

    /// Whether this handle was created within `max_age_seconds`.
    pub(crate) fn is_fresh(&self, max_age_seconds: f64) -> bool {
        self.created.elapsed().as_secs_f64() < max_age_seconds
    }

    /// `pipe._invalidate_cache(hard=True)`.
    pub fn invalidate(&self) {
        *self.columns_types.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

/// Result of checking the in-memory pipe cache without triggering a full catalog load.
pub(crate) enum CachedPipeLookup {
    /// The instance's pipe catalog has not been loaded into the in-memory cache yet.
    Cold,
    /// The pipe was found in the cached catalog.
    Hit(Arc<PipeHandle>),
    /// The catalog is cached and does not contain this pipe.
    Miss,
}

/// `{connector_keys: {metric_key: {location_key: Pipe}}}`.
pub type PipesDict = IndexMap<String, IndexMap<String, IndexMap<Option<String>, Arc<PipeHandle>>>>;

/// The server state (cheap to clone).
#[derive(Clone)]
pub struct AppState(Arc<Inner>);

/// The state behind [`AppState`].
pub struct Inner {
    /// The resolved configuration.
    pub config: Arc<ServerConfig>,
    instance: Arc<dyn InstanceConnector>,
    secret: Vec<u8>,
    /// `/actions` dispatch.
    pub actions: Arc<dyn ActionsBackend>,
    /// Guarded canonical native SQL source reads; absent by default.
    pub source_fetch: Arc<dyn crate::backends::SourceFetchBackend>,
    /// `/jobs/*`.
    pub jobs: Arc<dyn JobsBackend>,
    /// `/engine/*`.
    pub engine: Arc<dyn EngineBackend>,
    pub(crate) selected_engines: crate::routes::engine::selection::EngineCache,
    pub(crate) self_api_bindings: crate::routes::engine::selection::SelfApiBindings,
    /// Plans of saved Pipelines (`POST /pipelines/{name}/plan`).
    pub pipelines: Arc<dyn PipelinesBackend>,
    /// The live side of `GET /engine/runs/{run_id}/events/stream`.
    pub engine_streams: crate::engine_stream::EngineStreams,
    /// Whether `GET /logs/{name}/stream` is served (set by `meerschaum-web` when it mounts it).
    log_stream: std::sync::atomic::AtomicBool,
    /// Extra instances.
    pub resolver: Arc<dyn InstanceResolver>,
    /// What follows a change of teams outside the instance.
    pub team_events: Arc<dyn crate::backends::TeamEvents>,
    /// The extension-host proxy for unmatched routes.
    pub host: Option<Arc<HostProxy>>,
    /// Per-route-group rate limits.
    pub rate_limiter: RateLimiter,
    /// Serialize worker expiration and promotion.
    pub(crate) execution_maintenance: tokio::sync::Mutex<()>,
    /// Unix timestamp (seconds) of the last execution-archive prune pass.
    pub(crate) last_execution_prune: std::sync::atomic::AtomicU64,
    pipes: tokio::sync::Mutex<HashMap<String, Arc<PipesDict>>>,
    instances: Mutex<HashMap<String, Arc<dyn InstanceConnector>>>,
    /// Identities behind credentials and pipes' access ([`crate::access`]).
    access_cache: crate::access::AccessCache,
    /// Serializes the first account's registration (an empty user store).
    pub(crate) first_user: tokio::sync::Mutex<()>,
    /// Starting, serving or draining ([`crate::lifecycle`]).
    pub lifecycle: Arc<crate::lifecycle::Lifecycle>,
    /// 5.1: the probes of isolated teams' processes ([`crate::team_execution`]).
    pub team_execution_probes: crate::team_execution::ProbeCache,
}

impl Deref for AppState {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

/// Builds an [`AppState`].
pub struct AppStateBuilder {
    config: ServerConfig,
    instance: Arc<dyn InstanceConnector>,
    secret: Option<Vec<u8>>,
    actions: Arc<dyn ActionsBackend>,
    source_fetch: Arc<dyn crate::backends::SourceFetchBackend>,
    jobs: Arc<dyn JobsBackend>,
    engine: Arc<dyn EngineBackend>,
    pipelines: Arc<dyn PipelinesBackend>,
    resolver: Arc<dyn InstanceResolver>,
    team_events: Arc<dyn crate::backends::TeamEvents>,
    host: Option<Arc<HostProxy>>,
    native_self_api_engines: bool,
}

impl AppStateBuilder {
    /// Native host constructor only: bind actual configured self-API transports to this
    /// exact native Main. The request selector never creates this capability.
    pub fn native_self_api_engines(mut self) -> Self {
        self.native_self_api_engines = true;
        self
    }
    /// The native-only canonical source broker. No default connector/client fallback exists.
    pub fn source_fetch(
        mut self,
        source_fetch: Arc<dyn crate::backends::SourceFetchBackend>,
    ) -> Self {
        self.source_fetch = source_fetch;
        self
    }

    /// Use this secret instead of the secret key file.
    pub fn secret(mut self, secret: Vec<u8>) -> Self {
        self.secret = Some(secret);
        self
    }
    /// The actions backend.
    pub fn actions(mut self, actions: Arc<dyn ActionsBackend>) -> Self {
        self.actions = actions;
        self
    }
    /// The jobs backend.
    pub fn jobs(mut self, jobs: Arc<dyn JobsBackend>) -> Self {
        self.jobs = jobs;
        self
    }
    /// The engine-state backend.
    pub fn engine(mut self, engine: Arc<dyn EngineBackend>) -> Self {
        self.engine = engine;
        self
    }
    /// The backend that plans saved Pipelines.
    pub fn pipelines(mut self, pipelines: Arc<dyn PipelinesBackend>) -> Self {
        self.pipelines = pipelines;
        self
    }
    /// The resolver for extra instances.
    pub fn resolver(mut self, resolver: Arc<dyn InstanceResolver>) -> Self {
        self.resolver = resolver;
        self
    }
    /// What follows a change of teams outside the instance.
    pub fn team_events(mut self, events: Arc<dyn crate::backends::TeamEvents>) -> Self {
        self.team_events = events;
        self
    }
    /// The extension-host proxy.
    pub fn host(mut self, host: Arc<HostProxy>) -> Self {
        self.host = Some(host);
        self
    }

    /// Build the state, reading (or creating) the secret key file unless a secret was given.
    /// A configuration with errors ([`ServerConfig::errors`], such as an `api:limits` value that
    /// is not a byte count) is refused: the server never starts without the protection it
    /// names.
    pub fn build(self) -> std::io::Result<AppState> {
        if !self.config.errors.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Invalid configuration: {}", self.config.errors.join(" ")),
            ));
        }
        let secret = match self.secret {
            Some(s) => s,
            None => auth::generate_secret_key(&self.config.secret_key_path)?,
        };
        // The proxy forwards with this server's `api:limits:proxy_bytes` and
        // `api:host:response_seconds`; its supervisor probes the host's health with internal
        // tokens signed by this server's secret.
        let lifecycle = Arc::new(crate::lifecycle::Lifecycle::default());
        let host = self.host.map(|host| {
            if let Some(supervisor) = host.supervisor() {
                supervisor.set_internal_secret(&secret);
            }
            Arc::new(
                host.as_ref()
                    .clone()
                    .with_limits(self.config.limits.proxy, self.config.host_response_timeout)
                    .with_drain(lifecycle.signal()),
            )
        });
        let rate_limiter = RateLimiter::new(&self.config);
        let (self_api_bindings, instances) = if self.native_self_api_engines {
            crate::routes::engine::selection::SelfApiBindings::from_native(
                &self.config,
                self.resolver.as_ref(),
                self.instance.clone(),
            )
            .map_err(|reason| std::io::Error::new(std::io::ErrorKind::InvalidInput, reason))?
        } else {
            (Default::default(), HashMap::new())
        };
        Ok(AppState(Arc::new(Inner {
            config: Arc::new(self.config),
            instance: self.instance,
            secret,
            actions: self.actions,
            source_fetch: self.source_fetch,
            jobs: self.jobs,
            engine: self.engine,
            selected_engines: Default::default(),
            self_api_bindings,
            pipelines: self.pipelines,
            engine_streams: Default::default(),
            log_stream: std::sync::atomic::AtomicBool::new(false),
            resolver: self.resolver,
            team_events: self.team_events,
            host,
            rate_limiter,
            execution_maintenance: tokio::sync::Mutex::new(()),
            last_execution_prune: std::sync::atomic::AtomicU64::new(0),
            pipes: tokio::sync::Mutex::new(HashMap::new()),
            instances: Mutex::new(instances),
            access_cache: Default::default(),
            first_user: tokio::sync::Mutex::new(()),
            lifecycle,
            team_execution_probes: Default::default(),
        })))
    }
}

/// Normalize a location key path segment (`'[None]'`, `'None'`, `'null'` mean `None`).
pub fn normalize_location(location_key: Option<&str>) -> Option<String> {
    match location_key {
        None | Some("[None]") | Some("None") | Some("null") => None,
        Some(other) => Some(other.to_string()),
    }
}

impl AppState {
    /// Weak handle for background maintenance; does not keep a stopped server alive.
    pub fn weak_upgrade(&self) -> impl Fn() -> Option<Self> + Send + Sync + 'static {
        let weak = Arc::downgrade(&self.0);
        move || weak.upgrade().map(Self)
    }

    /// Start building a state for `instance`.
    pub fn builder(config: ServerConfig, instance: Arc<dyn InstanceConnector>) -> AppStateBuilder {
        AppStateBuilder {
            config,
            instance,
            secret: None,
            actions: Arc::new(NoActions),
            source_fetch: Arc::new(crate::backends::NoSourceFetch),
            jobs: Arc::new(NoJobs),
            engine: Arc::new(MemoryEngine::default()),
            pipelines: Arc::new(NoPipelines),
            resolver: Arc::new(NoInstances),
            team_events: Arc::new(crate::backends::NoTeamEvents),
            host: None,
            native_self_api_engines: false,
        }
    }

    /// The `meerschaum:connectors` section: the resolver's current one (it follows the config
    /// files), else the one the server started with.
    pub fn connectors(&self) -> Arc<meerschaum_core::Map> {
        self.0
            .resolver
            .connectors()
            .unwrap_or_else(|| Arc::new(self.0.config.connectors.clone()))
    }

    /// The server's own instance connector.
    pub fn instance(&self) -> Arc<dyn InstanceConnector> {
        self.0.instance.clone()
    }

    /// The JWT secret.
    pub fn secret(&self) -> &[u8] {
        &self.0.secret
    }

    /// The access model's caches (identities, pipes' access).
    pub fn access_cache(&self) -> &crate::access::AccessCache {
        &self.0.access_cache
    }

    /// Discard access decisions derived from the team catalog after it changes.
    pub fn invalidate_team_access(&self) {
        self.access_cache().forget_identities();
        self.team_execution_probes.clear();
        self.access_cache().forget_pipes();
    }

    /// Record that `GET /logs/{name}/stream` is served (`meerschaum-web` mounts it).
    pub fn mark_log_stream_served(&self) {
        self.0
            .log_stream
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether `GET /logs/{name}/stream` is served: `POST /execute` names it only then.
    pub fn log_stream_served(&self) -> bool {
        self.0.log_stream.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// `get_api_connector(instance_keys)`.
    pub fn get_api_connector(
        &self,
        instance_keys: Option<&str>,
    ) -> Result<Arc<dyn InstanceConnector>, ApiError> {
        let default = self.config.instance_keys.as_str();
        let keys = instance_keys.unwrap_or(default);
        if !self.config.allow_multiple_instances && keys != default {
            return Err(ApiError::new(
                403,
                "This API instance does not allow for accessing additional instances.",
            ));
        }
        if !self
            .config
            .allowed_instance_keys
            .iter()
            .any(|p| fnmatch(keys, p))
        {
            return Err(ApiError::new(
                403,
                format!("Instance keys '{keys}' does not match the allowed instances patterns."),
            ));
        }
        if keys == default || keys == self.0.instance.connector_keys() {
            return Ok(self.instance());
        }
        // 5.1: a Python instance connector of an isolated team's request is the team's own (its
        // workers), never the one cached for other callers.
        if !matches!(keys.split(':').next(), Some("sql" | "api" | "valkey"))
            && meerschaum_connector::acting_team::current().is_some()
        {
            return self
                .resolver
                .resolve(keys)
                .ok_or_else(|| ApiError::new(422, "Invalid instance keys."));
        }
        let mut cache = self.instances.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = cache.get(keys) {
            return Ok(c.clone());
        }
        let conn = self
            .resolver
            .resolve(keys)
            .ok_or_else(|| ApiError::new(422, "Invalid instance keys."))?;
        cache.insert(keys.to_string(), conn.clone());
        Ok(conn)
    }

    fn build_pipe(
        &self,
        conn: &Arc<dyn InstanceConnector>,
        connector_keys: &str,
        metric_key: &str,
        location_key: Option<&str>,
        parameters: Option<Map>,
    ) -> Result<Pipe, ApiError> {
        let mut b = Pipe::builder(connector_keys, metric_key)
            .location(location_key)
            .instance(&conn.connector_keys())
            .defaults(self.config.pipe_defaults.clone());
        if let Some(p) = parameters {
            b = b.parameters(p);
        }
        b.build()
            .map_err(|e| ApiError::exception("Failed to build a pipe", e))
    }

    /// Build an unhydrated handle for a generic pipe route.
    pub(crate) fn pipe_from_path(
        &self,
        conn: &Arc<dyn InstanceConnector>,
        connector_keys: &str,
        metric_key: &str,
        location_key: Option<&str>,
    ) -> Result<Pipe, ApiError> {
        check_pipe_connector_keys(connector_keys)?;
        let location_key = normalize_location(location_key);
        self.build_pipe(
            conn,
            connector_keys,
            metric_key,
            location_key.as_deref(),
            None,
        )
    }

    pub(crate) async fn registered_handle(
        &self,
        conn: &Arc<dyn InstanceConnector>,
        identity: Option<PipeId>,
        entry: &PipeKeysEntry,
        location_key: Option<&str>,
    ) -> Result<Arc<PipeHandle>, ApiError> {
        let params = value_to_parameters(entry.extra.as_ref());
        let needs_hydration = params.is_none();
        let mut pipe = self.build_pipe(
            conn,
            &entry.connector_keys,
            &entry.metric_key,
            location_key,
            params,
        )?;
        if needs_hydration {
            let hydrated = hydrate(conn, &mut pipe).await?;
            if !hydrated
                && meerschaum_core::access::connector_reservation(
                    &self.connectors(),
                    pipe.instance_keys(),
                )
                .is_some_and(|teams| meerschaum_core::access::extends_everyone(&teams))
            {
                return Err(ApiError::new(
                    503,
                    "The pipe's registered parameters are unavailable.",
                ));
            }
        }
        if let Some(identity) = identity {
            pipe.set_registration_id(Some(identity.to_string()));
        }
        Ok(Arc::new(PipeHandle::new(pipe)))
    }

    /// Return any currently cached [`PipeHandle`] entries for specific
    /// `(connector_keys, metric_key, location_key)` tuples without forcing a catalog fetch.
    pub async fn cached_pipe_handles(
        &self,
        instance_keys: Option<&str>,
        keys: &[(&str, &str, Option<&str>)],
    ) -> Vec<Arc<PipeHandle>> {
        let Ok(conn) = self.get_api_connector(instance_keys) else {
            return Vec::new();
        };
        let key = conn.connector_keys();
        let guard = self.pipes.lock().await;
        let Some(dict) = guard.get(&key) else {
            return Vec::new();
        };
        let mut handles = Vec::new();
        for (ck, mk, lk) in keys {
            let norm = normalize_location(*lk);
            if let Some(handle) = dict
                .get(*ck)
                .and_then(|m| m.get(*mk))
                .and_then(|l| l.get(&norm))
            {
                handles.push(handle.clone());
            }
        }
        handles
    }

    /// Invalidate cached [`PipeHandle`] entries for specific `(connector_keys, metric_key, location_key)`
    /// tuples on `instance_keys` without forcing a catalog fetch (for callers holding a handle).
    pub async fn invalidate_pipe_handles(
        &self,
        instance_keys: Option<&str>,
        keys: &[(&str, &str, Option<&str>)],
    ) {
        for handle in self.cached_pipe_handles(instance_keys, keys).await {
            handle.invalidate();
        }
    }

    /// `pipes(instance_keys, refresh)`: the shared pipes dictionary.
    pub async fn pipes(
        &self,
        instance_keys: Option<&str>,
        refresh: bool,
    ) -> Result<Arc<PipesDict>, ApiError> {
        let conn = self.get_api_connector(instance_keys)?;
        let key = conn.connector_keys();
        if !refresh {
            let guard = self.pipes.lock().await;
            if let Some(d) = guard.get(&key) {
                return Ok(d.clone());
            }
        }
        // A configured API connector may call back into this Main's native instance.
        // Its catalog and hydration requests need this same cache; never hold the
        // global cache lock across connector I/O.
        let keys = conn
            .registered_pipes(&PipesKeysQuery::default())
            .await
            .map_err(|e| ApiError::exception("Failed to fetch pipes' keys", e))?;
        let mut dict = PipesDict::new();
        for (identity, entry) in keys {
            let lk = normalize_location(entry.location_key.as_deref());
            let handle = self
                .registered_handle(&conn, identity, &entry, lk.as_deref())
                .await?;
            dict.entry(entry.connector_keys.clone())
                .or_default()
                .entry(entry.metric_key.clone())
                .or_default()
                .insert(lk, handle);
        }
        let dict = Arc::new(dict);
        let mut guard = self.pipes.lock().await;
        if !Arc::ptr_eq(&conn, &self.get_api_connector(instance_keys)?) {
            return Err(ApiError::new(
                503,
                "The selected instance changed while loading its pipe catalog.",
            ));
        }
        if refresh {
            guard.insert(key, dict.clone());
            Ok(dict)
        } else {
            // Concurrent first readers share the already published handles.
            Ok(guard.entry(key).or_insert(dict).clone())
        }
    }

    /// Look up a pipe in the in-memory `pipes` cache without loading the full catalog on a cold
    /// server.
    pub(crate) async fn cached_pipe_lookup(
        &self,
        connector_keys: &str,
        metric_key: &str,
        location_key: Option<&str>,
        instance_keys: Option<&str>,
    ) -> CachedPipeLookup {
        let Ok(conn) = self.get_api_connector(instance_keys) else {
            return CachedPipeLookup::Cold;
        };
        let key = conn.connector_keys();
        let norm_lk = normalize_location(location_key);
        let guard = self.pipes.lock().await;
        let Some(dict) = guard.get(&key) else {
            return CachedPipeLookup::Cold;
        };
        match dict
            .get(connector_keys)
            .and_then(|m| m.get(metric_key))
            .and_then(|l| l.get(&norm_lk))
            .cloned()
        {
            Some(handle) => CachedPipeLookup::Hit(handle),
            None => CachedPipeLookup::Miss,
        }
    }

    /// `get_pipe(connector_keys, metric_key, location_key, instance_keys, refresh)`.
    pub async fn get_pipe(
        &self,
        connector_keys: &str,
        metric_key: &str,
        location_key: Option<&str>,
        instance_keys: Option<&str>,
        refresh: bool,
    ) -> Result<Arc<PipeHandle>, ApiError> {
        let location_key = normalize_location(location_key);
        let conn = self.get_api_connector(instance_keys)?;
        check_pipe_connector_keys(connector_keys)?;
        let mut stale_handle: Option<Arc<PipeHandle>> = None;
        if !refresh {
            let dict = self.pipes(instance_keys, false).await?;
            if let Some(h) = dict
                .get(connector_keys)
                .and_then(|m| m.get(metric_key))
                .and_then(|l| l.get(&location_key))
            {
                if h.created.elapsed().as_secs_f64() < self.config.attributes_cache_seconds {
                    return Ok(h.clone());
                }
                stale_handle = Some(h.clone());
            }
        }
        let mut pipe = self.build_pipe(
            &conn,
            connector_keys,
            metric_key,
            location_key.as_deref(),
            None,
        )?;
        let hydrated = hydrate(&conn, &mut pipe).await?;
        let fresh = Arc::new(PipeHandle::new(pipe));
        if !refresh
            && let Some(old) = stale_handle
            && Arc::ptr_eq(&conn, &self.get_api_connector(instance_keys)?)
        {
            let key = conn.connector_keys();
            let mut guard = self.pipes.lock().await;
            if let Some(dict_arc) = guard.get_mut(&key) {
                let is_still_old = dict_arc
                    .get(connector_keys)
                    .and_then(|m| m.get(metric_key))
                    .and_then(|l| l.get(&location_key))
                    .is_some_and(|current| Arc::ptr_eq(current, &old));
                if is_still_old {
                    let dict = Arc::make_mut(dict_arc);
                    if hydrated {
                        if let Some(slot) = dict
                            .get_mut(connector_keys)
                            .and_then(|m| m.get_mut(metric_key))
                            .and_then(|l| l.get_mut(&location_key))
                        {
                            *slot = fresh.clone();
                        }
                    } else if let Some(metrics) = dict.get_mut(connector_keys) {
                        if let Some(locs) = metrics.get_mut(metric_key) {
                            locs.shift_remove(&location_key);
                            if locs.is_empty() {
                                metrics.shift_remove(metric_key);
                            }
                        }
                        if metrics.is_empty() {
                            dict.shift_remove(connector_keys);
                        }
                    }
                }
            }
        }
        Ok(fresh)
    }

    /// `is_pipe_registered(pipe, pipes(instance_keys, refresh=True))`: whether the instance
    /// lists the pipe's keys now.
    pub async fn is_registered(
        &self,
        pipe: &Pipe,
        instance_keys: Option<&str>,
    ) -> Result<bool, ApiError> {
        let conn = self.get_api_connector(instance_keys)?;
        Ok(self
            .registered_pipe(&conn, pipe, instance_keys)
            .await?
            .is_some())
    }

    /// Read the current registration, with the parameters and identity from the same lookup.
    /// SQL and Valkey can filter catalog results by connector and metric; Valkey still loads
    /// the catalog before filtering. Match the location with the same rules as the full catalog.
    pub(crate) async fn registered_pipe(
        &self,
        conn: &Arc<dyn InstanceConnector>,
        pipe: &Pipe,
        instance_keys: Option<&str>,
    ) -> Result<Option<Arc<PipeHandle>>, ApiError> {
        let location_key = pipe.location_key().map(String::from);
        let Some(query) = keyed_registration_query(conn.as_ref(), pipe) else {
            let dict = self.pipes(instance_keys, true).await?;
            return Ok(dict
                .get(pipe.connector_keys())
                .and_then(|m| m.get(pipe.metric_key()))
                .and_then(|l| l.get(&location_key))
                .cloned());
        };
        let entries = conn
            .registered_pipes(&query)
            .await
            .map_err(|e| ApiError::exception("Failed to fetch pipes' keys", e))?;
        let entry = entries.into_iter().rev().find(|(_, entry)| {
            entry.connector_keys == pipe.connector_keys()
                && entry.metric_key == pipe.metric_key()
                && normalize_location(entry.location_key.as_deref()) == location_key
        });
        let handle = match entry {
            Some((identity, entry)) => Some(
                self.registered_handle(conn, identity, &entry, location_key.as_deref())
                    .await?,
            ),
            None => None,
        };
        if !Arc::ptr_eq(conn, &self.get_api_connector(instance_keys)?) {
            return Err(ApiError::new(
                503,
                "The selected instance changed while loading its pipe catalog.",
            ));
        }
        Ok(handle)
    }
}

fn check_pipe_connector_keys(connector_keys: &str) -> Result<(), ApiError> {
    if let Some((status, detail)) =
        meerschaum_connector_api::routes::refuse_mrsm_connector(connector_keys)
    {
        // PARITY: `api/__init__.py:270`.
        return Err(ApiError::new(status, detail));
    }
    Ok(())
}

/// The keys query that lists exactly the registrations `pipe`'s connector and metric keys name
/// (possibly more, never fewer), when `conn`'s filters are known to compare keys as text: `None`
/// for other instances and for keys a keys query reads as filter syntax (a negation, the `*`
/// wildcard, a null spelling, the internal `mrsm` keys the unfiltered listing leaves out).
fn keyed_registration_query(conn: &dyn InstanceConnector, pipe: &Pipe) -> Option<PipesKeysQuery> {
    if !matches!(conn.connector_type(), "sql" | "valkey") {
        return None;
    }
    let negation = meerschaum_core::static_config::negation_prefix();
    let literal = |key: &str| {
        !key.is_empty()
            && !key.starts_with('_')
            && !negation.is_empty()
            && !key.starts_with(negation)
            && !matches!(key, "*" | "None" | "[None]" | "null")
    };
    let (ck, mk) = (pipe.connector_keys(), pipe.metric_key());
    if ck == meerschaum_connector::policy::INTERNAL_CONNECTOR_KEYS || !literal(ck) || !literal(mk) {
        return None;
    }
    Some(PipesKeysQuery {
        connector_keys: vec![ck.to_string()],
        metric_keys: vec![mk.to_string()],
        ..Default::default()
    })
}

/// Load a pipe's parameters from the instance (`Pipe.attributes`: the instance's attributes
/// patched with the local ones).
pub async fn hydrate(conn: &Arc<dyn InstanceConnector>, pipe: &mut Pipe) -> Result<bool, ApiError> {
    let attrs = conn
        .get_pipe_attributes(pipe)
        .await
        .map_err(|e| ApiError::exception("Failed to load a pipe's attributes", e))?;
    if let Some(id) = attrs.get("pipe_id").and_then(|identity| match identity {
        Value::Int(_) | Value::Str(_) => Some(identity.py_str()),
        _ => None,
    }) {
        pipe.set_registration_id(Some(id));
    }
    if let Some(params) = parameters_of(&attrs) {
        let merged = meerschaum_core::value::apply_patch_maps(&params, pipe.raw_parameters());
        pipe.set_parameters(merged);
        return Ok(true);
    }
    Ok(false)
}

/// The `parameters` of an attributes document (a dict, or a JSON string from some instances).
pub fn parameters_of(attrs: &Map) -> Option<Map> {
    value_to_parameters(attrs.get("parameters"))
}

fn value_to_parameters(value: Option<&Value>) -> Option<Map> {
    match value {
        Some(Value::Map(m)) => Some(m.clone()),
        Some(Value::Str(s)) => match Value::from_json_str(s) {
            Ok(Value::Map(m)) => Some(m),
            _ => None,
        },
        _ => None,
    }
}

/// `pipe.attributes`: `apply_patch_to_config(instance_attributes, local_attributes)`.
pub async fn pipe_attributes(
    conn: &Arc<dyn InstanceConnector>,
    pipe: &Pipe,
) -> Result<Map, ApiError> {
    let instance_attrs = conn
        .get_pipe_attributes(pipe)
        .await
        .map_err(|e| ApiError::exception("Failed to load a pipe's attributes", e))?;
    let mut local = Map::new();
    local.insert(
        "connector_keys".into(),
        Value::Str(pipe.connector_keys().into()),
    );
    local.insert("metric_key".into(), Value::Str(pipe.metric_key().into()));
    local.insert(
        "location_key".into(),
        pipe.location_key().map(String::from).into(),
    );
    local.insert(
        "parameters".into(),
        Value::Map(pipe.raw_parameters().clone()),
    );
    Ok(meerschaum_core::value::apply_patch_maps(
        &instance_attrs,
        &local,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_connector_sql::SqlConnector;
    use std::time::Duration;

    #[tokio::test]
    async fn expired_pipe_handle_is_replaced_and_reused_in_cache() {
        let root = tempfile::tempdir().unwrap();
        let conn = Arc::new(
            SqlConnector::from_uri("main", "sqlite:///:memory:")
                .await
                .unwrap(),
        );
        let pipe = Pipe::builder("sql:src", "metric")
            .instance("sql:main")
            .build()
            .unwrap();
        assert!(conn.register_pipe(&pipe).await.success);

        let mut cfg = ServerConfig::for_root("sql:main", root.path());
        cfg.attributes_cache_seconds = 0.05;
        let state = AppState::builder(cfg, conn).build().unwrap();

        let h1 = state
            .get_pipe("sql:src", "metric", None, None, false)
            .await
            .unwrap();
        let h1_again = state
            .get_pipe("sql:src", "metric", None, None, false)
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&h1, &h1_again),
            "fresh cache hit must reuse handle"
        );

        tokio::time::sleep(Duration::from_millis(80)).await;

        let h2 = state
            .get_pipe("sql:src", "metric", None, None, false)
            .await
            .unwrap();
        assert!(
            !Arc::ptr_eq(&h1, &h2),
            "expired handle must be refreshed from the instance"
        );
        let h2_again = state
            .get_pipe("sql:src", "metric", None, None, false)
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&h2, &h2_again),
            "refreshed handle must be stored back in the cache and reused"
        );
    }
}
