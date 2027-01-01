//! Check visibility and edit rights on pipe references across instances in one request.

use super::index::{IndexedPipe, PipeIndex, index_from_dict, pipe_index, pipe_targets};
use super::rules;
use super::{Access, guard, runs};
use crate::error::ApiError;
use crate::state::AppState;
use meerschaum_connector::InstanceConnector;
use meerschaum_core::Value;
use std::collections::HashMap;
use std::sync::Arc;

mod history;

type InstanceRegistrations = (
    HashMap<String, String>,
    HashMap<String, meerschaum_connector::pipe_ops::RenameAlias>,
);

/// Who may see and change the pipes `pipe_ref`s name, across instances, within one request
/// (each instance's pipes are read once). A pipe on an instance this server does not serve to
/// the caller is hidden; a pipe that is not registered has the default access.
pub struct RefFilter {
    state: AppState,
    access: Access,
    default_instance: String,
    indexes: HashMap<String, Option<Arc<PipeIndex>>>,
    pipelines: Option<HashMap<String, String>>,
    registrations: HashMap<String, Option<InstanceRegistrations>>,
    run_generations: HashMap<String, bool>,
    strict_generations: bool,
    hidden_seen: bool,
    client_refs: bool,
    selected_engine: Arc<dyn crate::backends::EngineBackend>,
    native_registry: Option<NativeFilter>,
    fresh_metadata: bool,
}

struct NativeFilter {
    logical: String,
    connector: Arc<dyn InstanceConnector>,
    service: Option<Access>,
    loaded: Option<Option<Arc<crate::routes::engine::registry::NativeRegistry>>>,
}

impl RefFilter {
    /// A filter for `access`; refs without an instance are on `default_instance`.
    pub fn new(state: &AppState, access: &Access, default_instance: &str) -> RefFilter {
        RefFilter {
            state: state.clone(),
            access: access.clone(),
            default_instance: default_instance.to_string(),
            indexes: HashMap::new(),
            pipelines: None,
            registrations: HashMap::new(),
            run_generations: HashMap::new(),
            strict_generations: false,
            hidden_seen: false,
            client_refs: false,
            selected_engine: state.engine.clone(),
            native_registry: None,
            fresh_metadata: false,
        }
    }

    /// The caller's access.
    pub fn access(&self) -> &Access {
        &self.access
    }

    /// Administrator projection shortcuts are valid only within both independent principals.
    pub fn unrestricted(&self) -> bool {
        self.access.is_admin() && self.native_registry.is_none()
    }

    pub(crate) fn fresh_metadata(mut self) -> Self {
        self.fresh_metadata = true;
        self
    }

    pub(crate) fn with_selected_engine(
        mut self,
        backend: Arc<dyn crate::backends::EngineBackend>,
    ) -> Self {
        self.selected_engine = backend;
        self
    }

    pub(crate) fn with_native_registry(
        mut self,
        logical: &str,
        connector: Arc<dyn InstanceConnector>,
        service: Option<Access>,
    ) -> Self {
        self.native_registry = Some(NativeFilter {
            logical: logical.into(),
            connector,
            service,
            loaded: None,
        });
        self
    }

    fn registry_connector(&self, instance: &str) -> Result<Arc<dyn InstanceConnector>, ApiError> {
        if let Some(native) = &self.native_registry {
            if instance != native.logical && instance != native.connector.connector_keys() {
                return Err(ApiError::not_found());
            }
            guard::check_connector_teams(&self.state, &self.access, &native.logical)?;
            let service = native.service.as_ref().ok_or_else(ApiError::not_found)?;
            guard::check_connector_teams(&self.state, service, &native.connector.connector_keys())?;
            return Ok(native.connector.clone());
        }
        let conn = self.state.get_api_connector(Some(instance))?;
        guard::check_connector_teams(&self.state, &self.access, &conn.connector_keys())?;
        Ok(conn)
    }

    async fn native_objects(
        &mut self,
    ) -> Option<Arc<crate::routes::engine::registry::NativeRegistry>> {
        let native = self.native_registry.as_mut()?;
        if native.loaded.is_none() {
            native.loaded = Some(
                crate::routes::engine::registry::NativeRegistry::load(
                    &self.state,
                    &native.logical,
                    native.connector.clone(),
                )
                .await
                .ok()
                .map(Arc::new),
            );
        }
        native.loaded.as_ref()?.clone()
    }

    /// The exact selected registry used to interpret local metadata references.
    pub fn default_instance(&self) -> &str {
        &self.default_instance
    }

    /// Engine clients record refs with their own `api:<label>` for this server. Interpret
    /// those refs on the selected registry instead of requiring the server to know that label.
    pub fn for_engine(mut self) -> Self {
        self.client_refs = true;
        self
    }

    /// Whether this request has encountered an inaccessible member of its run or plan.
    pub fn has_hidden(&self) -> bool {
        self.hidden_seen
    }

    /// Whole-run metadata may name saved Pipelines whose member Pipes are public.
    /// Match every snapshot to a fresh, visible registration on this exact registry.
    /// Missing snapshots retain the legacy per-Pipe history policy.
    pub async fn pipeline_snapshots_visible(&mut self, selection: &serde_json::Value) -> bool {
        if self.unrestricted() && !self.strict_generations {
            return true;
        }
        let snapshots = match selection.get("pipeline_definitions") {
            None | Some(serde_json::Value::Null) => return true,
            Some(serde_json::Value::Array(snapshots)) if snapshots.is_empty() => return true,
            Some(serde_json::Value::Array(snapshots)) => snapshots,
            _ => return false,
        };
        let Ok(conn) = self.registry_connector(&self.default_instance) else {
            return false;
        };
        if self.pipelines.is_none() {
            let mut identities: HashMap<String, Option<String>> = HashMap::new();
            let listing = conn
                .registered_pipes(&meerschaum_connector::PipesKeysQuery {
                    connector_keys: vec!["mrsm".into()],
                    metric_keys: vec!["pipeline".into()],
                    ..Default::default()
                })
                .await;
            if let Ok(listing) = listing {
                let physical = conn.connector_keys();
                let caller = self.access.for_instance(
                    &self.state,
                    self.native_registry
                        .as_ref()
                        .map_or(physical.as_str(), |native| native.logical.as_str()),
                );
                let service = self
                    .native_registry
                    .as_ref()
                    .and_then(|native| native.service.as_ref())
                    .map(|access| access.for_instance(&self.state, &physical));
                for (_, entry) in listing {
                    let parameters = match entry.extra {
                        Some(Value::Map(parameters)) => parameters,
                        Some(Value::Str(text)) => match Value::from_json_str(&text) {
                            Ok(Value::Map(parameters)) => parameters,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    let (Some(name), Some(Value::Map(definition))) =
                        (entry.location_key, parameters.get("pipeline"))
                    else {
                        continue;
                    };
                    let identity = match definition.get("id") {
                        // A name-only legacy identity cannot prove continuity after recreation.
                        None => continue,
                        Some(Value::Str(identity))
                            if !identity.is_empty() && !identity.starts_with("legacy:") =>
                        {
                            identity.clone()
                        }
                        _ => continue,
                    };
                    let visible_name = (caller.can_see(&parameters)
                        && (self.native_registry.is_none()
                            || service
                                .as_ref()
                                .is_some_and(|service| service.can_see(&parameters))))
                    .then_some(name);
                    // A duplicate UUID is ambiguous even when its other registration is hidden.
                    identities
                        .entry(identity)
                        .and_modify(|name| *name = None)
                        .or_insert(visible_name);
                }
            }
            // A failed metadata read withholds the run, never assumes public access.
            self.pipelines = Some(
                identities
                    .into_iter()
                    .filter_map(|(identity, name)| name.map(|name| (identity, name)))
                    .collect(),
            );
        }
        let visible = self.pipelines.as_ref().expect("initialized");
        snapshots.iter().all(|snapshot| {
            if snapshot
                .get("id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|identity| identity.starts_with("legacy:"))
            {
                return false;
            }
            let Some(_) = snapshot.get("name").and_then(serde_json::Value::as_str) else {
                return false;
            };
            let Some(identity) = snapshot.get("id").and_then(serde_json::Value::as_str) else {
                return false;
            };
            visible.contains_key(identity)
                && meerschaum_connector::sync_metrics::snapshot_registry(snapshot)
                    == Some(conn.connector_keys().as_str())
        })
    }

    /// Whether any member of a stored engine run is visible. Raw event-table reads use this
    /// as well as checking each event's pipe, since run-level events have no `pipe_ref`.
    pub async fn run_visible(&mut self, run_id: &str) -> bool {
        let records = self
            .selected_engine
            .get_runs(&crate::backends::RunsFilter {
                run_id: Some(run_id.to_string()),
                ..Default::default()
            })
            .await;
        match records {
            Ok(records) => !runs::visible_runs(self, records).await.is_empty(),
            Err(_) => false,
        }
    }

    async fn entry(&mut self, pipe_ref: &str) -> Option<Option<(String, IndexedPipe)>> {
        if self.native_registry.is_some() {
            let registry = self.native_objects().await?;
            let object = registry.object(pipe_ref).ok()?;
            let pipe = &object.logical;
            return Some(Some((
                pipe.instance_keys().into(),
                IndexedPipe {
                    connector_keys: pipe.connector_keys().into(),
                    metric_key: pipe.metric_key().into(),
                    location_key: pipe.location_key().map(str::to_string),
                    parameters: pipe.raw_parameters().clone(),
                    targets: pipe_targets(pipe),
                    shares: Vec::new(),
                },
            )));
        }
        let parts: Vec<&str> = pipe_ref.split('|').collect();
        let instance = if parts.len() == 4 && !(self.client_refs && parts[0].starts_with("api:")) {
            parts[0].to_string()
        } else {
            self.default_instance.clone()
        };
        if !self.indexes.contains_key(&instance) {
            let index = match self.registry_connector(&instance) {
                Ok(conn) if self.fresh_metadata => self
                    .state
                    .pipes(Some(&instance), true)
                    .await
                    .ok()
                    .map(|dict| Arc::new(index_from_dict(&instance, &dict, conn.as_ref()))),
                Ok(_) => pipe_index(&self.state, Some(&instance)).await.ok(),
                Err(_) => None,
            };
            self.indexes.insert(instance.clone(), index);
        }
        let index = self.indexes.get(&instance)?.as_ref()?;
        Some(
            index
                .by_ref(pipe_ref)
                .cloned()
                .map(|pipe| (index.instance_keys.clone(), pipe)),
        )
    }

    /// Whether the caller may see the pipe `pipe_ref` names.
    pub async fn visible(&mut self, pipe_ref: &str) -> bool {
        if self.unrestricted() {
            return true;
        }
        if self.native_registry.is_some() {
            let visible = match self.native_objects().await {
                Some(registry) => self
                    .native_registry
                    .as_ref()
                    .and_then(|native| native.service.as_ref())
                    .is_some_and(|service| {
                        registry
                            .check(&self.state, &self.access, service, pipe_ref, false)
                            .is_ok()
                    }),
                None => false,
            };
            self.hidden_seen |= !visible;
            return visible;
        }
        let visible = match self.entry(pipe_ref).await {
            None => false,
            Some(None) => true,
            Some(Some((instance, p))) => self
                .access
                .for_instance(&self.state, &instance)
                .can_see_indexed(&p),
        };
        self.hidden_seen |= !visible;
        visible
    }

    /// Whether the caller may change the pipe `pipe_ref` names (`locked_sync`: whether its
    /// `sync` lock skips it anyway).
    pub async fn editable(&mut self, pipe_ref: &str) -> (bool, bool) {
        let entry = self.entry(pipe_ref).await;
        let locked = matches!(&entry, Some(Some((_, p))) if rules::Locks::from_parameters(&p.parameters).contains(rules::Lock::Sync));
        if self.unrestricted() {
            return (true, locked);
        }
        if self.native_registry.is_some() {
            let editable = match self.native_objects().await {
                Some(registry) => self
                    .native_registry
                    .as_ref()
                    .and_then(|native| native.service.as_ref())
                    .is_some_and(|service| {
                        registry
                            .check(&self.state, &self.access, service, pipe_ref, true)
                            .is_ok()
                    }),
                None => false,
            };
            return (editable, locked);
        }
        let editable = match entry {
            None => false,
            Some(None) => true,
            Some(Some((instance, p))) => {
                let access = self.access.for_instance(&self.state, &instance);
                access.can_see_indexed(&p) && access.can_edit(&p.parameters)
            }
        };
        (editable, locked)
    }
}
