//! Rename-aware history attribution for [`crate::EngineReader`] (ADR 0014).

use std::collections::HashMap;
use std::sync::Arc;

use meerschaum_connector::PipesKeysQuery;
use meerschaum_core::{Map, Value};

use crate::node::PipeRef;
use crate::registry::ConnectorRegistry;
use crate::runs::NodeRow;

pub(super) struct HistoryAttribution {
    instance_keys: String,
    live_registrations: HashMap<String, String>,
    live_pipe_ids: HashMap<String, String>,
    aliases: HashMap<String, meerschaum_connector::pipe_ops::RenameAlias>,
}

impl HistoryAttribution {
    pub(super) async fn load(registry: &Arc<dyn ConnectorRegistry>, instance_keys: &str) -> Self {
        use meerschaum_connector::pipe_ops::read_rename_aliases;
        use meerschaum_connector::policy::INTERNAL_CONNECTOR_KEYS;
        use meerschaum_connector::sync_metrics::registration_stamp;

        let mut live_registrations = HashMap::new();
        let mut live_pipe_ids = HashMap::new();
        let mut aliases = HashMap::new();

        if let Ok(conn) = registry.instance(instance_keys) {
            if let Ok(entries) = conn.registered_pipes(&PipesKeysQuery::default()).await {
                for (identity, entry) in entries {
                    let Some(identity) = identity else {
                        continue;
                    };
                    if entry.connector_keys == INTERNAL_CONNECTOR_KEYS {
                        continue;
                    }
                    let parameters = match entry.extra {
                        Some(Value::Map(map)) => map,
                        Some(Value::Str(text)) => Value::from_json_str(&text)
                            .ok()
                            .map(|value| value.to_map())
                            .unwrap_or_default(),
                        _ => Map::new(),
                    };
                    let id_str = identity.to_string();
                    let stamp = registration_stamp(&id_str, &parameters);
                    let live_ref = PipeRef::new(
                        instance_keys,
                        &entry.connector_keys,
                        &entry.metric_key,
                        entry.location_key.as_deref(),
                    );
                    live_registrations.insert(live_ref.as_str().to_string(), stamp);
                    live_pipe_ids.insert(live_ref.as_str().to_string(), id_str);
                }
            }
            aliases = read_rename_aliases(conn.as_ref(), instance_keys).await;
        }

        Self {
            instance_keys: instance_keys.to_string(),
            live_registrations,
            live_pipe_ids,
            aliases,
        }
    }

    /// Resolve a historical node's `PipeRef` to its current live `PipeRef` across renames.
    /// Returns `None` when a captured `registration_id` no longer matches the exact live Pipe or
    /// a verified rename-alias target holding that `registration_id`, so neither a new Pipe
    /// reusing old keys nor a recycled SQLite `pipe_id` ever inherits old history.
    pub(super) fn resolve_node(
        &self,
        pipe_ref: &PipeRef,
        registration_id: Option<&str>,
    ) -> Option<PipeRef> {
        if pipe_ref.instance_keys() != self.instance_keys {
            return Some(pipe_ref.clone());
        }
        if let Some(reg_id) = registration_id.filter(|id| !id.is_empty()) {
            if self
                .live_registrations
                .get(pipe_ref.as_str())
                .map(String::as_str)
                == Some(reg_id)
            {
                return Some(pipe_ref.clone());
            }
            if let Some((target, alias)) = meerschaum_connector::pipe_ops::resolve_rename_alias(
                pipe_ref.as_str(),
                &self.aliases,
            ) && alias
                .registration_id
                .as_deref()
                .is_none_or(|recorded| recorded == reg_id)
                && self.live_registrations.get(target).map(String::as_str) == Some(reg_id)
            {
                return Some(PipeRef::from_string(target.to_string()));
            }
            return None;
        }
        if let Some((target, alias)) =
            meerschaum_connector::pipe_ops::resolve_rename_alias(pipe_ref.as_str(), &self.aliases)
        {
            if let Some(reg_id) = alias.registration_id.as_deref() {
                return (self.live_registrations.get(target).map(String::as_str) == Some(reg_id))
                    .then(|| PipeRef::from_string(target.to_string()));
            }
            return self
                .live_registrations
                .contains_key(target)
                .then(|| PipeRef::from_string(target.to_string()));
        }
        Some(pipe_ref.clone())
    }

    /// Resolve a target or event `PipeRef` using the run's node registration evidence when
    /// available, falling back to verified rename aliases.
    ///
    /// Returns `None` when node evidence shows the Pipe was deleted or replaced, or when a
    /// rename alias for `reference` belongs to another Pipe whose destination is no longer live,
    /// so a newly-registered Pipe occupying `reference` never inherits old history.
    pub(super) fn resolve_ref_with_nodes(
        &self,
        reference: &PipeRef,
        nodes: &[NodeRow],
    ) -> Option<PipeRef> {
        if reference.instance_keys() != self.instance_keys {
            return Some(reference.clone());
        }
        if let Some(node) = nodes
            .iter()
            .find(|n| &n.pipe_ref == reference || n.registration_ref.as_ref() == Some(reference))
        {
            return self.resolve_node(&node.pipe_ref, node.registration_id.as_deref());
        }
        if let Some((target, alias)) =
            meerschaum_connector::pipe_ops::resolve_rename_alias(reference.as_str(), &self.aliases)
        {
            let same_live_occupant = alias
                .pipe_id
                .as_deref()
                .zip(
                    self.live_pipe_ids
                        .get(reference.as_str())
                        .map(String::as_str),
                )
                .is_some_and(|(a, b)| a == b)
                || alias
                    .registration_id
                    .as_deref()
                    .zip(
                        self.live_registrations
                            .get(reference.as_str())
                            .map(String::as_str),
                    )
                    .is_some_and(|(a, b)| a == b);
            if !same_live_occupant {
                if let Some(reg_id) = alias.registration_id.as_deref() {
                    return (self.live_registrations.get(target).map(String::as_str)
                        == Some(reg_id))
                    .then(|| PipeRef::from_string(target.to_string()));
                }
                return self
                    .live_registrations
                    .contains_key(target)
                    .then(|| PipeRef::from_string(target.to_string()));
            }
        }
        Some(reference.clone())
    }
}
