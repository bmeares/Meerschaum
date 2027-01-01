//! Index pipe registrations, shared tables and hidden targets for one instance.

use super::rules;
use super::{Access, InstanceAccess};
use crate::error::ApiError;
use crate::state::{AppState, PipesDict};
use meerschaum_connector::InstanceConnector;
use meerschaum_core::{Map, Pipe, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long an instance's pipes' access (one bulk read) is reused.
pub const INDEX_TTL: Duration = Duration::from_secs(3);

/// One registered pipe of an instance, as far as access is concerned.
#[derive(Debug, Clone)]
pub struct IndexedPipe {
    /// The connector keys.
    pub connector_keys: String,
    /// The metric key.
    pub metric_key: String,
    /// The location key.
    pub location_key: Option<String>,
    /// The parameters.
    pub parameters: Map,
    /// The target table names (as configured and as the default).
    pub targets: Vec<String>,
    /// The other pipes of the instance whose table it has, as [`Self::keys_ref`], and whether only
    /// if they set a target.
    pub shares: Vec<(String, bool)>,
}

impl IndexedPipe {
    /// A pipe registered on `conn`.
    pub fn new(conn: &dyn InstanceConnector, pipe: &Pipe) -> Self {
        Self {
            connector_keys: pipe.connector_keys().into(),
            metric_key: pipe.metric_key().into(),
            location_key: pipe.location_key().map(Into::into),
            parameters: pipe.raw_parameters().clone(),
            targets: pipe_targets_on(conn, pipe),
            shares: rules::target_sources(pipe.raw_parameters())
                .neighbors(pipe.instance_keys())
                .map(|(pipe, inherited)| (keys_ref(pipe), inherited))
                .collect(),
        }
    }

    /// `connector|metric|location` (`None` for no location).
    pub fn keys_ref(&self) -> String {
        format!(
            "{}|{}|{}",
            self.connector_keys,
            self.metric_key,
            self.location_key.as_deref().unwrap_or("None")
        )
    }
}

/// [`IndexedPipe::keys_ref`] of any pipe.
pub(crate) fn keys_ref(pipe: &Pipe) -> String {
    let location = pipe.location_key().unwrap_or("None");
    format!("{}|{}|{location}", pipe.connector_keys(), pipe.metric_key())
}

/// The registered pipes of an instance (one bulk read).
#[derive(Debug, Clone, Default)]
pub struct PipeIndex {
    /// The instance keys.
    pub instance_keys: String,
    /// The pipes.
    pub pipes: Vec<IndexedPipe>,
    /// The instance's database identifier clipping rule, also used for SQL definitions.
    pub identifier_byte_limit: Option<usize>,
    /// The instance's SQL flavor.
    pub flavor: Option<String>,
}

impl PipeIndex {
    /// The pipe with these keys.
    pub fn get(&self, ck: &str, mk: &str, lk: Option<&str>) -> Option<&IndexedPipe> {
        self.pipes.iter().find(|p| {
            p.connector_keys == ck && p.metric_key == mk && p.location_key.as_deref() == lk
        })
    }

    /// The pipe a `pipe_ref` names (`instance|connector|metric|location` or without the
    /// instance; only the last three parts are compared).
    pub fn by_ref(&self, pipe_ref: &str) -> Option<&IndexedPipe> {
        let (ck, mk, lk) = split_ref(pipe_ref)?;
        self.get(ck, mk, lk)
    }

    /// The target names of the pipes `access` cannot see.
    pub fn hidden_targets(
        &self,
        state: &AppState,
        access: &Access,
    ) -> crate::sql_guard::HiddenTables {
        self.hidden_targets_for(&access.for_instance(state, &self.instance_keys))
    }

    pub(crate) fn hidden_targets_for(
        &self,
        access: &InstanceAccess<'_>,
    ) -> crate::sql_guard::HiddenTables {
        if access.access.is_admin() {
            return crate::sql_guard::HiddenTables::default();
        }
        self.hidden_targets_where(|pipe| !access.can_see(&pipe.parameters))
    }

    /// The target names of the pipes for which `is_hidden`, and the other pipes that have them.
    pub fn hidden_targets_where(
        &self,
        is_hidden: impl Fn(&IndexedPipe) -> bool,
    ) -> crate::sql_guard::HiddenTables {
        let hidden = || self.pipes.iter().filter(|p| is_hidden(p));
        let tables =
            crate::sql_guard::HiddenTables::new(hidden().flat_map(|p| p.targets.iter().cloned()))
                .with_identifier_byte_limit(self.identifier_byte_limit)
                .with_flavor(self.flavor.as_deref());
        // A pipe that names a hidden table itself is refused by that name, but not the pipes that
        // take the table from it.
        let named = self.pipes.iter().filter(|p| tables.names_any(&p.targets));
        let sharing = self.sharing(hidden().chain(named));
        tables.with_pipes(sharing)
    }

    /// [`IndexedPipe::keys_ref`] of the pipes that have one of `tables`, by its name or through
    /// others.
    pub fn pipes_with(&self, tables: crate::sql_guard::HiddenTables) -> Vec<String> {
        let named = self.pipes.iter().filter(|p| tables.names_any(&p.targets));
        let mut pipes: Vec<String> = named.map(IndexedPipe::keys_ref).collect();
        pipes.extend(tables.into_pipes());
        pipes
    }

    /// The pipes that have the table of one of `hidden`, directly or through others.
    fn sharing<'a>(&'a self, hidden: impl Iterator<Item = &'a IndexedPipe>) -> Vec<String> {
        let sharing: Vec<&IndexedPipe> =
            self.pipes.iter().filter(|p| !p.shares.is_empty()).collect();
        if sharing.is_empty() {
            return Vec::new();
        }
        let sets_target = |p: &IndexedPipe| {
            let set = |key: &&str| p.parameters.get(*key).is_some_and(Value::truthy);
            !p.shares.is_empty() || rules::TARGET_KEYS.iter().any(set)
        };
        // Every table that is out of reach, and whether a `reference` to its pipe inherits it.
        let mut tables: HashMap<String, bool> =
            hidden.map(|p| (p.keys_ref(), sets_target(p))).collect();
        let mut out = Vec::new();
        loop {
            let reached = |(other, inherited): &(String, bool)| {
                tables.get(other).is_some_and(|sets| *sets || !inherited)
            };
            let more: Vec<String> = sharing
                .iter()
                .filter(|p| p.shares.iter().any(reached))
                .map(|p| p.keys_ref())
                .filter(|keys| !tables.contains_key(keys))
                .collect();
            if more.is_empty() {
                return out;
            }
            tables.extend(more.iter().map(|keys| (keys.clone(), true)));
            out.extend(more);
        }
    }

    /// How many pipes `access` cannot see.
    pub fn hidden_count(&self, state: &AppState, access: &Access) -> usize {
        if access.is_admin() {
            return 0;
        }
        let access = access.for_instance(state, &self.instance_keys);
        self.pipes
            .iter()
            .filter(|p| !access.can_see(&p.parameters))
            .count()
    }
}

/// `(connector, metric, location)` of a `pipe_ref` with or without its instance.
pub fn split_ref(pipe_ref: &str) -> Option<(&str, &str, Option<&str>)> {
    let parts: Vec<&str> = pipe_ref.split('|').collect();
    let (ck, mk, lk) = match parts.as_slice() {
        [_, ck, mk, lk] => (*ck, *mk, *lk),
        [ck, mk, lk] => (*ck, *mk, *lk),
        [ck, mk] => (*ck, *mk, "None"),
        _ => return None,
    };
    let lk = (!matches!(lk, "None" | "" | "null" | "[None]")).then_some(lk);
    Some((ck, mk, lk))
}

/// The target table names of a pipe (configured and default).
pub fn pipe_targets(pipe: &Pipe) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(t) = pipe.target(None) {
        out.push(t);
    }
    let legacy = pipe.target_legacy();
    if !out.contains(&legacy) {
        out.push(legacy);
    }
    out
}

/// The configured/default targets and the physical names an instance actually uses.
pub fn pipe_targets_on(conn: &dyn InstanceConnector, pipe: &Pipe) -> Vec<String> {
    let mut targets = pipe_targets(pipe);
    for target in conn.pipe_target_aliases(pipe) {
        if !targets.contains(&target) {
            targets.push(target);
        }
    }
    targets
}

pub(crate) fn index_from_dict(
    instance_keys: &str,
    dict: &PipesDict,
    conn: &dyn InstanceConnector,
) -> PipeIndex {
    let mut pipes = Vec::new();
    for metrics in dict.values() {
        for locations in metrics.values() {
            for handle in locations.values() {
                pipes.push(IndexedPipe::new(conn, &handle.pipe));
            }
        }
    }
    PipeIndex {
        instance_keys: instance_keys.to_string(),
        pipes,
        identifier_byte_limit: conn.sql_identifier_byte_limit(),
        flavor: conn.sql_flavor().map(Into::into),
    }
}

/// The registered pipes of `instance_keys` (the server's instance by default) and their access:
/// one bulk read, reused for [`INDEX_TTL`].
pub async fn pipe_index(
    state: &AppState,
    instance_keys: Option<&str>,
) -> Result<Arc<PipeIndex>, ApiError> {
    let conn = state.get_api_connector(instance_keys)?;
    let keys = conn.connector_keys();
    {
        let cache = state
            .access_cache()
            .indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((at, index)) = cache.get(&keys)
            && at.elapsed() < INDEX_TTL
        {
            return Ok(index.clone());
        }
    }
    let dict = state.pipes(instance_keys, true).await?;
    let index = Arc::new(index_from_dict(&keys, &dict, conn.as_ref()));
    state
        .access_cache()
        .indexes
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(keys, (Instant::now(), index.clone()));
    Ok(index)
}

/// Whether `access` may see the pipe a `pipe_ref` names on `index` (a pipe that is not
/// registered there has the default access: visible).
pub fn can_see_ref(state: &AppState, access: &Access, index: &PipeIndex, pipe_ref: &str) -> bool {
    if access.is_admin() {
        return true;
    }
    match index.by_ref(pipe_ref) {
        Some(p) => access
            .for_instance(state, &index.instance_keys)
            .can_see_indexed(p),
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pipe_refs_split_with_or_without_instance() {
        assert_eq!(
            split_ref("sql:main|sql:a|w|None"),
            Some(("sql:a", "w", None))
        );
        assert_eq!(
            split_ref("sql:a|w|home"),
            Some(("sql:a", "w", Some("home")))
        );
        assert_eq!(split_ref("x"), None);
    }
}
