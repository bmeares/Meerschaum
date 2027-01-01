//! Rename-alias marker helpers stored inside `mrsm_engine_state` (ADR 0014).

use std::collections::{HashMap, HashSet};

use meerschaum_kernel::value::Value as KValue;

use super::values::{Doc, frame_to_docs};
use crate::traits::{DataQuery, InstanceConnector};

/// The suffix of a rename-alias marker key inside `mrsm_engine_state` (see [`rename_alias_key`]).
pub const RENAME_ALIAS_SUFFIX: &str = "|alias";

/// Compact JSON payload stored in `mrsm_engine_state.definition_hash` for a rename-alias marker.
///
/// Keyed at `{old_pipe_ref}|alias` so exact `pipe_ref` lookups for `definition_hash` ignore it
/// with zero schema migration.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RenameAlias {
    /// Destination `pipe_ref` after the rename.
    pub to: String,
    /// Preserved registration ID (`pipe_id`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipe_id: Option<String>,
    /// Preserved registration/ACL stamp (`sync_metrics::registration_stamp`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_id: Option<String>,
}

impl RenameAlias {
    /// Encode as a JSON string for `mrsm_engine_state.definition_hash`.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Decode from `mrsm_engine_state.definition_hash`.
    pub fn from_json(raw: &str) -> Option<Self> {
        let alias: Self = serde_json::from_str(raw).ok()?;
        (!alias.to.is_empty()).then_some(alias)
    }
}

/// The `mrsm_engine_state.pipe_ref` key of a rename-alias marker for `old_pipe_ref`.
pub fn rename_alias_key(old_pipe_ref: &str) -> String {
    format!("{old_pipe_ref}{RENAME_ALIAS_SUFFIX}")
}

/// Whether `pipe_ref` is a rename-alias marker row in `mrsm_engine_state`.
pub fn is_rename_alias_key(pipe_ref: &str) -> bool {
    pipe_ref.ends_with(RENAME_ALIAS_SUFFIX)
}

/// Extract the original `old_pipe_ref` from a rename-alias marker key (`None` for non-alias rows).
pub fn rename_alias_source(pipe_ref: &str) -> Option<&str> {
    pipe_ref
        .strip_suffix(RENAME_ALIAS_SUFFIX)
        .filter(|source| !source.is_empty())
}

/// Extract rename-alias entries (`old_pipe_ref -> RenameAlias`) from `mrsm_engine_state` rows.
pub fn parse_rename_aliases(docs: &[Doc]) -> HashMap<String, RenameAlias> {
    let mut out = HashMap::new();
    for doc in docs {
        let Some(KValue::Str(key)) = doc.get("pipe_ref") else {
            continue;
        };
        let Some(source) = rename_alias_source(key) else {
            continue;
        };
        let Some(KValue::Str(payload)) = doc.get("definition_hash") else {
            continue;
        };
        if let Some(alias) = RenameAlias::from_json(payload) {
            out.insert(source.to_string(), alias);
        }
    }
    out
}

/// Follow a chain of rename aliases starting at `pipe_ref`, stopping cleanly on any cycle via a
/// visited set. Returns the final resolved `(pipe_ref, last_alias)` if at least one hop was taken.
pub fn resolve_rename_alias<'a>(
    pipe_ref: &str,
    aliases: &'a HashMap<String, RenameAlias>,
) -> Option<(&'a str, &'a RenameAlias)> {
    let mut visited = HashSet::new();
    visited.insert(pipe_ref);
    let mut current = pipe_ref;
    let mut last: Option<&'a RenameAlias> = None;
    while let Some(alias) = aliases.get(current) {
        let next = alias.to.as_str();
        if !visited.insert(next) {
            break;
        }
        current = next;
        last = Some(alias);
    }
    last.map(|alias| (alias.to.as_str(), alias))
}

/// Read all recorded rename aliases from `mrsm_engine_state` on `conn` (empty if absent).
pub async fn read_rename_aliases<C: InstanceConnector + ?Sized>(
    conn: &C,
    instance_keys: &str,
) -> HashMap<String, RenameAlias> {
    let Ok(Some(state_pipe)) = conn.engine_state_pipe(instance_keys, "engine_state").await else {
        return HashMap::new();
    };
    if !conn.pipe_exists(&state_pipe).await.unwrap_or(false) {
        return HashMap::new();
    }
    let Ok(Some(frame)) = conn
        .get_pipe_data(
            &state_pipe,
            &DataQuery {
                select_columns: Some(vec!["pipe_ref".into(), "definition_hash".into()]),
                ..Default::default()
            },
        )
        .await
    else {
        return HashMap::new();
    };
    parse_rename_aliases(&frame_to_docs(&frame))
}
