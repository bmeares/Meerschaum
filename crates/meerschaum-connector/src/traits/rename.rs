//! Request and report types for [`InstanceConnector::rename_pipe`](super::InstanceConnector::rename_pipe).

use serde::{Deserialize, Deserializer, Serialize};

/// Deserialize an explicitly-present JSON field into `Some(Option<T>)`, so `{"location_key": null}`
/// becomes `Some(None)` (clear to `None`) while an omitted field uses `#[serde(default)]` (`None`,
/// keep current).
fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// Request payload for atomically renaming a registered Pipe's keys and optionally its physical
/// target table on the same Instance.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenamePipeRequest {
    /// Replacement connector keys (`None` keeps the current value).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector_keys: Option<String>,
    /// Replacement metric key (`None` keeps the current value).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_key: Option<String>,
    /// Replacement location key:
    /// - `None`: keep the current location key
    /// - `Some(None)`: clear the location key to `None`
    /// - `Some(Some(value))`: set the location key to `value`
    #[serde(
        default,
        deserialize_with = "deserialize_double_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub location_key: Option<Option<String>>,
    /// Replacement physical target table name (`None` keeps or pins the current table name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// When `true`, validate preconditions and preview changes without committing any mutation.
    #[serde(default)]
    pub dry_run: bool,
}

impl RenamePipeRequest {
    /// Normalize a single raw location-key string (`""`, `"None"`, `"[None]"`, `"null"` -> `None`).
    pub fn normalize_location_value(raw: &str) -> Option<String> {
        if raw.is_empty() || matches!(raw, "None" | "[None]" | "null") {
            None
        } else {
            Some(raw.to_string())
        }
    }

    /// Resolve the destination `location_key` given the pipe's current `location_key` and
    /// `self.location_key` (`None` keeps current; `Some(None)` or a sentinel string clears it).
    pub fn normalize_location(&self, current: Option<&str>) -> Option<String> {
        match &self.location_key {
            None => current.map(str::to_string),
            Some(None) => None,
            Some(Some(raw)) => Self::normalize_location_value(raw),
        }
    }

    /// Strictly validate an unqualified SQL table target name before using it in rename DDL.
    ///
    /// Rejects empty/whitespace-only names, leading/trailing whitespace, NUL bytes and other
    /// control characters, quoting/bracketing delimiters (`"`, `'`, `` ` ``, `[`, `]`),
    /// semicolons (`;`), schema separators (`.`), backslashes (`\`), and SQL comment tokens
    /// (`--`, `/*`, `*/`), while allowing ordinary table names (letters, digits, underscores,
    /// hyphens, etc.).
    pub fn validate_target(target: &str) -> Result<(), String> {
        if target.trim().is_empty() {
            return Err("Destination target table name cannot be empty.".into());
        }
        if target != target.trim() {
            return Err(format!(
                "Invalid target table name '{target}': leading or trailing whitespace is not allowed."
            ));
        }
        if target.chars().any(char::is_control) {
            return Err(
                "Invalid target table name: control characters (including NUL and newlines) are not allowed."
                    .into(),
            );
        }
        if let Some(bad) = target
            .chars()
            .find(|c| matches!(c, '"' | '\'' | '`' | '[' | ']' | ';' | '.' | '\\'))
        {
            return Err(format!(
                "Invalid target table name '{target}': character '{bad}' is not allowed in an unqualified table name."
            ));
        }
        if target.contains("--") || target.contains("/*") || target.contains("*/") {
            return Err(format!(
                "Invalid target table name '{target}': SQL comment sequences are not allowed."
            ));
        }
        Ok(())
    }
}

/// Affected row count for one internal metadata or Syncing Engine state table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameStateTableCount {
    /// Physical or logical table name.
    pub table: String,
    /// Number of rows updated or cleaned in this table.
    pub rows: usize,
}

/// Another registered Pipe or saved Pipeline on the same Instance that still references the old
/// keys or old target table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RenameReference {
    /// `"pipe"` or `"pipeline"`.
    pub kind: String,
    /// The referencing Pipe's `pipe_ref` or saved Pipeline's name.
    pub reference: String,
    /// Parameter or definition fields containing the reference (sorted, deduplicated).
    pub fields: Vec<String>,
}

/// Structured outcome of [`InstanceConnector::rename_pipe`](super::InstanceConnector::rename_pipe).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenamePipeReport {
    /// Whether the rename (or dry-run validation) succeeded.
    pub success: bool,
    /// Human-readable summary or refusal reason.
    pub message: String,
    /// Whether this was a dry-run preview with zero persisted mutations.
    pub dry_run: bool,
    /// Preserved registration ID (`pipe_id`) when registered.
    pub pipe_id: Option<String>,
    /// Original `PipeRef` (`instance|connector|metric|location`).
    pub old_ref: String,
    /// Destination `PipeRef` (`instance|connector|metric|location`).
    pub new_ref: String,
    /// Effective table name before rename.
    pub old_target: String,
    /// Effective table name after rename.
    pub new_target: String,
    /// DDL statements executed (or planned in `dry_run`).
    pub ddl: Vec<String>,
    /// Affected operational metadata/state tables and row counts.
    pub state_tables: Vec<RenameStateTableCount>,
    /// Remaining references in other registered Pipes and saved Pipelines on the same Instance.
    pub references: Vec<RenameReference>,
}

impl RenamePipeReport {
    /// Construct a refused (`success: false`) rename report with empty `ddl`, `state_tables`,
    /// and `references`.
    pub fn refused(
        message: impl Into<String>,
        dry_run: bool,
        pipe_id: Option<String>,
        old_ref: impl Into<String>,
        new_ref: impl Into<String>,
        old_target: impl Into<String>,
        new_target: impl Into<String>,
    ) -> Self {
        Self {
            success: false,
            message: message.into(),
            dry_run,
            pipe_id,
            old_ref: old_ref.into(),
            new_ref: new_ref.into(),
            old_target: old_target.into(),
            new_target: new_target.into(),
            ddl: Vec::new(),
            state_tables: Vec::new(),
            references: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Connector, ConnectorError, ConnectorResult, DataQuery, DateBound, InstanceConnector,
        PipeId, PipesKeys, PipesKeysQuery, SyncOptions,
    };
    use indexmap::IndexMap;
    use meerschaum_core::{Map, Pipe, SuccessTuple};
    use meerschaum_kernel::Frame;

    #[test]
    fn request_location_key_distinguishes_omitted_null_and_value() {
        let keep: RenamePipeRequest =
            serde_json::from_str(r#"{"metric_key":"renamed"}"#).expect("keep");
        assert_eq!(keep.location_key, None);
        assert_eq!(
            serde_json::to_value(&keep).unwrap(),
            serde_json::json!({"metric_key": "renamed", "dry_run": false})
        );

        let clear: RenamePipeRequest =
            serde_json::from_str(r#"{"location_key":null,"dry_run":true}"#).expect("clear");
        assert_eq!(clear.location_key, Some(None));
        assert!(clear.dry_run);
        assert_eq!(
            serde_json::to_value(&clear).unwrap(),
            serde_json::json!({"location_key": null, "dry_run": true})
        );

        let set: RenamePipeRequest =
            serde_json::from_str(r#"{"location_key":"us_east","target":"new_tbl"}"#).expect("set");
        assert_eq!(set.location_key, Some(Some("us_east".into())));
        assert_eq!(set.target.as_deref(), Some("new_tbl"));

        assert_eq!(
            keep.normalize_location(Some("west")),
            Some("west".to_string())
        );
        assert_eq!(clear.normalize_location(Some("west")), None);
        assert_eq!(
            set.normalize_location(Some("west")),
            Some("us_east".to_string())
        );
        for sentinel in ["", "None", "[None]", "null"] {
            let req = RenamePipeRequest {
                location_key: Some(Some(sentinel.into())),
                ..Default::default()
            };
            assert_eq!(req.normalize_location(Some("west")), None, "{sentinel:?}");
        }
    }

    #[test]
    fn validate_target_allows_valid_names_and_rejects_sqli_or_control_chars() {
        for valid in [
            "orders_v2",
            "my-orders-2026",
            "_custom_tbl_1",
            "Sales2026",
            "sensor readings",
        ] {
            assert!(
                RenamePipeRequest::validate_target(valid).is_ok(),
                "expected valid target '{valid}'"
            );
        }
        for invalid in [
            "",
            "   ",
            " leading",
            "trailing ",
            "evil\"; DROP TABLE mrsm_pipes; --",
            "a'b",
            "a`b",
            "a[b]",
            "a;b",
            "public.orders",
            "a\\b",
            "a--b",
            "a/*b*/",
            "a\nb",
            "a\rb",
            "a\0b",
        ] {
            assert!(
                RenamePipeRequest::validate_target(invalid).is_err(),
                "expected invalid target '{invalid:?}'"
            );
        }

        let report = RenamePipeReport::refused(
            "bad target",
            true,
            Some("7".into()),
            "sql:m|p:s|a|None",
            "sql:m|p:s|b|None",
            "old_tbl",
            "new_tbl",
        );
        assert!(!report.success);
        assert!(report.dry_run);
        assert_eq!(report.message, "bad target");
        assert_eq!(report.pipe_id.as_deref(), Some("7"));
        assert!(report.ddl.is_empty());
        assert!(report.state_tables.is_empty());
        assert!(report.references.is_empty());
    }

    struct UnsupportedInstance;

    #[crate::async_trait]
    impl Connector for UnsupportedInstance {
        fn connector_type(&self) -> &str {
            "custom"
        }
        fn label(&self) -> &str {
            "test"
        }
        async fn test_connection(&self) -> ConnectorResult<bool> {
            Ok(true)
        }
    }

    #[crate::async_trait]
    impl InstanceConnector for UnsupportedInstance {
        async fn register_pipe(&self, _pipe: &Pipe) -> SuccessTuple {
            unreachable!()
        }
        async fn get_pipe_attributes(&self, _pipe: &Pipe) -> ConnectorResult<Map> {
            unreachable!()
        }
        async fn get_pipe_id(&self, _pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
            unreachable!()
        }
        async fn fetch_pipes_keys(&self, _query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
            unreachable!()
        }
        async fn pipe_exists(&self, _pipe: &Pipe) -> ConnectorResult<bool> {
            unreachable!()
        }
        async fn drop_pipe(&self, _pipe: &Pipe) -> SuccessTuple {
            unreachable!()
        }
        async fn sync_pipe(
            &self,
            _pipe: &Pipe,
            _frame: Frame,
            _options: &SyncOptions,
        ) -> SuccessTuple {
            unreachable!()
        }
        async fn get_pipe_data(
            &self,
            _pipe: &Pipe,
            _query: &DataQuery,
        ) -> ConnectorResult<Option<Frame>> {
            unreachable!()
        }
        async fn get_sync_time(
            &self,
            _pipe: &Pipe,
            _params: Option<&Map>,
            _newest: bool,
        ) -> ConnectorResult<Option<DateBound>> {
            unreachable!()
        }
        async fn get_pipe_rowcount(
            &self,
            _pipe: &Pipe,
            _query: &DataQuery,
        ) -> ConnectorResult<Option<i64>> {
            unreachable!()
        }
        async fn get_pipe_columns_types(
            &self,
            _pipe: &Pipe,
        ) -> ConnectorResult<IndexMap<String, String>> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn default_rename_pipe_returns_not_implemented() {
        let pipe = Pipe::builder("plugin:src", "metric").build().unwrap();
        let err = UnsupportedInstance
            .rename_pipe(
                &pipe,
                &RenamePipeRequest {
                    metric_key: Some("renamed".into()),
                    ..Default::default()
                },
            )
            .await
            .expect_err("default rename_pipe should be unsupported");
        assert!(
            matches!(err, ConnectorError::NotImplemented(ref msg) if msg.contains("custom")),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn rename_alias_helpers_handle_multi_hop_and_cycles_without_looping() {
        use crate::pipe_ops::{
            RenameAlias, is_rename_alias_key, parse_rename_aliases, rename_alias_key,
            rename_alias_source, resolve_rename_alias,
        };
        use meerschaum_kernel::value::Value as KValue;

        let a = "sql:main|plugin:src|a|None";
        let b = "sql:main|plugin:src|b|None";
        let c = "sql:main|plugin:src|c|None";

        assert!(is_rename_alias_key(&rename_alias_key(a)));
        assert!(!is_rename_alias_key(a));
        assert_eq!(rename_alias_source(&rename_alias_key(a)), Some(a));
        assert_eq!(rename_alias_source(a), None);

        let a_to_b = RenameAlias {
            to: b.into(),
            pipe_id: Some("1".into()),
            registration_id: Some("reg-1".into()),
        };
        let b_to_c = RenameAlias {
            to: c.into(),
            pipe_id: Some("1".into()),
            registration_id: Some("reg-1".into()),
        };
        let docs = vec![
            [
                ("pipe_ref".into(), KValue::Str(a.into())),
                ("definition_hash".into(), KValue::Str("v3:abc".into())),
            ]
            .into_iter()
            .collect(),
            [
                ("pipe_ref".into(), KValue::Str(rename_alias_key(a))),
                ("definition_hash".into(), KValue::Str(a_to_b.to_json())),
            ]
            .into_iter()
            .collect(),
            [
                ("pipe_ref".into(), KValue::Str(rename_alias_key(b))),
                ("definition_hash".into(), KValue::Str(b_to_c.to_json())),
            ]
            .into_iter()
            .collect(),
        ];
        let mut aliases = parse_rename_aliases(&docs);
        assert_eq!(aliases.len(), 2);
        let (target, resolved) = resolve_rename_alias(a, &aliases).expect("multi-hop resolves");
        assert_eq!(target, c);
        assert_eq!(resolved.pipe_id.as_deref(), Some("1"));
        assert!(resolve_rename_alias(c, &aliases).is_none());

        // Inject a cycle c -> a and confirm resolution terminates cleanly.
        aliases.insert(
            c.into(),
            RenameAlias {
                to: a.into(),
                pipe_id: Some("1".into()),
                registration_id: Some("reg-1".into()),
            },
        );
        let (cycle_target, _) = resolve_rename_alias(a, &aliases).expect("cycle terminates");
        assert_eq!(cycle_target, c);
    }
}
