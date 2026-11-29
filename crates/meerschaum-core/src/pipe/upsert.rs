//! Pipe-level upsert configuration (`upsert: true` / `upsert: { changed_only: true }` and legacy
//! `upsert_changed_only`).

use crate::pipe::Pipe;
use crate::value::{Map, Value};

/// Resolved pipe-level upsert settings from `parameters["upsert"]` (with legacy
/// `parameters["upsert_changed_only"]` compatibility alias).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UpsertConfig {
    /// Whether upserts are enabled for the pipe (`pipe.upsert`).
    pub enabled: bool,
    /// Whether PostgreSQL-family upserts skip rewriting unchanged rows (`pipe.upsert_changed_only`).
    pub changed_only: bool,
}

/// Parse `parameters["upsert"]` with fallback to legacy `parameters["upsert_changed_only"]`.
///
/// Supported forms:
/// - `upsert: true` / `false` (paired with optional legacy `upsert_changed_only: true`)
/// - `upsert: { changed_only: true }` (mapping form implies `enabled: true` unless `enabled: false`)
/// - `upsert: { enabled: false, ... }` (explicitly disables both `enabled` and `changed_only`)
pub fn parse_upsert_config(parameters: &Map) -> UpsertConfig {
    let legacy_changed_only = parameters
        .get("upsert_changed_only")
        .is_some_and(Value::truthy);

    match parameters.get("upsert") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => UpsertConfig {
            enabled: false,
            changed_only: legacy_changed_only,
        },
        Some(Value::Bool(true)) => UpsertConfig {
            enabled: true,
            changed_only: legacy_changed_only,
        },
        Some(Value::Map(map)) => {
            let enabled = map.get("enabled").is_none_or(Value::truthy);
            let changed_only = if enabled {
                map.get("changed_only")
                    .map(Value::truthy)
                    .unwrap_or(legacy_changed_only)
            } else {
                false
            };
            UpsertConfig {
                enabled,
                changed_only,
            }
        }
        Some(other) => UpsertConfig {
            enabled: other.truthy(),
            changed_only: legacy_changed_only,
        },
    }
}

impl Pipe {
    /// Parse this pipe's `upsert` configuration (with legacy `upsert_changed_only` fallback).
    pub fn upsert_config(&self) -> UpsertConfig {
        parse_upsert_config(self.parameters())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipe::Pipe;

    fn pipe_with(json: &str) -> Pipe {
        let params = Value::from_json_str(json).expect("json").to_map();
        Pipe::builder("sql:src", "m")
            .parameters(params)
            .build()
            .expect("pipe")
    }

    #[test]
    fn parses_boolean_nested_and_legacy_upsert_forms() {
        let default_pipe = pipe_with("{}");
        assert!(!default_pipe.upsert());
        assert!(!default_pipe.upsert_changed_only());

        let enabled = pipe_with(r#"{"upsert": true}"#);
        assert!(enabled.upsert());
        assert!(!enabled.upsert_changed_only());

        let disabled = pipe_with(r#"{"upsert": false}"#);
        assert!(!disabled.upsert());
        assert!(!disabled.upsert_changed_only());

        let nested_true = pipe_with(r#"{"upsert": {"changed_only": true}}"#);
        assert!(nested_true.upsert());
        assert!(nested_true.upsert_changed_only());
        assert_eq!(nested_true.attribute("upsert"), Some(Value::Bool(true)));

        let nested_false =
            pipe_with(r#"{"upsert": {"changed_only": false}, "upsert_changed_only": true}"#);
        assert!(nested_false.upsert());
        assert!(!nested_false.upsert_changed_only());

        let nested_empty = pipe_with(r#"{"upsert": {}}"#);
        assert!(nested_empty.upsert());
        assert!(!nested_empty.upsert_changed_only());

        let nested_disabled = pipe_with(
            r#"{"upsert": {"enabled": false, "changed_only": true}, "upsert_changed_only": true}"#,
        );
        assert!(!nested_disabled.upsert());
        assert!(!nested_disabled.upsert_changed_only());

        let legacy = pipe_with(r#"{"upsert": true, "upsert_changed_only": true}"#);
        assert!(legacy.upsert());
        assert!(legacy.upsert_changed_only());

        let legacy_only = pipe_with(r#"{"upsert_changed_only": true}"#);
        assert!(!legacy_only.upsert());
        assert!(legacy_only.upsert_changed_only());
    }

    #[test]
    fn constructor_accepts_nested_upsert_map() {
        let nested = Value::from_json_str(r#"{"changed_only": true}"#).unwrap();
        let pipe = Pipe::builder("sql:src", "m")
            .kwarg("upsert", nested)
            .build()
            .unwrap();
        assert!(pipe.upsert());
        assert!(pipe.upsert_changed_only());
    }
}
