//! Pipe-level flush configuration (`flush: { mode, swap }` and legacy `rebuild_mode`).

use std::fmt;

use crate::pipe::Pipe;
use crate::value::{Map, Value};

/// How the Syncing Engine responds when a pipe's definition changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FlushMode {
    /// Clear (or atomically swap via a shadow table) and re-sync the pipe's full range.
    Clear,
    /// Replay the pipe's full range using UPSERTs, retaining stored rows (`upsert: true` required).
    Upsert,
}

impl FlushMode {
    /// Canonical parameter spelling (`"clear"` or `"upsert"`).
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Clear => "clear",
            Self::Upsert => "upsert",
        }
    }

    fn parse(raw: &str) -> Result<Option<Self>, FlushConfigError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" => Ok(None),
            "clear" => Ok(Some(Self::Clear)),
            "upsert" => Ok(Some(Self::Upsert)),
            other => Err(FlushConfigError::InvalidMode(other.to_string())),
        }
    }
}

impl fmt::Display for FlushMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Resolved pipe-level flush settings from `parameters["flush"]` (falling back to legacy
/// `parameters["rebuild_mode"]`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FlushConfig {
    /// Opt-in definition-change flush mode (`None` = sync forward with a warning).
    pub mode: Option<FlushMode>,
    /// Pipe-level override for atomic shadow-table swap (`None` = inherit system default).
    pub swap: Option<bool>,
}

/// Validation failure while reading a pipe's `flush` (or legacy `rebuild_mode`) parameter.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FlushConfigError {
    /// Unknown `flush.mode` / `rebuild_mode` string.
    #[error("flush.mode must be 'clear' or 'upsert' (got '{0}')")]
    InvalidMode(String),
    /// Non-boolean `flush.swap` value.
    #[error("flush.swap must be a boolean")]
    InvalidSwap,
    /// Unsupported top-level `flush` or `rebuild_mode` value type.
    #[error("flush must be 'clear', 'upsert', false, or a mapping with 'mode' and 'swap'")]
    InvalidValue,
}

fn parse_legacy_mode(parameters: &Map) -> Result<Option<FlushMode>, FlushConfigError> {
    match parameters.get("rebuild_mode") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Str(mode)) => FlushMode::parse(mode),
        Some(_) => Err(FlushConfigError::InvalidValue),
    }
}

/// Parse `parameters["flush"]` (with legacy `parameters["rebuild_mode"]` fallback).
pub fn parse_flush_config(parameters: &Map) -> Result<FlushConfig, FlushConfigError> {
    match parameters.get("flush") {
        None | Some(Value::Null) => Ok(FlushConfig {
            mode: parse_legacy_mode(parameters)?,
            swap: None,
        }),
        Some(Value::Bool(false)) => Ok(FlushConfig {
            mode: None,
            swap: None,
        }),
        Some(Value::Str(mode)) => Ok(FlushConfig {
            mode: FlushMode::parse(mode)?,
            swap: None,
        }),
        Some(Value::Map(map)) => {
            let mode = match map.get("mode") {
                None | Some(Value::Null) => parse_legacy_mode(parameters)?,
                Some(Value::Str(s)) => match FlushMode::parse(s)? {
                    Some(m) => Some(m),
                    None => parse_legacy_mode(parameters)?,
                },
                Some(_) => return Err(FlushConfigError::InvalidValue),
            };
            let swap = match map.get("swap") {
                None | Some(Value::Null) => None,
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => return Err(FlushConfigError::InvalidSwap),
            };
            Ok(FlushConfig { mode, swap })
        }
        Some(_) => Err(FlushConfigError::InvalidValue),
    }
}

impl Pipe {
    /// Parse this pipe's `flush` parameter (falling back to legacy `rebuild_mode`).
    pub fn flush_config(&self) -> Result<FlushConfig, FlushConfigError> {
        parse_flush_config(self.parameters())
    }

    /// Whether clearing flushes on this pipe should build a shadow table and swap it atomically
    /// (`flush.swap`, defaulting to `system_default`).
    pub fn flush_swap(&self, system_default: bool) -> bool {
        self.flush_config()
            .ok()
            .and_then(|cfg| cfg.swap)
            .unwrap_or(system_default)
    }

    /// Build a temporary shadow clone targeting `shadow_target` for an atomic shadow-table flush.
    ///
    /// Preserves all data, schema, index, partitioning, hypertable, compression, and source
    /// parameters while stripping `locks` and marking the clone `temporary` so writing to the
    /// shadow table never registers a duplicate pipe in `mrsm_pipes` or collides with live locks.
    pub fn shadow_clone(&self, shadow_target: impl AsRef<str>) -> Pipe {
        let mut shadow = self.clone();
        shadow.temporary = true;
        shadow.cache = false;
        shadow.set_registration_id(None);
        let mut params = self.parameters().clone();
        params.insert(
            "target".into(),
            Value::Str(shadow_target.as_ref().to_string()),
        );
        params.shift_remove("locks");
        shadow.set_parameters(params);
        shadow
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipe::Pipe;

    fn pipe_with(params: Value) -> Pipe {
        let map = params.as_map().cloned().expect("map");
        Pipe::builder("sql:src", "m")
            .parameters(map)
            .build()
            .expect("pipe")
    }

    #[test]
    fn parses_nested_shorthand_and_legacy_flush_config() {
        let p = pipe_with(Value::new_map());
        assert_eq!(p.flush_config().unwrap(), FlushConfig::default());
        assert!(p.flush_swap(true));
        assert!(!p.flush_swap(false));

        let mut legacy = Map::new();
        legacy.insert("rebuild_mode".into(), Value::Str("upsert".into()));
        let p = pipe_with(Value::Map(legacy));
        assert_eq!(
            p.flush_config().unwrap(),
            FlushConfig {
                mode: Some(FlushMode::Upsert),
                swap: None,
            }
        );

        let mut short = Map::new();
        short.insert("flush".into(), Value::Str("clear".into()));
        let p = pipe_with(Value::Map(short));
        assert_eq!(
            p.flush_config().unwrap(),
            FlushConfig {
                mode: Some(FlushMode::Clear),
                swap: None,
            }
        );

        let mut nested = Map::new();
        nested.insert("mode".into(), Value::Str("clear".into()));
        nested.insert("swap".into(), Value::Bool(false));
        let mut params = Map::new();
        params.insert("flush".into(), Value::Map(nested));
        let p = pipe_with(Value::Map(params));
        assert_eq!(
            p.flush_config().unwrap(),
            FlushConfig {
                mode: Some(FlushMode::Clear),
                swap: Some(false),
            }
        );
        assert!(!p.flush_swap(true));

        let mut disabled = Map::new();
        disabled.insert("flush".into(), Value::Bool(false));
        disabled.insert("rebuild_mode".into(), Value::Str("clear".into()));
        let p = pipe_with(Value::Map(disabled));
        assert_eq!(p.flush_config().unwrap(), FlushConfig::default());
    }

    #[test]
    fn rejects_invalid_flush_values() {
        let mut bad_mode = Map::new();
        bad_mode.insert("flush".into(), Value::Str("drop".into()));
        assert!(matches!(
            pipe_with(Value::Map(bad_mode)).flush_config(),
            Err(FlushConfigError::InvalidMode(_))
        ));

        let mut nested = Map::new();
        nested.insert("swap".into(), Value::Str("yes".into()));
        let mut bad_swap = Map::new();
        bad_swap.insert("flush".into(), Value::Map(nested));
        assert_eq!(
            pipe_with(Value::Map(bad_swap)).flush_config(),
            Err(FlushConfigError::InvalidSwap)
        );
    }

    #[test]
    fn shadow_clone_overrides_target_and_strips_locks() {
        let mut locks = Map::new();
        locks.insert("sync".into(), Value::Bool(true));
        let mut params = Map::new();
        params.insert("target".into(), Value::Str("live_tbl".into()));
        params.insert("locks".into(), Value::Map(locks));
        let live = pipe_with(Value::Map(params));
        let shadow = live.shadow_clone("_mrsm_flush_abc_live_tbl");
        assert!(shadow.temporary);
        assert_eq!(shadow.target(None).unwrap(), "_mrsm_flush_abc_live_tbl");
        assert!(shadow.parameters().get("locks").is_none());
        assert_eq!(live.target(None).unwrap(), "live_tbl");
        assert!(live.parameters().get("locks").is_some());
    }
}
