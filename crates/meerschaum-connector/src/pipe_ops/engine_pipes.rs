//! Define internal engine state pipes and the markers for cross-instance state.

use meerschaum_core::{Map, Pipe, Value};

/// How long a parent without any edge cursor keeps its engine-ledger entries: a child's first
/// run plans from watermarks and records its cursor only when it ends.
pub const ENGINE_LEDGER_UNREAD_WINDOW: chrono::TimeDelta = chrono::TimeDelta::hours(1);

/// The parameters of the Syncing Engine's internal state pipe `mrsm:<metric_key>` (§5.8):
/// `engine_state`, `engine_ledger`, `engine_cursors`, `engine_runs`, `engine_nodes`,
/// `engine_events`, `engine_sync_status` and `engine_metrics` (`None` for any other metric).
/// The engine builds its state pipes from these;
/// instance connectors use them to forget a dropped pipe's state ([`forget_engine_state`](crate::pipe_ops::forget_engine_state)).
pub fn engine_state_parameters(metric_key: &str) -> Option<Map> {
    let json = match metric_key {
        "engine_state" => {
            r#"{"columns": {"primary": "pipe_ref"},
                    "dtypes": {"pipe_ref": "string", "definition_hash": "string", "updated": "datetime"},
                    "upsert": true}"#
        }
        // A plain table: reads by `(pipe_ref, seq)` and compaction never decompress old chunks.
        "engine_ledger" => {
            r#"{"columns": {"datetime": "created", "pipe_ref": "pipe_ref", "seq": "seq"},
                    "hypertable": false, "verify": {"chunk_days": 7},
                    "indices": {"pipe_ref_seq": ["pipe_ref", "seq"]},
                    "dtypes": {"created": "datetime", "pipe_ref": "string", "seq": "int",
                               "begin": "json", "end": "json"}}"#
        }
        "engine_cursors" => {
            r#"{"columns": {"parent_ref": "parent_ref", "child_ref": "child_ref"},
                    "dtypes": {"parent_ref": "string", "child_ref": "string", "seq": "int",
                               "parent_watermark_at_cursor": "json", "role": "string"},
                    "upsert": true}"#
        }
        "engine_runs" => {
            r#"{"columns": {"datetime": "started", "primary": "run_id"},
                    "verify": {"chunk_days": 7}, "compress": {"after": "7 days"},
                    "dtypes": {"run_id": "string", "started": "datetime", "finished": "datetime",
                               "success": "bool", "message": "string", "targets": "json",
                               "workers": "int", "num_nodes": "int", "resumed_from": "string",
                               "holder": "string", "selection": "string"},
                    "upsert": true}"#
        }
        "engine_nodes" => {
            r#"{"columns": {"datetime": "started", "run_id": "run_id", "pipe_ref": "pipe_ref"},
                    "verify": {"chunk_days": 7}, "compress": {"after": "7 days"},
                    "dtypes": {"run_id": "string", "pipe_ref": "string", "action": "string",
                               "status": "string", "reason": "string", "begin": "json",
                               "end": "json", "num_chunks": "int", "attempts": "int",
                               "started": "datetime", "actual_started": "datetime", "finished": "datetime",
                               "duration_seconds": "float", "registration_id": "string", "registration_ref": "string",
                               "inserted": "int", "updated": "int",
                               "upserted": "int", "deleted": "int", "message": "string",
                               "planned_start_seconds": "float", "slack_seconds": "float"},
                    "indices": {"duration_time": ["pipe_ref", "started"]},
                    "upsert": true}"#
        }
        "engine_events" => {
            r#"{"columns": {"datetime": "ts", "run_id": "run_id", "seq": "seq"},
                    "verify": {"chunk_days": 7}, "compress": {"after": "7 days"},
                    "dtypes": {"ts": "datetime", "run_id": "string", "seq": "int",
                               "pipe_ref": "string", "event": "string", "payload": "json"}}"#
        }
        // Numeric sync outcomes (`crate::sync_metrics`): one row per completed sync.
        "engine_metrics" => {
            r#"{"columns": {"datetime": "ts_us", "primary": "event_id"},
                    "precision": {"unit": "microsecond"},
                    "verify": {"chunk_days": 7}, "compress": {"after": "7 days"},
                    "dtypes": {"event_id": "string", "ts_us": "int", "ts": "datetime", "started": "datetime",
                               "pipe_key": "string", "registration_id": "string", "pipe_ref": "string", "instance_keys": "string",
                               "connector_keys": "string", "metric_key": "string", "location_key": "string",
                               "run_id": "string", "success": "bool", "duration_seconds": "float",
                               "inserted": "int", "updated": "int", "upserted": "int", "deleted": "int", "rows": "int",
                               "attempts": "int", "chunks": "int", "source": "string"},
                    "indices": {"event_time": ["ts"], "pipe_time": ["pipe_key", "ts_us"], "run_time": ["run_id", "ts_us"],
                                "registration_time": ["registration_id", "ts_us"]},
                    "upsert": true}"#
        }
        "engine_sync_corrections" => {
            r#"{"columns": {"primary": "checkpoint"},
                    "dtypes": {"checkpoint": "string", "pipe_ref": "string"},
                    "indices": {"correction_pipe": ["pipe_ref"]},
                    "upsert": true}"#
        }
        "engine_sync_status" => {
            r#"{"columns": {"primary": "pipe_ref"},
                    "dtypes": {"pipe_ref": "string", "registration_id":"string", "connector_keys": "string",
                               "metric_key": "string", "location_key": "string",
                               "instance_keys": "string", "last_attempt": "datetime",
                               "last_success": "datetime", "last_failure": "datetime",
                               "success": "bool", "message": "string", "rows_inserted": "int",
                               "rows_updated": "int", "rows_upserted": "int",
                               "duration_seconds": "float", "consecutive_failures": "int",
                               "source": "string", "job": "string"},
                    "upsert": true}"#
        }
        _ => return None,
    };
    let mut params = Value::from_json_str(json)
        .expect("valid engine pipe parameters")
        .to_map();
    params.insert("target".into(), Value::Str(format!("mrsm_{metric_key}")));
    params.insert("static".into(), Value::Bool(true));
    Some(params)
}

/// The engine state pipe `mrsm:<metric_key>` on `instance_keys` (see
/// [`engine_state_parameters`]).
pub fn engine_state_pipe(instance_keys: &str, metric_key: &str) -> Option<Pipe> {
    let parameters = engine_state_parameters(metric_key)?;
    Pipe::builder("mrsm", metric_key)
        .instance(instance_keys)
        .parameters(parameters)
        .kwarg("temporary", true)
        .kwarg("static", true)
        .kwarg("cache", false)
        .build()
        .ok()
}

/// The separator of a remote-state marker key (see [`remote_state_key`]).
pub const REMOTE_STATE_SEPARATOR: &str = "|remote|";

/// The `definition_hash` value of a remote-state marker row.
pub const REMOTE_STATE_HASH_PREFIX: &str = "remote:";

/// The key of a *remote-state marker*: a row of the home instance's `engine_state` pipe that
/// records that engine state of the pipe `pipe_ref` (its ledger entries and the edge cursors in
/// which it is the parent) was written onto `state_instance`, another instance (a cross-instance
/// child's, §5.1). A removed pipe's home instance reads the markers to find that state
/// ([`forget_remote_engine_state`](crate::pipe_ops::forget_remote_engine_state)). A marker never equals a pipe's own key, so
/// readers of the definition hash ignore it; it reuses `engine_state` so no table, column or
/// route is added.
pub fn remote_state_key(pipe_ref: &str, state_instance: &str) -> String {
    format!("{pipe_ref}{REMOTE_STATE_SEPARATOR}{state_instance}")
}
