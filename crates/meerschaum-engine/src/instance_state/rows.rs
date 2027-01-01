//! Encode and decode engine bounds, run headers, nodes and cursors as typed documents.

use crate::ledger::EdgeCursor;
use crate::node::PipeRef;
use crate::plan::Action;
use crate::runs::{EnginePipe, NodeRow, NodeStatus, RunRow};
use crate::state::StateError;
use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use meerschaum_connector::engine_state::{doc_f64, doc_str};
use meerschaum_connector::pipe_ops::Doc;
use meerschaum_core::Value;
use meerschaum_core::success::Bound;
use meerschaum_kernel::Frame;
use meerschaum_kernel::enforce::{PipeDtypesContext, PipeInput, pipe_enforce_dtypes};
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};

/// A bound as stored in a `json` column: `{"datetime": "<ISO>"}` or `{"int": n}`. Explicitly
/// typed so that a datetime is never confused with a string.
pub fn bound_to_json(b: &Bound) -> serde_json::Value {
    match b {
        Bound::Datetime(dt) => serde_json::json!({"datetime": dt.to_rfc3339()}),
        Bound::Int(i) => serde_json::json!({"int": i}),
    }
}

/// Parse a stored bound (also accepts a bare ISO string or integer).
pub fn bound_from_json(j: &serde_json::Value) -> Option<Bound> {
    match j {
        serde_json::Value::Object(m) => {
            if let Some(i) = m.get("int").and_then(serde_json::Value::as_i64) {
                return Some(Bound::Int(i));
            }
            m.get("datetime")
                .and_then(serde_json::Value::as_str)
                .and_then(parse_dt)
                .map(Bound::Datetime)
        }
        serde_json::Value::Number(n) => n.as_i64().map(Bound::Int),
        serde_json::Value::String(s) => parse_dt(s).map(Bound::Datetime),
        _ => None,
    }
}

fn parse_dt(s: &str) -> Option<DateTime<Utc>> {
    meerschaum_kernel::value::parse_datetime_value(s)
        .map(|d| DateTime::<Utc>::from_naive_utc_and_offset(d.utc, Utc))
}

pub(super) fn kv_json(b: Option<&Bound>) -> KValue {
    b.map(|b| KValue::json(bound_to_json(b)))
        .unwrap_or(KValue::Null)
}

pub(super) fn kv_dt(dt: DateTime<Utc>) -> KValue {
    KValue::Datetime(DateTimeValue::utc(dt.naive_utc()))
}

fn kv_opt_dt(dt: Option<DateTime<Utc>>) -> KValue {
    dt.map(kv_dt).unwrap_or(KValue::Null)
}

pub(super) fn kv_str(s: impl Into<String>) -> KValue {
    KValue::Str(s.into())
}

pub(super) fn kv_opt_str(s: Option<&str>) -> KValue {
    s.map(kv_str).unwrap_or(KValue::Null)
}

fn kv_float(f: Option<f64>) -> KValue {
    f.map(KValue::Float).unwrap_or(KValue::Null)
}

/// Read a doc field as a bound.
pub(super) fn doc_bound(doc: &Doc, key: &str) -> Option<Bound> {
    match doc.get(key)? {
        KValue::Json(j) => bound_from_json(&j.to_json()),
        KValue::Str(s) => serde_json::from_str(s)
            .ok()
            .and_then(|j: serde_json::Value| bound_from_json(&j))
            .or_else(|| parse_dt(s).map(Bound::Datetime)),
        KValue::Int(i) => Some(Bound::Int(*i)),
        KValue::Datetime(d) => Some(Bound::Datetime(DateTime::from_naive_utc_and_offset(
            d.utc, Utc,
        ))),
        _ => None,
    }
}

pub(super) fn doc_int(doc: &Doc, key: &str) -> Option<i64> {
    match doc.get(key)? {
        KValue::Int(i) => Some(*i),
        KValue::Float(f) if f.is_finite() => Some(*f as i64),
        KValue::Bool(b) => Some(*b as i64),
        KValue::Str(s) => s.trim().parse().ok(),
        KValue::Decimal(d) => Some(d.to_f64() as i64),
        _ => None,
    }
}

pub(super) fn doc_dt(doc: &Doc, key: &str) -> Option<DateTime<Utc>> {
    match doc.get(key)? {
        KValue::Datetime(d) => Some(DateTime::from_naive_utc_and_offset(d.utc, Utc)),
        KValue::Str(s) => parse_dt(s),
        _ => None,
    }
}

pub(super) fn doc_bool(doc: &Doc, key: &str) -> Option<bool> {
    match doc.get(key)? {
        KValue::Bool(b) => Some(*b),
        KValue::Int(i) => Some(*i != 0),
        KValue::Str(s) => Some(matches!(s.as_str(), "True" | "true" | "1")),
        _ => None,
    }
}

pub(super) fn parse_enum<T: serde::de::DeserializeOwned>(s: Option<String>) -> Option<T> {
    serde_json::from_value(serde_json::Value::String(s?)).ok()
}

/// The configured dtypes of an engine pipe, as an enforcement context (no instance query).
fn static_ctx(kind: EnginePipe) -> PipeDtypesContext {
    let dtypes: IndexMap<String, String> = match kind.parameters().get("dtypes") {
        Some(Value::Map(m)) => m
            .iter()
            .map(|(k, v)| (k.clone(), meerschaum_core::pyfmt::py_str(v)))
            .collect(),
        _ => IndexMap::new(),
    };
    PipeDtypesContext {
        explicit_dtypes: dtypes.clone(),
        dtypes,
        enforce: true,
        tz_aware: true,
        mixed_numerics: true,
    }
}

/// Build a frame for an engine pipe from rows (dtype-enforced in memory).
pub fn engine_frame(kind: EnginePipe, docs: Vec<Doc>) -> Result<Frame, StateError> {
    pipe_enforce_dtypes(PipeInput::Docs(docs), &static_ctx(kind))
        .map_err(|e| StateError::Other(format!("cannot build {} rows: {e}", kind.metric_key())))
}

/// Rows of `mrsm:engine_nodes` as documents. The partition key stays at the run's
/// start across progress updates; `actual_started` records the first sync attempt.
pub fn node_doc(row: &NodeRow, run_started: DateTime<Utc>) -> Doc {
    [
        ("run_id", kv_str(&row.run_id)),
        ("pipe_ref", kv_str(row.pipe_ref.as_str())),
        (
            "registration_ref",
            kv_str(
                row.registration_ref
                    .as_ref()
                    .unwrap_or(&row.pipe_ref)
                    .as_str(),
            ),
        ),
        (
            "registration_id",
            kv_opt_str(row.registration_id.as_deref()),
        ),
        ("action", kv_str(row.action.name())),
        (
            "status",
            kv_str(
                serde_json::to_value(row.status)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
            ),
        ),
        ("reason", kv_str(&row.reason)),
        ("begin", kv_json(row.begin.as_ref())),
        ("end", kv_json(row.end.as_ref())),
        ("num_chunks", KValue::Int(row.num_chunks as i64)),
        ("attempts", KValue::Int(row.attempts as i64)),
        ("started", kv_dt(run_started)),
        ("actual_started", kv_opt_dt(row.started)),
        ("finished", kv_opt_dt(row.finished)),
        ("duration_seconds", kv_float(row.duration_seconds)),
        ("inserted", KValue::Int(row.inserted as i64)),
        ("updated", KValue::Int(row.updated as i64)),
        ("upserted", KValue::Int(row.upserted as i64)),
        ("deleted", KValue::Int(row.deleted as i64)),
        ("message", kv_opt_str(row.message.as_deref())),
        ("planned_start_seconds", kv_float(row.planned_start_seconds)),
        ("slack_seconds", kv_float(row.slack_seconds)),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

/// A `mrsm:engine_nodes` document as a row.
pub fn node_from_doc(doc: &Doc) -> Option<NodeRow> {
    let pipe_ref = PipeRef::from_string(doc_str(doc, "pipe_ref")?);
    let action: Action = parse_enum(doc_str(doc, "action")).unwrap_or(Action::Skip);
    let mut row = NodeRow::new(
        &doc_str(doc, "run_id")?,
        &pipe_ref,
        action,
        &doc_str(doc, "reason").unwrap_or_default(),
    );
    row.status = parse_enum(doc_str(doc, "status")).unwrap_or(NodeStatus::Pending);
    row.registration_id = doc_str(doc, "registration_id");
    row.registration_ref = doc_str(doc, "registration_ref")
        .filter(|reference| reference != row.pipe_ref.as_str())
        .map(PipeRef::from_string);
    row.begin = doc_bound(doc, "begin");
    row.end = doc_bound(doc, "end");
    row.num_chunks = doc_int(doc, "num_chunks").unwrap_or(0).max(0) as usize;
    row.attempts = doc_int(doc, "attempts").unwrap_or(0).max(0) as u32;
    row.started = if doc.contains_key("actual_started") {
        doc_dt(doc, "actual_started")
            .or_else(|| (row.attempts > 0).then(|| doc_dt(doc, "started")).flatten())
    } else {
        doc_dt(doc, "started")
    };
    row.finished = doc_dt(doc, "finished");
    // (Only when the row was read with those columns: history reads select a subset.)
    if doc.contains_key("attempts") && row.attempts == 0 && row.finished.is_none() {
        // Legacy rows without an actual start use the run’s partition timestamp.
        row.started = None;
    }
    row.duration_seconds = doc_f64(doc, "duration_seconds");
    row.inserted = doc_int(doc, "inserted").unwrap_or(0).max(0) as u64;
    row.updated = doc_int(doc, "updated").unwrap_or(0).max(0) as u64;
    row.upserted = doc_int(doc, "upserted").unwrap_or(0).max(0) as u64;
    row.deleted = doc_int(doc, "deleted").unwrap_or(0).max(0) as u64;
    row.message = doc_str(doc, "message");
    row.planned_start_seconds = doc_f64(doc, "planned_start_seconds");
    row.slack_seconds = doc_f64(doc, "slack_seconds");
    Some(row)
}

/// A `mrsm:engine_runs` row as a document.
pub fn run_doc(run: &RunRow) -> Doc {
    [
        ("run_id", kv_str(&run.run_id)),
        ("started", kv_dt(run.started)),
        ("finished", kv_opt_dt(run.finished)),
        (
            "success",
            run.success.map(KValue::Bool).unwrap_or(KValue::Null),
        ),
        ("message", kv_opt_str(run.message.as_deref())),
        (
            "targets",
            KValue::json(serde_json::Value::Array(
                run.targets
                    .iter()
                    .map(|t| serde_json::Value::String(t.to_string()))
                    .collect(),
            )),
        ),
        ("workers", KValue::Int(run.workers as i64)),
        ("num_nodes", KValue::Int(run.num_nodes as i64)),
        ("resumed_from", kv_opt_str(run.resumed_from.as_deref())),
        ("holder", kv_str(&run.holder)),
        ("selection", kv_opt_str(run.selection.as_deref())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

/// A `mrsm:engine_runs` document as a row.
pub fn run_from_doc(doc: &Doc) -> Option<RunRow> {
    let targets = match doc.get("targets") {
        Some(KValue::Json(j)) => j
            .to_json()
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().map(PipeRef::from_string))
            .collect(),
        Some(KValue::Str(s)) => serde_json::from_str::<Vec<String>>(s)
            .unwrap_or_default()
            .into_iter()
            .map(PipeRef::from_string)
            .collect(),
        _ => Vec::new(),
    };
    Some(RunRow {
        run_id: doc_str(doc, "run_id")?,
        started: doc_dt(doc, "started")?,
        finished: doc_dt(doc, "finished"),
        success: doc_bool(doc, "success"),
        message: doc_str(doc, "message"),
        targets,
        workers: doc_int(doc, "workers").unwrap_or(0).max(0) as usize,
        num_nodes: doc_int(doc, "num_nodes").unwrap_or(0).max(0) as usize,
        resumed_from: doc_str(doc, "resumed_from"),
        holder: doc_str(doc, "holder").unwrap_or_default(),
        selection: doc_str(doc, "selection"),
    })
}

pub(super) fn cursor_doc(cursor: &EdgeCursor) -> Doc {
    [
        ("parent_ref", kv_str(cursor.parent_ref.as_str())),
        ("child_ref", kv_str(cursor.child_ref.as_str())),
        ("seq", KValue::Int(cursor.seq)),
        ("role", kv_str(cursor.role.as_str())),
        (
            "parent_watermark_at_cursor",
            kv_json(cursor.parent_watermark_at_cursor.as_ref()),
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn bounds_round_trip_as_json() {
        let dt = Bound::Datetime(Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap());
        assert_eq!(bound_from_json(&bound_to_json(&dt)), Some(dt));
        assert_eq!(
            bound_from_json(&bound_to_json(&Bound::Int(-5))),
            Some(Bound::Int(-5))
        );
        assert_eq!(
            bound_from_json(&serde_json::json!("2026-01-02T03:04:05Z")),
            Some(dt)
        );
    }

    #[test]
    fn node_rows_round_trip() {
        let mut row = NodeRow::new(
            "r1",
            &PipeRef::from_string("a|b|c|None"),
            Action::Backfill,
            "x",
        );
        row.status = NodeStatus::UpstreamFailed;
        row.begin = Some(Bound::Int(3));
        row.inserted = 7;
        row.duration_seconds = Some(1.5);
        let back = node_from_doc(&node_doc(&row, Utc::now())).unwrap();
        assert_eq!(back, row);
    }
}
