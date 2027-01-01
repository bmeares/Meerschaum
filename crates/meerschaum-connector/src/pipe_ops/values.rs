//! Convert values, frames, documents and query parameters between the core and kernel.

use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use meerschaum_core::{Map, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::query::ParamValue;
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};
use uuid::Uuid;

/// A document: column name to kernel value.
pub type Doc = IndexMap<String, KValue>;

/// `df.to_dict(orient='records')`.
pub fn frame_to_docs(df: &Frame) -> Vec<Doc> {
    let names = df.names();
    let columns: Vec<Vec<KValue>> = df.columns().iter().map(|c| c.data.values()).collect();
    (0..df.height())
        .map(|i| {
            names
                .iter()
                .zip(columns.iter())
                .map(|(n, vals)| (n.clone(), vals[i].clone()))
                .collect()
        })
        .collect()
}

/// A core (JSON-like) value as a kernel value (containers become JSON values).
pub fn core_to_kernel(v: &Value) -> KValue {
    KValue::from(v)
}

/// A JSON value as a core value.
pub fn json_to_core(j: &serde_json::Value) -> Value {
    serde_json::from_value(j.clone()).unwrap_or(Value::Null)
}

/// A kernel value as a core value: nulls become `Null`, timestamps and other rich scalars their
/// JSON serialization (`json_serialize_value`).
pub fn kernel_to_core(v: &KValue) -> Value {
    v.to_core_value()
        .unwrap_or_else(|| json_to_core(&meerschaum_kernel::serialize::json_serialize_value(v)))
}

/// A core `params` dict as `query_df` params.
pub fn params_to_query(params: &Map) -> IndexMap<String, ParamValue> {
    params
        .iter()
        .map(|(k, v)| {
            let pv = match v {
                Value::List(items) => ParamValue::Many(items.iter().map(core_to_kernel).collect()),
                other => ParamValue::One(core_to_kernel(other)),
            };
            (k.clone(), pv)
        })
        .collect()
}

/// Coerce string params to the column's value type where Python callers pass rich objects
/// (UUIDs, timestamps) and pandas compares objects: a `UUID` param matches a UUID column.
pub fn coerce_params_to_frame(
    params: IndexMap<String, ParamValue>,
    df: &Frame,
) -> IndexMap<String, ParamValue> {
    let coerce = |sample: &KValue, v: KValue| -> KValue {
        match (sample, &v) {
            (KValue::Uuid(_), KValue::Str(s)) => match Uuid::parse_str(s) {
                Ok(u) => KValue::Uuid(u),
                Err(_) => v,
            },
            (KValue::Datetime(_), KValue::Str(s)) if !s.starts_with('_') => {
                match meerschaum_kernel::value::parse_datetime_value(s) {
                    Some(d) => KValue::Datetime(d),
                    None => v,
                }
            }
            _ => v,
        }
    };
    params
        .into_iter()
        .map(|(col, pv)| {
            let sample = df
                .column(&col)
                .and_then(|c| c.data.values().into_iter().find(|v| !v.is_na()));
            let Some(sample) = sample else {
                return (col, pv);
            };
            let pv = match pv {
                ParamValue::One(v) => ParamValue::One(coerce(&sample, v)),
                ParamValue::Many(vs) => {
                    ParamValue::Many(vs.into_iter().map(|v| coerce(&sample, v)).collect())
                }
            };
            (col, pv)
        })
        .collect()
}

/// Build a pipe parameter or query map in field order.
pub fn map_of(pairs: &[(&str, Value)]) -> Map {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// A UTC timestamp as a kernel value.
pub fn utc_value(dt: DateTime<Utc>) -> KValue {
    KValue::Datetime(DateTimeValue::utc(dt.naive_utc()))
}

/// A UUID-or-string user ID as a kernel value.
pub fn user_id_value(v: &Value) -> KValue {
    match v {
        Value::Str(s) => match Uuid::parse_str(s) {
            Ok(u) => KValue::Uuid(u),
            Err(_) => KValue::Str(s.clone()),
        },
        other => core_to_kernel(other),
    }
}
