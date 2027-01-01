//! Reading the internal engine pipes from the connector, engine and HTTP server.

use meerschaum_kernel::value::Value as KValue;

use crate::pipe_ops::Doc;

/// Match a complete pipeline name before the generated timestamp and collision suffix.
pub fn run_has_name(run_id: &str, name: &str) -> bool {
    let Some(rest) = run_id.strip_prefix(&format!("{name}-")) else {
        return false;
    };
    let Some((timestamp, suffix)) = rest.rsplit_once('-') else {
        return false;
    };
    suffix.len() == 8
        && suffix.bytes().all(|b| b.is_ascii_hexdigit())
        && chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H-%M-%S%.6fZ").is_ok()
}

/// Read a non-missing field using Python string conversion.
pub fn doc_str(doc: &Doc, key: &str) -> Option<String> {
    match doc.get(key)? {
        v if v.is_na() => None,
        KValue::Str(s) => Some(s.clone()),
        other => Some(other.py_str()),
    }
}

/// Read a numeric field, including decimals and numbers stored as text.
pub fn doc_f64(doc: &Doc, key: &str) -> Option<f64> {
    match doc.get(key)? {
        KValue::Float(f) if f.is_finite() => Some(*f),
        KValue::Int(i) => Some(*i as f64),
        KValue::Str(s) => s.trim().parse().ok(),
        KValue::Decimal(d) => Some(d.to_f64()),
        _ => None,
    }
}
