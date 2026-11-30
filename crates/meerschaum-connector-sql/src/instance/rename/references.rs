//! Remaining-reference scanner for [`SqlConnector::rename_pipe`](super::SqlConnector::rename_pipe):
//! inspects registered Pipes and saved Pipelines on the same Instance for references to the old
//! keys, old `PipeRef`, or old target table without mutating them.

use std::collections::BTreeSet;

use meerschaum_connector::RenameReference;
use meerschaum_connector::sync_metrics::reference_keys;
use meerschaum_core::pipe::{PipeDefaults, pipe_from_string, pipe_from_value};
use meerschaum_core::template::{referenced_pipes, referenced_pipes_in_parameters};
use meerschaum_core::{Map, Pipe, Value};

/// Maximum recursion depth when scanning nested parameter values for pipe references.
const MAX_REF_SCAN_DEPTH: usize = 64;

/// One row read from `mrsm_pipes` inside the rename transaction.
#[derive(Debug, Clone)]
pub(super) struct RegisteredPipeRow {
    pub(super) pipe_id: i64,
    pub(super) connector_keys: String,
    pub(super) metric_key: String,
    pub(super) location_key: Option<String>,
    pub(super) parameters: Map,
}

/// Scan all other registered Pipes and saved Pipelines on the instance for references to
/// `old_pipe`, `old_ref`, or `old_target`. Returns a deterministically sorted list.
pub(super) fn scan_remaining_references(
    rows: &[RegisteredPipeRow],
    source_pipe_id: i64,
    old_pipe: &Pipe,
    old_ref: &str,
    old_target: &str,
    instance_keys: &str,
    defaults: &PipeDefaults,
) -> Vec<RenameReference> {
    let mut references = Vec::new();
    for row in rows {
        if row.pipe_id == source_pipe_id {
            continue;
        }
        if row.connector_keys == meerschaum_connector::policy::INTERNAL_CONNECTOR_KEYS {
            if row.metric_key == "pipeline"
                && let Some(name) = row.location_key.as_deref().filter(|n| !n.is_empty())
                && let Some(fields) =
                    scan_pipeline_definition(&row.parameters, old_pipe, old_ref, defaults)
            {
                references.push(RenameReference {
                    kind: "pipeline".into(),
                    reference: name.to_string(),
                    fields,
                });
            }
            continue;
        }
        let Ok(other_pipe) = Pipe::builder(&row.connector_keys, &row.metric_key)
            .location(row.location_key.as_deref())
            .instance(instance_keys)
            .parameters(row.parameters.clone())
            .build()
        else {
            continue;
        };
        let fields = scan_pipe_parameters(
            &other_pipe,
            &row.parameters,
            old_pipe,
            old_ref,
            old_target,
            defaults,
        );
        if !fields.is_empty() {
            references.push(RenameReference {
                kind: "pipe".into(),
                reference: other_pipe.pipe_ref(),
                fields,
            });
        }
    }
    references.sort();
    references
}

fn scan_pipe_parameters(
    other_pipe: &Pipe,
    params: &Map,
    old_pipe: &Pipe,
    old_ref: &str,
    old_target: &str,
    defaults: &PipeDefaults,
) -> Vec<String> {
    let mut fields: BTreeSet<String> = BTreeSet::new();

    for (key, label) in [
        ("parents", "parents"),
        ("parent", "parents"),
        ("children", "children"),
        ("child", "children"),
        ("reference", "reference"),
        ("references", "references"),
    ] {
        if let Some(value) = params.get(key)
            && value_references_pipe(value, Some(other_pipe), old_pipe, old_ref, defaults, 0)
        {
            fields.insert(label.into());
        }
    }

    if referenced_pipes_in_parameters(params, Some(other_pipe), defaults)
        .iter()
        .any(|candidate| pipes_same_identity(candidate, old_pipe))
    {
        fields.insert("template".into());
    }

    if let Some(sql_val) = params.get("sql")
        && value_mentions_sql_or_template(
            sql_val, other_pipe, old_pipe, old_ref, old_target, defaults, 0,
        )
    {
        fields.insert("sql".into());
    }

    if let Some(fetch_val) = params.get("fetch")
        && value_mentions_sql_or_template(
            fetch_val, other_pipe, old_pipe, old_ref, old_target, defaults, 0,
        )
    {
        fields.insert("fetch".into());
    }

    fields.into_iter().collect()
}

fn scan_pipeline_definition(
    params: &Map,
    old_pipe: &Pipe,
    old_ref: &str,
    defaults: &PipeDefaults,
) -> Option<Vec<String>> {
    let definition = params.get("pipeline")?.as_map()?;
    let mut fields: BTreeSet<String> = BTreeSet::new();
    for field in ["targets", "parents", "children"] {
        if let Some(value) = definition.get(field)
            && value_references_pipe(value, None, old_pipe, old_ref, defaults, 0)
        {
            fields.insert(field.into());
        }
    }
    (!fields.is_empty()).then(|| fields.into_iter().collect())
}

fn pipes_same_identity(candidate: &Pipe, old_pipe: &Pipe) -> bool {
    candidate.connector_keys() == old_pipe.connector_keys()
        && candidate.metric_key() == old_pipe.metric_key()
        && candidate.location_key() == old_pipe.location_key()
        && candidate.instance_keys() == old_pipe.instance_keys()
}

fn str_references_pipe(
    text: &str,
    parent: Option<&Pipe>,
    old_pipe: &Pipe,
    old_ref: &str,
    defaults: &PipeDefaults,
) -> bool {
    if text == old_ref {
        return true;
    }
    if let Some(parsed) = pipe_from_string(text, parent, defaults)
        && pipes_same_identity(&parsed, old_pipe)
    {
        return true;
    }
    // Check `instance|ck|mk|lk` or `ck|mk|lk` / `ck|mk` pipe references.
    if let Some((ck, mk, lk)) = reference_keys(text)
        && ck == old_pipe.connector_keys()
        && mk == old_pipe.metric_key()
        && lk == old_pipe.location_key()
    {
        let parts: Vec<&str> = text.split('|').collect();
        if parts.len() != 4 || parts[0] == old_pipe.instance_keys() {
            return true;
        }
    }
    false
}

fn value_references_pipe(
    value: &Value,
    parent: Option<&Pipe>,
    old_pipe: &Pipe,
    old_ref: &str,
    defaults: &PipeDefaults,
    depth: usize,
) -> bool {
    if depth >= MAX_REF_SCAN_DEPTH {
        return false;
    }
    match value {
        Value::Str(s) => str_references_pipe(s, parent, old_pipe, old_ref, defaults),
        Value::List(items) => items.iter().any(|item| {
            value_references_pipe(item, parent, old_pipe, old_ref, defaults, depth + 1)
        }),
        Value::Map(map) => {
            if let Ok(Some(parsed)) = pipe_from_value(value, parent, defaults)
                && pipes_same_identity(&parsed, old_pipe)
            {
                return true;
            }
            // Also check map keys and nested values (e.g. saved Pipeline `parents`/`children` maps).
            map.iter().any(|(k, v)| {
                str_references_pipe(k, parent, old_pipe, old_ref, defaults)
                    || value_references_pipe(v, parent, old_pipe, old_ref, defaults, depth + 1)
            })
        }
        _ => false,
    }
}

fn value_mentions_sql_or_template(
    value: &Value,
    other_pipe: &Pipe,
    old_pipe: &Pipe,
    old_ref: &str,
    old_target: &str,
    defaults: &PipeDefaults,
    depth: usize,
) -> bool {
    if depth >= MAX_REF_SCAN_DEPTH {
        return false;
    }
    match value {
        Value::Str(s) => {
            if s.contains(old_ref) {
                return true;
            }
            if referenced_pipes(s, Some(other_pipe), defaults)
                .iter()
                .any(|r| pipes_same_identity(&r.pipe, old_pipe))
            {
                return true;
            }
            sql_text_mentions_identifier(s, old_target)
        }
        Value::List(items) => items.iter().any(|item| {
            value_mentions_sql_or_template(
                item,
                other_pipe,
                old_pipe,
                old_ref,
                old_target,
                defaults,
                depth + 1,
            )
        }),
        Value::Map(map) => map.values().any(|v| {
            value_mentions_sql_or_template(
                v,
                other_pipe,
                old_pipe,
                old_ref,
                old_target,
                defaults,
                depth + 1,
            )
        }),
        _ => false,
    }
}

/// Whether a SQL text contains `target` as a bare or quoted SQL identifier token (ignoring SQL
/// comments and single-quoted string literals).
pub(super) fn sql_text_mentions_identifier(sql: &str, target: &str) -> bool {
    if target.is_empty() {
        return false;
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // Line comment `-- ...`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */`
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // Single-quoted string literal `'...'`
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Quoted identifier `"..."`, `` `...` ``, or `[...]`
        if matches!(b, b'"' | b'`' | b'[') {
            let close = if b == b'[' { b']' } else { b };
            i += 1;
            let mut ident = String::new();
            while i < bytes.len() {
                if bytes[i] == close {
                    if close != b']' && bytes.get(i + 1) == Some(&close) {
                        ident.push(close as char);
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = sql[i..].chars().next().unwrap();
                    ident.push(ch);
                    i += ch.len_utf8();
                }
            }
            if ident.eq_ignore_ascii_case(target) {
                return true;
            }
            continue;
        }
        // Bare identifier token
        if b.is_ascii_alphanumeric() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if sql[start..i].eq_ignore_ascii_case(target) {
                return true;
            }
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        i += ch.len_utf8();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_identifier_scanner_matches_exact_bare_and_quoted_names_only() {
        assert!(sql_text_mentions_identifier(
            "SELECT * FROM public.orders WHERE id > 1",
            "orders"
        ));
        assert!(sql_text_mentions_identifier(
            r#"SELECT * FROM "public"."orders""#,
            "orders"
        ));
        assert!(!sql_text_mentions_identifier(
            "SELECT * FROM orders_archive WHERE note = 'orders' -- orders",
            "orders"
        ));
    }

    #[test]
    fn reference_scanners_enforce_recursion_depth_cap() {
        let old_pipe = Pipe::builder("plugin:src", "orders")
            .instance("sql:main")
            .build()
            .unwrap();
        let other_pipe = Pipe::builder("plugin:src", "child")
            .instance("sql:main")
            .build()
            .unwrap();
        let old_ref = old_pipe.pipe_ref();
        let defaults = PipeDefaults::default();

        // Nest deeper than MAX_REF_SCAN_DEPTH: must terminate cleanly and return false.
        let mut deep_ref = Value::Str(old_ref.clone());
        let mut deep_sql = Value::Str("SELECT * FROM orders".into());
        for _ in 0..(MAX_REF_SCAN_DEPTH + 10) {
            deep_ref = Value::List(vec![deep_ref]);
            deep_sql = Value::List(vec![deep_sql]);
        }
        assert!(!value_references_pipe(
            &deep_ref,
            Some(&other_pipe),
            &old_pipe,
            &old_ref,
            &defaults,
            0,
        ));
        assert!(!value_mentions_sql_or_template(
            &deep_sql,
            &other_pipe,
            &old_pipe,
            &old_ref,
            "orders",
            &defaults,
            0,
        ));
    }
}
