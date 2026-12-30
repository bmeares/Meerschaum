//! What a pipe's SQL definition is made of: its own text and what its templates insert.

use crate::template::{Accessor, TemplateTarget, parse};
use crate::value::{Map, Value};

/// The parameters a definition is read from, in the order the connector tries them.
const DEFINITION_KEYS: [&str; 4] = ["fetch", "definition", "query", "sql"];

const FROM_ANOTHER_PIPE: &str = "Refusing a SQL definition that takes text from another pipe's \
     parameters: it would change with that pipe, unchecked. `{{ Pipe(...) }}` on its own, the \
     pipe's table, is fine.";

const INFERRED: &str = "Refusing a SQL definition that reads the pipe's `dtypes`: a sync adds the \
     names of new columns to them, unchecked.";

const INHERITED: &str = "Refusing a SQL pipe with a `reference` but no `fetch:definition` of its \
     own: its SQL would change with the other pipe, unchecked.";

/// See [`definition_sources`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DefinitionSources {
    /// The raw values the definition is made of. When one changes, the definition changes.
    pub values: Vec<Value>,
    /// Why the definition could still change without an edit of this pipe. Administrators may
    /// save such a definition, others may not.
    pub refusal: Option<&'static str>,
}

/// The raw parameters that make up the SQL definition of a pipe of `connector_keys`: the
/// definition and, through `{{ self... }}`, the parameters it inserts.
pub fn definition_sources(connector_keys: &str, parameters: &Map) -> DefinitionSources {
    let mut out = DefinitionSources::default();
    let sql_source = connector_keys.starts_with("sql:") || connector_keys == "sql";
    let mut seen: Vec<String> = Vec::new();
    for key in DEFINITION_KEYS {
        let value = parameters.get(key);
        // Only SQL connectors read the other `fetch` parameters.
        let value = match value {
            Some(Value::Map(fetch)) if key == "fetch" && !sql_source => fetch.get("definition"),
            value => value,
        };
        out.values.push(value.cloned().unwrap_or(Value::Null));
    }
    let references: Vec<Value> = ["reference", "references"]
        .iter()
        .filter_map(|key| parameters.get(*key).filter(|v| v.truthy()).cloned())
        .collect();
    if sql_source && !references.is_empty() {
        let own = parameters.get("fetch").and_then(|f| f.get("definition"));
        if !own.is_some_and(Value::truthy) {
            out.refusal = Some(INHERITED);
        }
        out.values.extend(references.iter().cloned());
    }
    let mut next = 0;
    while next < out.values.len() {
        let mut texts = Vec::new();
        strings(&out.values[next], &mut texts);
        next += 1;
        for template in texts.iter().flat_map(|text| parse(text, true).templates) {
            let is_self = matches!(template.target, TemplateTarget::SelfPipe);
            let chain = template.chain.unwrap_or_default();
            if !is_self {
                // A `Pipe(...)` template that contains "self" is read as `self`.
                if !template.chain_src.is_empty() || template.raw.contains("self") {
                    out.refusal = Some(FROM_ANOTHER_PIPE);
                }
                continue;
            }
            let mut names = chain.iter().map(|accessor| match accessor {
                Accessor::Attr(name) | Accessor::Index(Value::Str(name)) => name.as_str(),
                Accessor::Index(_) => "",
            });
            let attribute = names.next();
            let name = match attribute {
                Some("parameters") => names.next().unwrap_or("dtypes"),
                Some(name) => name,
                None => continue,
            };
            if name == "dtypes" {
                out.refusal = Some(INFERRED);
            }
            // Attributes, unlike `self.parameters`, include what a reference sets.
            if attribute != Some("parameters") && !references.is_empty() {
                out.refusal = Some(FROM_ANOTHER_PIPE);
            }
            let keys: &[&str] = match name {
                "indices" | "indexes" => &["columns", "indices", "indexes"],
                "target" => &["target", "target_name", "target_table", "target_table_name"],
                _ => &[name],
            };
            for key in keys {
                if !seen.iter().any(|s| s == key) {
                    seen.push(key.to_string());
                    out.values
                        .push(parameters.get(*key).cloned().unwrap_or(Value::Null));
                }
            }
        }
    }
    out
}

/// The strings of `value` that contain a template.
fn strings(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Str(text) if text.contains("{{") => out.push(text.clone()),
        Value::Map(map) => map.values().for_each(|v| strings(v, out)),
        Value::List(list) => list.iter().for_each(|v| strings(v, out)),
        _ => {}
    }
}
