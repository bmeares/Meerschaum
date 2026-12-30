//! What a pipe's SQL definition and target are made of: their own text and what their templates
//! insert.

use crate::template::{Accessor, KEY_ATTRIBUTES, TemplateTarget, parse};
use crate::value::{Map, Value};

/// The parameters a definition is read from, in the order the connector tries them.
const DEFINITION_KEYS: [&str; 4] = ["fetch", "definition", "query", "sql"];

/// The parameters a target is read from, in the order [`crate::Pipe::target`] tries them.
pub const TARGET_KEYS: [&str; 4] = ["target", "target_name", "target_table", "target_table_name"];

const FROM_ANOTHER_PIPE: &str = "Refusing a SQL definition that takes text from another pipe's \
     parameters: it would change with that pipe, unchecked. `{{ Pipe(...) }}` on its own, the \
     pipe's table, is fine.";

const INFERRED: &str = "Refusing a SQL definition that reads the pipe's `dtypes`: a sync adds the \
     names of new columns to them, unchecked.";

const INHERITED: &str = "Refusing a SQL pipe with a `reference` but no `fetch:definition` of its \
     own: its SQL would change with the other pipe, unchecked.";

const TARGET_FROM_ANOTHER_PIPE: &str = "Refusing a target that takes text from another pipe's \
     parameters: it would change with that pipe, unchecked. `{{ Pipe(...).target }}` is fine.";

const CONFIG: &str = "Refusing a template that inserts an `MRSM{...}` config reference: only \
     administrators may read the server's configuration into pipe parameters.";

/// See [`definition_sources`] and [`target_sources`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TemplateSources {
    /// The raw values the text is made of. When one changes, the text changes.
    pub values: Vec<Value>,
    /// Why the text could still change without an edit of this pipe.
    pub refusal: Option<&'static str>,
    /// Whether a template inserts a value with an `MRSM{...}` config reference.
    config: bool,
}

impl TemplateSources {
    /// Why only an administrator may save these parameters.
    pub fn save_refusal(&self) -> Option<&'static str> {
        self.refusal.or(self.config.then_some(CONFIG))
    }
}

/// The raw parameters that make up the SQL definition of a pipe of `connector_keys`: the
/// definition and, through `{{ self... }}`, the parameters it inserts.
pub fn definition_sources(connector_keys: &str, parameters: &Map) -> TemplateSources {
    let mut out = TemplateSources::default();
    let sql_source = connector_keys.starts_with("sql:") || connector_keys == "sql";
    for key in DEFINITION_KEYS {
        let value = parameters.get(key);
        // Only SQL connectors read the other `fetch` parameters.
        let value = match value {
            Some(Value::Map(fetch)) if key == "fetch" && !sql_source => fetch.get("definition"),
            value => value,
        };
        out.values.push(value.cloned().unwrap_or(Value::Null));
    }
    let references = references(parameters);
    if sql_source && !references.is_empty() {
        let own = parameters.get("fetch").and_then(|f| f.get("definition"));
        if !own.is_some_and(Value::truthy) {
            out.refusal = Some(INHERITED);
        }
        out.values.extend(references);
    }
    out.follow(parameters, FROM_ANOTHER_PIPE, INFERRED, |_| false);
    out
}

/// The raw parameters that make up a pipe's target: `target` and its older names and, through
/// `{{ self... }}`, the parameters they insert. Another pipe's keys and target are fine: they
/// are checked when that pipe is saved.
pub fn target_sources(parameters: &Map) -> TemplateSources {
    let mut out = TemplateSources::default();
    out.values.extend(
        TARGET_KEYS
            .iter()
            .map(|key| parameters.get(*key).cloned().unwrap_or(Value::Null)),
    );
    let other = TARGET_FROM_ANOTHER_PIPE;
    out.follow(parameters, other, other, |chain| match chain {
        [name] => is_key(name) || name_of(name) == "target",
        [parameters, key] => {
            name_of(parameters) == "parameters" && TARGET_KEYS.contains(&name_of(key))
        }
        _ => false,
    });
    out
}

fn references(parameters: &Map) -> Vec<Value> {
    ["reference", "references"]
        .iter()
        .filter_map(|key| parameters.get(*key).filter(|v| v.truthy()).cloned())
        .collect()
}

fn name_of(accessor: &Accessor) -> &str {
    match accessor {
        Accessor::Attr(name) | Accessor::Index(Value::Str(name)) => name,
        Accessor::Index(_) => "",
    }
}

/// Whether an attribute is one of the pipe's keys, which no edit changes.
fn is_key(accessor: &Accessor) -> bool {
    KEY_ATTRIBUTES.contains(&name_of(accessor))
}

impl TemplateSources {
    /// Add the parameters that the templates of the values insert. `other` and `inferred` are
    /// the refusals of text from another pipe and from `dtypes`; `allowed` is what may come from
    /// another pipe besides its table.
    fn follow(
        &mut self,
        parameters: &Map,
        other: &'static str,
        inferred: &'static str,
        allowed: impl Fn(&[Accessor]) -> bool,
    ) {
        let inherits = !references(parameters).is_empty();
        let mut seen: Vec<&str> = Vec::new();
        let mut next = 0;
        while next < self.values.len() {
            let mut texts = Vec::new();
            strings(&self.values[next], &mut texts);
            next += 1;
            for template in texts.iter().flat_map(|text| parse(text, true).templates) {
                let is_self = matches!(template.target, TemplateTarget::SelfPipe);
                let chain = template.chain.unwrap_or_default();
                if !is_self {
                    // A `Pipe(...)` template that contains "self" is read as `self`.
                    if template.raw.contains("self")
                        || !template.chain_src.is_empty() && !allowed(&chain)
                    {
                        self.refusal = Some(other);
                    }
                    continue;
                }
                let Some(attribute) = chain.first().filter(|name| !is_key(name)) else {
                    continue;
                };
                let own = name_of(attribute) == "parameters";
                let name = match chain.get(1) {
                    Some(name) if own => name_of(name),
                    None if own => "dtypes",
                    _ => name_of(attribute),
                };
                if name == "dtypes" {
                    self.refusal = Some(inferred);
                }
                // Attributes, unlike `self.parameters`, include what a reference sets.
                if !own && inherits {
                    self.refusal = Some(other);
                }
                let keys: &[&str] = match name {
                    "indices" | "indexes" => &["columns", "indices", "indexes"],
                    "target" => &TARGET_KEYS,
                    _ => &[name],
                };
                for key in keys {
                    let Some((key, value)) = parameters.get_key_value(*key) else {
                        continue;
                    };
                    if !seen.contains(&key.as_str()) {
                        seen.push(key);
                        self.config |= value.to_json_string().contains("MRSM{");
                        self.values.push(value.clone());
                    }
                }
            }
        }
    }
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
