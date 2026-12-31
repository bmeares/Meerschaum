//! What a pipe's SQL definition and target are made of: their own text and what their templates
//! insert.

use crate::pipe::{Pipe, PipeDefaults, pipe_from_value};
use crate::template::{
    Accessor, KEY_ATTRIBUTES, Template, TemplateTarget, config_references, parse,
};
use crate::value::{Map, Value};

/// The parameters a definition is read from, in the order the connector tries them.
const DEFINITION_KEYS: [&str; 4] = ["fetch", "definition", "query", "sql"];

/// The parameters a target is read from, in the order [`crate::Pipe::target`] tries them.
pub const TARGET_KEYS: [&str; 4] = ["target", "target_name", "target_table", "target_table_name"];

const FROM_ANOTHER_PIPE: &str = "Refusing a SQL definition that inserts more than the table of \
     another pipe: the rest can change with that pipe, unchecked. Write `{{ Pipe('a', 'b') }}`, \
     with nothing after it and nothing but keys in it.";

const RECORDED: &str = "Refusing a SQL definition that inserts the pipe's `dtypes`, `access`, \
     `locks` or `valkey` settings: Meerschaum writes them itself, unchecked.";

/// Parameters that change without an edit of the pipe: a sync adds the names of new columns, and
/// the access and lock routes write the names they are given.
const RECORDED_KEYS: [&str; 4] = ["dtypes", "access", "locks", "valkey"];

const INHERITED: &str = "Refusing a SQL pipe with a `reference` but no `fetch:definition` of its \
     own: its SQL would change with the other pipe, unchecked.";

const TARGET_FROM_ANOTHER_PIPE: &str = "Refusing a target or schema that takes text from another \
     pipe's parameters: it would change with that pipe, unchecked. \
     `{{ Pipe('a', 'b').target }}`, with nothing around it, is fine.";

const REFERENCE_WITH_PARAMETERS: &str = "Refusing a `reference` with parameters of its own: it may \
     only name a pipe by its keys.";

/// What a `{{ Pipe(...) }}` template takes from the other pipe.
enum Takes {
    /// Its table.
    Table,
    /// One of its keys, which no edit changes.
    Key,
    /// Text that can change with that pipe.
    Text,
}

/// See [`definition_sources`] and [`target_sources`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TemplateSources {
    /// The raw values the text is made of. When one changes, the text changes.
    pub values: Vec<Value>,
    /// Why the text could still change without an edit of this pipe.
    pub refusal: Option<&'static str>,
    /// The other pipes whose tables the text names, on [`OWN_INSTANCE`] when it gives none.
    pipes: Vec<Pipe>,
    /// The other pipes that may set the target through a `reference`.
    references: Vec<Pipe>,
    /// Whether the text names the pipe's own table.
    names_itself: bool,
}

impl TemplateSources {
    /// The instances of the tables that the text of a pipe on `instance_keys` names.
    pub fn instances<'a>(&'a self, instance_keys: &'a str) -> impl Iterator<Item = &'a str> {
        let own = self.names_itself.then_some(instance_keys);
        let others = self.pipes.iter().chain(&self.references);
        others
            .map(move |pipe| instance_of(pipe, instance_keys))
            .chain(own)
    }

    /// The pipes on the same instance, `instance_keys`, whose table the text names, and whether
    /// each does so through a `reference`: then only if that pipe sets a target.
    pub fn neighbors(&self, instance_keys: &str) -> impl Iterator<Item = (&Pipe, bool)> {
        let named = self.pipes.iter().map(|pipe| (pipe, false));
        named
            .chain(self.references.iter().map(|pipe| (pipe, true)))
            .filter(move |(pipe, _)| instance_of(pipe, instance_keys) == instance_keys)
    }
}

/// The instance of `pipe`, named by a pipe on `instance_keys`.
fn instance_of<'a>(pipe: &'a Pipe, instance_keys: &'a str) -> &'a str {
    match pipe.instance_keys() {
        OWN_INSTANCE => instance_keys,
        keys => keys,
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
        // A definition of nothing but templates may turn out empty, and is then inherited.
        let own = parameters.get("fetch").and_then(|f| f.get("definition"));
        let blank = |own: &Value| {
            let mut text = own.py_str();
            for template in parse(&text, true).templates {
                text = text.replace(&template.raw, "");
            }
            text.trim().is_empty()
        };
        if own.is_none_or(|own| !own.truthy() || blank(own)) {
            out.refusal = Some(INHERITED);
        }
    }
    out.follow(parameters, FROM_ANOTHER_PIPE, RECORDED, |template, _| {
        if template.chain_src.is_empty() {
            Takes::Table
        } else {
            Takes::Text
        }
    });
    if sql_source {
        out.values.extend(references);
    }
    out
}

/// The raw parameters that make up the name of a pipe's table: `target`, its older names,
/// `schema`, the `reference` that may set them and, through `{{ self... }}`, the parameters they
/// insert. Another pipe's keys and its whole target are fine: they are checked when that pipe is
/// saved.
pub fn target_sources(parameters: &Map) -> TemplateSources {
    let mut out = TemplateSources::default();
    for key in TARGET_KEYS.iter().chain(&["schema"]) {
        let value = parameters.get(*key).cloned().unwrap_or(Value::Null);
        out.values.push(value);
    }
    let written = parameters
        .get("target")
        .is_some_and(|target| target.truthy() && !target.py_str().contains("{{"));
    let references = references(parameters);
    for pipe in references.iter().flat_map(own_relations) {
        if !only_keys(&pipe) {
            out.refusal = Some(REFERENCE_WITH_PARAMETERS);
        } else if !written {
            out.references.push(pipe);
        }
    }
    let other = TARGET_FROM_ANOTHER_PIPE;
    // In a parameter that the name inserts, a template can end up with text around it.
    out.follow(parameters, other, other, |template, name| {
        let whole = name.is_some_and(|text| text.trim() == template.raw);
        match template.chain.as_deref() {
            Ok([name]) if is_key(name) => Takes::Key,
            Ok([]) if whole => Takes::Table,
            Ok([name]) if whole && name_of(name) == "target" => Takes::Table,
            Ok([parameters, key])
                if whole && name_of(parameters) == "parameters" && name_of(key) == "target" =>
            {
                Takes::Table
            }
            _ => Takes::Text,
        }
    });
    out.values.extend(references);
    out
}

/// Stands for the instance of the pipe itself. No pipe names it.
const OWN_INSTANCE: &str = "self:self";

fn own_instance() -> Pipe {
    let pipe = Pipe::builder("self", "self").instance(OWN_INSTANCE).build();
    pipe.expect("the keys of a pipe")
}

/// Whether a reference only names a pipe: parameters written into it could set its table, and an
/// escaped `{` in a key could hide a template from these checks.
fn only_keys(pipe: &Pipe) -> bool {
    let keys = [
        pipe.connector_keys(),
        pipe.metric_key(),
        pipe.instance_keys(),
    ];
    pipe.raw_parameters().is_empty()
        && !keys
            .into_iter()
            .chain(pipe.location_key())
            .any(|key| key.contains('{'))
}

/// The pipe a `{{ Pipe(...) }}` template names, if it does nothing else.
fn named_pipe(template: &Template) -> Option<Pipe> {
    // A `Pipe(...)` template that contains "self" is read as `self`.
    let TemplateTarget::Pipe { call: Ok(call), .. } = &template.target else {
        return None;
    };
    if template.raw.contains("self") {
        return None;
    }
    let (args, mut kwargs) = call.clone();
    let instance_keys = ["instance", "mrsm_instance", "instance_keys"];
    if !instance_keys.iter().any(|key| kwargs.contains_key(*key)) {
        kwargs.insert("instance".into(), Value::Str(OWN_INSTANCE.into()));
    }
    let pipe = Pipe::from_call(&args, &kwargs, &PipeDefaults::default());
    pipe.ok().filter(only_keys)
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

/// What `chain` selects from `value`, as far as it can be followed: a template on the way decides
/// the rest.
fn select<'a>(mut value: &'a Value, chain: &[Accessor]) -> Option<&'a Value> {
    for accessor in chain {
        value = match (value, accessor) {
            (Value::Map(map), Accessor::Index(Value::Str(key))) => map.get(key)?,
            (Value::List(list), Accessor::Index(Value::Int(index))) => {
                list.get(usize::try_from(*index).ok()?)?
            }
            _ => break,
        };
    }
    Some(value)
}

impl TemplateSources {
    /// Add the parameters that the templates of the values insert. `other` and `recorded` are
    /// the refusals of text from another pipe and from [`RECORDED_KEYS`]; `takes` is what a
    /// template takes from another pipe, given the whole text it is in unless a parameter
    /// inserts that.
    fn follow(
        &mut self,
        parameters: &Map,
        other: &'static str,
        recorded: &'static str,
        takes: impl Fn(&Template, Option<&str>) -> Takes,
    ) {
        let own_values = self.values.len();
        let inherits = !references(parameters).is_empty();
        let mut seen: Vec<&Value> = Vec::new();
        let mut next = 0;
        while next < self.values.len() {
            let mut texts = Vec::new();
            strings(&self.values[next], &mut texts);
            next += 1;
            for text in &texts {
                for template in parse(text, true).templates {
                    if !matches!(template.target, TemplateTarget::SelfPipe) {
                        let whole = (next <= own_values).then_some(text.as_str());
                        match (named_pipe(&template), takes(&template, whole)) {
                            (Some(pipe), Takes::Table) => self.pipes.push(pipe),
                            (Some(_), Takes::Key) => {}
                            _ => self.refusal = Some(other),
                        }
                        continue;
                    }
                    let chain = template.chain.unwrap_or_default();
                    let Some(attribute) = chain.first() else {
                        self.names_itself = true;
                        continue;
                    };
                    if is_key(attribute) {
                        continue;
                    }
                    let own = name_of(attribute) == "parameters";
                    let name = match chain.get(1) {
                        Some(name) if own => name_of(name),
                        None if own => "dtypes",
                        _ => name_of(attribute),
                    };
                    if RECORDED_KEYS.contains(&name) {
                        self.refusal = Some(recorded);
                    }
                    // Attributes, unlike `self.parameters`, include what a reference sets.
                    if !own && inherits {
                        self.refusal = Some(other);
                    }
                    let (keys, rest): (&[&str], _) = match name {
                        "indices" | "indexes" => (&["columns", "indices", "indexes"], &[][..]),
                        "target" if !own => (&TARGET_KEYS, &[][..]),
                        _ => (&[name], &chain[if own { 2 } else { 1 }.min(chain.len())..]),
                    };
                    for value in keys.iter().filter_map(|key| parameters.get(*key)) {
                        let Some(value) = select(value, rest) else {
                            continue;
                        };
                        if !seen.iter().any(|other| std::ptr::eq(*other, value)) {
                            seen.push(value);
                            self.values.push(value.clone());
                        }
                    }
                }
            }
        }
    }
}

const CONFIG_REFERENCE: &str = "Refusing parameters with an `MRSM{...}` config reference: only \
     administrators may read the server's configuration into pipe parameters.";

const MORE_THAN_KEYS: &str = "Refusing a `Pipe(...)` with more in it than the keys of a pipe: \
     its parameters could reach other pipes and the server's configuration, unchecked.";

const TEMPLATE_RELATION: &str = "Refusing a parent or child named by a template: write the keys \
     of the pipe.";

/// The parameters that name other pipes without a template.
const RELATION_KEYS: [&str; 6] = [
    "reference",
    "references",
    "parent",
    "parents",
    "child",
    "children",
];

/// Why someone other than an administrator may not save the parameters `new` in place of `old`,
/// whatever they are for: they add a reference to the server's configuration (`MRSM{...}`),
/// written out or, in `resolved`, put together by templates, or a `Pipe(...)` with parameters.
pub fn reach_refusal(old: Option<&Map>, new: &Map, resolved: &Map) -> Option<&'static str> {
    type Refusal = Option<&'static str>;
    fn adds(old: Option<&Value>, new: &Value, resolved: Option<&Value>) -> Refusal {
        if old == Some(new) {
            return None;
        }
        match new {
            Value::Map(map) => map.iter().find_map(|(key, value)| {
                let old = old.and_then(|old| old.get(key));
                if old.is_none() && key.contains("MRSM{") {
                    return Some(CONFIG_REFERENCE);
                }
                adds(old, value, resolved.and_then(|resolved| resolved.get(key)))
            }),
            Value::List(list) => {
                let at = |value: Option<&Value>, index| match value {
                    Some(Value::List(list)) => list.get(index).cloned(),
                    _ => None,
                };
                list.iter().enumerate().find_map(|(index, value)| {
                    adds(at(old, index).as_ref(), value, at(resolved, index).as_ref())
                })
            }
            Value::Str(text) => {
                let inserted = resolved.filter(|_| text.contains("{{"));
                if text.contains("MRSM{") || inserted.is_some_and(|v| config_references(v) > 0) {
                    return Some(CONFIG_REFERENCE);
                }
                let mut templates = parse(text, true).templates.into_iter();
                templates
                    .any(|template| {
                        !matches!(template.target, TemplateTarget::SelfPipe)
                            && named_pipe(&template).is_none()
                    })
                    .then_some(MORE_THAN_KEYS)
            }
            _ => None,
        }
    }
    new.iter().find_map(|(key, value)| {
        let old = old.and_then(|old| old.get(key));
        if RELATION_KEYS.contains(&key.as_str()) && old != Some(value) {
            if !own_relations(value).iter().all(only_keys) {
                return Some(MORE_THAN_KEYS);
            }
            // A `reference` is read as written.
            let mut templates = Vec::new();
            strings(value, &mut templates);
            if !key.starts_with("reference") && !templates.is_empty() {
                return Some(TEMPLATE_RELATION);
            }
        }
        adds(old, value, resolved.get(key))
    })
}

/// [`relations`] of a pipe on [`own_instance`].
fn own_relations(value: &Value) -> Vec<Pipe> {
    relations(value, &own_instance(), &PipeDefaults::default())
}

/// The pipes that the value of one of `RELATION_KEYS` of `of` names. What names no pipe is
/// ignored.
pub fn relations(value: &Value, of: &Pipe, defaults: &PipeDefaults) -> Vec<Pipe> {
    let values = match value {
        Value::List(values) => values.as_slice(),
        value => std::slice::from_ref(value),
    };
    let pipe = |value: &Value| {
        let mut value = value.clone();
        if let Value::Map(map) = &mut value {
            // The options of a dependency, which are not about the pipe.
            map.retain(|key, _| {
                !["lookback", "lookahead", "axis", "role"]
                    .iter()
                    .any(|option| key.starts_with(option))
            });
        }
        pipe_from_value(&value, Some(of), defaults).ok().flatten()
    };
    values.iter().filter_map(pipe).collect()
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
