//! Prompt for a connector and validate and save its attributes.

use super::{
    ActionError, ActionResult, ArgsMap, Ask, Map, PyObj, Runtime, SuccessTuple, Value, ask, choose,
    clear_screen_if_enabled, flag, info, interrupted, is_interrupt, is_secret_attribute, pprint,
    static_config, warn, yes_no,
};

/// What the connector wizard produced.
pub enum Wizard {
    /// `return_keys=True`: the new connector's `(type, label)`.
    Keys(String, String),
    /// A final tuple (aborted, or success without `return_keys`).
    Done(SuccessTuple),
}

/// The attribute names the wizard asks about for a connector type (`CONNECTOR_ATTRIBUTES`, else
/// the class's `REQUIRED_ATTRIBUTES` / `OPTIONAL_ATTRIBUTES` / `DEFAULT_ATTRIBUTES`).
struct TypeAttributes {
    required: Vec<String>,
    optional: Vec<String>,
    default: Vec<(String, Value)>,
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn type_attributes(rt: &mut Runtime<'_>, typ: &str) -> TypeAttributes {
    match typ {
        "api" => TypeAttributes {
            required: strings(&["host"]),
            optional: strings(&[
                "port",
                "username",
                "password",
                "client_id",
                "client_secret",
                "api_key",
            ]),
            default: vec![("protocol".into(), Value::Str("http".into()))],
        },
        "valkey" => TypeAttributes {
            required: strings(&["host"]),
            optional: strings(&["port", "username", "password", "db", "socket_timeout"]),
            default: vec![
                ("username".into(), Value::Str("default".into())),
                ("port".into(), Value::Int(6379)),
                ("db".into(), Value::Int(0)),
                ("socket_timeout".into(), Value::Int(300)),
            ],
        },
        _ => {
            let custom = crate::python::manifest(rt)
                .ok()
                .and_then(|m| m.connector_type(typ).cloned());
            match custom {
                Some(c) => TypeAttributes {
                    required: c.required_attributes,
                    optional: c.optional_attributes,
                    default: Vec::new(),
                },
                None => TypeAttributes {
                    required: Vec::new(),
                    optional: Vec::new(),
                    default: Vec::new(),
                },
            }
        }
    }
}

/// `is_int(val)` then `int(val)`.
fn int_or_str(val: String) -> Value {
    match val.trim().parse::<i64>() {
        Ok(i) => Value::Int(i),
        Err(_) => Value::Str(val),
    }
}

/// The connector types that can be defined (`sorted(k for k in connectors if k != 'plugin')`).
pub(in crate::native) fn connector_types(rt: &mut Runtime<'_>) -> Vec<String> {
    let mut types: Vec<String> = vec![
        "api".into(),
        "sql".into(),
        "systemd".into(),
        "valkey".into(),
    ];
    if let Ok(manifest) = crate::python::manifest(rt) {
        for t in manifest.connector_types.keys() {
            if t != "plugin" && !types.contains(t) {
                types.push(t.clone());
            }
        }
    }
    types.sort();
    types
}

/// `_bootstrap_connectors(action, ..., return_keys=False)`.
pub fn bootstrap_connectors_wizard(
    args: &ArgsMap,
    rt: &mut Runtime<'_>,
    return_keys: bool,
) -> Result<Wizard, ActionError> {
    let (yes, force, noask) = (flag(args, "yes"), flag(args, "force"), flag(args, "noask"));
    let debug = flag(args, "debug");
    let abort = Wizard::Done(SuccessTuple::fail("No connectors bootstrapped."));
    let types = connector_types(rt);
    let Some(Some(typ)) = interrupted(choose(
        rt,
        "Please choose a connector type.\n    See https://meerschaum.io/reference/connectors for documentation on connectors.\n",
        &types,
        Some("sql"),
        true,
    ))?
    else {
        return Ok(abort);
    };
    clear_screen_if_enabled(rt, debug);
    let existing: Map = rt
        .config()
        .get(&["meerschaum", "connectors", &typ])
        .map(|v| v.to_map())
        .unwrap_or_default();
    let label = loop {
        let Some(label) = interrupted(ask(
            rt,
            &format!("New label for '{typ}' connector:"),
            &Ask::new(),
        ))?
        else {
            return Ok(abort);
        };
        if existing.contains_key(&label) {
            warn(rt, &format!("Connector '{typ}:{label}' already exists."));
            let overwrite = yes_no(
                rt,
                &format!("Do you want to overwrite connector '{typ}:{label}'?"),
                "n",
                yes,
                noask,
            )?;
            if !overwrite && !force {
                return Ok(Wizard::Done(SuccessTuple::fail(
                    "No changes made to connector configuration.",
                )));
            }
            break label;
        } else if label.is_empty() {
            warn(rt, "Please enter a label.");
        } else {
            break label;
        }
    };

    let mut new_attributes = Map::new();
    let (required, optional, defaults): (Vec<String>, Vec<String>, Vec<(String, Value)>) =
        if typ == "sql" {
            let flavors: Vec<String> = {
                let mut f: Vec<String> = static_config()
                    .sql
                    .create_engine_flavors
                    .keys()
                    .cloned()
                    .collect();
                f.sort();
                f
            };
            let default_flavor = flavors
                .iter()
                .any(|f| f == "postgresql")
                .then_some("postgresql");
            let Some(Some(flavor)) = interrupted(choose(
                rt,
                &format!("Flavor for connector '{typ}:{label}':"),
                &flavors,
                default_flavor,
                true,
            ))?
            else {
                return Ok(abort);
            };
            new_attributes.insert("flavor".into(), Value::Str(flavor.clone()));
            let spec = &static_config().sql.create_engine_flavors[&flavor];
            let mut required: Vec<String> = match &spec.requirements {
                Value::List(items) => items.iter().map(Value::py_str).collect(),
                _ => Vec::new(),
            };
            required.sort();
            let defaults: Vec<(String, Value)> = spec
                .defaults
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            (required, Vec::new(), defaults)
        } else {
            let attrs = type_attributes(rt, &typ);
            let mut required = attrs.required;
            let mut optional = attrs.optional;
            required.sort();
            optional.sort();
            (required, optional, attrs.default)
        };
    info(
        rt,
        &format!(
            "Please answer the following questions to configure the new connector '{typ}:{label}'.\nPress [Ctrl + C] to skip."
        ),
    );
    for r in &required {
        let default = defaults
            .iter()
            .find(|(k, _)| k == r)
            .map(|(_, v)| v.py_str());
        let mut options = Ask::new();
        if let Some(d) = default {
            options = options.default(d);
        }
        if is_secret_attribute(r) {
            options = options.password();
        }
        let val = match ask(rt, &format!("Value for {r}:"), &options) {
            Ok(v) => v,
            Err(e) if is_interrupt(&e) => continue,
            Err(e) => return Err(e),
        };
        new_attributes.insert(r.clone(), int_or_str(val));
    }
    for o in &optional {
        let mut options = Ask::new();
        if is_secret_attribute(o) {
            options = options.password();
        }
        let val = match ask(
            rt,
            &format!("Value for {o} (optional; empty to omit):"),
            &options,
        ) {
            Ok(v) => v,
            Err(e) if is_interrupt(&e) => continue,
            Err(e) => return Err(e),
        };
        if !val.is_empty() {
            new_attributes.insert(o.clone(), Value::Str(val));
        }
    }
    for (k, v) in &defaults {
        if new_attributes.contains_key(k) {
            continue;
        }
        let mut options = Ask::new().default(v.py_str());
        if is_secret_attribute(k) {
            options = options.password();
        }
        let val = match ask(rt, &format!("Value for {k}:"), &options) {
            Ok(v) => v,
            Err(e) if is_interrupt(&e) => continue,
            Err(e) => return Err(e),
        };
        new_attributes.insert(k.clone(), int_or_str(val));
    }
    clear_screen_if_enabled(rt, debug);
    if let Err(message) =
        crate::native::connectors::validate_attributes(&typ, &label, &new_attributes)
    {
        return Ok(Wizard::Done(SuccessTuple::fail(format!(
            "Failed to bootstrap connector '{typ}:{label}' with exception:\n{message}"
        ))));
    }
    // The secrets were typed masked: they are not printed back (v4 printed them).
    let shown: Map = new_attributes
        .iter()
        .map(|(k, v)| {
            if is_secret_attribute(k) && !matches!(v, Value::Null) {
                (k.clone(), Value::Str("********".into()))
            } else {
                (k.clone(), v.clone())
            }
        })
        .collect();
    pprint(rt, &PyObj::from_value(&Value::Map(shown)), false);
    let ok = if yes {
        true
    } else {
        yes_no(
            rt,
            &format!("Are you ok with these new attributes for connector '{typ}:{label}'?"),
            "y",
            yes,
            noask,
        )?
    };
    if !ok {
        return Ok(Wizard::Done(SuccessTuple::fail(
            "No changes made to connectors configuration.",
        )));
    }
    let mut section = rt
        .config()
        .get(&["meerschaum"])
        .map(|v| v.to_map())
        .unwrap_or_default();
    let connectors = section
        .entry("connectors".to_string())
        .or_insert_with(|| Value::Map(Map::new()));
    if let Value::Map(connectors) = connectors {
        let by_type = connectors
            .entry(typ.clone())
            .or_insert_with(|| Value::Map(Map::new()));
        if let Value::Map(by_type) = by_type {
            by_type.insert(label.clone(), Value::Map(new_attributes));
        }
    }
    let mut config = Map::new();
    config.insert("meerschaum".into(), Value::Map(section));
    rt.config().write_config(Some(&config), None);
    crate::native::connectors::flush_config_warnings(rt);
    if return_keys {
        return Ok(Wizard::Keys(typ, label));
    }
    Ok(Wizard::Done(SuccessTuple::ok("Success")))
}

/// `bootstrap connectors`.
pub fn bootstrap_connectors(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    match bootstrap_connectors_wizard(args, rt, false)? {
        Wizard::Done(tup) => Ok(tup),
        Wizard::Keys(..) => Ok(SuccessTuple::ok("Success")),
    }
}
