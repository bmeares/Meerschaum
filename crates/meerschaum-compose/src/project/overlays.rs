//! Resolve host symlinks and merge the project’s connector and instance overrides.

use super::{ComposeError, GetOptions, Host, Map, Messages, UnresolvedRef, Value, py_type_name};
use meerschaum_core::value::apply_patch;

fn map_get_map<'a>(m: &'a Map, key: &str) -> Option<&'a Map> {
    m.get(key).and_then(Value::as_map)
}

/// Every `MRSM{a:b:c}` in a value that does not resolve on the host, with where it sits.
fn unresolved_symlinks(host: &Host, value: &Value, path: &str, out: &mut Vec<UnresolvedRef>) {
    static RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"MRSM\{([^{}]*?)\}").expect("valid regex"));
    match value {
        Value::Map(m) => {
            for (k, v) in m {
                unresolved_symlinks(host, v, &format!("{path}.{k}"), out);
            }
        }
        Value::List(l) => {
            for (i, v) in l.iter().enumerate() {
                unresolved_symlinks(host, v, &format!("{path}[{i}]"), out);
            }
        }
        Value::Str(s) => {
            for caps in RE.captures_iter(s) {
                let keys_text = &caps[1];
                // `MRSM{!...}` is a literal, not a symlink.
                if keys_text.starts_with('!') || keys_text.is_empty() {
                    continue;
                }
                let keys: Vec<&str> = keys_text.split(':').collect();
                let opts = GetOptions {
                    warn: false,
                    write_missing: false,
                    ..GetOptions::default()
                };
                let (valid, _) = host.config.get_with(&keys, opts);
                let _ = host.config.take_warnings();
                if !valid {
                    out.push(UnresolvedRef {
                        kind: "symlink",
                        name: keys_text.to_string(),
                        location: path.to_string(),
                    });
                }
            }
        }
        _ => {}
    }
}

pub(super) fn resolve_overlays(
    cc: &mut Map,
    host: &Host,
    unresolved: &mut Vec<UnresolvedRef>,
    msgs: &mut Messages,
) -> Result<(), ComposeError> {
    let compose_cf = cc.get("config").cloned().unwrap_or(Value::new_map());
    unresolved_symlinks(host, &compose_cf, "config", unresolved);
    if compose_cf.truthy() {
        let Value::Map(cf_map) = &compose_cf else {
            return Err(ComposeError::attribute(format!(
                "'{}' object has no attribute 'items'",
                py_type_name(&compose_cf)
            )));
        };
        let substituted = host
            .config
            .search_and_substitute(cf_map)
            .map_err(ComposeError::value)?;
        for w in host.config.take_warnings() {
            msgs.warn(w);
        }
        cc.insert("config".into(), Value::Map(substituted));
    } else {
        let mut connectors = Map::new();
        connectors.insert("connectors".into(), Value::new_map());
        let mut mrsm = Map::new();
        mrsm.insert("meerschaum".into(), Value::Map(connectors));
        cc.insert("config".into(), Value::Map(mrsm));
    }

    // Consolidate the connectors and resolve the `'{type:label}'` host references.
    let root_connectors = match cc.get("connectors") {
        Some(v) if v.truthy() => v.clone(),
        _ => Value::new_map(),
    };
    let nested_connectors = cc
        .get("config")
        .and_then(Value::as_map)
        .and_then(|c| map_get_map(c, "meerschaum"))
        .and_then(|m| m.get("connectors"))
        .filter(|v| v.truthy())
        .cloned()
        .unwrap_or(Value::new_map());
    let connectors_config = apply_patch(&nested_connectors, &root_connectors);

    let mut patch = Map::new();
    if let Value::Map(types) = &connectors_config {
        for (typ, labels) in types {
            patch.entry(typ.clone()).or_insert_with(Value::new_map);
            let labels = match labels {
                Value::Map(m) => m,
                other => {
                    return Err(ComposeError::attribute(format!(
                        "'{}' object has no attribute 'items'",
                        py_type_name(other)
                    )));
                }
            };
            for (label, conn_cf) in labels {
                let target = patch
                    .get_mut(typ)
                    .and_then(Value::as_map_mut)
                    .expect("inserted above");
                match conn_cf {
                    Value::Null => {
                        target.insert(label.clone(), Value::new_map());
                    }
                    Value::Str(s) => {
                        let valid = s.starts_with('{')
                            && s.ends_with('}')
                            && s.matches(':').count() == 1
                            && s.chars().count() >= 3;
                        if !valid {
                            msgs.warn(format!("Invalid config for connector '{typ}:{label}': {s}"));
                            target.insert(label.clone(), Value::new_map());
                            continue;
                        }
                        let (host_typ, host_label) = s.split_once(':').expect("one colon");
                        let host_typ = host_typ.trim_start_matches('{');
                        let host_label = host_label.trim_end_matches('}');
                        let host_cf = host
                            .get_config(&["meerschaum", "connectors", host_typ, host_label], msgs)
                            .unwrap_or(Value::Null);
                        if host_cf.is_null() {
                            unresolved.push(UnresolvedRef {
                                kind: "connector",
                                name: format!("{host_typ}:{host_label}"),
                                location: format!("config.meerschaum.connectors.{typ}.{label}"),
                            });
                        }
                        target.insert(label.clone(), host_cf);
                    }
                    _ => {}
                }
            }
        }
    }
    let connectors_config = apply_patch(&connectors_config, &Value::Map(patch));
    if connectors_config.truthy() {
        let config = cc
            .entry("config".to_string())
            .or_insert_with(Value::new_map);
        if let Value::Map(config) = config {
            let mrsm = config
                .entry("meerschaum".to_string())
                .or_insert_with(Value::new_map);
            if let Value::Map(mrsm) = mrsm {
                mrsm.insert("connectors".into(), connectors_config.clone());
            }
        }
        cc.insert("connectors".into(), connectors_config);
    }

    // PARITY: the root `instance:` key is copied to `config.instance` (not
    // `config.meerschaum.instance`), so it does not change the pipes' default instance.
    let root_instance = cc.get("instance").filter(|v| !v.is_null()).cloned();
    let nested_instance = cc
        .get("config")
        .and_then(Value::as_map)
        .and_then(|c| c.get("instance"))
        .filter(|v| !v.is_null())
        .cloned();
    if let Some(inst) = root_instance {
        if let Some(Value::Map(config)) = cc.get_mut("config") {
            config.insert("instance".into(), inst);
        }
    } else if let Some(inst) = nested_instance {
        cc.insert("instance".into(), inst);
    }

    Ok(())
}
