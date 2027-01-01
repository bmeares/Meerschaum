//! Define the plugins pipe and implement plugin ownership checks and registration.

use super::read::exact_row;
use super::registry::{build_internal_pipe, str_map};
use super::sync::sync_docs;
use super::values::{Doc, core_to_kernel, kernel_to_core, map_of, user_id_value};
use crate::traits::{ConnectorResult, InstanceConnector, PluginRecord};
use meerschaum_core::{Pipe, SuccessTuple, Value};
use meerschaum_kernel::value::Value as KValue;

/// `InstanceConnector.get_plugins_pipe()` (`user_id_dtype` from the users pipe).
pub fn plugins_pipe(instance_keys: &str, user_id_dtype: &str) -> Pipe {
    build_internal_pipe(
        instance_keys,
        "plugins",
        map_of(&[
            ("target", Value::Str("mrsm_plugins".into())),
            ("temporary", Value::Bool(true)),
            ("cache", Value::Bool(true)),
            ("static", Value::Bool(true)),
            ("null_indices", Value::Bool(false)),
            (
                "columns",
                str_map(&[("primary", "plugin_name"), ("user_id", "user_id")]),
            ),
            (
                "dtypes",
                str_map(&[
                    ("plugin_name", "string"),
                    ("user_id", user_id_dtype),
                    ("attributes", "json"),
                    ("version", "string"),
                ]),
            ),
        ]),
    )
}

/// `plugins_pipe.get_value(field, {'plugin_name': plugin.name})`.
pub async fn plugin_field<C: InstanceConnector + ?Sized>(
    conn: &C,
    plugin: &PluginRecord,
    field: &str,
) -> ConnectorResult<Option<Value>> {
    let pipe = conn.get_plugins_pipe();
    // Matched exactly, as users are (a name with a leading `_` would negate a `params` filter).
    Ok(
        exact_row(conn, &pipe, "plugin_name", &plugin.name, &[field])
            .await?
            .and_then(|d| d.get(field).filter(|v| !v.is_na()).map(kernel_to_core)),
    )
}

/// The refusal of [`InstanceConnector::register_plugin_as_owner`] (and of a lost insert race on
/// SQL): the plugin is registered to another user than `plugin.user_id`.
pub fn plugin_owner_conflict(plugin: &PluginRecord) -> SuccessTuple {
    SuccessTuple::fail(format!("Plugin '{plugin}' was registered by another user."))
}

/// Whether two plugin owners (`user_id` values, `None` / `Null` for no owner) are the same user.
/// Compared by their text, since instances return integers or strings.
pub fn same_plugin_owner(a: Option<&Value>, b: Option<&Value>) -> bool {
    let text = |v: Option<&Value>| {
        v.filter(|v| !v.is_null())
            .map(meerschaum_core::pyfmt::py_str)
    };
    text(a) == text(b)
}

/// `InstanceConnector.register_plugin()`.
pub async fn default_register_plugin<C: InstanceConnector + ?Sized>(
    conn: &C,
    plugin: &PluginRecord,
) -> SuccessTuple {
    match conn.get_plugin_user_id(plugin).await {
        Ok(Some(user_id)) => {
            let username = conn
                .get_username(&user_id)
                .await
                .ok()
                .flatten()
                .map(|v| meerschaum_core::pyfmt::py_str(&v))
                .unwrap_or_else(|| "None".into());
            return SuccessTuple::fail(format!("{plugin} is already registered to '{username}'."));
        }
        Ok(None) => {}
        Err(e) => return SuccessTuple::fail(e.to_string()),
    }
    let pipe = conn.get_plugins_pipe();
    let doc: Doc = [
        ("plugin_name".to_string(), KValue::Str(plugin.name.clone())),
        (
            "version".to_string(),
            plugin
                .version
                .clone()
                .map(KValue::Str)
                .unwrap_or(KValue::Null),
        ),
        (
            "attributes".to_string(),
            core_to_kernel(&Value::Map(plugin.attributes.clone())),
        ),
        (
            "user_id".to_string(),
            plugin
                .user_id
                .as_ref()
                .map(user_id_value)
                .unwrap_or(KValue::Null),
        ),
    ]
    .into_iter()
    .collect();
    let res = sync_docs(conn, &pipe, vec![doc], false).await;
    if !res.success {
        return SuccessTuple::fail(format!("Failed to register {plugin}:\n{}", res.message));
    }
    SuccessTuple::success()
}
