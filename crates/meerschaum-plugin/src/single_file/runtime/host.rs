//! Host calls that are not about one Pipe. Each works during a plugin call (fetch, sync, hooks,
//! actions, routes, pages, MCP entries), on the calling thread.

use super::{
    Bound, HOST, Pipe, Result, SuccessTuple, UNAVAILABLE, base64, error, host_call, host_rows,
    host_tuple,
};
use serde_json::{Value, json};
use std::{borrow::Cow, marker::PhantomData};

fn call(method: &str, args: Value) -> Result<Value> {
    host_call(None, method, None, args, None, &format!("host::{method}()"))
}

/// Any Pipe, by its keys, with its registered parameters (`mrsm.Pipe(...)`): `instance_keys`
/// `None` is the request's instance (the Pipe being synced, else the default instance). The
/// view has every [`Pipe`] operation.
pub fn pipe(
    connector_keys: &str,
    metric_key: &str,
    location_key: Option<&str>,
    instance_keys: Option<&str>,
) -> Result<Pipe<'static>> {
    let metadata = call(
        "pipe",
        json!({"connector_keys": connector_keys, "metric_key": metric_key,
            "location_key": location_key, "instance_keys": instance_keys}),
    )?;
    if !metadata.is_object() {
        return Err(error("the host returned no Pipe"));
    }
    Ok(Pipe {
        metadata: Cow::Owned(metadata),
        own: false,
        generation: HOST.with(|h| h.get().map(|h| h.generation)),
        _thread: PhantomData,
    })
}

/// Run a query on a SQL connector (`"sql:main"`, or `pipe.instance_keys()` for a Pipe's
/// instance) and return its rows as JSON objects.
pub fn read_sql(connector_keys: &str, query: &str) -> Result<Vec<Value>> {
    host_rows(call(
        "read_sql",
        json!({"connector_keys": connector_keys, "query": query}),
    )?)
}

/// Run a parameterized query (`:name` binds) on a SQL connector and return its rows as JSON
/// objects.
pub fn read_sql_with(connector_keys: &str, query: &str, params: &Value) -> Result<Vec<Value>> {
    host_rows(call(
        "read_sql_with",
        json!({"connector_keys": connector_keys, "query": query, "params": params}),
    )?)
}

/// Execute a statement on a SQL connector (no rows back).
pub fn exec_sql(connector_keys: &str, query: &str) -> Result<SuccessTuple> {
    host_tuple(call(
        "exec_sql",
        json!({"connector_keys": connector_keys, "query": query}),
    )?)
}

/// Execute a parameterized statement (`:name` binds) on a SQL connector (no rows back).
pub fn exec_sql_with(connector_keys: &str, query: &str, params: &Value) -> Result<SuccessTuple> {
    host_tuple(call(
        "exec_sql_with",
        json!({"connector_keys": connector_keys, "query": query, "params": params}),
    )?)
}

/// Run `f` inside a host-managed SQL transaction on `connector_keys`, optionally holding a
/// transaction-scoped advisory lock for `lock_key`.
pub fn transaction<T, F>(connector_keys: &str, lock_key: Option<&str>, f: F) -> Result<T>
where
    F: FnOnce(&Transaction) -> Result<T>,
{
    let generation = HOST
        .with(|h| h.get().map(|h| h.generation))
        .ok_or_else(|| error(UNAVAILABLE))?;
    let value = host_call(
        Some(generation),
        "tx_begin",
        None,
        json!({"connector_keys": connector_keys, "lock_key": lock_key}),
        None,
        "host::transaction()",
    )?;
    let tx_id = value["tx_id"]
        .as_u64()
        .ok_or_else(|| error("host returned no transaction id"))?;
    let tx = Transaction {
        tx_id,
        generation,
        finished: std::cell::Cell::new(false),
        _thread: PhantomData,
    };
    match f(&tx) {
        Ok(out) => {
            tx.commit()?;
            Ok(out)
        }
        Err(err) => {
            tx.rollback();
            Err(err)
        }
    }
}

/// The resolved Meerschaum root directory (`MRSM_ROOT_DIR`) of the current call.
pub fn root_dir() -> Result<std::path::PathBuf> {
    call("root_dir", json!({}))?
        .as_str()
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from)
        .ok_or_else(|| error("host returned no root_dir"))
}

include!("../shared/sql_params.rs");

/// Encode binary data as a typed `bytes` SQL parameter.
pub fn sql_bytes(bytes: &[u8]) -> Value {
    json!({"$mrsm_sql": "bytes", "value": base64::encode(bytes)})
}

pub use super::Transaction;
/// This plugin's configuration (`plugins:<name>` in the Meerschaum config, the section
/// Python's `get_plugin_config()` reads), or `null` when it has none.
pub fn plugin_config() -> Result<Value> {
    call("plugin_config", json!({}))
}

/// Replace this plugin's configuration (Python's `write_plugin_config()`).
pub fn write_plugin_config(config: &Value) -> Result<SuccessTuple> {
    host_tuple(call("write_plugin_config", json!({"config": config}))?)
}

/// The Meerschaum config value at `keys` (`get_config(*keys)`), or `null`.
pub fn config(keys: &[&str]) -> Result<Value> {
    call("config", json!({"keys": keys}))
}

/// A token [`mint_token`] registered. `secret` and `api_key` (the `Authorization: Bearer`
/// value) are shown here only, once: the instance keeps a hash of the secret. `Debug` leaves
/// both out.
#[derive(Clone, PartialEq, Eq)]
pub struct MintedToken {
    /// The token's id (a UUID), what [`revoke_token`] takes.
    pub id: String,
    pub label: String,
    pub scopes: Vec<String>,
    /// When it expires (ISO-8601, UTC), `None` never.
    pub expiration: Option<String>,
    /// The secret of `client_credentials` logins (`client_id` is the id).
    pub secret: String,
    /// `mrsm-key:...`, sent as `Authorization: Bearer <api_key>`.
    pub api_key: String,
}

impl std::fmt::Debug for MintedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MintedToken")
            .field("id", &self.id)
            .field("label", &self.label)
            .field("scopes", &self.scopes)
            .field("expiration", &self.expiration)
            .finish_non_exhaustive()
    }
}

impl MintedToken {
    fn from_json(value: &Value) -> Result<Self> {
        let text = |key: &str| {
            value[key]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| error(format!("invalid minted token: no `{key}`")))
        };
        Ok(Self {
            id: text("id")?,
            label: text("label")?,
            scopes: value["scopes"]
                .as_array()
                .map(|s| {
                    s.iter()
                        .filter_map(|s| s.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
            expiration: value["expiration"].as_str().map(str::to_owned),
            secret: text("secret")?,
            api_key: text("api_key")?,
        })
    }
    /// The token as JSON (`id`, `label`, `scopes`, `expiration`, `secret`, `api_key`), to
    /// return to whoever provisions the device.
    pub fn to_json(&self) -> Value {
        json!({"id": self.id, "label": self.label, "scopes": self.scopes,
            "expiration": self.expiration, "secret": self.secret, "api_key": self.api_key})
    }
}

/// Mint an API token labeled `label` (a device's id, say) with `scopes`, owned by the
/// caller's user, during an API request (a route, console page or MCP entry). `scopes` are
/// custom scopes this plugin's own routes and MCP entries declare, never `*` or a core scope,
/// and the caller must hold each. `expiration`: an ISO timestamp (`Bound::from("...")`) or
/// Unix seconds (`Bound::Int`); `None` never expires. The secret and API key are in the
/// result only: hand them to the device now.
pub fn mint_token(label: &str, scopes: &[&str], expiration: Option<Bound>) -> Result<MintedToken> {
    let expiration = match expiration {
        None => Value::Null,
        Some(Bound::Int(seconds)) => json!(seconds),
        Some(Bound::Datetime(text)) => json!(text),
    };
    MintedToken::from_json(&call(
        "mint_token",
        json!({"label": label, "scopes": scopes, "expiration": expiration}),
    )?)
}

/// Revoke (delete) the token `id` during an API request: a token of the caller's user that
/// carries nothing but this plugin's own scopes (a device's previous token, when it rotates).
/// Any other id is refused alike, whether it exists or not. The next request with the token
/// is refused.
pub fn revoke_token(id: &str) -> Result<SuccessTuple> {
    host_tuple(call("revoke_token", json!({"id": id}))?)
}

/// Whether the API server serving this request has begun to drain (it is shutting down): a
/// handler holding a long poll returns then instead of running into the shutdown's grace
/// period. `false` outside an API request. Cheap enough to check in a polling loop.
pub fn draining() -> Result<bool> {
    Ok(call("draining", json!({}))?.as_bool().unwrap_or(false))
}

/// Whether host calls can run here (inside a plugin call that has a host).
pub fn available() -> bool {
    HOST.with(|h| h.get().is_some())
}
