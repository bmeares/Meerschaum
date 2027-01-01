//! Embedded in generated single-file crates. Depends only on Serde and serde_json, never the host SDK.
use crate::abi::*;
use crate::rows_abi::RowsHostV1;
use serde_json::{Value, json};
use std::{marker::PhantomData, rc::Rc};

pub mod api;
pub(crate) mod base64;
mod bound;
pub mod executor;
// The crate's own unit tests compile this runtime without the generated crate's ABI aliases.
#[cfg(not(test))]
mod export;
pub mod host;
pub mod mcp;
pub mod page;
mod pipe;
mod request;
pub mod sdk;
mod streams;
pub mod subscribe;
mod values;

pub use bound::Bound;
use bound::bound;
#[cfg(not(test))]
pub use export::Export;
pub use pipe::{Pipe, Query};
pub use request::{Connector, Reply, Request};
pub use values::{Frame, SuccessTuple};

include!("runtime_tx.rs");

#[derive(Debug)]
pub enum Error {
    Message(String),
    Unsupported(String),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(s) | Self::Unsupported(s) => f.write_str(s),
        }
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;
fn error(e: impl std::fmt::Display) -> Error {
    Error::Message(e.to_string())
}

pub trait Plugin: Default {
    const NAME: &'static str;
    const VERSION: &'static str;
    fn manifest(&self) -> Value;
    fn call(&self, request: &Request, data: Option<Frame>) -> Result<Reply> {
        match request.method.as_str() {
            "fetch" => self.fetch(request).map(Reply::data),
            "sync" | "sync_pipe" => self.sync(request, data).map(Reply::json),
            _ => Err(Error::Unsupported(request.method.clone())),
        }
    }
    fn fetch(&self, _: &Request) -> Result<Option<Frame>> {
        Err(Error::Unsupported("fetch is not implemented".into()))
    }
    fn sync(&self, _: &Request, _: Option<Frame>) -> Result<Value> {
        Err(Error::Unsupported("sync is not implemented".into()))
    }
}

#[derive(Clone, Copy)]
struct ActiveHost {
    table: RowsHostV1,
    generation: u64,
}
thread_local! {
    static HOST: std::cell::Cell<Option<ActiveHost>> = const { std::cell::Cell::new(None) };
    static GENERATION: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
struct Scope(Option<ActiveHost>);
impl Drop for Scope {
    fn drop(&mut self) {
        HOST.with(|h| h.set(self.0));
    }
}
/// Why a host call cannot run here.
const UNAVAILABLE: &str = "Meerschaum host calls are unavailable here: they work only while \
    Meerschaum is calling this plugin (fetch, sync, hooks, actions, routes, pages and MCP \
    entries), on the calling thread";
/// Send one host call (`{"method", "data", "pipe", "args"}`); `generation` is the invocation a
/// [`Pipe`] view belongs to (`None`: the current one).
fn host_call(
    generation: Option<u64>,
    method: &str,
    pipe: Option<&Value>,
    args: Value,
    data: Option<Frame>,
    name: &str,
) -> Result<Value> {
    let host = HOST
        .with(|h| h.get())
        .filter(|h| generation.is_none_or(|g| g == h.generation))
        .ok_or_else(|| error(UNAVAILABLE))?
        .table;
    let bytes = serde_json::to_vec(
        &json!({"method": method, "data": data.map(Frame::into_rows),
        "pipe": pipe, "args": args}),
    )
    .map_err(error)?;
    // SAFETY: thread-bound scope pins callback context; borrowed bytes live through the call.
    let result = unsafe { (host.invoke)(host.context, Bytes::borrowed(&bytes)) };
    // SAFETY: the host owns and releases this allocation exactly once.
    unsafe { decode(host.free_bytes, result) }.map_err(|e| match e {
        Error::Unsupported(_) => Error::Unsupported(format!(
            "This Meerschaum cannot run `{name}` for plugins: upgrade Meerschaum to {} or later.",
            minimum_version(method)
        )),
        other => other,
    })
}
/// The first Meerschaum whose hosts answer `method` (for the upgrade message of an older host).
fn minimum_version(method: &str) -> &'static str {
    match method {
        "tx_sync_pipe" | "tx_get_pipe_data" => "5.2.0",
        "get_pipe_id" | "is_registered" | "read_sql_with" | "exec_sql_with" | "root_dir"
        | "tx_begin" | "tx_read_sql" | "tx_exec_sql" | "tx_commit" | "tx_rollback" => "5.1.0",
        "mint_token" | "revoke_token" | "draining" => "5.0.0rc34",
        _ => "5.0.0rc15",
    }
}
fn host_tuple(value: Value) -> Result<SuccessTuple> {
    serde_json::from_value(value).map_err(|e| error(format!("invalid host success tuple: {e}")))
}
/// Rows from a host call (`null`: none).
fn host_rows(value: Value) -> Result<Vec<Value>> {
    match value {
        Value::Null => Ok(Vec::new()),
        rows => serde_json::from_value(rows).map_err(error),
    }
}

unsafe fn decode(free: unsafe extern "C" fn(OwnedBytes), result: CallResult) -> Result<Value> {
    if result.payload.len != 0 && result.payload.ptr.is_null() {
        return Err(error("null host result"));
    }
    let bytes = if result.payload.len == 0 {
        Vec::new()
    } else {
        // SAFETY: host guarantees readable bytes until free.
        unsafe { std::slice::from_raw_parts(result.payload.ptr, result.payload.len) }.to_vec()
    };
    // SAFETY: the caller passes the `free_bytes` of the host that produced `result`, and the
    // payload is returned to it exactly once, after the copy above.
    unsafe {
        free(result.payload);
    }
    match result.status {
        0 => serde_json::from_slice(&bytes).map_err(error),
        3 => Err(Error::Unsupported(
            String::from_utf8_lossy(&bytes).into_owned(),
        )),
        _ => Err(error(String::from_utf8_lossy(&bytes))),
    }
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect()
}
