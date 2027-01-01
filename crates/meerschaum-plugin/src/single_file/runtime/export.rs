//! The rows ABI export, panic boundary and ownership of guest reply buffers.

use super::{
    ActiveHost, Error, Frame, GENERATION, HOST, Plugin, Request, Result, Scope, error, streams,
};
use crate::abi::*;
use crate::rows_abi::RowsHostV1;
use serde_json::{Value, json};
use std::marker::PhantomData;

fn boundary(f: impl FnOnce() -> Result<Value>) -> CallResult {
    let (status, bytes) = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        f().and_then(|v| serde_json::to_vec(&v).map_err(error))
    })) {
        Ok(Ok(bytes)) => (0, bytes),
        Ok(Err(Error::Unsupported(s))) => (3, s.into_bytes()),
        Ok(Err(e)) => (1, e.to_string().into_bytes()),
        Err(_) => (2, b"native plugin panicked".to_vec()),
    };
    CallResult {
        status,
        payload: OwnedBytes::new(bytes),
    }
}

unsafe extern "C" fn free_bytes(bytes: OwnedBytes) {
    if !bytes.ptr.is_null() {
        // SAFETY: this library allocated the boxed byte slice, and caller returns it once.
        unsafe {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                bytes.ptr, bytes.len,
            )));
        }
    }
}

pub struct Export<P>(PhantomData<P>);
impl<P: Plugin> Export<P> {
    pub const VTABLE: MrsmPluginV1 = MrsmPluginV1 {
        abi_version: ABI_VERSION,
        struct_size: std::mem::size_of::<MrsmPluginV1>() as u32,
        describe: Self::describe,
        invoke: Self::unsupported,
        free_bytes,
    };
    unsafe extern "C" fn describe() -> CallResult {
        boundary(|| {
            Ok(
                json!({"name": P::NAME, "version": P::VERSION, "abi_version": ABI_VERSION, "manifest": P::default().manifest()}),
            )
        })
    }
    unsafe extern "C" fn unsupported(
        _: Bytes,
        _: *mut std::ffi::c_void,
        _: *mut std::ffi::c_void,
    ) -> CallResult {
        boundary(|| {
            Err(error(
                "this single-file plugin needs a host with the rows-v1 extension",
            ))
        })
    }
    pub unsafe extern "C" fn invoke(bytes: Bytes, host: *const RowsHostV1) -> CallResult {
        boundary(|| {
            if bytes.len != 0 && bytes.ptr.is_null() {
                return Err(error("null request"));
            }
            let active = if host.is_null() {
                None
            } else {
                // SAFETY: caller supplies readable permanent prefix; inspect it before the table.
                let (version, size) =
                    unsafe { (host.cast::<u32>().read(), host.cast::<u32>().add(1).read()) };
                if version != 1 || size < std::mem::size_of::<RowsHostV1>() as u32 {
                    return Err(error("incompatible rows host table"));
                }
                let generation = GENERATION.with(|g| {
                    let n = g.get().wrapping_add(1);
                    g.set(n);
                    n
                });
                Some(ActiveHost {
                    // SAFETY: the prefix above shows a complete v1 table, and the host keeps it
                    // readable through this synchronous call; `RowsHostV1` is `Copy`.
                    table: unsafe { *host },
                    generation,
                })
            };
            let _scope = Scope(HOST.with(|h| h.replace(active)));
            let envelope: Value =
                // SAFETY: non-empty `bytes` have a non-null pointer (checked above), and the host
                // keeps them alive through this synchronous call; they are parsed before it returns.
                serde_json::from_slice(unsafe { bytes.as_slice() }).map_err(error)?;
            let method = envelope["request"]["method"]
                .as_str()
                .ok_or_else(|| error("missing method"))?
                .to_owned();
            let context = envelope["request"]["context"].clone();
            let kwargs = context.get("kwargs").cloned().unwrap_or_else(|| {
                if method == "sync" || method == "sync_pipe" {
                    context.clone()
                } else {
                    json!({})
                }
            });
            let request = Request {
                method,
                connector_type: envelope["request"]["connector_type"]
                    .as_str()
                    .unwrap_or("")
                    .into(),
                label: envelope["request"]["label"].as_str().unwrap_or("").into(),
                config: envelope["request"]["config"].clone(),
                context,
                kwargs,
            };
            // Stream calls (`next_batch`, `executor.next_logs`, ...) arrive concurrently with the
            // plugin's other calls; the runtime owns their handle tables.
            if let Some(reply) = streams::dispatch(&request) {
                let reply = reply?;
                return Ok(json!({"value": reply.value, "data": reply.data.map(Frame::into_rows)}));
            }
            let plugin = P::default();
            let data = if envelope["data"].is_null() {
                None
            } else {
                Some(Frame::from_rows(
                    serde_json::from_value(envelope["data"].clone()).map_err(error)?,
                )?)
            };
            let reply = plugin.call(&request, data)?;
            Ok(json!({"value": reply.value, "data": reply.data.map(Frame::into_rows)}))
        })
    }
}
