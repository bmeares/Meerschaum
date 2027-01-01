//! Acquire, release and inspect engine pipe leases for authorized callers.

use super::{
    READ_SCOPES, authority, backend, body_as, check_editable, engine_access, runtime, store_error,
};
use crate::access::Access;
use crate::backends::EngineStoreError;
use crate::envelope;
use crate::error::{ApiError, ApiResult};
use crate::routes::Ctx;
use axum::body::Body;
use meerschaum_connector_api::models::LeaseRequest;
use serde_json::{Map as JsonMap, Value as Json};
use std::time::Duration;

/// A lease the store could not acquire or release: an error (`500`, logged), never the `409` of
/// another holder, which a client waits out as contention.
fn lease_error(action: &str, pipe_ref: &str, e: EngineStoreError) -> ApiError {
    match e {
        EngineStoreError::Unavailable => ApiError::new(501, e.to_string()),
        EngineStoreError::Failed(m) => {
            ApiError::exception(&format!("Failed to {action} the lease on '{pipe_ref}'"), m)
        }
    }
}

/// A lease answer: `200` when done, `409` when the holder does not (or may not) hold it.
fn lease_response(ok: bool, done: String, refused: String) -> ApiResult {
    if ok {
        Ok(envelope::ok(done, JsonMap::new()))
    } else {
        Err(ApiError::new(409, refused))
    }
}

pub(super) async fn acquire_lease(ctx: Ctx, body: Body) -> ApiResult {
    let runtime = runtime::capture(&ctx).await?;
    let (caller, req): (Access, LeaseRequest) = body_as(&ctx, body).await?;
    check_editable(&ctx, &caller, vec![req.pipe_ref.clone()]).await?;
    let proof = authority::Proof::refs([req.pipe_ref.clone()]);
    let (reference, holder) = runtime::lease(&ctx, &caller, runtime.as_ref(), &req).await?;
    let ok = authority::run(
        &ctx,
        &caller,
        proof,
        backend(&ctx, &caller)?.acquire_lease(
            &reference,
            &holder,
            Duration::from_millis(req.ttl_ms),
        ),
    )
    .await?
    .map_err(|e| lease_error("acquire", &req.pipe_ref, e))?;
    if runtime.is_some() {
        tracing::debug!(target: "meerschaum_server::engine_runtime", ok, "Completed native lease acquisition");
    }
    lease_response(
        ok,
        format!("Acquired the lease on '{}'.", req.pipe_ref),
        format!(
            "Could not acquire the lease on '{}': another process holds it.",
            req.pipe_ref
        ),
    )
}

pub(super) async fn release_lease(ctx: Ctx, body: Body) -> ApiResult {
    let runtime = runtime::capture(&ctx).await?;
    let (caller, req): (Access, LeaseRequest) = body_as(&ctx, body).await?;
    check_editable(&ctx, &caller, vec![req.pipe_ref.clone()]).await?;
    let (reference, holder) = runtime::lease(&ctx, &caller, runtime.as_ref(), &req).await?;
    let ok = authority::run(
        &ctx,
        &caller,
        authority::Proof::refs([req.pipe_ref.clone()]),
        backend(&ctx, &caller)?.release_lease(&reference, &holder),
    )
    .await?
    .map_err(|e| lease_error("release", &req.pipe_ref, e))?;
    lease_response(
        ok,
        format!("Released the lease on '{}'.", req.pipe_ref),
        format!(
            "Could not release the lease on '{}': '{}' does not hold it.",
            req.pipe_ref, req.holder
        ),
    )
}

pub(super) async fn check_lease(ctx: Ctx) -> ApiResult {
    let caller = engine_access(&ctx, READ_SCOPES).await?;
    let selected = ctx.selected_engine(&caller)?;
    if !selected.unrestricted(&caller) {
        return Err(ApiError::new(
            403,
            "Inspecting pipe leases requires unrestricted instance access.",
        ));
    }
    let Some(pipe_ref) = ctx.query.get("pipe_ref").filter(|s| !s.is_empty()) else {
        return Err(ApiError::new(
            400,
            "Missing required query parameter 'pipe_ref'.",
        ));
    };
    let holder = ctx.query.get("holder").filter(|s| !s.is_empty());
    let live = selected
        .backend()
        .has_live_lease(pipe_ref, holder)
        .await
        .map_err(|e| match e {
            crate::backends::EngineStoreError::Unavailable => {
                ApiError::new(501, "Lease inspection is unavailable on this instance.")
            }
            crate::backends::EngineStoreError::Failed(msg)
                if msg.starts_with("Invalid pipe_ref") =>
            {
                ApiError::new(400, msg)
            }
            other => store_error(other),
        })?;
    selected
        .finish_read_headers(&ctx.state, &ctx.headers, &caller, READ_SCOPES)
        .await?;
    let mut fields = JsonMap::new();
    fields.insert("live".into(), Json::Bool(live));
    Ok(envelope::ok(
        if live {
            "Lease is active."
        } else {
            "No active lease."
        },
        fields,
    ))
}
