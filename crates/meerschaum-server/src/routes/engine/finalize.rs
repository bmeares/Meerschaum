//! Verify a run has detached before allowing the server to finalize its history.

use super::{authority, body_as, store_error};
use crate::access::Access;
use crate::envelope;
use crate::error::{ApiError, ApiResult};
use crate::routes::Ctx;
use axum::body::Body;
use axum::extract::Path;
use serde_json::{Map as JsonMap, Value as Json};

/// Maximum byte length accepted for a caller-supplied detached-run finalization message.
const MAX_FINALIZE_MESSAGE_BYTES: usize = 4096;
/// Minimum idle window (seconds) before a non-local run with no live leases may be finalized
/// directly via `POST /engine/runs/{run_id}/finalize`.
const FINALIZE_STALE_AFTER_SECS: i64 = 600;

#[derive(serde::Deserialize)]
struct FinalizeRunRequest {
    finished: chrono::DateTime<chrono::Utc>,
    message: String,
}

async fn verify_run_detached_on_server(
    store: &dyn crate::backends::EngineBackend,
    logical_instance: &str,
    run_id: &str,
) -> Result<(), ApiError> {
    use meerschaum_core::holder::{HolderProcess, PidStatus, holder_process, local_pid_status};

    let rows = store
        .get_runs(&crate::backends::RunsFilter {
            run_id: Some(run_id.to_string()),
            limit: Some(1),
            ..Default::default()
        })
        .await
        .map_err(store_error)?;
    let Some(header) = rows.iter().find(|r| r.pipe_ref.is_none()) else {
        return Ok(());
    };
    if header.finished.is_some() {
        return Ok(());
    }
    let holder = header
        .extra
        .get("holder")
        .and_then(meerschaum_core::Value::as_str)
        .unwrap_or("");
    if let HolderProcess::Local(pid) = holder_process(holder) {
        match local_pid_status(pid) {
            PidStatus::Alive => {
                return Err(ApiError::new(
                    409,
                    format!(
                        "Refused to finalize live run '{run_id}': owner process {pid} is still running."
                    ),
                ));
            }
            PidStatus::Dead => return Ok(()),
            PidStatus::Unknown => {}
        }
    }
    let admit_ref = format!("{logical_instance}|mrsm|engine_run_admission|{run_id}");
    match store.has_live_lease(&admit_ref, None).await {
        Ok(true) => {
            return Err(ApiError::new(
                409,
                format!(
                    "Refused to finalize live run '{run_id}': run admission lease is still active."
                ),
            ));
        }
        Ok(false) => {}
        Err(crate::backends::EngineStoreError::Unavailable) => {
            return Err(ApiError::new(
                409,
                format!(
                    "Refused to finalize run '{run_id}': lease inspection is unavailable for non-local holder '{holder}'."
                ),
            ));
        }
        Err(other) => return Err(store_error(other)),
    }
    let lease_holder = (!holder.is_empty()).then_some(holder);
    for node in rows.iter().filter(|r| r.pipe_ref.is_some()) {
        if let Some(pref) = node.pipe_ref.as_deref()
            && store
                .has_live_lease(pref, lease_holder)
                .await
                .map_err(store_error)?
        {
            return Err(ApiError::new(
                409,
                format!(
                    "Refused to finalize live run '{run_id}': pipe lease on '{pref}' is still active."
                ),
            ));
        }
    }
    let mut latest = header.started;
    for node in rows.iter().filter(|r| r.pipe_ref.is_some()) {
        if node.started > latest {
            latest = node.started;
        }
        if let Some(f) = node.finished
            && f > latest
        {
            latest = f;
        }
    }
    if let Ok(events) = store.run_events(run_id, None, None).await
        && let Some(ts) = events.into_iter().map(|e| e.ts).max()
        && ts > latest
    {
        latest = ts;
    }
    let idle = (chrono::Utc::now() - latest).num_seconds().max(0);
    if idle < FINALIZE_STALE_AFTER_SECS {
        return Err(ApiError::new(
            409,
            format!(
                "Refused to finalize run '{run_id}': holder '{holder}' had activity {idle}s ago (below stale threshold {FINALIZE_STALE_AFTER_SECS}s)."
            ),
        ));
    }
    Ok(())
}

pub(super) async fn finalize_run(ctx: Ctx, Path(run_id): Path<String>, body: Body) -> ApiResult {
    let (caller, req): (Access, FinalizeRunRequest) = body_as(&ctx, body).await?;
    let selected = ctx.selected_engine(&caller)?;
    if !selected.unrestricted(&caller) {
        return Err(ApiError::new(
            403,
            "Finalizing detached engine runs requires unrestricted instance access.",
        ));
    }
    if !crate::engine_stream::valid_run_id(&run_id) {
        return Err(ApiError::new(400, format!("Invalid run_id '{run_id}'.")));
    }
    let message = req.message.trim();
    if message.is_empty() || message.len() > MAX_FINALIZE_MESSAGE_BYTES {
        return Err(ApiError::new(
            400,
            format!("`message` must be non-empty and at most {MAX_FINALIZE_MESSAGE_BYTES} bytes."),
        ));
    }
    let store = selected.backend();
    verify_run_detached_on_server(store.as_ref(), selected.logical(), &run_id).await?;
    let conn = selected.connector();
    let handled = authority::run(
        &ctx,
        &caller,
        authority::Proof::refs(std::iter::empty::<String>()).runs([run_id.clone()]),
        conn.finalize_detached_engine_run(&conn.connector_keys(), &run_id, req.finished, message),
    )
    .await?
    .map_err(|e| ApiError::new(500, e.to_string()))?;
    let mut fields = JsonMap::new();
    match handled {
        Some((updated, nodes_updated)) => {
            fields.insert("handled".into(), Json::Bool(true));
            fields.insert("updated".into(), Json::Bool(updated));
            fields.insert("nodes_updated".into(), Json::from(nodes_updated as u64));
            Ok(envelope::ok(
                if updated {
                    format!("Finalized detached run '{run_id}'.")
                } else {
                    format!("Run '{run_id}' was already finished or not found.")
                },
                fields,
            ))
        }
        None => {
            fields.insert("handled".into(), Json::Bool(false));
            fields.insert("updated".into(), Json::Bool(false));
            fields.insert("nodes_updated".into(), Json::from(0u64));
            Ok(envelope::ok(
                "Instance does not support direct detached-run finalization.",
                fields,
            ))
        }
    }
}
