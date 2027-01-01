//! Clear local and remote engine state after a pipe is dropped, deleted or fully cleared.

use super::engine_pipes::{REMOTE_STATE_SEPARATOR, remote_state_key};
use super::rename_aliases::{read_rename_aliases, rename_alias_key, resolve_rename_alias};
use super::values::frame_to_docs;
use crate::traits::{DataQuery, InstanceConnector};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::value::Value as KValue;

/// Forget the Syncing Engine's state for `pipe` on its instance `conn`: the ledger entries it
/// produced, the edge cursors in which it is the parent or the child, its definition hash and
/// its sync status ([`crate::sync_status`]).
/// Called when a pipe is dropped, deleted or fully cleared, so a pipe recreated under the same
/// keys starts fresh, as it does in v4 (which has no engine state). Run history is kept.
/// Engine tables that do not exist are skipped (an instance the engine never ran on pays only
/// the existence checks). Failures are reported, never raised.
pub async fn forget_engine_state<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
) -> SuccessTuple {
    if pipe.connector_keys() == "mrsm" {
        return SuccessTuple::success();
    }
    let pipe_ref = pipe.pipe_ref();
    // What this process still holds for the pipe's sync status is dropped, and the guard keeps
    // its other writes out until the stored status is cleared, so none brings it back.
    let _status_writes = crate::sync_status::forget_on(conn, &pipe_ref).await;
    let mut errors = Vec::new();
    for (metric, column) in [
        ("engine_ledger", "pipe_ref"),
        ("engine_cursors", "parent_ref"),
        ("engine_cursors", "child_ref"),
        ("engine_state", "pipe_ref"),
        ("engine_sync_status", "pipe_ref"),
        ("engine_sync_corrections", "pipe_ref"),
    ] {
        let Ok(Some(state_pipe)) = conn.engine_state_pipe(pipe.instance_keys(), metric).await
        else {
            continue;
        };
        if !conn.pipe_exists(&state_pipe).await.unwrap_or(false) {
            continue;
        }
        let mut params = Map::new();
        params.insert(column.into(), Value::Str(pipe_ref.clone()));
        let query = DataQuery {
            params: Some(params),
            ..Default::default()
        };
        let res = conn.clear_pipe(&state_pipe, &query).await;
        if !res.success {
            errors.push(format!("{metric} ({column}): {}", res.message));
        }
    }
    // Remove any rename aliases targeting this forgotten pipe so a later Pipe created with a
    // recycled `pipe_id` at the same keys cannot inherit the deleted Pipe's pre-rename history.
    if let Ok(Some(state_pipe)) = conn
        .engine_state_pipe(pipe.instance_keys(), "engine_state")
        .await
        && conn.pipe_exists(&state_pipe).await.unwrap_or(false)
    {
        let aliases = read_rename_aliases(conn, pipe.instance_keys()).await;
        let stale_keys: Vec<Value> = aliases
            .keys()
            .filter(|old_ref| {
                resolve_rename_alias(old_ref, &aliases)
                    .is_some_and(|(target, _)| target == pipe_ref)
            })
            .map(|old_ref| Value::Str(rename_alias_key(old_ref)))
            .collect();
        if !stale_keys.is_empty() {
            let mut params = Map::new();
            params.insert("pipe_ref".into(), Value::List(stale_keys));
            let res = conn
                .clear_pipe(
                    &state_pipe,
                    &DataQuery {
                        params: Some(params),
                        ..Default::default()
                    },
                )
                .await;
            if !res.success {
                errors.push(format!("engine_state (aliases): {}", res.message));
            }
        }
    }
    if errors.is_empty() {
        SuccessTuple::success()
    } else {
        SuccessTuple::fail(format!(
            "Could not forget the engine state of {pipe}:\n{}",
            errors.join("\n")
        ))
    }
}

/// After a successful drop, delete or full clear, forget the pipe's Syncing Engine state
/// (ledger, cursors, definition hash, sync status; [`forget_engine_state`]) — and, when a
/// cross-instance `provider` is given, any remote engine state written onto other instances
/// ([`forget_remote_engine_state`]) — so a pipe recreated under the same keys starts fresh, as in
/// v4. Best effort: `res` is returned unchanged.
pub async fn forget_engine_state_after<C: InstanceConnector + ?Sized>(
    conn: &C,
    provider: Option<&dyn crate::template::InstanceProvider>,
    pipe: &Pipe,
    res: SuccessTuple,
) -> SuccessTuple {
    if res.success {
        let forgotten = forget_engine_state(conn, pipe).await;
        if !forgotten.success {
            tracing::warn!("{}", forgotten.message);
        }
        if let Some(provider) = provider {
            let remote = forget_remote_engine_state(conn, provider, pipe).await;
            if !remote.success {
                tracing::warn!("{}", remote.message);
            }
        }
    }
    res
}

/// The instances other than the pipe's own that hold engine state of `pipe`, from the markers on
/// its home instance (`conn`). Empty when the instance has no engine state or no markers.
pub async fn remote_state_instances<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
) -> Vec<String> {
    let Ok(Some(state_pipe)) = conn
        .engine_state_pipe(pipe.instance_keys(), "engine_state")
        .await
    else {
        return Vec::new();
    };
    if !conn.pipe_exists(&state_pipe).await.unwrap_or(false) {
        return Vec::new();
    }
    let Ok(Some(frame)) = conn.get_pipe_data(&state_pipe, &DataQuery::default()).await else {
        return Vec::new();
    };
    let prefix = format!("{}{REMOTE_STATE_SEPARATOR}", pipe.pipe_ref());
    let mut out: Vec<String> = Vec::new();
    for doc in frame_to_docs(&frame) {
        let Some(KValue::Str(key)) = doc.get("pipe_ref") else {
            continue;
        };
        if let Some(instance) = key.strip_prefix(&prefix)
            && !instance.is_empty()
            && !out.iter().any(|i| i == instance)
        {
            out.push(instance.to_string());
        }
    }
    out
}

/// Forget the Syncing Engine's state of `pipe` that lives on **other instances** (see PARITY.md, cross-instance cursor cleanup): its
/// ledger entries and the edge cursors in which it is the parent, written onto the instances of
/// its cross-instance children. The instances come from the remote-state markers on the pipe's
/// home instance `conn` ([`remote_state_instances`]); `provider` reaches them. A marker is
/// removed once its instance was cleaned. An instance that is not configured here or cannot be
/// reached is reported in the result (the stale rows would make a pipe recreated under the same
/// keys resume from a cursor of the old one) and its marker is kept, so a later removal retries.
/// The pipe's state on its own instance is [`forget_engine_state`]'s.
pub async fn forget_remote_engine_state<C: InstanceConnector + ?Sized>(
    conn: &C,
    provider: &dyn crate::template::InstanceProvider,
    pipe: &Pipe,
) -> SuccessTuple {
    if pipe.connector_keys() == "mrsm" {
        return SuccessTuple::success();
    }
    let instances = remote_state_instances(conn, pipe).await;
    if instances.is_empty() {
        return SuccessTuple::success();
    }
    let pipe_ref = pipe.pipe_ref();
    let mut errors = Vec::new();
    for instance in instances {
        let Some(remote) = provider.instance(&instance) else {
            errors.push(format!(
                "{instance}: not configured on this host, so its engine state of {pipe} was kept"
            ));
            continue;
        };
        let mut failed = false;
        for (metric, column) in [
            ("engine_ledger", "pipe_ref"),
            ("engine_cursors", "parent_ref"),
        ] {
            let Ok(Some(state_pipe)) = remote.engine_state_pipe(&instance, metric).await else {
                continue;
            };
            match remote.pipe_exists(&state_pipe).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    errors.push(format!("{instance}: {e}"));
                    failed = true;
                    break;
                }
            }
            let mut params = Map::new();
            params.insert(column.into(), Value::Str(pipe_ref.clone()));
            let res = remote
                .clear_pipe(
                    &state_pipe,
                    &DataQuery {
                        params: Some(params),
                        ..Default::default()
                    },
                )
                .await;
            if !res.success {
                errors.push(format!("{instance}: {metric} ({column}): {}", res.message));
                failed = true;
            }
        }
        if failed {
            continue;
        }
        // The instance is clean: drop its marker.
        if let Ok(Some(state_pipe)) = conn
            .engine_state_pipe(pipe.instance_keys(), "engine_state")
            .await
        {
            let mut params = Map::new();
            params.insert(
                "pipe_ref".into(),
                Value::Str(remote_state_key(&pipe_ref, &instance)),
            );
            let res = conn
                .clear_pipe(
                    &state_pipe,
                    &DataQuery {
                        params: Some(params),
                        ..Default::default()
                    },
                )
                .await;
            if !res.success {
                errors.push(format!("{instance}: marker: {}", res.message));
            }
        }
    }
    if errors.is_empty() {
        SuccessTuple::success()
    } else {
        SuccessTuple::fail(format!(
            "Could not forget the engine state of {pipe} on other instances:\n{}",
            errors.join("\n")
        ))
    }
}

/// Whether a `clear_pipe` query removes every row (no bounds, no filter): a full clear forgets
/// the pipe's engine state like a drop does.
pub fn is_full_clear(query: &DataQuery) -> bool {
    query.begin.is_none() && query.end.is_none() && query.params.as_ref().is_none_or(Map::is_empty)
}
