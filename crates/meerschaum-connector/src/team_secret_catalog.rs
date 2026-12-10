//! Pair a host credential store with its user-store instance. The random enrollment ID
//! survives a catalog backup and cannot be inferred from a reused connector label or URI.

use crate::{DataQuery, InstanceConnector, pipe_ops};
use meerschaum_core::team_secrets::Store;
use meerschaum_core::{Pipe, Value};
use meerschaum_kernel::Value as KValue;
use std::io;
use uuid::Uuid;

fn catalog_pipe(conn: &dyn InstanceConnector) -> Pipe {
    Pipe::builder("mrsm", "team_secret_catalog")
        .instance(&conn.connector_keys())
        .kwarg("target", "mrsm_team_secret_catalog")
        .kwarg("temporary", true)
        .kwarg(
            "columns",
            Value::Map([("primary".into(), Value::from("catalog_id"))].into()),
        )
        .kwarg(
            "dtypes",
            Value::Map([("catalog_id".into(), Value::from("string"))].into()),
        )
        .build()
        .expect("static internal pipe keys are valid")
}

/// Verify enrollment against the current connection. Only the exclusive HTTP publisher,
/// holding the team edit lock and operating on an empty store, may enroll a new root.
/// Returns false for an unconfigured empty store, where listing or cleanup is a no-op.
pub async fn verify(conn: &dyn InstanceConnector, store: &Store, enroll: bool) -> io::Result<bool> {
    let existing = store.catalog_id()?;
    let Some(id) = existing.or_else(|| enroll.then(Uuid::new_v4)) else {
        return if store.recorded_ids()?.is_empty() {
            Ok(false)
        } else {
            Err(io::Error::other(
                "Credential catalog enrollment is missing.",
            ))
        };
    };
    let pipe = catalog_pipe(conn);
    if existing.is_none() {
        if !store.recorded_ids()?.is_empty() {
            return Err(io::Error::other(
                "Restore the credential catalog enrollment.",
            ));
        }
        let doc = [("catalog_id".to_owned(), KValue::Str(id.to_string()))].into();
        let saved = pipe_ops::sync_docs(conn, &pipe, vec![doc], false).await;
        if !saved.success {
            return Err(io::Error::other("Could not enroll the credential catalog."));
        }
    }
    let query = DataQuery {
        params: Some([("catalog_id".into(), Value::Str(id.to_string()))].into()),
        ..Default::default()
    };
    let docs = pipe_ops::get_docs(conn, &pipe, &query)
        .await
        .map_err(io::Error::other)?;
    if !docs
        .iter()
        .any(|row| row.get("catalog_id") == Some(&KValue::Str(id.to_string())))
    {
        return Err(io::Error::other(
            "Credential catalog enrollment does not match this instance.",
        ));
    }
    if existing.is_none() {
        store.bind_catalog(id)?;
    }
    Ok(true)
}

/// The API must still notify deletion handlers when only credential cleanup failed.
#[derive(Debug, thiserror::Error)]
pub enum RetirementError {
    /// The catalog could not confirm deletion. Keep all team resources.
    #[error("Team deletion could not be confirmed: {0}")]
    Unconfirmed(#[from] io::Error),
    /// The catalog confirmed deletion. Retry cleanup separately.
    #[error("Credential cleanup failed: {0}")]
    Cleanup(io::Error),
}

/// Verify the original UUID on the paired catalog after a reported team deletion.
pub async fn retire_deleted(
    conn: &dyn InstanceConnector,
    store: &Store,
    id: Uuid,
) -> Result<(), RetirementError> {
    let recorded = store.recorded_ids();
    if recorded.as_ref().is_ok_and(|ids| !ids.contains(&id)) {
        return Ok(());
    }
    if !conn
        .confirm_team_absence(id)
        .await
        .map_err(io::Error::other)?
    {
        return Err(
            io::Error::other("The original team UUID is still present or unreadable.").into(),
        );
    }
    recorded.map_err(RetirementError::Cleanup)?;
    verify(conn, store, false)
        .await
        .map_err(RetirementError::Cleanup)?;
    store.delete_team(id).map_err(RetirementError::Cleanup)
}
