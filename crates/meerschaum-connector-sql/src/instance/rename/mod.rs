//! Single-transaction atomic Pipe rename (`SqlConnector::rename_pipe`).
//!
//! Preserves `pipe_id`, stored rows, and operational Syncing Engine state inside one
//! [`SqlTransaction`], records a compact rename-alias marker in
//! `mrsm_engine_state` (zero schema migration), and optionally executes in-place
//! `ALTER TABLE ... RENAME TO ...` on transactional-DDL SQL flavors.

mod references;

use std::future::Future;
use std::pin::Pin;

use chrono::Utc;
use meerschaum_connector::pipe_ops::{REMOTE_STATE_SEPARATOR, RenameAlias, rename_alias_key};
use meerschaum_connector::policy::INTERNAL_CONNECTOR_KEYS;
use meerschaum_connector::sync_metrics::registration_stamp;
use meerschaum_connector::{
    ConnectorError, ConnectorResult, RenamePipeReport, RenamePipeRequest, RenameStateTableCount,
};
use meerschaum_core::{Pipe, SuccessTuple, Value};

use crate::driver::params::placeholder;
use crate::driver::{SqlParam, SqlTransaction};
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::sql_item_name;
use crate::instance::leases::pipe_lease_key;
use crate::instance::pipes::{bump_metadata_epoch, parse_parameters};
use crate::instance::{SqlConnector, be, frame_docs, kv_int, kv_str};
use crate::queries::table::get_table_exists_query;

use references::{RegisteredPipeRow, scan_remaining_references};

/// Flavor capability for [`SqlConnector::rename_pipe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RenameSupport {
    /// Full single-transaction metadata, operational Engine state, and `ALTER TABLE ... RENAME`.
    Full,
    /// Single-transaction metadata and Engine state only; physical `--target` renames are refused
    /// because the database auto-commits DDL statements.
    MetadataOnly { ddl_reason: &'static str },
    /// Single-transaction atomic rename is unsupported on this flavor.
    Unsupported { reason: &'static str },
}

/// Pure flavor capability classification for atomic Pipe rename.
pub(crate) fn rename_support(flavor: Flavor) -> RenameSupport {
    match flavor {
        Flavor::Postgresql
        | Flavor::Timescaledb
        | Flavor::TimescaledbHa
        | Flavor::Postgis
        | Flavor::Cockroachdb
        | Flavor::Sqlite
        | Flavor::Geopackage => RenameSupport::Full,
        Flavor::Mysql | Flavor::Mariadb => RenameSupport::MetadataOnly {
            ddl_reason: "MySQL and MariaDB auto-commit DDL statements (`ALTER TABLE ... RENAME`), \
                         so renaming the physical target table cannot run atomically with metadata \
                         and engine state updates. Omit `target` for a metadata-only atomic rename.",
        },
        Flavor::Mssql => RenameSupport::Unsupported {
            reason: "Atomic single-transaction Pipe rename is not supported on flavor 'mssql'.",
        },
        Flavor::Duckdb => RenameSupport::Unsupported {
            reason: "Atomic single-transaction Pipe rename is not supported on flavor 'duckdb'.",
        },
        Flavor::Oracle => RenameSupport::Unsupported {
            reason: "Atomic single-transaction Pipe rename is not supported on flavor 'oracle' \
                     because Oracle DDL auto-commits.",
        },
        Flavor::Citus => RenameSupport::Unsupported {
            reason: "Atomic single-transaction Pipe rename is not supported on flavor 'citus'.",
        },
    }
}

/// Hook invoked inside the open rename transaction right after all updates and DDL, and right
/// before `tx.commit()` (used by integration tests to verify rollback atomicity).
#[doc(hidden)]
pub type RenameCommitHook<'a> = Box<
    dyn FnOnce(
            &mut SqlTransaction,
        ) -> Pin<Box<dyn Future<Output = ConnectorResult<()>> + Send + '_>>
        + Send
        + 'a,
>;

/// Pre-validated inputs passed into [`SqlConnector::rename_pipe_in_tx`].
struct ResolvedRename<'a> {
    support: RenameSupport,
    pipe: &'a Pipe,
    request: &'a RenamePipeRequest,
    instance_keys: &'a str,
    old_ref: &'a str,
    new_ck: &'a str,
    new_mk: &'a str,
    new_lk: Option<&'a str>,
    new_ref: &'a str,
    old_lease_key: &'a str,
    new_lease_key: &'a str,
}

impl ResolvedRename<'_> {
    fn refused(
        &self,
        message: impl Into<String>,
        pipe_id: Option<String>,
        old_target: &str,
        new_target: &str,
    ) -> RenamePipeReport {
        RenamePipeReport::refused(
            message,
            self.request.dry_run,
            pipe_id,
            self.old_ref,
            self.new_ref,
            old_target,
            new_target,
        )
    }
}

async fn tx_table_exists(
    tx: &mut SqlTransaction,
    flavor: Flavor,
    table: &str,
    schema: Option<&str>,
) -> ConnectorResult<bool> {
    let schema = if flavor.no_schema() { None } else { schema };
    let query = get_table_exists_query(table, flavor, schema);
    let df = tx.read_frame(&query).await.map_err(be)?;
    Ok(df.height() > 0)
}

async fn tx_count(
    tx: &mut SqlTransaction,
    sql: &str,
    params: &[SqlParam],
) -> ConnectorResult<usize> {
    let df = tx.read_frame_with(sql, params).await.map_err(be)?;
    let docs = frame_docs(&df);
    let count = docs
        .first()
        .and_then(|doc| doc.values().next())
        .and_then(|v| kv_int(Some(v)))
        .unwrap_or(0)
        .max(0) as usize;
    Ok(count)
}

fn targets_contain_ref(raw: Option<&meerschaum_kernel::value::Value>, target_ref: &str) -> bool {
    match raw {
        Some(meerschaum_kernel::value::Value::Json(j)) => j
            .to_json()
            .as_array()
            .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(target_ref))),
        Some(meerschaum_kernel::value::Value::Str(s)) => serde_json::from_str::<Vec<String>>(s)
            .map(|items| items.iter().any(|item| item == target_ref))
            .unwrap_or_else(|_| s.contains(target_ref)),
        _ => false,
    }
}

/// Metadata for an open (`finished IS NULL`) row in `mrsm_engine_runs`, used to produce an
/// actionable refusal message when a blocking run's owner is provably dead or detached.
struct UnfinishedRunMeta {
    holder: Option<String>,
    started: Option<chrono::DateTime<Utc>>,
}

fn kv_utc(raw: Option<&meerschaum_kernel::value::Value>) -> Option<chrono::DateTime<Utc>> {
    match raw? {
        meerschaum_kernel::value::Value::Datetime(d) => Some(
            chrono::DateTime::<Utc>::from_naive_utc_and_offset(d.utc, Utc),
        ),
        meerschaum_kernel::value::Value::Str(s) => {
            meerschaum_kernel::value::parse_datetime_value(s)
                .map(|d| chrono::DateTime::<Utc>::from_naive_utc_and_offset(d.utc, Utc))
        }
        _ => None,
    }
}

/// Stale threshold (10 minutes) used when classifying a non-local unfinished run in rename
/// refusal hints (matches `meerschaum_engine::DEFAULT_STALE_AFTER`).
const DETACHED_RUN_HINT_SECS: i64 = 600;

async fn format_unfinished_run_refusal(
    connector: &SqlConnector,
    tx: &mut SqlTransaction,
    lease_table: Option<&str>,
    pipe: &Pipe,
    instance_keys: &str,
    run_id: &str,
    meta: Option<&UnfinishedRunMeta>,
) -> String {
    use meerschaum_core::holder::{HolderProcess, PidStatus, holder_process, local_pid_status};

    let holder = meta
        .and_then(|m| m.holder.as_deref())
        .filter(|h| !h.is_empty());

    if let Some(h) = holder
        && let HolderProcess::Local(pid) = holder_process(h)
    {
        match local_pid_status(pid) {
            PidStatus::Dead => {
                return format!(
                    "Cannot rename {pipe}: detached unfinished engine run '{run_id}' \
                     (holder '{h}', owner process {pid} is no longer running) references this pipe. \
                     Finalize it with `mrsm abandon run {run_id} -i {instance_keys}` \
                     (or preview with `mrsm reconcile runs -i {instance_keys} --dry`), then retry."
                );
            }
            PidStatus::Alive => {
                return format!(
                    "Cannot rename {pipe}: active unfinished engine run '{run_id}' \
                     (holder '{h}', owner process {pid} is still running) references this pipe. \
                     Wait for it to finish before renaming."
                );
            }
            PidStatus::Unknown => {}
        }
    }

    // For non-local or non-process holders, check if the run's admission lease is still live.
    let mut live_admission = false;
    if let Some(table) = lease_table
        && let Ok(admit_key) = pipe_lease_key(
            connector.schema(),
            INTERNAL_CONNECTOR_KEYS,
            "engine_run_admission",
            Some(run_id),
        )
    {
        let now_sql = connector.lease_clock();
        let sql = format!(
            "SELECT pipe_ref FROM {table} WHERE pipe_ref = {} AND expires_us > {now_sql}",
            placeholder(connector.flavor, 1)
        );
        if let Ok(df) = tx.read_frame_with(&sql, &[SqlParam::Text(admit_key)]).await {
            live_admission = df.height() > 0;
        }
    }

    let holder_desc = holder
        .map(|h| format!(" (holder '{h}')"))
        .unwrap_or_default();
    if live_admission {
        return format!(
            "Cannot rename {pipe}: active unfinished engine run '{run_id}'{holder_desc} \
             holds an active run lease and references this pipe. Wait for it to finish before renaming."
        );
    }

    let stale = meta
        .and_then(|m| m.started)
        .is_some_and(|started| (Utc::now() - started).num_seconds() >= DETACHED_RUN_HINT_SECS);
    if stale {
        return format!(
            "Cannot rename {pipe}: unfinished engine run '{run_id}'{holder_desc} \
             has no active run admission lease and references this pipe. \
             Inspect and finalize it if detached with `mrsm reconcile runs -i {instance_keys} --dry` \
             (or `mrsm abandon run {run_id} -i {instance_keys}`), then retry."
        );
    }

    format!(
        "Cannot rename {pipe}: unfinished engine run '{run_id}'{holder_desc} references this pipe. \
         Wait for it to finish, or inspect and finalize it if detached with \
         `mrsm reconcile runs -i {instance_keys} --dry`."
    )
}

impl SqlConnector {
    /// Resolve `(raw_table_name, schema, quoted_table_name)` for an engine state metric on this
    /// SQL instance (honoring `_mrsm_internal` and schema namespacing).
    fn engine_state_table(
        &self,
        instance_keys: &str,
        metric: &str,
    ) -> Option<(String, Option<String>, String)> {
        let state_pipe = self.engine_state_pipe(instance_keys, metric)?;
        let sp = self.sql_pipe(&state_pipe).ok()?;
        let schema = self.get_pipe_schema(&sp);
        let quoted = self.pipe_table_name(&sp);
        Some((sp.target, schema, quoted))
    }

    /// Atomically rename a registered Pipe's keys (and optionally its physical target table) in
    /// one SQL transaction, keeping `pipe_id`, stored rows, and operational Syncing Engine state
    /// intact.
    pub async fn rename_pipe(
        &self,
        pipe: &Pipe,
        request: &RenamePipeRequest,
    ) -> ConnectorResult<RenamePipeReport> {
        Box::pin(self.rename_pipe_inner(pipe, request, None)).await
    }

    /// [`SqlConnector::rename_pipe`] with an internal test seam invoked inside the open
    /// transaction right before `commit()` so tests can assert rollback atomicity.
    #[doc(hidden)]
    pub async fn rename_pipe_with_hook(
        &self,
        pipe: &Pipe,
        request: &RenamePipeRequest,
        before_commit: RenameCommitHook<'_>,
    ) -> ConnectorResult<RenamePipeReport> {
        Box::pin(self.rename_pipe_inner(pipe, request, Some(before_commit))).await
    }

    async fn rename_pipe_inner(
        &self,
        pipe: &Pipe,
        request: &RenamePipeRequest,
        before_commit: Option<RenameCommitHook<'_>>,
    ) -> ConnectorResult<RenamePipeReport> {
        self.ensure_schema().await?;

        let support = rename_support(self.flavor);
        if let RenameSupport::Unsupported { reason } = support {
            return Err(ConnectorError::NotImplemented(reason.into()));
        }

        let old_ref = pipe.pipe_ref();
        let instance_keys = pipe.instance_keys().to_string();
        let new_ck = request
            .connector_keys
            .as_deref()
            .unwrap_or(pipe.connector_keys())
            .to_string();
        let new_mk = request
            .metric_key
            .as_deref()
            .unwrap_or(pipe.metric_key())
            .to_string();
        let new_lk = request.normalize_location(pipe.location_key());

        let fallback_old_target = self.sql_pipe(pipe).map(|sp| sp.target).unwrap_or_default();
        let candidate_new_ref = format!(
            "{}|{}|{}|{}",
            instance_keys,
            new_ck,
            new_mk,
            new_lk.as_deref().unwrap_or("None")
        );
        let fallback_new_target = request
            .target
            .clone()
            .unwrap_or_else(|| fallback_old_target.clone());

        if pipe.temporary {
            return Ok(RenamePipeReport::refused(
                format!("Temporary pipe {pipe} cannot be renamed."),
                request.dry_run,
                None,
                old_ref,
                candidate_new_ref,
                fallback_old_target,
                fallback_new_target,
            ));
        }
        if pipe.connector_keys() == INTERNAL_CONNECTOR_KEYS {
            return Ok(RenamePipeReport::refused(
                format!("Internal '{INTERNAL_CONNECTOR_KEYS}' pipe {pipe} cannot be renamed."),
                request.dry_run,
                None,
                old_ref,
                candidate_new_ref,
                fallback_old_target,
                fallback_new_target,
            ));
        }
        if new_ck.trim().is_empty() || new_mk.trim().is_empty() {
            return Ok(RenamePipeReport::refused(
                "Destination connector_keys and metric_key must be non-empty.",
                request.dry_run,
                None,
                old_ref,
                candidate_new_ref,
                fallback_old_target,
                fallback_new_target,
            ));
        }
        if new_ck == INTERNAL_CONNECTOR_KEYS {
            return Ok(RenamePipeReport::refused(
                format!(
                    "Cannot rename {pipe} to internal '{INTERNAL_CONNECTOR_KEYS}' connector keys."
                ),
                request.dry_run,
                None,
                old_ref,
                candidate_new_ref,
                fallback_old_target,
                fallback_new_target,
            ));
        }
        if let Some(target) = &request.target
            && let Err(reason) = RenamePipeRequest::validate_target(target)
        {
            return Ok(RenamePipeReport::refused(
                reason,
                request.dry_run,
                None,
                old_ref,
                candidate_new_ref,
                fallback_old_target,
                fallback_new_target,
            ));
        }
        if let Some(refused) = self.protected_refusal(pipe, "rename") {
            return Ok(RenamePipeReport::refused(
                refused.message,
                request.dry_run,
                None,
                old_ref,
                candidate_new_ref,
                fallback_old_target,
                fallback_new_target,
            ));
        }

        // Validate destination pipe keys before opening a write transaction.
        let dest_probe = match Pipe::builder(&new_ck, &new_mk)
            .location(new_lk.as_deref())
            .instance(&instance_keys)
            .build()
        {
            Ok(p) => p,
            Err(err) => {
                return Ok(RenamePipeReport::refused(
                    format!("Invalid destination pipe keys: {err}"),
                    request.dry_run,
                    None,
                    old_ref,
                    candidate_new_ref,
                    fallback_old_target,
                    fallback_new_target,
                ));
            }
        };
        let new_ref = dest_probe.pipe_ref();

        // Hold back any in-process debounced sync-status writes for `old_ref` while committing
        // the rename so a background flush cannot resurrect a row under the old key.
        let _status_guard = if !request.dry_run {
            Some(meerschaum_connector::sync_status::forget_on(self, &old_ref).await)
        } else {
            None
        };

        let old_lease_key = pipe_lease_key(
            self.schema(),
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        )?;
        let new_lease_key = pipe_lease_key(self.schema(), &new_ck, &new_mk, new_lk.as_deref())?;

        let mut tx = self.driver().begin_write().await.map_err(be)?;

        // Acquire transaction-scoped advisory locks in deterministic sorted order on PostgreSQL
        // family (excluding CockroachDB) so concurrent renames / leases cannot race or deadlock.
        if matches!(
            self.flavor,
            Flavor::Postgresql | Flavor::Timescaledb | Flavor::TimescaledbHa | Flavor::Postgis
        ) {
            let mut lock_keys = vec![old_lease_key.clone(), new_lease_key.clone()];
            lock_keys.sort();
            lock_keys.dedup();
            for key in &lock_keys {
                if let Err(err) = tx
                    .advisory_xact_lock(self.flavor, &format!("pipe-rename:{key}"))
                    .await
                {
                    let _ = tx.rollback().await;
                    return Err(be(err));
                }
            }
        }

        let plan = ResolvedRename {
            support,
            pipe,
            request,
            instance_keys: &instance_keys,
            old_ref: &old_ref,
            new_ck: &new_ck,
            new_mk: &new_mk,
            new_lk: new_lk.as_deref(),
            new_ref: &new_ref,
            old_lease_key: &old_lease_key,
            new_lease_key: &new_lease_key,
        };
        let outcome = self.rename_pipe_in_tx(&mut tx, &plan, before_commit).await;

        match outcome {
            Ok((report, should_commit, old_target, new_target)) => {
                if should_commit {
                    if let Err(err) = tx.commit().await {
                        return Err(be(format!(
                            "Failed to commit pipe rename transaction: {err}"
                        )));
                    }
                    self.forget_catalog_table(&old_target);
                    self.forget_catalog_table(&new_target);
                    bump_metadata_epoch(SuccessTuple::success());
                } else {
                    let _ = tx.rollback().await;
                }
                Ok(report)
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn rename_pipe_in_tx(
        &self,
        tx: &mut SqlTransaction,
        plan: &ResolvedRename<'_>,
        before_commit: Option<RenameCommitHook<'_>>,
    ) -> ConnectorResult<(RenamePipeReport, bool, String, String)> {
        let ResolvedRename {
            support,
            pipe,
            request,
            instance_keys,
            old_ref,
            new_ck,
            new_mk,
            new_lk,
            new_ref,
            old_lease_key,
            new_lease_key,
        } = *plan;
        let flavor = self.flavor;
        let p = |n| placeholder(flavor, n);
        let fallback_old_target = self.sql_pipe(pipe).map(|sp| sp.target).unwrap_or_default();
        let fallback_new_target = request
            .target
            .clone()
            .unwrap_or_else(|| fallback_old_target.clone());

        // 1. Verify `mrsm_pipes` exists and read all registrations once (used for source lookup,
        //    destination key collision, destination target collision, and reference scanning).
        if !tx_table_exists(tx, flavor, "mrsm_pipes", self.instance_schema()).await? {
            return Ok((
                plan.refused(
                    format!("{pipe} is not registered."),
                    None,
                    &fallback_old_target,
                    &fallback_new_target,
                ),
                false,
                fallback_old_target,
                fallback_new_target,
            ));
        }

        let pipes_table = self.instance_table_name("mrsm_pipes");
        // On MySQL/MariaDB, `UNIQUE (connector_keys, metric_key, location_key)` does not prevent
        // duplicate `location_key IS NULL` rows; locking `mrsm_pipes` in deterministic PK order
        // serializes concurrent renames inside the InnoDB transaction.
        let all_pipes_sql = if matches!(flavor, Flavor::Mysql | Flavor::Mariadb) && !request.dry_run
        {
            format!(
                "SELECT pipe_id, connector_keys, metric_key, location_key, parameters FROM {pipes_table} ORDER BY pipe_id FOR UPDATE"
            )
        } else {
            format!(
                "SELECT pipe_id, connector_keys, metric_key, location_key, parameters FROM {pipes_table}"
            )
        };
        let all_pipes_df = tx.read_frame(&all_pipes_sql).await.map_err(be)?;
        let all_rows: Vec<RegisteredPipeRow> = frame_docs(&all_pipes_df)
            .into_iter()
            .filter_map(|doc| {
                Some(RegisteredPipeRow {
                    pipe_id: kv_int(doc.get("pipe_id"))?,
                    connector_keys: kv_str(doc.get("connector_keys"))?,
                    metric_key: kv_str(doc.get("metric_key"))?,
                    location_key: kv_str(doc.get("location_key")),
                    parameters: parse_parameters(doc.get("parameters")),
                })
            })
            .collect();

        let Some(source_row) = all_rows.iter().find(|row| {
            row.connector_keys == pipe.connector_keys()
                && row.metric_key == pipe.metric_key()
                && row.location_key.as_deref() == pipe.location_key()
        }) else {
            return Ok((
                plan.refused(
                    format!("{pipe} is not registered."),
                    None,
                    &fallback_old_target,
                    &fallback_new_target,
                ),
                false,
                fallback_old_target,
                fallback_new_target,
            ));
        };

        let pipe_id = source_row.pipe_id;
        let pipe_id_str = pipe_id.to_string();
        let registered_params = source_row.parameters.clone();
        let registration_id = registration_stamp(&pipe_id_str, &registered_params);

        let source_registered_pipe = Pipe::builder(pipe.connector_keys(), pipe.metric_key())
            .location(pipe.location_key())
            .instance(instance_keys)
            .parameters(registered_params.clone())
            .build()
            .map_err(|e| ConnectorError::Invalid(e.to_string()))?;
        let old_sp = self.sql_pipe(&source_registered_pipe)?;
        let old_target = old_sp.target.clone();
        let pipe_schema = self.get_pipe_schema(&old_sp);

        // 2. Check locks on registered parameters (`EditParameters` and `Delete`).
        let locks = meerschaum_core::access::Locks::from_parameters(&registered_params);
        for op in [
            meerschaum_core::access::LockOp::EditParameters,
            meerschaum_core::access::LockOp::Delete,
        ] {
            if let Some(refusal) = meerschaum_core::access::lock_refusal(pipe, &locks, op) {
                return Ok((
                    plan.refused(
                        refusal,
                        Some(pipe_id_str),
                        &old_target,
                        &fallback_new_target,
                    ),
                    false,
                    old_target,
                    fallback_new_target,
                ));
            }
        }

        // 3. Resolve updated `parameters` and `new_target` (pinning implicit target when omitted).
        let had_explicit_target = registered_params
            .get("target")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty());
        let mut new_params = registered_params.clone();
        let new_target = match &request.target {
            Some(explicit) => {
                new_params.insert("target".into(), Value::Str(explicit.clone()));
                let probe = Pipe::builder(new_ck, new_mk)
                    .location(new_lk)
                    .instance(instance_keys)
                    .parameters(new_params.clone())
                    .build()
                    .map_err(|e| ConnectorError::Invalid(e.to_string()))?;
                self.sql_pipe(&probe)?.target
            }
            None => {
                if !had_explicit_target {
                    new_params.insert("target".into(), Value::Str(old_target.clone()));
                }
                old_target.clone()
            }
        };

        let dest_pipe = Pipe::builder(new_ck, new_mk)
            .location(new_lk)
            .instance(instance_keys)
            .parameters(new_params.clone())
            .build()
            .map_err(|e| ConnectorError::Invalid(e.to_string()))?;

        if let Some(refusal) =
            meerschaum_connector::Connector::pipe_target_refusal(self, &dest_pipe)
        {
            return Ok((
                plan.refused(refusal, Some(pipe_id_str), &old_target, &new_target),
                false,
                old_target,
                new_target,
            ));
        }

        let keys_changed = new_ck != pipe.connector_keys()
            || new_mk != pipe.metric_key()
            || new_lk != pipe.location_key();
        let target_changed = new_target != old_target;

        // 4. Refuse no-op rename.
        if !keys_changed && !target_changed {
            return Ok((
                plan.refused(
                    format!("No keys or target would change when renaming {pipe}."),
                    Some(pipe_id_str),
                    &old_target,
                    &new_target,
                ),
                false,
                old_target,
                new_target,
            ));
        }

        // 5. Refuse `--target` on metadata-only flavors (MySQL / MariaDB auto-commit DDL).
        if let RenameSupport::MetadataOnly { ddl_reason } = support
            && request.target.is_some()
            && target_changed
        {
            return Ok((
                plan.refused(ddl_reason, Some(pipe_id_str), &old_target, &new_target),
                false,
                old_target,
                new_target,
            ));
        }

        // 6. Refuse if destination keys already exist in `mrsm_pipes`.
        if keys_changed
            && all_rows.iter().any(|row| {
                row.pipe_id != pipe_id
                    && row.connector_keys == new_ck
                    && row.metric_key == new_mk
                    && row.location_key.as_deref() == new_lk
            })
        {
            return Ok((
                plan.refused(
                    format!("Destination pipe {dest_pipe} is already registered."),
                    Some(pipe_id_str),
                    &old_target,
                    &new_target,
                ),
                false,
                old_target,
                new_target,
            ));
        }

        // 7. Refuse if `target` is given and another registered pipe OR physical table uses it.
        if target_changed {
            if let Err(reason) = RenamePipeRequest::validate_target(&old_target)
                .and_then(|()| RenamePipeRequest::validate_target(&new_target))
                .and_then(|()| {
                    pipe_schema
                        .as_deref()
                        .map_or(Ok(()), RenamePipeRequest::validate_target)
                })
            {
                return Ok((
                    plan.refused(reason, Some(pipe_id_str), &old_target, &new_target),
                    false,
                    old_target,
                    new_target,
                ));
            }
            if tx_table_exists(tx, flavor, &new_target, pipe_schema.as_deref()).await? {
                return Ok((
                    plan.refused(
                        format!(
                            "Cannot rename target table to '{new_target}': table already exists."
                        ),
                        Some(pipe_id_str),
                        &old_target,
                        &new_target,
                    ),
                    false,
                    old_target,
                    new_target,
                ));
            }
            for row in &all_rows {
                if row.pipe_id == pipe_id || row.connector_keys == INTERNAL_CONNECTOR_KEYS {
                    continue;
                }
                let Ok(other_pipe) = Pipe::builder(&row.connector_keys, &row.metric_key)
                    .location(row.location_key.as_deref())
                    .instance(instance_keys)
                    .parameters(row.parameters.clone())
                    .build()
                else {
                    continue;
                };
                if let Ok(other_sp) = self.sql_pipe(&other_pipe)
                    && other_sp.target == new_target
                    && self.get_pipe_schema(&other_sp) == pipe_schema
                {
                    return Ok((
                        plan.refused(
                            format!(
                                "Cannot rename target table to '{new_target}': already claimed by {other_pipe}."
                            ),
                            Some(pipe_id_str),
                            &old_target,
                            &new_target,
                        ),
                        false,
                        old_target,
                        new_target,
                    ));
                }
            }
        }

        // 8. Locate `mrsm_pipe_leases` (if present), then check `mrsm_engine_runs` and
        //    `mrsm_engine_nodes` BEFORE refusing on a live lease so a dead process's lingering
        //    lease still surfaces the actionable detached-run abandonment hint.
        let mut lease_table_present: Option<String> = None;
        let lease_schemas = [self.internal_schema(), self.schema()];
        for candidate in lease_schemas {
            let eff = if flavor.no_schema() { None } else { candidate };
            if tx_table_exists(tx, flavor, "mrsm_pipe_leases", eff).await? {
                lease_table_present = Some(self.lease_table_for(eff));
                break;
            }
        }

        // 9. Check `mrsm_engine_runs` and `mrsm_engine_nodes` for unfinished / in-flight runs.
        let mut unfinished_runs: std::collections::HashMap<String, UnfinishedRunMeta> =
            std::collections::HashMap::new();
        let mut runs_table_exists = false;
        if let Some((raw, schema, quoted)) = self.engine_state_table(instance_keys, "engine_runs")
            && tx_table_exists(tx, flavor, &raw, schema.as_deref()).await?
        {
            runs_table_exists = true;
            let open_runs_sql = format!(
                "SELECT run_id, targets, holder, started FROM {quoted} WHERE finished IS NULL"
            );
            let open_runs_df = tx.read_frame(&open_runs_sql).await.map_err(be)?;
            for doc in frame_docs(&open_runs_df) {
                if let Some(run_id) = kv_str(doc.get("run_id")) {
                    let meta = UnfinishedRunMeta {
                        holder: kv_str(doc.get("holder")),
                        started: kv_utc(doc.get("started")),
                    };
                    if targets_contain_ref(doc.get("targets"), old_ref)
                        || targets_contain_ref(doc.get("targets"), new_ref)
                    {
                        let message = format_unfinished_run_refusal(
                            self,
                            tx,
                            lease_table_present.as_deref(),
                            pipe,
                            instance_keys,
                            &run_id,
                            Some(&meta),
                        )
                        .await;
                        return Ok((
                            plan.refused(message, Some(pipe_id_str), &old_target, &new_target),
                            false,
                            old_target,
                            new_target,
                        ));
                    }
                    unfinished_runs.insert(run_id, meta);
                }
            }
        }
        if let Some((raw, schema, quoted)) = self.engine_state_table(instance_keys, "engine_nodes")
            && tx_table_exists(tx, flavor, &raw, schema.as_deref()).await?
        {
            let node_sql = format!(
                "SELECT run_id, status, finished FROM {quoted} WHERE pipe_ref = {} OR pipe_ref = {}",
                p(1),
                p(2)
            );
            let node_df = tx
                .read_frame_with(
                    &node_sql,
                    &[
                        SqlParam::Text(old_ref.into()),
                        SqlParam::Text(new_ref.into()),
                    ],
                )
                .await
                .map_err(be)?;
            for doc in frame_docs(&node_df) {
                let Some(run_id) = kv_str(doc.get("run_id")) else {
                    continue;
                };
                let status = kv_str(doc.get("status")).unwrap_or_default();
                let is_finished = doc.get("finished").is_some_and(|v| !v.is_na());
                let meta = unfinished_runs.get(&run_id);
                let in_unfinished_run = meta.is_some();
                let active_node = !is_finished
                    && (status == "running"
                        || (status == "pending" && (!runs_table_exists || in_unfinished_run)));
                if in_unfinished_run || active_node {
                    let message = format_unfinished_run_refusal(
                        self,
                        tx,
                        lease_table_present.as_deref(),
                        pipe,
                        instance_keys,
                        &run_id,
                        meta,
                    )
                    .await;
                    return Ok((
                        plan.refused(message, Some(pipe_id_str), &old_target, &new_target),
                        false,
                        old_target,
                        new_target,
                    ));
                }
            }
        }

        // Check `mrsm_pipe_leases` for live leases on old or new key (e.g., bare `sync_pipe`).
        let mut expired_lease_rows = 0usize;
        if let Some(lease_table) = &lease_table_present {
            let now_sql = self.lease_clock();
            let live_sql = format!(
                "SELECT pipe_ref FROM {lease_table} WHERE (pipe_ref = {} OR pipe_ref = {}) AND expires_us > {now_sql}",
                p(1),
                p(2)
            );
            let live_df = tx
                .read_frame_with(
                    &live_sql,
                    &[
                        SqlParam::Text(old_lease_key.into()),
                        SqlParam::Text(new_lease_key.into()),
                    ],
                )
                .await
                .map_err(be)?;
            if live_df.height() > 0 {
                return Ok((
                    plan.refused(
                        format!(
                            "Cannot rename {pipe}: a live lease is currently held on the source or destination pipe."
                        ),
                        Some(pipe_id_str),
                        &old_target,
                        &new_target,
                    ),
                    false,
                    old_target,
                    new_target,
                ));
            }
            let count_sql = format!(
                "SELECT COUNT(*) FROM {lease_table} WHERE pipe_ref = {}",
                p(1)
            );
            expired_lease_rows =
                tx_count(tx, &count_sql, &[SqlParam::Text(old_lease_key.into())]).await?;
        }

        // 10. Check `mrsm_engine_state` for cross-instance remote-state markers and collisions.
        let engine_state_tbl = self.engine_state_table(instance_keys, "engine_state");
        let engine_state_exists = match &engine_state_tbl {
            Some((raw, schema, _)) => tx_table_exists(tx, flavor, raw, schema.as_deref()).await?,
            None => false,
        };
        let mut engine_state_rows = 0usize;
        let mut reverse_alias_exists = false;
        let mut old_alias_exists = false;
        if engine_state_exists && let Some((_, _, quoted)) = &engine_state_tbl {
            let state_df = tx
                .read_frame(&format!("SELECT pipe_ref, definition_hash FROM {quoted}"))
                .await
                .map_err(be)?;
            let remote_prefix = format!("{old_ref}{REMOTE_STATE_SEPARATOR}");
            let old_alias_key = rename_alias_key(old_ref);
            let new_alias_key = rename_alias_key(new_ref);
            let mut remote_instances: Vec<String> = Vec::new();
            let mut dest_state_conflict = false;
            for doc in frame_docs(&state_df) {
                let Some(key) = kv_str(doc.get("pipe_ref")) else {
                    continue;
                };
                if let Some(remote) = key.strip_prefix(&remote_prefix)
                    && !remote.is_empty()
                    && !remote_instances.iter().any(|existing| existing == remote)
                {
                    remote_instances.push(remote.to_string());
                } else if key == old_ref {
                    engine_state_rows += 1;
                } else if keys_changed && key == new_ref {
                    dest_state_conflict = true;
                } else if key == new_alias_key {
                    // Only remove `{new_ref}|alias` when reversing THIS pipe's own previous
                    // rename; never clobber another pipe's alias when reusing its old key.
                    let owns_alias = kv_str(doc.get("definition_hash"))
                        .and_then(|raw| RenameAlias::from_json(&raw))
                        .is_some_and(|alias| {
                            alias.pipe_id.as_deref() == Some(pipe_id_str.as_str())
                        });
                    if owns_alias {
                        reverse_alias_exists = true;
                    }
                } else if key == old_alias_key {
                    old_alias_exists = true;
                }
            }
            if !remote_instances.is_empty() {
                remote_instances.sort();
                return Ok((
                    plan.refused(
                        format!(
                            "Cannot rename {pipe}: cross-instance remote engine state exists on instance(s): {}.",
                            remote_instances.join(", ")
                        ),
                        Some(pipe_id_str),
                        &old_target,
                        &new_target,
                    ),
                    false,
                    old_target,
                    new_target,
                ));
            }
            if dest_state_conflict {
                return Ok((
                    plan.refused(
                        format!(
                            "Cannot rename {pipe}: destination ref '{new_ref}' already has an entry in mrsm_engine_state."
                        ),
                        Some(pipe_id_str),
                        &old_target,
                        &new_target,
                    ),
                    false,
                    old_target,
                    new_target,
                ));
            }
        }

        // 11. Count rows & check PK collisions in remaining operational state tables.
        let mut state_tables = vec![RenameStateTableCount {
            table: "mrsm_pipes".into(),
            rows: 1,
        }];

        if keys_changed && engine_state_exists {
            // Operational row(s) moved plus alias marker recorded when keys change.
            state_tables.push(RenameStateTableCount {
                table: "mrsm_engine_state".into(),
                rows: engine_state_rows,
            });
        }

        // Ledger
        let ledger_tbl = self.engine_state_table(instance_keys, "engine_ledger");
        let mut ledger_rows = 0usize;
        let mut ledger_quoted: Option<String> = None;
        if keys_changed
            && let Some((raw, schema, quoted)) = &ledger_tbl
            && tx_table_exists(tx, flavor, raw, schema.as_deref()).await?
        {
            ledger_rows = tx_count(
                tx,
                &format!("SELECT COUNT(*) FROM {quoted} WHERE pipe_ref = {}", p(1)),
                &[SqlParam::Text(old_ref.into())],
            )
            .await?;
            state_tables.push(RenameStateTableCount {
                table: "mrsm_engine_ledger".into(),
                rows: ledger_rows,
            });
            ledger_quoted = Some(quoted.clone());
        }

        // Cursors (both parent_ref and child_ref; check for PK collisions cleanly)
        let cursors_tbl = self.engine_state_table(instance_keys, "engine_cursors");
        let mut cursor_rows = 0usize;
        let mut cursors_quoted: Option<String> = None;
        if keys_changed
            && let Some((raw, schema, quoted)) = &cursors_tbl
            && tx_table_exists(tx, flavor, raw, schema.as_deref()).await?
        {
            let cur_df = tx
                .read_frame(&format!("SELECT parent_ref, child_ref FROM {quoted}"))
                .await
                .map_err(be)?;
            let mut existing_pairs: std::collections::HashSet<(String, String)> =
                std::collections::HashSet::new();
            let mut moved_pairs: Vec<(String, String)> = Vec::new();
            for doc in frame_docs(&cur_df) {
                let (Some(parent), Some(child)) =
                    (kv_str(doc.get("parent_ref")), kv_str(doc.get("child_ref")))
                else {
                    continue;
                };
                if parent == old_ref || child == old_ref {
                    let mapped_parent = if parent == old_ref {
                        new_ref.to_string()
                    } else {
                        parent.clone()
                    };
                    let mapped_child = if child == old_ref {
                        new_ref.to_string()
                    } else {
                        child.clone()
                    };
                    moved_pairs.push((mapped_parent, mapped_child));
                } else {
                    existing_pairs.insert((parent, child));
                }
            }
            for pair in &moved_pairs {
                if existing_pairs.contains(pair) {
                    return Ok((
                        plan.refused(
                            format!(
                                "Cannot rename {pipe}: destination cursor ({} -> {}) already exists in mrsm_engine_cursors.",
                                pair.0, pair.1
                            ),
                            Some(pipe_id_str),
                            &old_target,
                            &new_target,
                        ),
                        false,
                        old_target,
                        new_target,
                    ));
                }
            }
            cursor_rows = moved_pairs.len();
            state_tables.push(RenameStateTableCount {
                table: "mrsm_engine_cursors".into(),
                rows: cursor_rows,
            });
            cursors_quoted = Some(quoted.clone());
        }

        // Sync status
        let status_tbl = self.engine_state_table(instance_keys, "engine_sync_status");
        let mut status_rows = 0usize;
        let mut status_quoted: Option<String> = None;
        if keys_changed
            && let Some((raw, schema, quoted)) = &status_tbl
            && tx_table_exists(tx, flavor, raw, schema.as_deref()).await?
        {
            let conflict = tx_count(
                tx,
                &format!("SELECT COUNT(*) FROM {quoted} WHERE pipe_ref = {}", p(1)),
                &[SqlParam::Text(new_ref.into())],
            )
            .await?;
            if conflict > 0 {
                return Ok((
                    plan.refused(
                        format!(
                            "Cannot rename {pipe}: destination ref '{new_ref}' already exists in mrsm_engine_sync_status."
                        ),
                        Some(pipe_id_str),
                        &old_target,
                        &new_target,
                    ),
                    false,
                    old_target,
                    new_target,
                ));
            }
            status_rows = tx_count(
                tx,
                &format!("SELECT COUNT(*) FROM {quoted} WHERE pipe_ref = {}", p(1)),
                &[SqlParam::Text(old_ref.into())],
            )
            .await?;
            state_tables.push(RenameStateTableCount {
                table: "mrsm_engine_sync_status".into(),
                rows: status_rows,
            });
            status_quoted = Some(quoted.clone());
        }

        // Sync corrections
        let corrections_tbl = self.engine_state_table(instance_keys, "engine_sync_corrections");
        let mut corrections_rows = 0usize;
        let mut corrections_quoted: Option<String> = None;
        if keys_changed
            && let Some((raw, schema, quoted)) = &corrections_tbl
            && tx_table_exists(tx, flavor, raw, schema.as_deref()).await?
        {
            corrections_rows = tx_count(
                tx,
                &format!("SELECT COUNT(*) FROM {quoted} WHERE pipe_ref = {}", p(1)),
                &[SqlParam::Text(old_ref.into())],
            )
            .await?;
            state_tables.push(RenameStateTableCount {
                table: "mrsm_engine_sync_corrections".into(),
                rows: corrections_rows,
            });
            corrections_quoted = Some(quoted.clone());
        }

        if lease_table_present.is_some() && expired_lease_rows > 0 {
            state_tables.push(RenameStateTableCount {
                table: "mrsm_pipe_leases".into(),
                rows: expired_lease_rows,
            });
        }

        // 12. Prepare physical table DDL when `target` changes and the source table exists.
        let mut ddl = Vec::new();
        if target_changed
            && tx_table_exists(tx, flavor, &old_target, pipe_schema.as_deref()).await?
        {
            let old_q = sql_item_name(&old_target, flavor, pipe_schema.as_deref());
            let new_unq = sql_item_name(&new_target, flavor, None);
            ddl.push(format!("ALTER TABLE {old_q} RENAME TO {new_unq}"));
        }

        // 13. Scan all other registered Pipes and saved Pipelines for remaining references.
        let remaining_refs = scan_remaining_references(
            &all_rows,
            pipe_id,
            &source_registered_pipe,
            old_ref,
            &old_target,
            instance_keys,
            &self.settings.pipe_defaults,
        );

        // 14. In `dry_run` mode, perform zero mutations and roll back cleanly.
        if request.dry_run {
            return Ok((
                RenamePipeReport {
                    success: true,
                    message: format!("Dry run: would rename {pipe} to {dest_pipe}."),
                    dry_run: true,
                    pipe_id: Some(pipe_id_str),
                    old_ref: old_ref.into(),
                    new_ref: new_ref.into(),
                    old_target: old_target.clone(),
                    new_target: new_target.clone(),
                    ddl,
                    state_tables,
                    references: remaining_refs,
                },
                false,
                old_target,
                new_target,
            ));
        }

        // 15. Execute all mutations atomically inside the single open transaction.
        let update_pipes_sql = format!(
            "UPDATE {pipes_table} SET connector_keys = {}, metric_key = {}, location_key = {}, parameters = {} WHERE pipe_id = {}",
            p(1),
            p(2),
            p(3),
            p(4),
            p(5)
        );
        self.log(&update_pipes_sql);
        tx.exec_with(
            &update_pipes_sql,
            &[
                SqlParam::Text(new_ck.into()),
                SqlParam::Text(new_mk.into()),
                SqlParam::opt_text(new_lk),
                self.json_param(&new_params),
                SqlParam::Int(pipe_id),
            ],
        )
        .await
        .map_err(be)?;

        // Update `mrsm_engine_state` (definition hash + reverse alias cleanup + forward alias).
        if keys_changed
            && engine_state_exists
            && let Some((_, _, quoted)) = &engine_state_tbl
        {
            if engine_state_rows > 0 {
                let sql = format!(
                    "UPDATE {quoted} SET pipe_ref = {} WHERE pipe_ref = {}",
                    p(1),
                    p(2)
                );
                self.log(&sql);
                tx.exec_with(
                    &sql,
                    &[
                        SqlParam::Text(new_ref.into()),
                        SqlParam::Text(old_ref.into()),
                    ],
                )
                .await
                .map_err(be)?;
            }
            if reverse_alias_exists {
                let new_alias_key = rename_alias_key(new_ref);
                let sql = format!("DELETE FROM {quoted} WHERE pipe_ref = {}", p(1));
                self.log(&sql);
                tx.exec_with(&sql, &[SqlParam::Text(new_alias_key)])
                    .await
                    .map_err(be)?;
            }
            let alias_key = rename_alias_key(old_ref);
            let alias_payload = RenameAlias {
                to: new_ref.into(),
                pipe_id: Some(pipe_id_str.clone()),
                registration_id: Some(registration_id),
            }
            .to_json();
            let now = SqlParam::TimestampTz(Utc::now());
            if old_alias_exists {
                let sql = format!(
                    "UPDATE {quoted} SET definition_hash = {}, updated = {} WHERE pipe_ref = {}",
                    p(1),
                    p(2),
                    p(3)
                );
                self.log(&sql);
                tx.exec_with(
                    &sql,
                    &[
                        SqlParam::Text(alias_payload),
                        now,
                        SqlParam::Text(alias_key),
                    ],
                )
                .await
                .map_err(be)?;
            } else {
                let sql = format!(
                    "INSERT INTO {quoted} (pipe_ref, definition_hash, updated) VALUES ({}, {}, {})",
                    p(1),
                    p(2),
                    p(3)
                );
                self.log(&sql);
                tx.exec_with(
                    &sql,
                    &[
                        SqlParam::Text(alias_key),
                        SqlParam::Text(alias_payload),
                        now,
                    ],
                )
                .await
                .map_err(be)?;
            }
        }

        if ledger_rows > 0
            && let Some(quoted) = &ledger_quoted
        {
            let sql = format!(
                "UPDATE {quoted} SET pipe_ref = {} WHERE pipe_ref = {}",
                p(1),
                p(2)
            );
            self.log(&sql);
            tx.exec_with(
                &sql,
                &[
                    SqlParam::Text(new_ref.into()),
                    SqlParam::Text(old_ref.into()),
                ],
            )
            .await
            .map_err(be)?;
        }

        if cursor_rows > 0
            && let Some(quoted) = &cursors_quoted
        {
            let parent_sql = format!(
                "UPDATE {quoted} SET parent_ref = {} WHERE parent_ref = {}",
                p(1),
                p(2)
            );
            self.log(&parent_sql);
            tx.exec_with(
                &parent_sql,
                &[
                    SqlParam::Text(new_ref.into()),
                    SqlParam::Text(old_ref.into()),
                ],
            )
            .await
            .map_err(be)?;
            let child_sql = format!(
                "UPDATE {quoted} SET child_ref = {} WHERE child_ref = {}",
                p(1),
                p(2)
            );
            self.log(&child_sql);
            tx.exec_with(
                &child_sql,
                &[
                    SqlParam::Text(new_ref.into()),
                    SqlParam::Text(old_ref.into()),
                ],
            )
            .await
            .map_err(be)?;
        }

        if status_rows > 0
            && let Some(quoted) = &status_quoted
        {
            let sql = format!(
                "UPDATE {quoted} SET pipe_ref = {}, connector_keys = {}, metric_key = {}, location_key = {} WHERE pipe_ref = {}",
                p(1),
                p(2),
                p(3),
                p(4),
                p(5)
            );
            self.log(&sql);
            tx.exec_with(
                &sql,
                &[
                    SqlParam::Text(new_ref.into()),
                    SqlParam::Text(new_ck.into()),
                    SqlParam::Text(new_mk.into()),
                    SqlParam::opt_text(new_lk),
                    SqlParam::Text(old_ref.into()),
                ],
            )
            .await
            .map_err(be)?;
        }

        if corrections_rows > 0
            && let Some(quoted) = &corrections_quoted
        {
            let sql = format!(
                "UPDATE {quoted} SET pipe_ref = {} WHERE pipe_ref = {}",
                p(1),
                p(2)
            );
            self.log(&sql);
            tx.exec_with(
                &sql,
                &[
                    SqlParam::Text(new_ref.into()),
                    SqlParam::Text(old_ref.into()),
                ],
            )
            .await
            .map_err(be)?;
        }

        if expired_lease_rows > 0
            && let Some(lease_table) = &lease_table_present
        {
            let sql = format!("DELETE FROM {lease_table} WHERE pipe_ref = {}", p(1));
            self.log(&sql);
            tx.exec_with(&sql, &[SqlParam::Text(old_lease_key.into())])
                .await
                .map_err(be)?;
        }

        for stmt in &ddl {
            self.log(stmt);
            tx.exec(stmt).await.map_err(be)?;
        }

        if let Some(hook) = before_commit {
            hook(tx).await?;
        }

        // Guardrail: verify we never accidentally allowed DDL on MySQL/MariaDB.
        debug_assert!(
            ddl.is_empty() || flavor.driver_family() != DriverFamily::Mysql,
            "MySQL/MariaDB must never run DDL in rename_pipe"
        );

        Ok((
            RenamePipeReport {
                success: true,
                message: format!("Successfully renamed {pipe} to {dest_pipe}."),
                dry_run: false,
                pipe_id: Some(pipe_id_str),
                old_ref: old_ref.into(),
                new_ref: new_ref.into(),
                old_target: old_target.clone(),
                new_target: new_target.clone(),
                ddl,
                state_tables,
                references: remaining_refs,
            },
            true,
            old_target,
            new_target,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flavor_matrix_matches_transactional_ddl_capabilities() {
        for flavor in [
            Flavor::Postgresql,
            Flavor::Timescaledb,
            Flavor::TimescaledbHa,
            Flavor::Postgis,
            Flavor::Cockroachdb,
            Flavor::Sqlite,
            Flavor::Geopackage,
        ] {
            assert_eq!(rename_support(flavor), RenameSupport::Full, "{flavor:?}");
        }
        for flavor in [Flavor::Mysql, Flavor::Mariadb] {
            assert!(
                matches!(rename_support(flavor), RenameSupport::MetadataOnly { .. }),
                "{flavor:?}"
            );
        }
        for flavor in [Flavor::Mssql, Flavor::Duckdb, Flavor::Oracle, Flavor::Citus] {
            assert!(
                matches!(rename_support(flavor), RenameSupport::Unsupported { .. }),
                "{flavor:?}"
            );
        }
    }
}
