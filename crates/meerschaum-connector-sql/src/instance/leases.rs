//! Instance leases use a database clock and a unique key, shared by independent pools.
use std::time::Duration;

use meerschaum_connector::ConnectorResult;
use meerschaum_core::Pipe;
use sha2::{Digest, Sha256};

use super::{SqlConnector, be};
use crate::driver::{SqlParam, params::placeholder};
use crate::flavor::DriverFamily;
use crate::ident::sql_item_name;

/// How many UPDATE / INSERT rounds one acquire makes before a failed INSERT with no live owner
/// is an error (see [`SqlConnector::acquire_pipe_lease`]).
const LEASE_ATTEMPTS: u32 = 3;

/// Hashed lease key stored in `mrsm_pipe_leases.pipe_ref` for `(schema, ck, mk, lk)`.
/// Length-delimited JSON avoids ambiguous pipe keys and ignores connector label aliases.
pub(crate) fn pipe_lease_key(
    schema: Option<&str>,
    connector_keys: &str,
    metric_key: &str,
    location_key: Option<&str>,
) -> ConnectorResult<String> {
    let key =
        serde_json::to_vec(&(schema, connector_keys, metric_key, location_key)).map_err(be)?;
    Ok(hex::encode(Sha256::digest(key)))
}

impl SqlConnector {
    pub(crate) fn lease_table_for(&self, schema: Option<&str>) -> String {
        sql_item_name("mrsm_pipe_leases", self.flavor, schema)
    }

    fn lease_table(&self) -> String {
        let schema = if self.state.lock().expect("state").leases_in_instance_schema {
            self.schema()
        } else {
            self.internal_schema()
        };
        self.lease_table_for(schema)
    }

    async fn ensure_leases_in_schema(&self, schema: Option<&str>) -> ConnectorResult<()> {
        for q in
            crate::queries::table::get_create_schema_if_not_exists_queries(schema, self.flavor)?
        {
            // Concurrent CREATE SCHEMA can race on PostgreSQL; table creation below verifies it.
            let _ = self.driver.exec(&q).await;
        }
        let table = self.lease_table_for(schema);
        // Several processes (or workers) create the table at once on first use: say IF NOT
        // EXISTS where the flavor can, so the common case logs no server-side error. A race
        // can still fail inside the server (PostgreSQL's catalog unique index), which the
        // verification below tolerates.
        let if_not_exists = match self.flavor.driver_family() {
            DriverFamily::Postgres
            | DriverFamily::Sqlite
            | DriverFamily::Mysql
            | DriverFamily::Duckdb => "IF NOT EXISTS ",
            DriverFamily::Mssql | DriverFamily::Oracle => "",
        };
        let ddl = format!(
            "CREATE TABLE {if_not_exists}{table} (pipe_ref VARCHAR(64) PRIMARY KEY, holder VARCHAR(256) NOT NULL, expires_us DECIMAL(20,0) NOT NULL)"
        );
        if let Err(e) = self.driver.exec(&ddl).await {
            // Only tolerate a concurrent/already completed creation, never a permission error.
            self.driver
                .read_frame(&format!(
                    "SELECT pipe_ref, holder, expires_us FROM {table} WHERE 1=0"
                ))
                .await
                .map_err(|_| be(e))?;
        }
        Ok(())
    }

    async fn ensure_leases(&self) -> ConnectorResult<()> {
        if self.state.lock().expect("state").leases_ready {
            return Ok(());
        }
        let primary = self.internal_schema();
        match self.ensure_leases_in_schema(primary).await {
            Ok(()) => {
                self.state.lock().expect("state").leases_ready = true;
                Ok(())
            }
            Err(primary_err) => {
                let fallback = self.schema();
                if primary.is_some()
                    && primary != fallback
                    && self.ensure_leases_in_schema(fallback).await.is_ok()
                {
                    let mut st = self.state.lock().expect("state");
                    st.leases_in_instance_schema = true;
                    st.leases_ready = true;
                    return Ok(());
                }
                Err(primary_err)
            }
        }
    }

    pub(crate) fn lease_clock(&self) -> &'static str {
        match self.flavor.driver_family() {
            DriverFamily::Postgres => {
                "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)"
            }
            DriverFamily::Mysql => {
                "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) * 1000000 AS DECIMAL(20,0))"
            }
            DriverFamily::Sqlite => "CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)",
            DriverFamily::Mssql => "DATEDIFF_BIG(MICROSECOND, '19700101', SYSUTCDATETIME())",
            DriverFamily::Duckdb => "epoch_us(current_timestamp)",
            DriverFamily::Oracle => {
                "((TRUNC(CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE)) - DATE '1970-01-01') * 86400000000 + EXTRACT(HOUR FROM SYS_EXTRACT_UTC(SYSTIMESTAMP)) * 3600000000 + EXTRACT(MINUTE FROM SYS_EXTRACT_UTC(SYSTIMESTAMP)) * 60000000 + EXTRACT(SECOND FROM SYS_EXTRACT_UTC(SYSTIMESTAMP)) * 1000000)"
            }
        }
    }

    /// Acquire or renew a lease. Expired rows are replaced atomically by a conditional UPDATE;
    /// absent rows compete through the primary key. No client clock participates in expiry.
    ///
    /// The UPDATE, INSERT and contention check are separate statements, so a lease can expire
    /// between them: the INSERT then fails on the (expired) row and the check finds no live
    /// owner. That is not a failure: the attempt starts over and the conditional UPDATE takes
    /// the expired row (three rounds at most, after which the INSERT's error is returned, e.g.
    /// a missing permission).
    pub async fn acquire_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: Duration,
    ) -> ConnectorResult<bool> {
        self.acquire_pipe_lease_observed(pipe, holder, ttl, &|| {})
            .await
    }

    /// [`SqlConnector::acquire_pipe_lease`] with a test seam: `after_insert_conflict` runs after
    /// a failed INSERT and before the contention check (tests sleep past the TTL there to
    /// reproduce the expire-between-statements window deterministically).
    #[doc(hidden)]
    pub async fn acquire_pipe_lease_observed(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: Duration,
        after_insert_conflict: &(dyn Fn() + Sync),
    ) -> ConnectorResult<bool> {
        self.ensure_schema().await?;
        if holder.is_empty() || holder.len() > 256 || ttl.is_zero() {
            return Err(be(
                "A lease requires a nonempty holder (at most 256 bytes) and positive TTL.",
            ));
        }
        self.ensure_leases().await?;
        // Hash holders to keep identity case-sensitive even on case-insensitive collations.
        let holder = hex::encode(Sha256::digest(holder.as_bytes()));
        let key = pipe_lease_key(
            self.schema(),
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        )?;
        let ttl = i64::try_from(ttl.as_micros().max(1)).map_err(be)?;
        let p = |n| placeholder(self.flavor, n);
        let table = self.lease_table();
        let now = self.lease_clock();
        let update = format!(
            "UPDATE {table} SET holder={}, expires_us={now}+{} WHERE pipe_ref={} AND (holder={} OR expires_us <= {now})",
            p(1),
            p(2),
            p(3),
            p(4)
        );
        // A busy lease is the normal case under contention: where the flavor can, the INSERT
        // skips a conflicting row instead of raising (and logging) a server-side error.
        let on_conflict = match self.flavor.driver_family() {
            DriverFamily::Postgres | DriverFamily::Sqlite => " ON CONFLICT (pipe_ref) DO NOTHING",
            _ => "",
        };
        let insert = format!(
            "INSERT INTO {table} (pipe_ref, holder, expires_us) VALUES ({}, {}, {now}+{}){on_conflict}",
            p(1),
            p(2),
            p(3)
        );
        let live = format!(
            "SELECT holder FROM {table} WHERE pipe_ref={} AND expires_us > {now}",
            p(1)
        );
        let mut attempt = 0;
        loop {
            attempt += 1;
            let params = [
                SqlParam::Text(holder.clone()),
                SqlParam::Int(ttl),
                SqlParam::Text(key.clone()),
                SqlParam::Text(holder.clone()),
            ];
            match self.driver.exec_with(&update, &params).await {
                Ok(changed) if changed > 0 => return Ok(true),
                Ok(_) => {}
                Err(e)
                    if self.flavor.driver_family() == DriverFamily::Duckdb
                        && e.to_string().contains("Conflict on") =>
                {
                    // DuckDB uses optimistic transactions rather than waiting on a row lock.
                    // A concurrent takeover is a busy lease, not a connector failure.
                    let owner = self
                        .driver
                        .value_with(&live, &[SqlParam::Text(key.clone())])
                        .await
                        .map_err(be)?;
                    return Ok(
                        matches!(owner, Some(crate::driver::SqlValue::Text(owner)) if owner == holder),
                    );
                }
                Err(e) => return Err(be(e)),
            }
            let inserted = self
                .driver
                .exec_with(
                    &insert,
                    &[
                        SqlParam::Text(key.clone()),
                        SqlParam::Text(holder.clone()),
                        SqlParam::Int(ttl),
                    ],
                )
                .await;
            let e = match inserted {
                Ok(n) if n > 0 => return Ok(true),
                Ok(_) => be(format!("the lease row for {pipe} already exists")),
                Err(e) => be(e),
            };
            after_insert_conflict();
            // Confirm contention with a live row, so unrelated database failures propagate.
            match self
                .driver
                .value_with(&live, &[SqlParam::Text(key.clone())])
                .await
                .map_err(be)?
            {
                Some(crate::driver::SqlValue::Text(owner)) => return Ok(owner == holder),
                // The row expired after the UPDATE looked at it: the next UPDATE takes it over.
                _ if attempt < LEASE_ATTEMPTS => continue,
                _ => return Err(e),
            }
        }
    }

    /// Read-only check for whether a non-expired lease exists on `pipe` (for any holder when
    /// `holder` is `None`, or specifically for `holder` when `Some`). Does not create the lease
    /// table if it does not yet exist.
    pub async fn has_live_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: Option<&str>,
    ) -> ConnectorResult<bool> {
        self.ensure_schema().await?;
        let mut tables: Vec<String> = Vec::new();
        let mut seen_schemas: Vec<Option<&str>> = Vec::new();
        for candidate in [self.internal_schema(), self.schema()] {
            let eff = if self.flavor.no_schema() {
                None
            } else {
                candidate
            };
            if seen_schemas.contains(&eff) {
                continue;
            }
            seen_schemas.push(eff);
            let query =
                crate::queries::table::get_table_exists_query("mrsm_pipe_leases", self.flavor, eff);
            let df = self.driver.read_frame(&query).await.map_err(be)?;
            if df.height() > 0 {
                tables.push(self.lease_table_for(eff));
            }
        }
        if tables.is_empty() {
            return Ok(false);
        }
        let key = pipe_lease_key(
            self.schema(),
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        )?;
        let now = self.lease_clock();
        let hashed = holder.map(|h| hex::encode(Sha256::digest(h.as_bytes())));
        let mut checked_any = false;
        let mut last_err = None;
        for table in tables {
            let res = match &hashed {
                Some(h) => {
                    let sql = format!(
                        "SELECT holder FROM {table} WHERE pipe_ref={} AND holder={} AND expires_us > {now}",
                        placeholder(self.flavor, 1),
                        placeholder(self.flavor, 2)
                    );
                    self.driver
                        .value_with(
                            &sql,
                            &[SqlParam::Text(key.clone()), SqlParam::Text(h.clone())],
                        )
                        .await
                        .map_err(be)
                }
                None => {
                    let sql = format!(
                        "SELECT holder FROM {table} WHERE pipe_ref={} AND expires_us > {now}",
                        placeholder(self.flavor, 1)
                    );
                    self.driver
                        .value_with(&sql, &[SqlParam::Text(key.clone())])
                        .await
                        .map_err(be)
                }
            };
            match res {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => checked_any = true,
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(e) = last_err
            && !checked_any
        {
            return Err(e);
        }
        Ok(false)
    }

    /// Atomically finalize an unfinished engine run row (`WHERE finished IS NULL`) and its
    /// unfinished `pending`/`running` node rows inside a single write transaction. Using plain
    /// `UPDATE` avoids `ON CONFLICT` failures on compressed TimescaleDB hypertable chunks.
    pub async fn finalize_detached_engine_run(
        &self,
        instance_keys: &str,
        run_id: &str,
        finished: chrono::DateTime<chrono::Utc>,
        message: &str,
    ) -> ConnectorResult<Option<(bool, usize)>> {
        self.ensure_schema().await?;
        let Some(runs_pipe) = self.engine_state_pipe(instance_keys, "engine_runs") else {
            return Ok(Some((false, 0)));
        };
        let runs_sp = self.sql_pipe(&runs_pipe)?;
        let runs_schema = self.get_pipe_schema(&runs_sp);
        let runs_table = self.pipe_table_name(&runs_sp);
        let runs_eff = if self.flavor.no_schema() {
            None
        } else {
            runs_schema.as_deref()
        };

        let nodes_info = self
            .engine_state_pipe(instance_keys, "engine_nodes")
            .and_then(|p| self.sql_pipe(&p).ok())
            .map(|sp| {
                let schema = self.get_pipe_schema(&sp);
                let quoted = self.pipe_table_name(&sp);
                (sp.target, schema, quoted)
            });

        let mut tx = self.driver.begin_write().await.map_err(be)?;
        let runs_exists_q =
            crate::queries::table::get_table_exists_query(&runs_sp.target, self.flavor, runs_eff);
        let runs_exists = tx.read_frame(&runs_exists_q).await.map_err(be)?.height() > 0;
        if !runs_exists {
            tx.rollback().await.map_err(be)?;
            return Ok(Some((false, 0)));
        }

        let p = |n| placeholder(self.flavor, n);
        let update_run_sql = format!(
            "UPDATE {runs_table} SET finished = {}, success = {}, message = {} WHERE run_id = {} AND finished IS NULL",
            p(1),
            p(2),
            p(3),
            p(4)
        );
        let run_updated = tx
            .exec_with(
                &update_run_sql,
                &[
                    SqlParam::TimestampTz(finished),
                    SqlParam::Bool(false),
                    SqlParam::Text(message.to_string()),
                    SqlParam::Text(run_id.to_string()),
                ],
            )
            .await
            .map_err(be)?;

        let mut nodes_updated = 0usize;
        if run_updated > 0
            && let Some((nodes_raw, nodes_schema, nodes_table)) = nodes_info
        {
            let nodes_eff = if self.flavor.no_schema() {
                None
            } else {
                nodes_schema.as_deref()
            };
            let nodes_exists_q =
                crate::queries::table::get_table_exists_query(&nodes_raw, self.flavor, nodes_eff);
            let nodes_exists = tx.read_frame(&nodes_exists_q).await.map_err(be)?.height() > 0;
            if nodes_exists {
                let update_nodes_sql = format!(
                    "UPDATE {nodes_table} SET status = {}, finished = COALESCE(finished, {}), message = COALESCE(message, {}) WHERE run_id = {} AND finished IS NULL AND (status = 'pending' OR status = 'running')",
                    p(1),
                    p(2),
                    p(3),
                    p(4)
                );
                let count = tx
                    .exec_with(
                        &update_nodes_sql,
                        &[
                            SqlParam::Text("failed".to_string()),
                            SqlParam::TimestampTz(finished),
                            SqlParam::Text(message.to_string()),
                            SqlParam::Text(run_id.to_string()),
                        ],
                    )
                    .await
                    .map_err(be)?;
                nodes_updated = count as usize;
            }
        }

        tx.commit().await.map_err(be)?;
        Ok(Some((run_updated > 0, nodes_updated)))
    }

    /// Release only this holder's lease; another holder's replacement cannot be removed.
    pub async fn release_pipe_lease(&self, pipe: &Pipe, holder: &str) -> ConnectorResult<bool> {
        self.ensure_schema().await?;
        self.ensure_leases().await?;
        // Hash holders to keep identity case-sensitive even on case-insensitive collations.
        let holder = hex::encode(Sha256::digest(holder.as_bytes()));
        let key = pipe_lease_key(
            self.schema(),
            pipe.connector_keys(),
            pipe.metric_key(),
            pipe.location_key(),
        )?;
        let sql = format!(
            "DELETE FROM {} WHERE pipe_ref={} AND holder={} AND expires_us > {}",
            self.lease_table(),
            placeholder(self.flavor, 1),
            placeholder(self.flavor, 2),
            self.lease_clock()
        );
        Ok(self
            .driver
            .exec_with(&sql, &[SqlParam::Text(key), SqlParam::Text(holder.clone())])
            .await
            .map_err(be)?
            > 0)
    }
}
