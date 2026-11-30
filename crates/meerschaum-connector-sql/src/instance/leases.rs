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
