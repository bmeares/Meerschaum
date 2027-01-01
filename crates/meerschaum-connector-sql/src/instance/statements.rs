//! Run and log SQL statements, including catalog reads and capability checks.

use super::{SqlConnector, be, frame_docs, kv_int};
use crate::driver::{SqlParam, SqlTransaction, SqlValue};
use crate::error::Result;
use crate::flavor::DriverFamily;
use crate::queries::table::get_table_exists_query;
use meerschaum_connector::ConnectorResult;
use meerschaum_kernel::Frame;

impl SqlConnector {
    /// Start recording every executed statement.
    pub fn enable_query_log(&self) {
        self.state.lock().expect("state").query_log = Some(Vec::new());
    }

    /// Return and clear the recorded statements.
    pub fn take_query_log(&self) -> Vec<String> {
        self.state
            .lock()
            .expect("state")
            .query_log
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    pub(super) fn log(&self, sql: &str) {
        // Debug output for the statement comes from the driver (every statement passes it).
        if let Some(log) = self.state.lock().expect("state").query_log.as_mut() {
            log.push(sql.to_string());
        }
        // Every statement passes here first: a DDL forgets the catalog answers about its tables.
        self.note_catalog_statement(sql);
    }

    // ------------------------------------------------------------------------------------------
    // `_sql.py` essentials: `exec`, `exec_queries`, `value`, `read` with Python's failure modes.
    // ------------------------------------------------------------------------------------------

    /// `self.exec(query, silent=True)`: the rows affected, or `None` on failure.
    pub async fn exec(&self, sql: &str) -> Option<u64> {
        self.exec_checked(sql).await.ok()
    }

    /// [`exec`](Self::exec) keeping the failure, for callers that report its cause (a
    /// scoped write refused by its authority check, a database error).
    pub async fn exec_checked(&self, sql: &str) -> crate::Result<u64> {
        self.log(sql);
        let result = self.driver.exec(sql).await;
        self.note_catalog_statement(sql);
        if let Err(e) = &result {
            self.forget_catalog_failed(sql);
            tracing::debug!("Failed to execute query:\n{sql}\n{e}");
        }
        result
    }

    /// `self.exec(query)` with bound parameters.
    pub async fn exec_params(&self, sql: &str, params: &[SqlParam]) -> Option<u64> {
        self.exec_params_checked(sql, params).await.ok()
    }

    /// [`exec_params`](Self::exec_params) keeping the failure (see
    /// [`exec_checked`](Self::exec_checked)).
    pub async fn exec_params_checked(&self, sql: &str, params: &[SqlParam]) -> crate::Result<u64> {
        self.log(sql);
        let result = self.driver.exec_with(sql, params).await;
        self.note_catalog_statement(sql);
        if let Err(e) = &result {
            self.forget_catalog_failed(sql);
            tracing::warn!("Failed to execute query:\n{sql}\n{e}");
        }
        result
    }

    /// `self.exec_queries(queries, break_on_error, rollback)`.
    pub async fn exec_queries(
        &self,
        queries: &[String],
        break_on_error: bool,
        rollback: bool,
    ) -> Vec<Option<u64>> {
        for q in queries {
            self.log(q);
        }
        if queries.is_empty() {
            return Vec::new();
        }
        let result = self
            .driver
            .exec_queries(queries, break_on_error, rollback)
            .await;
        for q in queries {
            self.note_catalog_statement(q);
        }
        match result {
            Ok(r) => {
                for (q, res) in queries.iter().zip(&r) {
                    if res.is_none() {
                        self.forget_catalog_failed(q);
                    }
                }
                r
            }
            Err(e) => {
                for q in queries {
                    self.forget_catalog_failed(q);
                }
                tracing::warn!("Failed to execute queries:\n{e}");
                vec![None]
            }
        }
    }

    /// `all(self.exec_queries(...))`.
    pub async fn exec_queries_all(
        &self,
        queries: &[String],
        break_on_error: bool,
        rollback: bool,
    ) -> bool {
        self.exec_queries(queries, break_on_error, rollback)
            .await
            .iter()
            .all(Option::is_some)
    }

    /// `self.value(query, silent=True)`: errors become `None`.
    pub async fn value(&self, sql: &str) -> Option<SqlValue> {
        self.log(sql);
        match self.driver.value(sql).await {
            Ok(v) => v.filter(|v| !v.is_null()),
            Err(e) => {
                self.forget_catalog_failed(sql);
                tracing::debug!("Failed to fetch value:\n{sql}\n{e}");
                None
            }
        }
    }

    /// `self.value(query)` with bound parameters.
    pub async fn value_params(
        &self,
        sql: &str,
        params: &[SqlParam],
    ) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value_with(sql, params)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// `self.read(query)` as a kernel frame.
    pub async fn read(&self, sql: &str) -> Result<Frame> {
        self.log(sql);
        let result = self.driver.read_frame(sql).await;
        if result.is_err() {
            self.forget_catalog_failed(sql);
        }
        result
    }

    /// `self.read(query)` with bound parameters.
    pub async fn read_params(&self, sql: &str, params: &[SqlParam]) -> Result<Frame> {
        self.log(sql);
        let result = self.driver.read_frame_with(sql, params).await;
        if result.is_err() {
            self.forget_catalog_failed(sql);
        }
        result
    }

    /// [`read`](SqlConnector::read) for a catalog query (explicit result columns, text that
    /// repeats): prepared once per pooled connection on PostgreSQL
    /// (see [`crate::driver::SqlDriver::read_frame_catalog`]).
    pub async fn read_catalog(&self, sql: &str) -> Result<Frame> {
        self.log(sql);
        self.driver.read_frame_catalog(sql).await
    }

    /// [`read_params`](SqlConnector::read_params) for a catalog query (see
    /// [`read_catalog`](SqlConnector::read_catalog)).
    pub async fn read_params_catalog(&self, sql: &str, params: &[SqlParam]) -> Result<Frame> {
        self.log(sql);
        self.driver.read_frame_with_catalog(sql, params).await
    }

    /// [`value`](SqlConnector::value) for a catalog query (see
    /// [`read_catalog`](SqlConnector::read_catalog)).
    pub async fn value_catalog(&self, sql: &str) -> Option<SqlValue> {
        self.log(sql);
        match self.driver.value_catalog(sql).await {
            Ok(v) => v.filter(|v| !v.is_null()),
            Err(e) => {
                tracing::debug!("Failed to fetch value:\n{sql}\n{e}");
                None
            }
        }
    }

    /// [`value_params`](SqlConnector::value_params) for a catalog query (see
    /// [`read_catalog`](SqlConnector::read_catalog)).
    pub async fn value_params_catalog(
        &self,
        sql: &str,
        params: &[SqlParam],
    ) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value_with_catalog(sql, params)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// `table_exists(table, self, schema)` (`utils/sql.py`). A table seen within
    /// `settings.catalog_cache_seconds` is not asked about again (see `instance/catalog.rs`).
    pub async fn table_exists(&self, table: &str, schema: Option<&str>) -> bool {
        let schema = if self.flavor.no_schema() {
            None
        } else {
            schema
        };
        let ttl = self.catalog_ttl();
        let generation = {
            let cache = self.catalog();
            if ttl.is_some_and(|ttl| cache.exists(table, schema, ttl)) {
                return true;
            }
            cache.generation()
        };
        let query = get_table_exists_query(table, self.flavor, schema);
        let exists = self.value_catalog(&query).await.is_some();
        if exists && ttl.is_some() {
            self.catalog().put_exists(table, schema, generation);
        }
        exists
    }

    /// [`table_exists`](SqlConnector::table_exists) that reports a failed query (an unreachable
    /// database, a permission error) as an error instead of "no table": the reads `Pipe`
    /// methods make (`get_data`, `get_rowcount`, `get_sync_time`) raise database errors. Shares
    /// `table_exists`' cache of tables seen.
    pub async fn table_exists_checked(
        &self,
        table: &str,
        schema: Option<&str>,
    ) -> ConnectorResult<bool> {
        let schema = if self.flavor.no_schema() {
            None
        } else {
            schema
        };
        // A table seen within `settings.catalog_cache_seconds` is not asked about again (only
        // positive answers are kept; see `instance/catalog.rs`).
        let ttl = self.catalog_ttl();
        let generation = {
            let cache = self.catalog();
            if ttl.is_some_and(|ttl| cache.exists(table, schema, ttl)) {
                return Ok(true);
            }
            cache.generation()
        };
        let query = get_table_exists_query(table, self.flavor, schema);
        self.log(&query);
        let exists = self
            .driver
            .value_catalog(&query)
            .await
            .map_err(be)?
            .is_some_and(|v| !v.is_null());
        if exists && ttl.is_some() {
            self.catalog().put_exists(table, schema, generation);
        }
        Ok(exists)
    }

    /// [`value`](SqlConnector::value) that returns the database error instead of `None`.
    pub async fn value_checked(&self, sql: &str) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value(sql)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// [`value_catalog`](SqlConnector::value_catalog) that returns the database error instead
    /// of `None`.
    pub async fn value_catalog_checked(&self, sql: &str) -> ConnectorResult<Option<SqlValue>> {
        self.log(sql);
        Ok(self
            .driver
            .value_catalog(sql)
            .await
            .map_err(be)?
            .filter(|v| !v.is_null()))
    }

    /// `self.db_version`.
    pub async fn db_version(&self) -> Option<String> {
        if let Some(v) = self.state.lock().expect("state").db_version.clone() {
            return Some(v);
        }
        let query = crate::queries::table::get_db_version_query(self.flavor);
        let v = self.value(&query).await.map(|v| v.to_string())?;
        // PARITY: `get_db_version` returns the server's version string as is.
        self.state.lock().expect("state").db_version = Some(v.clone());
        Some(v)
    }

    /// Whether the PostGIS geometry lookup
    /// ([`get_postgis_geo_columns_types_query`](crate::queries::table::get_postgis_geo_columns_types_query))
    /// can run here: asked once per connector
    /// ([`POSTGIS_CATALOG_QUERY`](crate::queries::table::POSTGIS_CATALOG_QUERY)) and remembered.
    /// `false` outside the PostgreSQL family and while the database cannot answer (not
    /// remembered then). With `tx`, the question is asked in that transaction (it cannot fail
    /// there), so no second connection is taken while the transaction holds one.
    pub(crate) async fn postgis_catalog(&self, tx: Option<&mut SqlTransaction>) -> bool {
        if self.flavor.driver_family() != DriverFamily::Postgres {
            return false;
        }
        if let Some(known) = self.state.lock().expect("state").postgis_catalog {
            return known;
        }
        let query = crate::queries::table::POSTGIS_CATALOG_QUERY;
        let frame = match tx {
            Some(t) => t.read_frame(query).await,
            None => self.driver.read_frame_catalog(query).await,
        };
        let Some(exists) = frame.ok().and_then(|df| {
            frame_docs(&df)
                .first()
                .and_then(|d| kv_int(d.get("exists")))
        }) else {
            return false;
        };
        let exists = exists == 1;
        self.state.lock().expect("state").postgis_catalog = Some(exists);
        exists
    }
}
