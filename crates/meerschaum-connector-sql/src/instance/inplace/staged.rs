//! The staged tables of an in-place sync and the transaction that merges them: how it runs a
//! statement and settles the tables, their column types, and how these meet the declared ones.

use std::sync::Mutex;
use std::time::Duration;

use indexmap::IndexMap;
use meerschaum_core::dtypes::{are_dtypes_equal, get_pd_type_from_db_type, is_dtype_numeric};

use crate::driver::SqlTransaction;
use crate::dtypes::get_db_type_from_pd_type;
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::table::{ColumnTypeRow, cols_types_from_rows, get_table_cols_types_query};

use super::super::data::PipeState;
use super::super::sync::schema::{explicit_declared_dtypes, pg_explicit_using_expr};
use super::super::{SqlConnector, frame_docs, kv_int, kv_str};

/// `session_execute(session, query, with_results=True)`: run one statement in the transaction,
/// rolling it back on failure. Returns the rows affected (`-1` for `CREATE TABLE ... AS` on SQLite,
/// as `sqlite3` reports it).
pub(super) async fn session_execute(
    conn: &SqlConnector,
    tx: &mut Option<SqlTransaction>,
    query: &str,
    flavor: Flavor,
) -> Result<i64, String> {
    let Some(t) = tx.as_mut() else {
        return Err("Failed to execute queries.\nThe session was rolled back.".into());
    };
    let result = t.exec(query).await;
    conn.note_catalog_statement(query);
    if result.is_err() {
        conn.forget_catalog_failed(query);
    }
    match result {
        Ok(n) => {
            let ctas = query
                .trim_start()
                .to_uppercase()
                .starts_with("CREATE TABLE");
            if ctas && flavor.driver_family() == DriverFamily::Sqlite {
                Ok(-1)
            } else {
                Ok(n as i64)
            }
        }
        Err(e) => {
            if let Some(t) = tx.take() {
                let _ = t.rollback().await;
            }
            Err(format!("Failed to execute queries.\n{e}"))
        }
    }
}

/// How often a running sync renews the records of its staged tables: several times within the
/// shortest age at which another process takes a record for left behind.
#[cfg(not(test))]
const RENEW_EVERY: Duration = Duration::from_secs(60);
#[cfg(test)]
const RENEW_EVERY: Duration = Duration::from_millis(100);

/// The staged tables of one running sync that `mrsm_temp_tables` holds a record of.
#[derive(Debug, Default)]
pub(super) struct RecordedTables(Mutex<Vec<String>>);

impl RecordedTables {
    pub(super) fn add(&self, table: &str) {
        self.0.lock().expect("recorded").push(table.to_string());
    }

    fn names(&self) -> Vec<String> {
        self.0.lock().expect("recorded").clone()
    }
}

/// Whether `CREATE TABLE` and `DROP TABLE` commit the transaction they run in.
fn ddl_commits(flavor: Flavor) -> bool {
    matches!(
        flavor.driver_family(),
        DriverFamily::Mysql | DriverFamily::Oracle
    )
}

impl SqlConnector {
    /// Open the transaction of the merge. On MySQL and MariaDB each `CREATE TABLE ... AS` that
    /// staged the rows ended the one before it, after which every statement would commit alone.
    pub(super) async fn begin_merge(&self, tx: &mut Option<SqlTransaction>) -> Result<(), String> {
        if self.flavor.driver_family() == DriverFamily::Mysql {
            session_execute(self, tx, "START TRANSACTION", self.flavor).await?;
        }
        Ok(())
    }

    /// Note a table the sync is about to stage. Where creating it commits it (MySQL, MariaDB,
    /// Oracle), it is recorded first, so that a later sync drops it if this process dies.
    pub(super) async fn stage(
        &self,
        tx: &mut Option<SqlTransaction>,
        staged: &mut Vec<String>,
        table: &String,
        recorded: &RecordedTables,
    ) {
        // An instance that refused the first record refuses the others.
        let writable = staged.is_empty() || !recorded.names().is_empty();
        staged.push(table.clone());
        if ddl_commits(self.flavor) && writable {
            self.record_staged(tx, std::slice::from_ref(table), recorded)
                .await;
        }
    }

    /// Record the staged tables that are not yet, in the transaction which commits them. An
    /// instance without `mrsm_temp_tables` (or where it cannot be written) syncs all the same.
    /// Nothing on the PostgreSQL family, SQL Server and DuckDB, where a failed insert would abort
    /// the transaction: tables that outlive theirs are recorded before it (`record_apart`).
    pub(super) async fn record_staged(
        &self,
        tx: &mut Option<SqlTransaction>,
        tables: &[String],
        recorded: &RecordedTables,
    ) {
        let Some(t) = tx.as_mut().filter(|_| {
            ddl_commits(self.flavor) || self.flavor.driver_family() == DriverFamily::Sqlite
        }) else {
            return;
        };
        let names = recorded.names();
        let rows = self.temp_table_rows(tables, false);
        for (table, (query, params)) in tables.iter().zip(rows) {
            if names.contains(table) {
                continue;
            }
            if let Err(e) = t.exec_with(&query, &params).await {
                meerschaum_core::dprint!("Failed to record the staged table '{table}': {e}");
                return;
            }
            recorded.add(table);
        }
    }

    /// Record the first staged table on DuckDB, which commits it before the merge (so that its
    /// next snapshot sees the target's new columns). Before the transaction, as an insert that
    /// fails would abort it.
    pub(super) async fn record_early(&self, table: &String, recorded: &RecordedTables) {
        if self.flavor == Flavor::Duckdb {
            self.record_apart(table, recorded).await;
        }
    }

    /// Record a table in a transaction of its own before it is staged, such as that of a first
    /// sync, whose statements commit one by one.
    pub(super) async fn record_apart(&self, table: &String, recorded: &RecordedTables) {
        let (ok, msg) = self
            .log_temporary_tables_creation(std::slice::from_ref(table), false, false)
            .await;
        if ok {
            recorded.add(table);
        } else {
            meerschaum_core::dprint!("{msg}");
        }
    }

    /// Run `sync` while renewing the records of its staged tables, so that no other process takes
    /// them for left behind however long it runs. They age once it ends or is cancelled.
    pub(super) async fn renewing_staged<T>(
        &self,
        recorded: &RecordedTables,
        sync: impl Future<Output = T>,
    ) -> T {
        let renew = Box::pin(async {
            loop {
                tokio::time::sleep(RENEW_EVERY).await;
                for (query, params) in self.renew_temp_table_rows(&recorded.names()) {
                    if let Err(e) = self.driver().exec_with(&query, &params).await {
                        meerschaum_core::dprint!("Failed to renew the staged tables: {e}");
                    }
                }
            }
        });
        tokio::select! {
            biased;
            result = sync => result,
            () = renew => unreachable!("the renewal never ends"),
        }
    }

    /// Settle the staged tables in the merge's transaction, so that none outlives a process
    /// which dies after the commit: drop them (and on SQLite their records, which adds no
    /// commit). Returns those left for the clean-up after the commit: all of them where a drop
    /// would commit the transaction, else those whose records remain. An error may have aborted
    /// the transaction, which must not be committed.
    pub(super) async fn settle_staged(
        &self,
        tx: &mut Option<SqlTransaction>,
        tables: &[String],
        recorded: &RecordedTables,
    ) -> Result<Vec<String>, String> {
        if tables.is_empty() || ddl_commits(self.flavor) {
            return Ok(tables.to_vec());
        }
        let names: Vec<String> = tables
            .iter()
            .map(|table| sql_item_name(table, self.flavor, self.internal_schema()))
            .collect();
        let queries = match self.flavor.driver_family() {
            DriverFamily::Postgres => {
                vec![format!("DROP TABLE IF EXISTS {}", names.join(", "))]
            }
            _ => names
                .iter()
                .map(|name| format!("DROP TABLE IF EXISTS {name}"))
                .collect(),
        };
        for query in &queries {
            self.log(query);
            session_execute(self, tx, query, self.flavor).await?;
        }
        // Elsewhere a failed statement (on DuckDB, a conflict with the renewal) would abort the
        // transaction.
        if self.flavor.driver_family() != DriverFamily::Sqlite {
            return Ok(recorded.names());
        }
        for (query, params) in self.delete_temp_table_rows(&recorded.names()) {
            if let Some(t) = tx.as_mut()
                && let Err(e) = t.exec_with(&query, &params).await
            {
                meerschaum_core::dprint!("Failed to remove the staged tables' records: {e}");
            }
        }
        Ok(Vec::new())
    }

    /// Drop the staged tables that are `ready_to_drop` with their records. The others (of a sync
    /// that failed) are recorded, if they are not yet, and dropped once their records are stale.
    pub(super) async fn clean_up_staged(
        &self,
        tables: Vec<String>,
        ready_to_drop: bool,
        create: bool,
        recorded: &RecordedTables,
    ) {
        let names = recorded.names();
        let (written, unwritten): (Vec<String>, Vec<String>) =
            tables.into_iter().partition(|table| names.contains(table));
        if ready_to_drop {
            self.record_temp_tables(&written, true);
            self.stage_temp_tables_for_drop(&unwritten);
        } else if !unwritten.is_empty() {
            let (ok, msg) = self
                .log_temporary_tables_creation(&unwritten, false, create)
                .await;
            if !ok {
                tracing::warn!("{msg}");
            }
        }
        let (ok, msg) = self.drop_old_temporary_tables(false).await;
        if !ok {
            tracing::warn!("{msg}");
        }
    }

    /// The `NUMERIC` columns declared as `float` (PostgreSQL family): `CREATE TABLE ... AS` made
    /// them so because the definition yields `NUMERIC`. They hold every `float`, and rewriting
    /// them would lose digits (and fail on compressed chunks).
    pub(super) fn numeric_floats(
        &self,
        sp: &SqlPipe,
        cols_types: &IndexMap<String, String>,
    ) -> Vec<String> {
        if self.flavor.driver_family() != DriverFamily::Postgres {
            return Vec::new();
        }
        explicit_declared_dtypes(sp, cols_types, &IndexMap::new())
            .into_iter()
            .filter(|(col, declared)| {
                are_dtypes_equal(declared, "float")
                    && matches!(
                        cols_types[col].trim().to_ascii_uppercase().as_str(),
                        "NUMERIC" | "DECIMAL"
                    )
            })
            .map(|(col, _)| col)
            .collect()
    }

    /// Convert the staged columns whose type is not the declared one (PostgreSQL family).
    /// Numbers of any type compare with each other, and geometries keep their own rules.
    /// Returns the staged table's types.
    pub(super) async fn convert_staged(
        &self,
        tx: &mut Option<SqlTransaction>,
        staged: &str,
        mut cols_types: IndexMap<String, String>,
        sp: &SqlPipe,
        state: &PipeState,
    ) -> Result<IndexMap<String, String>, String> {
        if self.flavor.driver_family() != DriverFamily::Postgres {
            return Ok(cols_types);
        }
        let declared = explicit_declared_dtypes(sp, &state.cols_types, &IndexMap::new());
        for (col, dtype) in &declared {
            let Some(staged_type) = cols_types.get(col) else {
                continue;
            };
            let staged_dtype = get_pd_type_from_db_type(staged_type, true);
            if are_dtypes_equal(&staged_dtype, dtype)
                || (is_dtype_numeric(&staged_dtype) && is_dtype_numeric(dtype))
                || [staged_dtype.as_str(), dtype]
                    .iter()
                    .any(|t| t.starts_with("geometry") || t.starts_with("geography"))
            {
                continue;
            }
            let target = get_db_type_from_pd_type(dtype, Some(self.flavor));
            let name = sql_item_name(col, self.flavor, None);
            let query = format!(
                "ALTER TABLE {staged}\nALTER COLUMN {name} TYPE {target} USING {}",
                pg_explicit_using_expr(&name, staged_type, &target)
            );
            self.log(&query);
            session_execute(self, tx, &query, self.flavor)
                .await
                .map_err(|e| {
                    format!("Failed to convert the definition's column '{col}' to its dtype '{dtype}'.\n{e}")
                })?;
            cols_types.insert(col.clone(), target);
        }
        Ok(cols_types)
    }

    /// `get_table_cols_types(table, connectable=session, schema, database)` inside an open
    /// transaction (the temporary tables are not visible to other connections yet).
    pub(super) async fn tx_table_cols_types(
        &self,
        tx: &mut Option<SqlTransaction>,
        table: &str,
        schema: Option<&str>,
    ) -> IndexMap<String, String> {
        let Some(t) = tx.as_mut() else {
            return IndexMap::new();
        };
        let query = get_table_cols_types_query(table, self.flavor);
        let Ok(df) = t.read_frame(&query).await else {
            return IndexMap::new();
        };
        let rows: Vec<ColumnTypeRow> = frame_docs(&df)
            .iter()
            .filter_map(|d| {
                Some(ColumnTypeRow {
                    database: kv_str(d.get("database")),
                    schema: kv_str(d.get("schema")),
                    table: kv_str(d.get("table")),
                    column: kv_str(d.get("column"))?,
                    type_: kv_str(d.get("type")).unwrap_or_default(),
                    numeric_precision: kv_int(d.get("numeric_precision")),
                    numeric_scale: kv_int(d.get("numeric_scale")),
                })
            })
            .collect();
        let database = match self.flavor {
            Flavor::Sqlite | Flavor::Geopackage | Flavor::Duckdb | Flavor::Oracle => None,
            _ => self.database(),
        };
        // NOTE: Check for PostGIS GEOMETRY columns. Only where PostGIS is installed: the lookup
        // fails without its views, and a failed statement aborts the sync's transaction.
        let mut geometry = IndexMap::new();
        if self.flavor.driver_family() == DriverFamily::Postgres
            && crate::queries::table::needs_postgis_lookup(&rows)
            && Box::pin(self.postgis_catalog(tx.as_mut())).await
        {
            let ischema = crate::queries::table::introspection_schema(self.flavor, schema);
            if let Ok(q) = crate::queries::table::get_postgis_geo_columns_types_query(
                table,
                ischema.as_deref(),
            ) && let Some(t) = tx.as_mut()
                && let Ok(gdf) = t.read_frame(&q).await
            {
                let geo_rows: Vec<(String, String, String, Option<i64>)> = frame_docs(&gdf)
                    .iter()
                    .filter_map(|d| {
                        Some((
                            kv_str(d.get("column"))?,
                            kv_str(d.get("func"))?,
                            kv_str(d.get("type")).unwrap_or_default(),
                            kv_int(d.get("srid")),
                        ))
                    })
                    .collect();
                geometry = crate::queries::table::postgis_geo_columns_types_from_rows(&geo_rows);
            }
        }
        cols_types_from_rows(&rows, self.flavor, schema, database, &geometry)
    }
}
