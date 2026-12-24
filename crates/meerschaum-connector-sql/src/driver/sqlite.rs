//! SQLite family (`sqlite`, `geopackage`) over `sqlx::sqlite`.
//!
//! SQLite is dynamically typed: a column's kind comes from its declared type (as sqlx reports
//! it) and is refined from the first batch's storage classes; mismatched cells are coerced.

use std::str::FromStr;

use sqlx::sqlite::{
    Sqlite, SqliteColumn, SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow,
};
use sqlx::{Column, Row, TypeInfo, ValueRef};

use super::SqlValue;
use super::backend::Backend;
use super::batch::{ColumnKind, ColumnPlan, text_has_offset};
use crate::error::{Result, SqlError};
use crate::uri::ConnectionSpec;

pub(crate) struct SqliteBackend;

/// A statement that reads the database, so the connection reloads its schema if another
/// connection changed it (see [`refresh_schema_on_acquire`]).
const SCHEMA_REFRESH: &str = "SELECT 1 FROM sqlite_master LIMIT 1";

/// How many pages a transaction may change in memory before SQLite writes some of them to the
/// file (256 MiB of 4 KiB pages). That early write locks out every reader until the commit, the
/// API's own credential check included; SQLite's default is the 2 MiB page cache. Not a multiple
/// of 256: SQLite 3.51 takes the low byte for the pragma's on / off switch as well.
const CACHE_SPILL_PAGES: &str = "65535";

pub(crate) fn connect_options(spec: &ConnectionSpec) -> Result<SqliteConnectOptions> {
    let resolved = spec.resolved_database()?;
    let database = resolved.as_deref().unwrap_or(":memory:");
    let opts = if database == ":memory:" || database.is_empty() {
        SqliteConnectOptions::from_str("sqlite::memory:")?
    } else {
        SqliteConnectOptions::new()
            .filename(database)
            .create_if_missing(true)
    };
    // Python's `sqlite3` leaves foreign keys off and keeps the rollback journal (`DELETE`);
    // sqlx turns foreign keys on and switches files to WAL by default.
    Ok(opts
        .row_buffer_size(1024)
        .foreign_keys(false)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Delete)
        .pragma("cache_spill", CACHE_SPILL_PAGES))
}

/// Diagnostic connections must not create a file or change an existing journal mode.
/// In particular, applying the normal connector's DELETE pragma to a WAL database changes
/// its persistent configuration (or fails while another client holds the WAL open).
pub(crate) fn read_only_connect_options(spec: &ConnectionSpec) -> Result<SqliteConnectOptions> {
    let database = spec.resolved_database()?;
    Ok(SqliteConnectOptions::new()
        .filename(database.as_deref().unwrap_or(":memory:"))
        .read_only(true)
        .create_if_missing(false)
        .foreign_keys(false)
        .pragma("query_only", "ON"))
}

/// The pool options: every idle connection reloads a changed schema before it is handed out
/// ([`refresh_schema_on_acquire`]), and on `geopackage` every connection gets the GeoPackage SQL
/// functions the R-tree triggers call.
pub(crate) fn pool_options(spec: &ConnectionSpec) -> SqlitePoolOptions {
    let pool =
        refresh_schema_on_acquire(SqlitePoolOptions::new().max_connections(spec.max_connections()));
    if spec.flavor == crate::flavor::Flavor::Geopackage {
        pool.after_connect(|conn, _meta| {
            Box::pin(async move { super::gpkg_functions::register(conn).await })
        })
    } else {
        pool
    }
}

/// Make every idle connection the pool hands out reload the schema if another connection changed
/// it since.
///
/// A SQLite connection prepares a statement against the schema it loaded last and checks the
/// schema cookie only when a statement runs. On a pooled connection that has not run anything
/// since another connection committed `ALTER TABLE ... ADD COLUMN "c"`, `SELECT "c"` therefore
/// prepares `"c"` as a string literal (SQLite's double-quoted string fallback); the step then
/// re-prepares it against the new schema and returns the column's values, but `sqlx` keeps the
/// result column names of the first prepare, so the column comes back named `"c"` (quotes
/// included). Running a statement on checkout reloads the schema first. The statement replaces
/// `sqlx`'s idle ping: a connection it fails on is closed.
pub(crate) fn refresh_schema_on_acquire(pool: SqlitePoolOptions) -> SqlitePoolOptions {
    pool.test_before_acquire(false)
        .before_acquire(|connection, _meta| {
            Box::pin(async move {
                sqlx::Executor::execute(connection, sqlx::raw_sql(SCHEMA_REFRESH)).await?;
                Ok(true)
            })
        })
}

pub(crate) async fn connect(spec: &ConnectionSpec) -> Result<SqlitePool> {
    let opts = connect_options(spec)?;
    let mut pool = pool_options(spec);
    if spec.max_connections() == 1 {
        // Keep the single in-memory connection (and therefore the database) alive.
        pool = pool
            .min_connections(1)
            .idle_timeout(None)
            .max_lifetime(None);
    }
    Ok(pool.connect_with(opts).await?)
}

/// The declared kind for a column, or `None` when it must be inferred from the values.
pub(crate) fn declared_kind(type_name: &str) -> Option<ColumnKind> {
    Some(match type_name.to_ascii_uppercase().as_str() {
        "INTEGER" => ColumnKind::Int64,
        "REAL" => ColumnKind::Float64,
        "TEXT" => ColumnKind::Utf8,
        "BLOB" => ColumnKind::Bytes,
        "BOOLEAN" => ColumnKind::Boolean,
        "DATE" => ColumnKind::Date,
        "TIME" => ColumnKind::Time,
        "DATETIME" => ColumnKind::Timestamp,
        "NUMERIC" => ColumnKind::Decimal,
        _ => return None,
    })
}

/// Sentinel kind for "infer from values" during planning.
const INFER: ColumnKind = ColumnKind::Raw;

#[derive(Default)]
struct Classes {
    int: bool,
    float: bool,
    text: bool,
    blob: bool,
}

fn classes(cells: &[SqlValue]) -> Classes {
    let mut c = Classes::default();
    for cell in cells {
        match cell {
            SqlValue::Int(_) => c.int = true,
            SqlValue::Float(_) => c.float = true,
            SqlValue::Text(_) => c.text = true,
            SqlValue::Bytes(_) => c.blob = true,
            _ => {}
        }
    }
    c
}

fn numeric_text(cells: &[SqlValue]) -> bool {
    cells.iter().all(|c| match c {
        SqlValue::Text(s) => s.trim().parse::<f64>().is_ok(),
        _ => true,
    })
}

fn infer_kind(cells: &[SqlValue]) -> ColumnKind {
    let c = classes(cells);
    match (c.int, c.float, c.text, c.blob) {
        (false, false, false, false) => ColumnKind::Utf8,
        (true, false, false, false) => ColumnKind::Int64,
        (_, true, false, false) => ColumnKind::Float64,
        (false, false, false, true) => ColumnKind::Bytes,
        _ => ColumnKind::Utf8,
    }
}

impl Backend for SqliteBackend {
    type DB = Sqlite;
    const DYNAMIC_TYPES: bool = true;
    const SCHEMA_REFRESH: Option<&'static str> = Some(SCHEMA_REFRESH);

    fn plan(columns: &[SqliteColumn]) -> Vec<ColumnPlan> {
        columns
            .iter()
            .map(|c| {
                let ty = c.type_info().name().to_string();
                ColumnPlan::new(c.name(), declared_kind(&ty).unwrap_or(INFER), ty)
            })
            .collect()
    }

    fn cell(row: &SqliteRow, idx: usize, plan: &ColumnPlan) -> Result<SqlValue> {
        let raw = row.try_get_raw(idx)?;
        if raw.is_null() {
            return Ok(SqlValue::Null);
        }
        let storage = raw.type_info().name().to_string();
        let err = |e: sqlx::Error| SqlError::Conversion {
            column: plan.name.clone(),
            reason: e.to_string(),
        };
        // Decode by storage class; the batch builder coerces to the column's kind.
        Ok(match storage.as_str() {
            "INTEGER" => SqlValue::Int(row.try_get_unchecked::<i64, _>(idx).map_err(err)?),
            "REAL" => SqlValue::Float(row.try_get_unchecked::<f64, _>(idx).map_err(err)?),
            "BLOB" => SqlValue::Bytes(row.try_get_unchecked::<Vec<u8>, _>(idx).map_err(err)?),
            _ => SqlValue::Text(row.try_get_unchecked::<String, _>(idx).map_err(err)?),
        })
    }

    fn refine(plans: &mut [ColumnPlan], columns: &[Vec<SqlValue>]) {
        for (plan, cells) in plans.iter_mut().zip(columns) {
            let c = classes(cells);
            plan.kind = match plan.kind {
                INFER => infer_kind(cells),
                ColumnKind::Int64 if c.blob => ColumnKind::Utf8,
                ColumnKind::Int64 if c.text && !numeric_text(cells) => ColumnKind::Utf8,
                ColumnKind::Int64 if c.float || c.text => ColumnKind::Float64,
                ColumnKind::Float64 if c.blob || (c.text && !numeric_text(cells)) => {
                    ColumnKind::Utf8
                }
                ColumnKind::Timestamp => {
                    let texts: Vec<&str> = cells
                        .iter()
                        .filter_map(|c| match c {
                            SqlValue::Text(s) => Some(s.as_str()),
                            _ => None,
                        })
                        .collect();
                    if texts
                        .iter()
                        .any(|s| super::batch::parse_datetime_text(s).is_none())
                        || c.blob
                    {
                        ColumnKind::Utf8
                    } else if texts.iter().any(|s| text_has_offset(s)) {
                        ColumnKind::TimestampTz
                    } else {
                        ColumnKind::Timestamp
                    }
                }
                ColumnKind::Decimal if c.blob || (c.text && !numeric_text(cells)) => {
                    ColumnKind::Utf8
                }
                other => other,
            };
        }
    }

    fn array(rows: &[SqliteRow], idx: usize, plan: &ColumnPlan) -> Result<arrow::array::ArrayRef> {
        use arrow::array::*;
        use std::sync::Arc;
        macro_rules! primitive {
            ($builder:ty, $ty:ty) => {{
                let mut b = <$builder>::with_capacity(rows.len());
                for row in rows {
                    b.append_option(row.try_get_unchecked::<Option<$ty>, _>(idx)?);
                }
                return Ok(Arc::new(b.finish()));
            }};
        }
        // SQLite affinity is advisory. Preserve coercion when later batches change storage.
        let compatible = rows.iter().all(|row| {
            row.try_get_raw(idx).is_ok_and(|v| {
                v.is_null()
                    || match plan.kind {
                        ColumnKind::Int64 => v.type_info().name() == "INTEGER",
                        ColumnKind::Float64 => matches!(v.type_info().name(), "INTEGER" | "REAL"),
                        ColumnKind::Utf8 | ColumnKind::Timestamp | ColumnKind::TimestampTz => {
                            v.type_info().name() == "TEXT"
                        }
                        ColumnKind::Bytes => v.type_info().name() == "BLOB",
                        _ => false,
                    }
            })
        });
        if compatible {
            match plan.kind {
                ColumnKind::Int64 => primitive!(Int64Builder, i64),
                ColumnKind::Float64 => primitive!(Float64Builder, f64),
                ColumnKind::Timestamp | ColumnKind::TimestampTz => {
                    let mut b = TimestampMicrosecondBuilder::with_capacity(rows.len());
                    for row in rows {
                        let value = row.try_get::<Option<&str>, _>(idx)?;
                        let dt = value
                            .map(|s| {
                                super::batch::parse_datetime_text(s)
                                    .and_then(|(n, offset)| match offset {
                                        Some(o) => {
                                            use chrono::TimeZone;
                                            o.from_local_datetime(&n)
                                                .single()
                                                .map(|d| d.timestamp_micros())
                                        }
                                        None => Some(n.and_utc().timestamp_micros()),
                                    })
                                    .ok_or_else(|| SqlError::Conversion {
                                        column: plan.name.clone(),
                                        reason: format!("Invalid timestamp: {s}"),
                                    })
                            })
                            .transpose()?;
                        b.append_option(dt);
                    }
                    let arr = b.finish();
                    return Ok(Arc::new(if plan.kind == ColumnKind::TimestampTz {
                        arr.with_timezone("UTC")
                    } else {
                        arr
                    }));
                }
                ColumnKind::Utf8 => {
                    let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                    for row in rows {
                        b.append_option(row.try_get::<Option<&str>, _>(idx)?);
                    }
                    return Ok(Arc::new(b.finish()));
                }
                ColumnKind::Bytes => {
                    let mut b = BinaryBuilder::with_capacity(rows.len(), rows.len() * 16);
                    for row in rows {
                        b.append_option(row.try_get::<Option<&[u8]>, _>(idx)?);
                    }
                    return Ok(Arc::new(b.finish()));
                }
                _ => {}
            }
        }
        let cells = rows
            .iter()
            .map(|r| Self::cell(r, idx, plan))
            .collect::<Result<Vec<_>>>()?;
        super::batch::build_array(plan, &cells)
    }

    fn rows_affected(result: &sqlx::sqlite::SqliteQueryResult) -> u64 {
        result.rows_affected()
    }

    fn bind<'q>(
        q: sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments>,
        p: &super::params::SqlParam,
    ) -> sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments> {
        super::params::bind_sqlite(q, p)
    }
}

/// sqlite3 mappings preserve each value's storage class, even within a mixed column.
pub(crate) async fn read_docs_frame(
    pool: &SqlitePool,
    sql: &str,
) -> Result<meerschaum_kernel::Frame> {
    use futures_util::TryStreamExt;
    use meerschaum_kernel::value::Value;
    let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .persistent(false)
        .fetch(pool);
    let mut columns: Vec<(String, Vec<Value>)> = Vec::new();
    while let Some(row) = rows.try_next().await? {
        if columns.is_empty() {
            columns = row
                .columns()
                .iter()
                .map(|c| (c.name().into(), Vec::new()))
                .collect();
        }
        for (i, (_, values)) in columns.iter_mut().enumerate() {
            let raw = row.try_get_raw(i)?;
            values.push(if raw.is_null() {
                Value::Null
            } else {
                match raw.type_info().name() {
                    "INTEGER" => Value::Int(row.try_get_unchecked(i)?),
                    "REAL" => Value::Float(row.try_get_unchecked(i)?),
                    "BLOB" => Value::Bytes(row.try_get_unchecked(i)?),
                    _ => Value::Str(row.try_get_unchecked(i)?),
                }
            });
        }
    }
    Ok(meerschaum_kernel::Frame::from_object_columns(columns)?)
}

#[cfg(test)]
mod tests {
    use meerschaum_kernel::Value;

    use super::super::{Pool, SqlDriver};
    use crate::uri::ConnectionSpec;

    /// A driver of two connections on a new database file in `root`.
    async fn two_connections(root: &std::path::Path) -> SqlDriver {
        let mut spec = ConnectionSpec::from_uri(
            &format!("sqlite:///{}", root.join("two.db").display()),
            Some("two"),
            None,
        )
        .unwrap();
        spec.pool_size = 2;
        spec.max_overflow = 0;
        SqlDriver::connect(&spec).await.unwrap()
    }

    /// Other connections read while a transaction has written more than the page cache holds.
    #[tokio::test]
    async fn a_large_transaction_does_not_lock_out_readers() {
        let root = tempfile::tempdir().unwrap();
        let driver = two_connections(root.path()).await;
        driver
            .exec("CREATE TABLE users (name TEXT); INSERT INTO users VALUES ('ada')")
            .await
            .unwrap();
        let limit = driver.value("PRAGMA cache_spill").await.unwrap();
        assert_eq!(
            limit.and_then(|v| v.as_i64()),
            Some(65535),
            "no limit at all is 0"
        );
        let mut tx = driver.begin_write().await.unwrap();
        tx.exec(
            "CREATE TABLE big AS WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
             WHERE i < 3000) SELECT i, hex(randomblob(2000)) AS v FROM n",
        )
        .await
        .unwrap();
        let begin = std::time::Instant::now();
        let name = driver.value("SELECT name FROM users").await.unwrap();
        assert!(format!("{name:?}").contains("ada"), "{name:?}");
        assert!(begin.elapsed() < std::time::Duration::from_secs(3));
        tx.commit().await.unwrap();
    }

    /// The indexed update writes what v4's statement writes, `NULL` keys included, and searches
    /// the key's index.
    #[tokio::test]
    async fn the_indexed_update_writes_what_v4s_does() {
        use crate::queries::update::{UpdateQueriesArgs, get_update_queries};
        let root = tempfile::tempdir().unwrap();
        let driver = two_connections(root.path()).await;
        let keys = vec!["ts".to_string(), "id".to_string()];
        let mut args = UpdateQueriesArgs::new("t", "p", keys, crate::flavor::Flavor::Sqlite);
        args.datetime_col = Some("ts");
        args.target_cols_types = [("ts", "TIMESTAMP"), ("id", "TEXT"), ("v", "FLOAT")]
            .into_iter()
            .map(|(name, dtype)| (name.to_string(), dtype.to_string()))
            .collect();
        args.patch_cols_types = args.target_cols_types.clone();
        let mut stored = Vec::new();
        for indexed_match in [false, true] {
            driver
                .exec(
                    "DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS p; \
                     CREATE TABLE t (ts TIMESTAMP, id TEXT, v FLOAT); \
                     CREATE INDEX ix ON t (ts, id); \
                     INSERT INTO t VALUES ('2026-01-01', 'a', 1), ('2026-01-01', NULL, 2), \
                     ('2026-01-02', 'a', 3), (NULL, 'a', 4), ('2026-01-03', '1', 5), \
                     ('2025-01-01', 'a', 6); \
                     CREATE TABLE p (ts TIMESTAMP, id TEXT, v FLOAT); \
                     INSERT INTO p VALUES ('2026-01-01', 'a', 10), ('2026-01-01', NULL, 20), \
                     (NULL, 'a', 40), ('2026-01-03', 1, NULL), ('2026-01-03', 'b', 60)",
                )
                .await
                .unwrap();
            args.indexed_match = indexed_match;
            let queries = get_update_queries(&args);
            assert_eq!(queries.len(), 1);
            if indexed_match {
                let plan = driver
                    .read(&format!("EXPLAIN QUERY PLAN {}", queries[0]))
                    .await
                    .unwrap();
                let plan = format!("{plan:?}");
                assert!(plan.contains("INDEX ix (ts=? AND id=?)"), "{plan}");
            }
            driver.exec(&queries[0]).await.unwrap();
            stored.push(format!(
                "{:?}",
                driver
                    .value(
                        "SELECT group_concat(coalesce(ts, '-') || coalesce(id, '-') || \
                         coalesce(v, '-'), ' ') FROM (SELECT * FROM t ORDER BY rowid)"
                    )
                    .await
                    .unwrap()
            ));
        }
        assert_eq!(stored[0], stored[1]);
        assert!(stored[1].contains("2026-01-01a10"), "{}", stored[1]);
        assert!(stored[1].contains("2026-01-01-20"), "{}", stored[1]);
    }

    /// A pooled connection that loaded a table's layout before another connection added a column
    /// to it, and has run nothing since, still reads the new column under its name.
    #[tokio::test]
    async fn idle_connection_reads_a_column_another_connection_added() {
        let root = tempfile::tempdir().unwrap();
        let mut spec = ConnectionSpec::from_uri(
            &format!("sqlite:///{}", root.path().join("layout.db").display()),
            Some("layout"),
            None,
        )
        .unwrap();
        spec.pool_size = 2;
        spec.max_overflow = 0;
        let driver = SqlDriver::connect(&spec).await.unwrap();
        let Pool::Sqlite(pool) = &driver.pool else {
            unreachable!("a sqlite URI makes a SQLite pool")
        };
        driver
            .exec("CREATE TABLE readings (\"key\" INTEGER); INSERT INTO readings VALUES (1)")
            .await
            .unwrap();
        let mut idle = pool.acquire().await.unwrap();
        let mut writer = pool.acquire().await.unwrap();
        for connection in [&mut idle, &mut writer] {
            sqlx::query("SELECT * FROM readings")
                .fetch_all(&mut **connection)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "ALTER TABLE readings ADD COLUMN \"temperature\" INTEGER; \
             UPDATE readings SET \"temperature\" = 7",
        )
        .execute(&mut *writer)
        .await
        .unwrap();
        // With the writer still checked out, the read gets the connection that has not run a
        // statement since the column was added.
        drop(idle);
        let columns = driver
            .read_frame("SELECT \"key\", \"temperature\" FROM readings")
            .await
            .unwrap();
        drop(writer);
        assert_eq!(columns.names(), ["key", "temperature"]);
        assert_eq!(
            columns.column("temperature").unwrap().data.get(0),
            Value::Int(7)
        );
    }
}
