//! Driver-generic implementations of `read_stream`, `exec`, `exec_queries`, `exec_autocommit`
//! and `value` over a `sqlx` pool. Each family supplies a [`Backend`] that maps its column types
//! to [`ColumnKind`](super::ColumnKind)s and decodes cells.

use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use futures_util::StreamExt;
use futures_util::stream;
use sqlx::database::HasStatementCache;
use sqlx::{AssertSqlSafe, Database, Executor, IntoArguments, Pool, Row, SqlSafeStr, Statement};
use tokio::sync::{mpsc, oneshot};

use super::batch::{self, ColumnPlan};
use super::params::SqlParam;
use super::{RecordBatchStream, SqlValue};
use crate::error::{Result, SqlError};

/// One driver family.
pub(crate) trait Backend: 'static {
    type DB: Database;
    const DYNAMIC_TYPES: bool = false;
    /// A cheap statement run before describing an empty read inside a transaction, for drivers
    /// whose connection keeps a stale schema until a statement touches the database (SQLite; its
    /// pools run it on every checkout, see `sqlite::refresh_schema_on_acquire`).
    const SCHEMA_REFRESH: Option<&'static str> = None;
    /// Prepare every statement once per connection (`persistent(true)`, bounded by the statement
    /// cache) instead of preparing and closing it around each execution. `sqlx` 0.9.0 does not set
    /// `TCP_NODELAY` (fixed after 0.9.0, sqlx #4335), and MySQL's `COM_STMT_CLOSE` has no reply:
    /// the connection's next small write (the pool's ping on release, the next statement, `COMMIT`)
    /// waits for the server's delayed ACK, ~40 ms each, and the busy connection makes the pool open
    /// another. A cached statement is never closed, so none of that happens. See
    /// [`statement_persistent`].
    const PERSISTENT_STATEMENTS: bool = false;

    /// Plan the output columns from the statement's column metadata.
    fn plan(columns: &[<Self::DB as Database>::Column]) -> Vec<ColumnPlan>;

    /// Decode one cell.
    fn cell(row: &<Self::DB as Database>::Row, idx: usize, plan: &ColumnPlan) -> Result<SqlValue>;

    /// Decode a column directly into Arrow when its storage layout is known.
    /// Special types retain the lossless conversion path (decimal scale, geometry, etc.).
    fn array(
        rows: &[<Self::DB as Database>::Row],
        idx: usize,
        plan: &ColumnPlan,
    ) -> Result<arrow::array::ArrayRef> {
        let cells = rows
            .iter()
            .map(|r| Self::cell(r, idx, plan))
            .collect::<Result<Vec<_>>>()?;
        batch::build_array(plan, &cells)
    }

    /// Adjust the plan after the first batch's cells are known (SQLite's dynamic typing).
    fn refine(_plans: &mut [ColumnPlan], _columns: &[Vec<SqlValue>]) {}

    /// The rows affected by a statement.
    fn rows_affected(result: &<Self::DB as Database>::QueryResult) -> u64;

    /// Bind one parameter.
    fn bind<'q>(
        q: sqlx::query::Query<'q, Self::DB, <Self::DB as Database>::Arguments>,
        p: &SqlParam,
    ) -> sqlx::query::Query<'q, Self::DB, <Self::DB as Database>::Arguments>;
}

/// The largest statement text kept in a connection's statement cache.
const MAX_PERSISTENT_SQL_BYTES: usize = 8 * 1024;

/// The most bound parameters of a statement kept in a connection's statement cache.
const MAX_PERSISTENT_PARAMS: usize = 128;

/// Whether to prepare a statement once per connection: what the caller asked for, or every
/// small statement on a backend with [`Backend::PERSISTENT_STATEMENTS`]. Large statements (batch
/// inserts) stay unnamed: they are rare, one extra round trip is nothing next to their cost, and
/// the server should not hold them.
fn statement_persistent<B: Backend>(requested: bool, sql: &str, params: usize) -> bool {
    requested
        || (B::PERSISTENT_STATEMENTS
            && sql.len() <= MAX_PERSISTENT_SQL_BYTES
            && params <= MAX_PERSISTENT_PARAMS)
}

/// Decode a buffer of rows into column-major cells.
fn rows_to_cells<B: Backend>(
    rows: &[<B::DB as Database>::Row],
    plans: &[ColumnPlan],
) -> Result<Vec<Vec<SqlValue>>> {
    plans
        .iter()
        .enumerate()
        .map(|(i, plan)| rows.iter().map(|row| B::cell(row, i, plan)).collect())
        .collect()
}

pub(super) struct StreamState {
    schema: SchemaRef,
    plans: Vec<ColumnPlan>,
}

pub(super) fn make_batch<B: Backend>(
    rows: &[<B::DB as Database>::Row],
    state: &mut Option<StreamState>,
) -> Result<RecordBatch> {
    if state.is_none() {
        let columns = rows.first().map(|r| r.columns()).unwrap_or(&[]);
        let mut plans = B::plan(columns);
        if !B::DYNAMIC_TYPES && plans.iter().all(|p| p.kind != batch::ColumnKind::Decimal) {
            let schema = batch::schema_for(&plans);
            let arrays = plans
                .iter()
                .enumerate()
                .map(|(i, p)| B::array(rows, i, p))
                .collect::<Result<Vec<_>>>()?;
            let out = RecordBatch::try_new(schema.clone(), arrays)?;
            *state = Some(StreamState { schema, plans });
            return Ok(out);
        }
        let cells = rows_to_cells::<B>(rows, &plans)?;
        B::refine(&mut plans, &cells);
        batch::resolve_decimal_scales(&mut plans, &cells);
        let schema = batch::schema_for(&plans);
        let out = batch::build_batch(&schema, &plans, cells, rows.len())?;
        *state = Some(StreamState { schema, plans });
        return Ok(out);
    }
    let st = state.as_ref().expect("state");
    let arrays = st
        .plans
        .iter()
        .enumerate()
        .map(|(i, p)| B::array(rows, i, p))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        st.schema.clone(),
        arrays,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )?)
}

/// The output schema of a statement that returned no rows, from `prepare` metadata.
///
/// `sqlx` 0.9 has no uncached `describe` outside `offline` mode, so empty reads prepare a
/// comment-marked copy of the statement keyed by [`SCHEMA_EPOCH`]. Unlike wiping the connection
/// with `clear_cached_statements` (`DEALLOCATE ALL`) on every empty read, this preserves the
/// connection's prepared statement cache while still picking up schema changes after DDL. If an
/// external session altered the table and PostgreSQL rejects the cached plan (`0A000` / `26000`),
/// we clear the connection's cache and retry once.
async fn describe_schema<B: Backend>(pool: &Pool<B::DB>, sql: &str) -> SchemaRef
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    B::DB: HasStatementCache,
{
    let schema_of = |desc: &<B::DB as Database>::Statement| {
        let mut plans = B::plan(desc.columns());
        let empty = vec![Vec::new(); plans.len()];
        B::refine(&mut plans, &empty);
        batch::resolve_decimal_scales(&mut plans, &[]);
        batch::schema_for(&plans)
    };
    let Ok(mut conn) = pool.acquire().await else {
        return SchemaRef::new(Schema::empty());
    };
    let marked = describe_sql(sql);
    match (&mut *conn)
        .prepare(AssertSqlSafe(marked.as_str()).into_sql_str())
        .await
    {
        Ok(desc) => schema_of(&desc),
        Err(e) if is_stale_statement(&e) => {
            let _ = sqlx::Connection::clear_cached_statements(&mut *conn).await;
            match (&mut *conn)
                .prepare(AssertSqlSafe(marked.as_str()).into_sql_str())
                .await
            {
                Ok(desc) => schema_of(&desc),
                Err(_) => SchemaRef::new(Schema::empty()),
            }
        }
        Err(_) => SchemaRef::new(Schema::empty()),
    }
}

/// Process-wide DDL epoch appended to [`describe_sql`] so schema mutations (`ALTER`, `DROP`,
/// `CREATE`, `RENAME`, `REPLACE`) produce a fresh describe key without sending `DEALLOCATE ALL`.
static SCHEMA_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Build the comment-tagged SQL text used to describe an empty read at the current DDL epoch.
/// The comment keeps `sqlx`'s statement cache from sharing a describe-only entry with real
/// executions of the same SQL text.
pub(super) fn describe_sql(sql: &str) -> String {
    let epoch = SCHEMA_EPOCH.load(Ordering::Relaxed);
    format!("{sql}\n/* mrsm:describe:{epoch} */")
}

/// Whether `sql` contains a DDL keyword that can change a relation's columns.
pub(super) fn contains_ddl(sql: &str) -> bool {
    sql.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|tok| {
            tok.eq_ignore_ascii_case("ALTER")
                || tok.eq_ignore_ascii_case("DROP")
                || tok.eq_ignore_ascii_case("CREATE")
                || tok.eq_ignore_ascii_case("RENAME")
                || tok.eq_ignore_ascii_case("REPLACE")
        })
}

/// Advance [`SCHEMA_EPOCH`] when `sql` looks like DDL so subsequent empty reads re-describe
/// without invalidating unrelated prepared statements.
pub(super) fn note_possible_ddl(sql: &str) {
    if contains_ddl(sql) {
        SCHEMA_EPOCH.fetch_add(1, Ordering::Relaxed);
    }
}

/// PostgreSQL's `0A000` "cached plan must not change result type": a statement in `sqlx`'s
/// per-connection cache whose result columns changed (`ALTER TABLE ... ADD`, a recreated table).
///
/// Also `26000` "unnamed prepared statement does not exist": `sqlx` 0.9 parses an unnamed
/// (`persistent(false)`) statement and only then resolves custom result types it has not seen on
/// the connection (PostGIS `geometry`, enums, ...) with simple queries, which destroy the unnamed
/// statement before it is bound. The lookups fill the connection's type cache, so a rerun on the
/// same connection succeeds ([`fetch_all_fresh`]).
fn is_stale_statement(e: &sqlx::Error) -> bool {
    matches!(
        e,
        sqlx::Error::Database(db) if matches!(db.code().as_deref(), Some("0A000" | "26000"))
    )
}

/// Fetch every row on one pooled connection after clearing its statement cache: the retry of a
/// statement that failed with [`is_stale_statement`], so the error never reaches the caller.
async fn fetch_all_fresh<B: Backend>(
    pool: &Pool<B::DB>,
    sql: &str,
    params: &[SqlParam],
) -> Result<Vec<<B::DB as Database>::Row>>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    for<'q> <B::DB as Database>::Arguments: IntoArguments<B::DB>,
    B::DB: HasStatementCache,
{
    let mut conn = pool.acquire().await?;
    let _ = sqlx::Connection::clear_cached_statements(&mut *conn).await;
    // A second attempt on the same connection covers `26000` (see `is_stale_statement`): the
    // first attempt resolves the custom types into the connection's cache.
    for _ in 0..2 {
        match bound_as::<B>(sql, params, false)
            .fetch_all(&mut *conn)
            .await
        {
            Err(e) if is_stale_statement(&e) => continue,
            other => return Ok(other?),
        }
    }
    Ok(bound_as::<B>(sql, params, false)
        .fetch_all(&mut *conn)
        .await?)
}

/// Stream a query's rows as record batches.
pub(crate) async fn read_stream<B: Backend>(
    pool: Pool<B::DB>,
    sql: String,
    chunksize: usize,
    persistent: bool,
) -> Result<RecordBatchStream>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    for<'q> <B::DB as Database>::Arguments: IntoArguments<B::DB>,
    B::DB: HasStatementCache,
{
    let (tx, rx) = mpsc::channel::<Result<RecordBatch>>(2);
    let (schema_tx, schema_rx) = oneshot::channel::<Result<SchemaRef>>();
    let persistent = statement_persistent::<B>(persistent, &sql, 0);

    tokio::spawn(async move {
        let mut schema_tx = Some(schema_tx);
        let mut state: Option<StreamState> = None;
        let mut buf: Vec<<B::DB as Database>::Row> = Vec::with_capacity(chunksize.min(4096));

        // Deliver an item: the first batch's schema goes to the caller through `schema_tx`.
        async fn deliver(
            item: Result<RecordBatch>,
            schema_tx: &mut Option<oneshot::Sender<Result<SchemaRef>>>,
            tx: &mpsc::Sender<Result<RecordBatch>>,
        ) -> bool {
            if let Some(stx) = schema_tx.take() {
                match &item {
                    Ok(b) => {
                        if stx.send(Ok(b.schema())).is_err() {
                            return false;
                        }
                    }
                    Err(_) => {
                        let _ = stx.send(item.map(|b| b.schema()));
                        return false;
                    }
                }
            }
            tx.send(item).await.is_ok()
        }

        {
            let mut rows = sqlx::query::<B::DB>(AssertSqlSafe(sql.as_str()))
                .persistent(persistent)
                .fetch(&pool);
            loop {
                match rows.next().await {
                    Some(Ok(row)) => {
                        buf.push(row);
                        if buf.len() >= chunksize {
                            let item = make_batch::<B>(&buf, &mut state);
                            buf.clear();
                            let failed = item.is_err();
                            if !deliver(item, &mut schema_tx, &tx).await || failed {
                                return;
                            }
                        }
                    }
                    Some(Err(e))
                        if schema_tx.is_some() && buf.is_empty() && is_stale_statement(&e) =>
                    {
                        // Nothing was delivered yet: rerun the statement on a connection with a
                        // cleared statement cache and deliver its rows below.
                        match fetch_all_fresh::<B>(&pool, &sql, &[]).await {
                            Ok(rows) => {
                                buf = rows;
                                break;
                            }
                            Err(err) => {
                                if let Some(stx) = schema_tx.take() {
                                    let _ = stx.send(Err(err));
                                }
                                return;
                            }
                        }
                    }
                    Some(Err(e)) => {
                        let err = SqlError::from(e);
                        match schema_tx.take() {
                            Some(stx) => {
                                let _ = stx.send(Err(err));
                            }
                            None => {
                                let _ = tx.send(Err(err)).await;
                            }
                        }
                        return;
                    }
                    None => break,
                }
            }
        }
        if !buf.is_empty() {
            let item = make_batch::<B>(&buf, &mut state);
            buf.clear();
            if !deliver(item, &mut schema_tx, &tx).await {
                return;
            }
        }
        if let Some(stx) = schema_tx.take() {
            // No rows: describe the statement for its columns.
            let schema = describe_schema::<B>(&pool, &sql).await;
            let _ = stx.send(Ok(schema));
        }
    });

    let schema = schema_rx.await.map_err(|_| SqlError::Conversion {
        column: String::new(),
        reason: "the read task ended before producing a schema".to_string(),
    })??;
    let inner = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
    .boxed();
    Ok(RecordBatchStream::new(schema, inner))
}

/// Execute one or more statements with the simple-query protocol.
pub(crate) async fn exec<B: Backend>(pool: &Pool<B::DB>, sql: &str) -> Result<u64>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
{
    let result = sqlx::raw_sql(AssertSqlSafe(sql)).execute(pool).await?;
    note_possible_ddl(sql);
    Ok(B::rows_affected(&result))
}

/// The first row of a statement run to its end, holding no other row: SQLite commits a write
/// with `RETURNING` only when its statement finishes, and reports a refused commit only there.
async fn first_of_drained<R>(
    mut rows: impl futures_util::Stream<Item = std::result::Result<R, sqlx::Error>> + Unpin,
) -> std::result::Result<Option<R>, sqlx::Error> {
    let mut first = None;
    while let Some(row) = rows.next().await {
        let row = row?;
        if first.is_none() {
            first = Some(row);
        }
    }
    Ok(first)
}

/// The first column of the first row; with `drain`, the statement runs to its end first.
pub(crate) async fn value<B: Backend>(
    pool: &Pool<B::DB>,
    sql: &str,
    persistent: bool,
    drain: bool,
) -> Result<Option<SqlValue>>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    for<'q> <B::DB as Database>::Arguments: IntoArguments<B::DB>,
    B::DB: HasStatementCache,
{
    let query = sqlx::query::<B::DB>(AssertSqlSafe(sql))
        .persistent(statement_persistent::<B>(persistent, sql, 0));
    let fetched = if drain {
        first_of_drained(query.fetch(pool)).await
    } else {
        query.fetch_optional(pool).await
    };
    let row = match fetched {
        Err(e) if is_stale_statement(&e) => fetch_all_fresh::<B>(pool, sql, &[])
            .await?
            .into_iter()
            .next(),
        other => other?,
    };
    let Some(row) = row else {
        return Ok(None);
    };
    if row.columns().is_empty() {
        return Ok(None);
    }
    let plans = B::plan(row.columns());
    B::cell(&row, 0, &plans[0]).map(Some)
}

pub(super) fn bound<'q, B: Backend>(
    sql: &'q str,
    params: &[SqlParam],
) -> sqlx::query::Query<'q, B::DB, <B::DB as Database>::Arguments>
where
    B::DB: HasStatementCache,
{
    bound_as::<B>(sql, params, false)
}

/// [`bound`], optionally as a statement prepared once per connection (`persistent`).
fn bound_as<'q, B: Backend>(
    sql: &'q str,
    params: &[SqlParam],
    persistent: bool,
) -> sqlx::query::Query<'q, B::DB, <B::DB as Database>::Arguments>
where
    B::DB: HasStatementCache,
{
    let persistent = statement_persistent::<B>(persistent, sql, params.len());
    let mut q = sqlx::query::<B::DB>(AssertSqlSafe(sql)).persistent(persistent);
    for p in params {
        q = B::bind(q, p);
    }
    q
}

/// Execute one statement with bound parameters.
pub(crate) async fn exec_with<B: Backend>(
    pool: &Pool<B::DB>,
    sql: &str,
    params: &[SqlParam],
) -> Result<u64>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    for<'q> <B::DB as Database>::Arguments: IntoArguments<B::DB>,
    B::DB: HasStatementCache,
{
    let result = bound::<B>(sql, params).execute(pool).await?;
    Ok(B::rows_affected(&result))
}

/// Run a query with bound parameters and collect its rows as record batches.
pub(crate) async fn read_with<B: Backend>(
    pool: &Pool<B::DB>,
    sql: &str,
    params: &[SqlParam],
    persistent: bool,
) -> Result<Vec<RecordBatch>>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    for<'q> <B::DB as Database>::Arguments: IntoArguments<B::DB>,
    B::DB: HasStatementCache,
{
    let rows = match bound_as::<B>(sql, params, persistent).fetch_all(pool).await {
        Err(e) if is_stale_statement(&e) => fetch_all_fresh::<B>(pool, sql, params).await?,
        other => other?,
    };
    if rows.is_empty() {
        let schema = describe_schema::<B>(pool, sql).await;
        return Ok(vec![RecordBatch::new_empty(schema)]);
    }
    let mut state = None;
    Ok(vec![make_batch::<B>(&rows, &mut state)?])
}

/// The first column of the first row of a query with bound parameters (see [`value`]).
pub(crate) async fn value_with<B: Backend>(
    pool: &Pool<B::DB>,
    sql: &str,
    params: &[SqlParam],
    persistent: bool,
    drain: bool,
) -> Result<Option<SqlValue>>
where
    for<'c> &'c mut <B::DB as Database>::Connection: Executor<'c, Database = B::DB>,
    for<'q> <B::DB as Database>::Arguments: IntoArguments<B::DB>,
    B::DB: HasStatementCache,
{
    let query = bound_as::<B>(sql, params, persistent);
    let fetched = if drain {
        first_of_drained(query.fetch(pool)).await
    } else {
        query.fetch_optional(pool).await
    };
    let row = match fetched {
        Err(e) if is_stale_statement(&e) => fetch_all_fresh::<B>(pool, sql, params)
            .await?
            .into_iter()
            .next(),
        other => other?,
    };
    let Some(row) = row else {
        return Ok(None);
    };
    if row.columns().is_empty() {
        return Ok(None);
    }
    let plans = B::plan(row.columns());
    B::cell(&row, 0, &plans[0]).map(Some)
}

/// The transaction-scoped operations, generated per driver family with concrete types: their
/// futures must be provably `Send` (generic `&mut Connection` executors are not, see
/// rust-lang/rust#102211).
macro_rules! tx_ops {
    ($m:ident, $B:ty) => {
        pub(crate) mod $m {
            use super::*;

            type B = $B;
            type Db = <$B as Backend>::DB;

            /// `SQLConnector.exec_queries` (`_sql.py:622`).
            pub(crate) async fn exec_queries(
                pool: &Pool<Db>,
                queries: &[String],
                break_on_error: bool,
                rollback: bool,
            ) -> Result<Vec<Option<u64>>> {
                let mut tx = pool.begin().await?;
                let mut results = Vec::with_capacity(queries.len());
                for query in queries {
                    match sqlx::Executor::execute(
                        &mut *tx,
                        sqlx::raw_sql(AssertSqlSafe(query.as_str())),
                    )
                    .await
                    {
                        Ok(r) => {
                            super::note_possible_ddl(query);
                            results.push(Some(B::rows_affected(&r)));
                        }
                        Err(e) => {
                            tracing::warn!("Encountered error while executing:\n{e}");
                            results.push(None);
                            if break_on_error {
                                if rollback {
                                    tx.rollback().await?;
                                    return Ok(results);
                                }
                                break;
                            }
                        }
                    }
                }
                tx.commit().await?;
                Ok(results)
            }

            /// `SQLConnector._run_in_autocommit` (`_maintenance.py:54`).
            pub(crate) async fn exec_autocommit(
                pool: &Pool<Db>,
                queries: &[String],
            ) -> Result<bool> {
                let mut conn = pool.acquire().await?;
                for query in queries {
                    if let Err(e) = sqlx::Executor::execute(
                        &mut *conn,
                        sqlx::raw_sql(AssertSqlSafe(query.as_str())),
                    )
                    .await
                    {
                        tracing::warn!("Encountered error while executing:\n{e}");
                        return Ok(false);
                    }
                    super::note_possible_ddl(query);
                }
                Ok(true)
            }

            /// Execute statements inside an open transaction (simple-query protocol).
            pub(crate) async fn tx_exec(
                tx: &mut sqlx::Transaction<'static, Db>,
                sql: &str,
            ) -> Result<u64> {
                let r =
                    sqlx::Executor::execute(&mut **tx, sqlx::raw_sql(AssertSqlSafe(sql))).await?;
                super::note_possible_ddl(sql);
                Ok(B::rows_affected(&r))
            }

            /// Run a query inside an open transaction and collect its rows.
            pub(crate) async fn tx_read(
                tx: &mut sqlx::Transaction<'static, Db>,
                sql: &str,
            ) -> Result<Vec<RecordBatch>> {
                let rows = sqlx::Executor::fetch_all(
                    &mut **tx,
                    sqlx::query::<Db>(AssertSqlSafe(sql))
                        .persistent(super::statement_persistent::<B>(false, sql, 0)),
                )
                .await?;
                if rows.is_empty() {
                    let marked = super::describe_sql(sql);
                    if let Some(refresh) = B::SCHEMA_REFRESH {
                        let _ = sqlx::Executor::execute(&mut **tx, sqlx::raw_sql(refresh)).await;
                    }
                    let schema_of = |desc: &<Db as Database>::Statement| {
                        let mut plans = B::plan(desc.columns());
                        let empty = vec![Vec::new(); plans.len()];
                        B::refine(&mut plans, &empty);
                        batch::resolve_decimal_scales(&mut plans, &[]);
                        batch::schema_for(&plans)
                    };
                    let schema = match sqlx::Executor::prepare(
                        &mut **tx,
                        AssertSqlSafe(marked.as_str()).into_sql_str(),
                    )
                    .await
                    {
                        Ok(desc) => schema_of(&desc),
                        Err(e) if super::is_stale_statement(&e) => {
                            let _ = sqlx::Connection::clear_cached_statements(&mut **tx).await;
                            match sqlx::Executor::prepare(
                                &mut **tx,
                                AssertSqlSafe(marked.as_str()).into_sql_str(),
                            )
                            .await
                            {
                                Ok(desc) => schema_of(&desc),
                                Err(_) => SchemaRef::new(Schema::empty()),
                            }
                        }
                        Err(_) => SchemaRef::new(Schema::empty()),
                    };
                    return Ok(vec![RecordBatch::new_empty(schema)]);
                }
                let mut state = None;
                Ok(vec![make_batch::<B>(&rows, &mut state)?])
            }

            /// Execute one statement with bound parameters inside an open transaction
            /// (`driver::raw`; SQLite has its own there).
            #[allow(dead_code)]
            pub(crate) async fn tx_exec_with(
                tx: &mut sqlx::Transaction<'static, Db>,
                sql: &str,
                params: &[SqlParam],
            ) -> Result<u64> {
                let r = sqlx::Executor::execute(&mut **tx, bound::<B>(sql, params)).await?;
                super::note_possible_ddl(sql);
                Ok(B::rows_affected(&r))
            }

            /// Run a query with bound parameters inside an open transaction and collect its rows
            /// (`driver::raw`; SQLite has its own there).
            #[allow(dead_code)]
            pub(crate) async fn tx_read_with(
                tx: &mut sqlx::Transaction<'static, Db>,
                sql: &str,
                params: &[SqlParam],
            ) -> Result<Vec<RecordBatch>> {
                if params.is_empty() {
                    return tx_read(tx, sql).await;
                }
                let rows = sqlx::Executor::fetch_all(&mut **tx, bound::<B>(sql, params)).await?;
                if rows.is_empty() {
                    let marked = super::describe_sql(sql);
                    let schema_of = |desc: &<Db as Database>::Statement| {
                        let mut plans = B::plan(desc.columns());
                        let empty = vec![Vec::new(); plans.len()];
                        B::refine(&mut plans, &empty);
                        batch::resolve_decimal_scales(&mut plans, &[]);
                        batch::schema_for(&plans)
                    };
                    let schema = match sqlx::Executor::prepare(
                        &mut **tx,
                        AssertSqlSafe(marked.as_str()).into_sql_str(),
                    )
                    .await
                    {
                        Ok(desc) => schema_of(&desc),
                        Err(e) if super::is_stale_statement(&e) => {
                            let _ = sqlx::Connection::clear_cached_statements(&mut **tx).await;
                            match sqlx::Executor::prepare(
                                &mut **tx,
                                AssertSqlSafe(marked.as_str()).into_sql_str(),
                            )
                            .await
                            {
                                Ok(desc) => schema_of(&desc),
                                Err(_) => SchemaRef::new(Schema::empty()),
                            }
                        }
                        Err(_) => SchemaRef::new(Schema::empty()),
                    };
                    return Ok(vec![RecordBatch::new_empty(schema)]);
                }
                let mut state = None;
                Ok(vec![make_batch::<B>(&rows, &mut state)?])
            }

            /// Bound statements in one transaction, stopping (and rolling back) at the first
            /// failure.
            pub(crate) async fn exec_many_with(
                pool: &Pool<Db>,
                statements: &[(String, Vec<SqlParam>)],
            ) -> Result<Vec<Option<u64>>> {
                let mut tx = pool.begin().await?;
                let mut results = Vec::with_capacity(statements.len());
                for (sql, params) in statements {
                    match sqlx::Executor::execute(&mut *tx, bound::<B>(sql, params)).await {
                        Ok(r) => results.push(Some(B::rows_affected(&r))),
                        Err(e) => {
                            tracing::warn!("Encountered error while executing:\n{e}");
                            results.push(None);
                            tx.rollback().await?;
                            return Ok(results);
                        }
                    }
                }
                tx.commit().await?;
                Ok(results)
            }
        }
    };
}

tx_ops!(pg_tx, crate::driver::postgres::PgBackend);
tx_ops!(mysql_tx, crate::driver::mysql::MySqlBackend);
tx_ops!(sqlite_tx, crate::driver::sqlite::SqliteBackend);

/// Read only host authorization metadata, on the same verified read connection, before
/// the writer mutates anything. The dedicated source pool limits native row prefetch/size.
pub(super) async fn authorization_read(
    connection: &mut sqlx::SqliteConnection,
    sql: &str,
    params: &[SqlParam],
    mode: super::authorization_reads::Mode,
) -> Result<(super::authorization_reads::Output, usize)> {
    use super::authorization_reads::{MAX_BYTES, MAX_ROWS, Mode, Output};
    use sqlx::{Column, TypeInfo, ValueRef};
    super::authorization_reads::read_only_statement(connection, sql).await?;
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    let mut stream = bound::<super::sqlite::SqliteBackend>(sql, params).fetch(connection);
    while let Some(row) = stream.next().await {
        let row = row?;
        bytes = bytes.saturating_add(super::source_snapshot::row_bytes(&row)?);
        if rows.len() >= MAX_ROWS || bytes > MAX_BYTES {
            return Err(SqlError::InvalidArgument(
                "Database authorization metadata exceeds its bound.".into(),
            ));
        }
        rows.push(row);
        if mode == Mode::Value {
            break;
        }
    }
    drop(stream);
    let output = match mode {
        Mode::Value => {
            let value = match rows.first() {
                Some(row) if !row.columns().is_empty() => {
                    let plans = super::sqlite::SqliteBackend::plan(row.columns());
                    Some(super::sqlite::SqliteBackend::cell(row, 0, &plans[0])?)
                }
                _ => None,
            };
            Output::Value(value)
        }
        Mode::Batches => {
            let mut state = None;
            let batches = if rows.is_empty() {
                vec![RecordBatch::new_empty(SchemaRef::new(Schema::empty()))]
            } else {
                vec![make_batch::<super::sqlite::SqliteBackend>(
                    &rows, &mut state,
                )?]
            };
            Output::Batches(batches)
        }
        Mode::Docs => {
            use meerschaum_kernel::value::Value;
            let mut columns: Vec<(String, Vec<Value>)> = rows
                .first()
                .map(|row| {
                    row.columns()
                        .iter()
                        .map(|column| (column.name().into(), Vec::new()))
                        .collect()
                })
                .unwrap_or_default();
            for row in rows {
                for (index, (_, values)) in columns.iter_mut().enumerate() {
                    let raw = row.try_get_raw(index)?;
                    values.push(if raw.is_null() {
                        Value::Null
                    } else {
                        match raw.type_info().name() {
                            "INTEGER" => Value::Int(row.try_get_unchecked(index)?),
                            "REAL" => Value::Float(row.try_get_unchecked(index)?),
                            "BLOB" => Value::Bytes(row.try_get_unchecked(index)?),
                            _ => Value::Str(row.try_get_unchecked(index)?),
                        }
                    });
                }
            }
            Output::Docs(meerschaum_kernel::Frame::from_object_columns(columns)?)
        }
    };
    Ok((output, bytes))
}

/// Consume one SQLite statement inside its caller-owned transaction in bounded batches.
/// No pool checkout, query restart or independent snapshot is introduced between batches.
pub(super) async fn for_each_sqlite_batch<F>(
    transaction: &mut sqlx::Transaction<'static, sqlx::Sqlite>,
    sql: &str,
    chunksize: usize,
    max_bytes: usize,
    mut accept: F,
) -> Result<()>
where
    F: FnMut(meerschaum_kernel::Frame) -> Result<()>,
{
    let mut state = None;
    let mut buffered = Vec::with_capacity(chunksize.min(4096));
    let mut buffered_bytes = 0usize;
    {
        let mut rows = sqlx::query::<sqlx::Sqlite>(AssertSqlSafe(sql))
            .persistent(false)
            .fetch(&mut **transaction);
        while let Some(row) = rows.next().await {
            let row = row?;
            let row_bytes = super::source_snapshot::row_bytes(&row)?;
            if row_bytes > max_bytes {
                return Err(SqlError::InvalidArgument(
                    "Source snapshot row exceeds its byte bound.".into(),
                ));
            }
            if !buffered.is_empty() && buffered_bytes.saturating_add(row_bytes) > max_bytes {
                let batch = make_batch::<super::sqlite::SqliteBackend>(&buffered, &mut state)?;
                buffered.clear();
                buffered_bytes = 0;
                accept(super::batches_to_frame(&[batch])?)?;
            }
            buffered.push(row);
            buffered_bytes += row_bytes;
            if buffered.len() >= chunksize {
                let batch = make_batch::<super::sqlite::SqliteBackend>(&buffered, &mut state)?;
                buffered.clear();
                buffered_bytes = 0;
                accept(super::batches_to_frame(&[batch])?)?;
            }
        }
    }
    if !buffered.is_empty() {
        let batch = make_batch::<super::sqlite::SqliteBackend>(&buffered, &mut state)?;
        accept(super::batches_to_frame(&[batch])?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ddl_detection_distinguishes_schema_changes_from_dml() {
        assert!(contains_ddl("ALTER TABLE t ADD COLUMN b TEXT"));
        assert!(contains_ddl("drop table if exists t"));
        assert!(contains_ddl("CREATE TABLE t (a INT)"));
        assert!(contains_ddl("CREATE OR REPLACE VIEW v AS SELECT 1"));
        assert!(!contains_ddl("SELECT * FROM t WHERE 1 = 0"));
        assert!(!contains_ddl("INSERT INTO t (a) VALUES (1)"));
        assert!(!contains_ddl("UPDATE t SET a = 2 WHERE a = 1"));
        assert!(!contains_ddl("DELETE FROM t WHERE a = 1"));
    }

    #[test]
    fn describe_sql_bumps_only_after_ddl() {
        let before = describe_sql("SELECT * FROM t WHERE 1 = 0");
        note_possible_ddl("SELECT 1");
        note_possible_ddl("INSERT INTO t VALUES (1)");
        assert_eq!(describe_sql("SELECT * FROM t WHERE 1 = 0"), before);
        note_possible_ddl("ALTER TABLE t ADD COLUMN b INT");
        let after = describe_sql("SELECT * FROM t WHERE 1 = 0");
        assert_ne!(after, before);
        assert!(after.contains("/* mrsm:describe:"), "{after}");
    }
}
