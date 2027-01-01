//! `sync_pipe_inplace` (`_pipes.py:2324`): sync a `sql:` pipe whose source connector is its
//! instance entirely inside the database, staging the fetch, backtrack, delta, joined, unseen
//! and update sets in temporary tables within one transaction (SQLAlchemy `Session`).

use indexmap::IndexMap;
use meerschaum_connector::DataQuery;
use meerschaum_core::dtypes::{are_dtypes_equal, get_pd_type_from_db_type};
use meerschaum_core::pyfmt::thousands;
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};

use crate::driver::SqlTransaction;
use crate::dtypes::get_db_type_from_pd_type;
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::metadef::Bound;
use crate::queries::table::{CreateTableOptions, QueryOrDtypes, get_create_table_queries};
use crate::queries::templates::has_update_query;
use crate::queries::update::{UpdateQueriesArgs, get_update_queries};

use super::fetch::FetchArgs;
use super::{SqlConnector, frame_docs, kv_int, kv_str};

const TEMP_TABLE_ROOTS: [&str; 6] = ["backtrack", "new", "delta", "joined", "unseen", "update"];

pub use meerschaum_connector::InplaceObserver;

mod comparison;
mod first_sync;
mod matching;
mod migration;
mod sqlite_storage;
mod staged;
mod window;

use comparison::Comparison;
use first_sync::{FirstFailure, FirstTable, FirstWrite};
use matching::{RowMatch, StagedColumns};
use sqlite_storage::{sqlite_canonical_updates, sqlite_repair_window_query, untyped};
use staged::{RecordedTables, session_execute};
use window::{Backtrack, SyncWindow};

impl SqlConnector {
    /// Create the native range partitions (PostgreSQL, PostGIS) that the rows of `staged` (a
    /// table this transaction staged, so read in it) need in the pipe's partitioned table.
    /// The partitions are created on their own connection and kept, as the frame path creates
    /// them (`create_missing_partitions`): creating them in this transaction would hold the
    /// parent's lock while later catalog reads on other connections wait for it. Nothing when
    /// the table is not partitioned (an older table, `hypertable: false`) or `staged` has no
    /// datetimes.
    async fn create_partitions_for_staged(
        &self,
        tx: &mut Option<SqlTransaction>,
        sp: &SqlPipe,
        staged: &str,
        dt_col: &str,
    ) -> Result<(), String> {
        let flavor = self.flavor;
        let Some(t) = tx.as_mut() else {
            return Err("The session was rolled back.".into());
        };
        let partitioned = t
            .read_frame(&crate::queries::partition::get_pg_is_partitioned_query(
                &self.ctx(),
                sp,
            ))
            .await
            .map_err(|e| e.to_string())?;
        if partitioned.height() == 0 {
            return Ok(());
        }
        let dt = sql_item_name(dt_col, flavor, None);
        let bounds = t
            .read_frame(&format!(
                "SELECT {dt} FROM (SELECT MIN({dt}) AS {dt} FROM {staged} UNION ALL \
                 SELECT MAX({dt}) FROM {staged}) AS {} WHERE {dt} IS NOT NULL",
                sql_item_name("bounds", flavor, None)
            ))
            .await
            .map_err(|e| e.to_string())?;
        let ranges = self.partition_ranges_for_frame(sp, &bounds);
        let queries =
            crate::queries::partition::get_pg_partition_creation_queries(&self.ctx(), sp, &ranges);
        if !queries.is_empty() && !self.exec_queries_all(&queries, true, true).await {
            return Err(format!("Failed to create partitions for {}.", sp.pipe()));
        }
        Ok(())
    }

    /// `sync_pipe_inplace(pipe, params, begin, end, check_existing)`: sync a pipe whose SQL
    /// definition runs on this same database without reading rows into memory.
    pub async fn sync_pipe_inplace(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        begin: Bound,
        end: Bound,
        check_existing: bool,
    ) -> SuccessTuple {
        self.sync_pipe_inplace_with(pipe, params, begin, end, check_existing, false, None)
            .await
    }

    /// [`SqlConnector::sync_pipe_inplace`] (or, with `observer`,
    /// [`SqlConnector::sync_pipe_inplace_observed`]) that may replace the fetched window:
    /// with `replace` (or the pipe's `fetch: {replace: true}`) the rows of `[begin, end)`
    /// (matching `params`) are deleted and the definition's rows of that window inserted, in
    /// one transaction, instead of diffing them. A first sync creates the table as usual.
    #[allow(clippy::too_many_arguments)]
    pub async fn sync_pipe_inplace_replacing(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        begin: Bound,
        end: Bound,
        check_existing: bool,
        replace: bool,
        observer: Option<&dyn InplaceObserver>,
    ) -> SuccessTuple {
        self.sync_pipe_inplace_with(pipe, params, begin, end, check_existing, replace, observer)
            .await
    }

    /// [`SqlConnector::sync_pipe_inplace`], handing `observer` the rows it is about to write
    /// (their datetime column only) right before it writes them; an `Err` from the observer
    /// aborts the sync with nothing merged. Costs one extra `SELECT` of that column.
    pub async fn sync_pipe_inplace_observed(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        begin: Bound,
        end: Bound,
        check_existing: bool,
        observer: &dyn InplaceObserver,
    ) -> SuccessTuple {
        self.sync_pipe_inplace_with(
            pipe,
            params,
            begin,
            end,
            check_existing,
            false,
            Some(observer),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn sync_pipe_inplace_with(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        begin: Bound,
        end: Bound,
        check_existing: bool,
        replace: bool,
        observer: Option<&dyn InplaceObserver>,
    ) -> SuccessTuple {
        // Boxed so callers (`sync_pipe_inplace`, `sync_pipe_inplace_replacing`) keep small
        // futures even though `ensure_schema` and `lock_refusal` poll catalog/attribute queries.
        Box::pin(async move {
            if let Err(e) = self.ensure_schema().await {
                return SuccessTuple::fail(e.to_string());
            }
            if let Some(refused) = self.protected_refusal(pipe, "sync") {
                return refused;
            }
            if let Some(refused) = self
                .lock_refusal(pipe, meerschaum_connector::locks::sync_op(replace))
                .await
            {
                return refused;
            }
            self.sync_pipe_inplace_forgetting(
                pipe,
                params,
                begin,
                end,
                check_existing,
                replace,
                observer,
            )
            .await
        })
        .await
    }

    /// [`sync_pipe_inplace_unlocked`](Self::sync_pipe_inplace_unlocked), forgetting what the
    /// catalog said about the pipe's table when the sync fails (the table may have changed
    /// elsewhere: the next sync asks again).
    #[allow(clippy::too_many_arguments)]
    async fn sync_pipe_inplace_forgetting(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        begin: Bound,
        end: Bound,
        check_existing: bool,
        replace: bool,
        observer: Option<&dyn InplaceObserver>,
    ) -> SuccessTuple {
        // Boxed: the in-place sync's future is large and deeply nested (callers' layouts stay
        // within the compiler's query depth).
        let recorded = RecordedTables::default();
        let sync = Box::pin(self.sync_pipe_inplace_unlocked(
            pipe,
            params,
            begin,
            end,
            check_existing,
            replace,
            observer,
            &recorded,
        ));
        let mut result = self.renewing_staged(&recorded, sync).await;
        if !result.success
            && let Ok(sp) = self.sql_pipe(pipe)
        {
            self.forget_catalog_table(&sp.target);
        }
        if result.success {
            self.check_declared_hypertable(pipe, &mut result.message)
                .await;
        }
        result
    }

    /// [`sync_pipe_inplace_with`](Self::sync_pipe_inplace_with) after the protection and lock
    /// checks.
    #[allow(clippy::too_many_arguments)]
    async fn sync_pipe_inplace_unlocked(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        begin: Bound,
        end: Bound,
        check_existing: bool,
        replace: bool,
        observer: Option<&dyn InplaceObserver>,
        recorded: &RecordedTables,
    ) -> SuccessTuple {
        let flavor = self.flavor;
        let pipe = &self.prepare_pipe(pipe).await;
        let sp = match self.sql_pipe(pipe) {
            Ok(sp) => sp,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        // These catalog futures are large in debug builds. Keep them out of the deeply
        // nested engine poll stack, which otherwise exhausts Tokio's default 2 MiB stack.
        let state = Box::pin(self.pipe_state(&sp)).await;
        if let Some(o) = observer {
            o.pipe_dtypes(&self.dtypes_ctx(&sp, &state));
        }
        let internal_schema = self.internal_schema().map(str::to_string);
        let isch = internal_schema.as_deref();
        let mut stage_options = CreateTableOptions {
            schema: internal_schema.clone(),
            ..Default::default()
        };
        let target = sp.target.clone();
        let transact_id = meerschaum_core::users::generate_password(
            self.settings.temporary_target.transaction_id_length,
        )
        .unwrap_or_else(|_| "0000".into());
        let temp_tables: IndexMap<&str, String> = TEMP_TABLE_ROOTS
            .iter()
            .map(|r| {
                (
                    *r,
                    self.get_temporary_target(&target, Some(&transact_id), Some(r)),
                )
            })
            .collect();
        let names: IndexMap<&str, String> = temp_tables
            .iter()
            .map(|(r, t)| (*r, sql_item_name(t, flavor, isch)))
            .collect();
        let aliases: IndexMap<&str, String> = TEMP_TABLE_ROOTS
            .iter()
            .map(|r| (*r, sql_item_name(r, flavor, None)))
            .collect();
        let alias_as = if flavor != Flavor::Oracle { " AS" } else { "" };

        // `begin=''` uses the instance's sync time minus the backtrack window.
        let sync_time = if begin == Bound::Default {
            self.sync_time(&sp, &state, None, true).await.and_then(|b| {
                self.parse_date_bound(&sp, &state.dtypes, Some(b))
                    .ok()
                    .flatten()
            })
        } else {
            None
        };
        let parents = match self.resolve_fetch_parents(pipe).await {
            Ok(parents) => parents,
            Err(error) => return SuccessTuple::fail(error.to_string()),
        };
        let metadef = match self.get_pipe_metadef_for_sync(
            pipe,
            &FetchArgs {
                begin: begin.clone(),
                end: end.clone(),
                check_existing,
                params: params.map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
                sync_time,
                parents,
            },
        ) {
            Ok(Some(m)) => m,
            Ok(None) => {
                return SuccessTuple::fail(format!(
                    "Could not determine a SQL definition for {pipe}."
                ));
            }
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let pipe_name = self.pipe_table_name(&sp);
        let upsert = sp.upsert() && has_update_query(&format!("{}-upsert", flavor.as_str()));
        let is_static = sp.is_static();
        let primary_key = sp.column("primary");
        let primary_key_db_type = primary_key
            .as_ref()
            .and_then(|pk| state.dtypes.get(pk))
            .map(|t| get_db_type_from_pd_type(t, Some(flavor)));
        if super::data::columns_map(&sp).is_empty() {
            return SuccessTuple::fail("Cannot sync in-place without index columns.");
        }
        let autoincrement = sp.autoincrement();
        let dt_col = sp.column("datetime");
        let dt_col_name = dt_col.as_deref().map(|c| sql_item_name(c, flavor, None));
        // What `observer` reads: the datetime column of the rows about to be written.
        let observed_col = dt_col_name.clone().unwrap_or_else(|| "1".into());
        let dt_typ = dt_col.as_ref().map(|c| {
            state
                .dtypes
                .get(c)
                .cloned()
                .unwrap_or_else(|| "datetime".into())
        });
        let dt_db_type = dt_typ
            .as_ref()
            .map(|t| get_db_type_from_pd_type(t, Some(flavor)));
        // SQLite has no datetime type: datetimes are text, compared as text. A definition's
        // computed datetime (`date(ts)` is '2024-01-03') is rewritten in the canonical form the
        // other syncs write (`YYYY-MM-DD HH:MM:SS.ffffff`), so that bounds, joins and re-syncs
        // compare like for like.
        let sqlite_family = matches!(flavor, Flavor::Sqlite | Flavor::Geopackage);
        let sqlite_dt_cols: Vec<String> = if sqlite_family {
            state
                .dtypes
                .iter()
                .filter(|(_, t)| are_dtypes_equal(t, "datetime") && !are_dtypes_equal(t, "int"))
                .map(|(c, _)| c.clone())
                .collect()
        } else {
            Vec::new()
        };
        // `replace`: the fetched window is authoritative.
        let replace = replace || pipe.fetch_replace();
        if replace && (matches!(begin, Bound::Str(_)) || matches!(end, Bound::Str(_))) {
            return SuccessTuple::fail(format!(
                "Cannot replace a window of {pipe} bounded by a SQL expression: pass datetimes or integers as `begin` / `end`."
            ));
        }

        let clean_up = |tables: Vec<String>, ready_to_drop: bool| {
            // Boxed: every exit awaits this, and its state stays out of this large future.
            Box::pin(self.clean_up_staged(tables, ready_to_drop, !pipe.temporary, recorded))
        };

        if !state.exists {
            let partition_by =
                if !sqlite_family && flavor.pg_partition() && self.should_partition(&sp) {
                    dt_col.as_deref()
                } else {
                    None
                };
            let table = FirstTable {
                sp: &sp,
                pipe_name: &pipe_name,
                metadef,
                opts: CreateTableOptions {
                    schema: self.get_pipe_schema(&sp),
                    primary_key,
                    primary_key_db_type,
                    autoincrement,
                    datetime_column: dt_col.clone(),
                    ..Default::default()
                },
                stage_options: &stage_options,
                staged: &temp_tables["new"],
                staged_name: &names["new"],
                observed_col: &observed_col,
                observer,
                recorded,
            };
            let mut staged_tables = Vec::new();
            let first = Box::pin(self.create_first_table(
                table,
                &mut staged_tables,
                &sqlite_dt_cols,
                &state.explicit_dtypes,
                partition_by,
            ))
            .await;
            match first {
                Err(FirstFailure::BeforeStaging(result)) => return result,
                Err(FirstFailure::Cleanup {
                    result,
                    ready_to_drop,
                }) => {
                    clean_up(staged_tables, ready_to_drop).await;
                    return result;
                }
                Ok(FirstWrite::InsertTyped { create, insert }) => {
                    let mut tx = match self.driver().begin_write().await {
                        Ok(t) => Some(t),
                        Err(e) => {
                            clean_up(staged_tables, false).await;
                            return SuccessTuple::fail(e.to_string());
                        }
                    };
                    for query in &create {
                        self.log(query);
                        if let Err(e) = session_execute(self, &mut tx, query, flavor).await {
                            clean_up(staged_tables, false).await;
                            return SuccessTuple::fail(e);
                        }
                    }
                    self.log(&insert);
                    let inserted = match session_execute(self, &mut tx, &insert, flavor).await {
                        Ok(n) => n,
                        Err(e) => {
                            clean_up(staged_tables, false).await;
                            return SuccessTuple::fail(e);
                        }
                    };
                    let settled = self.settle_staged(&mut tx, &staged_tables, recorded).await;
                    let committed = match (settled, tx.take()) {
                        (Ok(_), Some(t)) => t.commit().await.map_err(|e| e.to_string()),
                        (settled, _) => settled.map(|_| ()),
                    };
                    if let Err(e) = committed {
                        clean_up(staged_tables, false).await;
                        return SuccessTuple::fail(e);
                    }
                    clean_up(Vec::new(), true).await;
                    if !Box::pin(self.create_indices_sp(&sp, None, None, None)).await {
                        tracing::warn!("Failed to create indices for {pipe}. Continuing...");
                    }
                    return SuccessTuple::ok(format!(
                        "Inserted {}, updated 0 rows.",
                        thousands(inserted)
                    ));
                }
                Ok(FirstWrite::Created) => clean_up(staged_tables, true).await,
            }
            if !Box::pin(self.create_indices_sp(&sp, None, None, None)).await {
                tracing::warn!("Failed to create indices for {pipe}. Continuing...");
            }
            let rowcount = self
                .get_pipe_rowcount(pipe, &DataQuery::default())
                .await
                .ok()
                .flatten()
                .unwrap_or(0);
            return SuccessTuple::ok(format!("Inserted {}, updated 0 rows.", thousands(rowcount)));
        }

        let mut staged_tables: Vec<String> = Vec::new();
        let new_root = if !upsert { "new" } else { "update" };
        self.record_early(&temp_tables[new_root], recorded).await;
        let mut tx: Option<SqlTransaction> = match self.driver().begin_write().await {
            Ok(t) => Some(t),
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        // This stage is consumed on the same transaction. First-sync stages that span commits stay durable.
        stage_options.unlogged_staging = true;
        // Construct the SQL before recording a table, then execute it on the caller's session.
        let stage = async |tx: &mut Option<SqlTransaction>,
                           tables: &mut Vec<String>,
                           root: &str,
                           query: &str|
               -> Result<i64, String> {
            let table = &temp_tables[root];
            let create = get_create_table_queries(
                &QueryOrDtypes::Query(query.to_string()),
                table,
                flavor,
                &stage_options,
            )
            .map(|mut q| q.remove(0))
            .map_err(|e| e.to_string())?;
            self.stage(tx, tables, table, recorded).await;
            self.log(&create);
            session_execute(self, tx, &create, flavor).await
        };
        macro_rules! fail {
            ($msg:expr) => {{
                if let Some(t) = tx.take() {
                    let _ = t.rollback().await;
                }
                clean_up(staged_tables, false).await;
                return SuccessTuple::fail($msg);
            }};
        }
        // Commit the merge, together with the drops of its staged tables where they can be in it.
        macro_rules! commit {
            () => {{
                let left = match self.settle_staged(&mut tx, &staged_tables, recorded).await {
                    Ok(left) => left,
                    Err(e) => fail!(e),
                };
                if let Some(t) = tx.take()
                    && let Err(e) = t.commit().await
                {
                    clean_up(staged_tables, false).await;
                    return SuccessTuple::fail(e.to_string());
                }
                clean_up(left, true).await;
            }};
        }
        // Hand `observer` the rows about to be written (inside the transaction).
        // On SQLite (one writer at a time) the observer's own writes would wait on this
        // session's write lock, so the staged tables are committed first (v4's `sqlite3`
        // autocommits that DDL anyway) with their records, the observer runs outside the
        // session, and a new session performs the merge.
        // `observe!(query, window)`: a replacing sync hands over its window too.
        macro_rules! observe {
            ($query:expr) => {
                observe!($query, None)
            };
            ($query:expr, $window:expr) => {{
                if let Some(o) = observer {
                    let query: String = $query;
                    self.log(&query);
                    let window: Option<(
                        Option<&meerschaum_connector::DateBound>,
                        Option<&meerschaum_connector::DateBound>,
                    )> = $window;
                    if flavor.driver_family() == DriverFamily::Sqlite {
                        self.record_staged(&mut tx, &staged_tables, recorded).await;
                        if let Some(t) = tx.take() {
                            if let Err(e) = t.commit().await {
                                fail!(e.to_string());
                            }
                        }
                        let delta = match self.driver().read_frame(&query).await {
                            Ok(delta) => delta,
                            Err(e) => fail!(e.to_string()),
                        };
                        let observed = match window {
                            Some((b, e)) => o.before_replace(&delta, b, e).await,
                            None => o.before_merge(&delta).await,
                        };
                        if let Err(e) = observed {
                            fail!(e);
                        }
                        // The next session takes the write lock when it begins, so it begins only
                        // after the observer: the observer's own writes go through another
                        // connection and would wait for that lock for as long as the session holds it.
                        tx = match self.driver().begin_write().await {
                            Ok(t) => Some(t),
                            Err(e) => fail!(e.to_string()),
                        };
                    } else {
                        let read = match tx.as_mut() {
                            Some(t) => t.read_frame(&query).await.map_err(|e| e.to_string()),
                            None => Err("The session was rolled back.".to_string()),
                        };
                        match read {
                            Ok(delta) => {
                                let observed = match window {
                                    Some((b, e)) => o.before_replace(&delta, b, e).await,
                                    None => o.before_merge(&delta).await,
                                };
                                if let Err(e) = observed {
                                    fail!(e);
                                }
                            }
                            Err(e) => fail!(e),
                        }
                    }
                }
            }};
        }

        let new_count = match stage(&mut tx, &mut staged_tables, new_root, &metadef).await {
            Ok(n) => n,
            Err(e) => fail!(e),
        };
        let mut new_cols_types = if !is_static {
            self.tx_table_cols_types(&mut tx, &temp_tables[new_root], isch)
                .await
        } else if upsert && observer.is_some() {
            // An observed UPSERT compares the staged values with the stored ones by their actual
            // types. A static pipe's definition stages the same columns every sync: they are
            // read once per `settings.catalog_cache_seconds` (a changed definition is another
            // entry; a failed sync forgets them with the table).
            let schema = self.get_pipe_schema(&sp);
            let digest = parameters_digest(pipe);
            let ttl = self.catalog_ttl();
            let (cached, generation) = {
                let cache = self.catalog();
                (
                    ttl.and_then(|ttl| cache.staged(&target, schema.as_deref(), digest, ttl)),
                    cache.generation(),
                )
            };
            match cached {
                Some(cols_types) => cols_types,
                None => {
                    let cols_types = self
                        .tx_table_cols_types(&mut tx, &temp_tables[new_root], isch)
                        .await;
                    if ttl.is_some() {
                        self.catalog().put_staged(
                            &target,
                            schema.as_deref(),
                            digest,
                            &cols_types,
                            generation,
                        );
                    }
                    cols_types
                }
            }
        } else {
            state.cols_types.clone()
        };
        if sqlite_family {
            for query in sqlite_canonical_updates(
                &names[new_root],
                new_cols_types.keys(),
                &sqlite_dt_cols,
                flavor,
            ) {
                self.log(&query);
                if let Err(e) = session_execute(self, &mut tx, &query, flavor).await {
                    fail!(e);
                }
            }
            // Computed columns are untyped on SQLite: type them like a new table would be.
            if !is_static && new_cols_types.values().any(|t| untyped(t)) {
                let typed = self
                    .sqlite_typed_columns_tx(
                        &mut tx,
                        &names[new_root],
                        &new_cols_types,
                        &state.explicit_dtypes,
                    )
                    .await;
                for (c, t) in typed {
                    if let Some(slot) = new_cols_types.get_mut(&c)
                        && untyped(slot)
                    {
                        *slot = t;
                    }
                }
            }
        }
        if new_cols_types.is_empty() {
            fail!(format!("Failed to get new columns for {pipe}."));
        }
        let new_cols: IndexMap<String, String> = new_cols_types
            .iter()
            .map(|(c, t)| (c.clone(), get_pd_type_from_db_type(t, true)))
            .collect();
        let q = |c: &str| sql_item_name(c, flavor, None);
        let new_cols_str = format!(
            "\n    {}",
            new_cols
                .keys()
                .map(|c| q(c))
                .collect::<Vec<_>>()
                .join(",\n    ")
        );
        let original_types = &new_cols_types;

        // Add new columns and retype altered ones on their own connection, like v4. On SQLite,
        // v4's `sqlite3` driver autocommits DDL (`CREATE TABLE ... AS` included), so the staged
        // table is committed first and the session resumes afterwards.
        // DuckDB gets the same treatment for another reason: its transactions are snapshots, so the
        // open session cannot see a column that `ALTER TABLE ... ADD` adds on another connection
        // after it began (`Referenced column "a" not found` in the backtrack query). Committing the
        // staged tables first and starting a new session afterwards gives it the new schema.
        let sqlite = matches!(
            flavor.driver_family(),
            DriverFamily::Sqlite | DriverFamily::Duckdb
        );
        if sqlite {
            self.record_staged(&mut tx, &staged_tables, recorded).await;
            if let Some(t) = tx.take()
                && let Err(e) = t.commit().await
            {
                fail!(e.to_string());
            }
        }
        let (sp, state) =
            match Box::pin(self.migrate_staged_columns(&sp, state, &new_cols, observer)).await {
                Ok(migrated) => migrated,
                Err(e) => fail!(e),
            };
        if sqlite {
            tx = match self.driver().begin_write().await {
                Ok(t) => Some(t),
                Err(e) => fail!(e.to_string()),
            };
        }

        // The definition may yield another type than the declared one the column has (`val` is
        // text in the source and `int` in `dtypes`). PostgreSQL does not compare the two, so the
        // staged rows take the declared type; a value that cannot be cast fails the sync.
        let new_cols_types = if is_static {
            new_cols_types.clone()
        } else {
            let staged = &names[new_root];
            match Box::pin(self.convert_staged(
                &mut tx,
                staged,
                new_cols_types.clone(),
                &sp,
                &state,
            ))
            .await
            {
                Ok(converted) => converted,
                Err(e) => fail!(e),
            }
        };
        let new_cols: IndexMap<String, String> = new_cols_types
            .iter()
            .map(|(c, t)| (c.clone(), get_pd_type_from_db_type(t, true)))
            .collect();

        // Native range partitions (PostgreSQL, PostGIS) for the staged rows, as the frame path
        // creates them before it writes: in this transaction (the staged table is visible only
        // here), after the columns were added on their own connection.
        if flavor.pg_partition()
            && self.should_partition(&sp)
            && let Some(dt) = dt_col.as_deref()
            && let Err(e) =
                Box::pin(self.create_partitions_for_staged(&mut tx, &sp, &names[new_root], dt))
                    .await
        {
            fail!(e);
        }

        // The window a replacing sync deletes (`[begin, end)`, the sync time minus the backtrack
        // for the default `begin`).
        let window = SyncWindow {
            begin: &begin,
            end: &end,
            check_existing,
            params,
        };
        let replace_window = if replace {
            match window.replacement(self, &sp, &state).await {
                Ok(bounds) => Some(bounds),
                Err(e) => fail!(e),
            }
        } else {
            None
        };

        // SQLite: rows an older sync stored with non-canonical datetime text inside the window
        // are rewritten in the canonical form first, so that the comparisons below find them.
        // `OR IGNORE`: a row whose canonical form already exists under a unique key is left.
        if sqlite_family && let Some(dt) = dt_col_name.as_deref() {
            let repair = match &replace_window {
                Some((b, e)) => sqlite_repair_window_query(
                    &pipe_name,
                    dt,
                    b.as_ref().map(|b| self.sqlite_bound_sql(b)),
                    e.as_ref().map(|e| self.sqlite_bound_sql(e)),
                ),
                None => sqlite_repair_window_query(
                    &pipe_name,
                    dt,
                    Some(format!("(SELECT MIN({dt}) FROM {})", names[new_root])),
                    Some(format!("(SELECT MAX({dt}) FROM {})", names[new_root])),
                ),
            };
            if sqlite_dt_cols
                .iter()
                .any(|c| sql_item_name(c, flavor, None) == dt)
            {
                self.log(&repair);
                if let Err(e) = session_execute(self, &mut tx, &repair, flavor).await {
                    fail!(e);
                }
            }
        }

        if let Some((window_begin, window_end)) = replace_window {
            let query = DataQuery {
                begin: window_begin,
                end: window_end,
                params: params.cloned(),
                ..Default::default()
            };
            // One predicate for both statements: the staged rows inserted are exactly the rows of
            // the window deleted. The definition's own bounds may be wider (SQLite's
            // `datetime(...)` drops fractions of a second), and a row outside the window would be
            // inserted next to its old copy.
            let window_where = match self.replace_window_where(&sp, &state, &query) {
                Ok(w) => w,
                Err(e) => fail!(e.to_string()),
            };
            observe!(
                format!(
                    "SELECT {observed_col} FROM {}{alias_as} {}\n{window_where}",
                    names[new_root], aliases["new"]
                ),
                Some((query.begin.as_ref(), query.end.as_ref()))
            );
            if let Err(e) = self.begin_merge(&mut tx).await {
                fail!(e);
            }
            let delete = format!("DELETE FROM {pipe_name}\n{window_where}");
            self.log(&delete);
            let deleted = match session_execute(self, &mut tx, &delete, flavor).await {
                Ok(n) => n,
                Err(e) => fail!(e),
            };
            let insert = format!(
                "INSERT INTO {pipe_name} ({new_cols_str})\nSELECT {new_cols_str}\nFROM {}{alias_as} {}\n{window_where}",
                names[new_root], aliases["new"]
            );
            self.log(&insert);
            let inserted = match session_execute(self, &mut tx, &insert, flavor).await {
                Ok(n) => n,
                Err(e) => fail!(e),
            };
            // The staged rows outside the window (`CREATE TABLE ... AS` on SQLite reports no
            // count: ask).
            let staged = if new_count >= 0 {
                Some(new_count)
            } else {
                let count = format!("SELECT COUNT(*) AS {} FROM {}", q("n"), names[new_root]);
                match tx.as_mut() {
                    Some(t) => t
                        .read_frame(&count)
                        .await
                        .ok()
                        .and_then(|df| frame_docs(&df).into_iter().next())
                        .and_then(|d| kv_int(d.get("n"))),
                    None => None,
                }
            };
            let skipped = staged.map_or(0, |n| (n - inserted.max(0)).max(0) as usize);
            commit!();
            let result = super::sync::replace_result(
                deleted.max(0) as u64,
                inserted.max(0) as u64,
                skipped,
                true,
            );
            return SuccessTuple::ok(result.message);
        }

        if !check_existing && !upsert {
            observe!(format!("SELECT {observed_col} FROM {}", names["new"]));
            if let Err(e) = self.begin_merge(&mut tx).await {
                fail!(e);
            }
            let insert_query = format!(
                "INSERT INTO {pipe_name} ({new_cols_str})\nSELECT {new_cols_str}\nFROM {}{alias_as} {}",
                names["new"], aliases["new"]
            );
            self.log(&insert_query);
            if let Err(e) = session_execute(self, &mut tx, &insert_query, flavor).await {
                fail!(e);
            }
            commit!();
            return SuccessTuple::ok(format!("Inserted {new_count}, updated 0 rows."));
        }

        // The table's columns as `state` read them (after any DDL above).
        let target_cols_types = state.cols_types.clone();
        let staged = StagedColumns {
            flavor,
            original: original_types,
            converted: &new_cols_types,
        };
        let source = Backtrack {
            staged,
            staged_name: &names[new_root],
            dt_col: dt_col.as_deref(),
            dt_col_name: dt_col_name.as_deref(),
            dt_db_type: dt_db_type.as_deref(),
            upsert,
            observed: observer.is_some(),
        };
        let backtrack_def =
            match Box::pin(self.backtrack_definition(tx.as_mut(), &sp, &state, window, source))
                .await
            {
                Ok(definition) => definition,
                Err(e) => fail!(e),
            };
        if !upsert {
            let backtrack_sql = backtrack_def
                .as_deref()
                .expect("backtrack_def for non-upsert");
            if let Err(e) = stage(&mut tx, &mut staged_tables, "backtrack", backtrack_sql).await {
                fail!(e);
            }
        }
        let backtrack_cols_types = if upsert {
            target_cols_types.clone()
        } else if !is_static {
            self.tx_table_cols_types(&mut tx, &temp_tables["backtrack"], isch)
                .await
        } else {
            new_cols_types.clone()
        };
        let on_cols = Box::pin(self.inplace_match_keys(
            &sp,
            primary_key,
            dt_col.as_ref(),
            upsert,
            &new_cols,
            &backtrack_cols_types,
        ))
        .await;
        if on_cols.is_empty() {
            fail!("Cannot sync without common index columns.".to_string());
        }

        let comparison = Comparison {
            rows: RowMatch {
                sp: &sp,
                upsert,
                staged,
                backtrack: &backtrack_cols_types,
                on_cols: &on_cols,
            },
            names: &names,
            aliases: &aliases,
            alias_as,
        };
        let select_delta_query = comparison.delta(
            &new_cols,
            backtrack_def.as_deref(),
            &pipe_name,
            check_existing && observer.is_some(),
        );
        if !upsert {
            let delta_sql = select_delta_query.as_deref().expect("delta query");
            if let Err(e) = stage(&mut tx, &mut staged_tables, "delta", delta_sql).await {
                fail!(e);
            }
        }
        let mut delta_cols_types = if !(upsert || is_static) {
            self.tx_table_cols_types(&mut tx, &temp_tables["delta"], isch)
                .await
        } else {
            new_cols_types.clone()
        };
        // This is a weird bug on SQLite: sometimes the dtypes are all empty strings.
        if delta_cols_types.values().any(|t| t.is_empty()) || delta_cols_types.is_empty() {
            delta_cols_types = new_cols_types.clone();
        }
        let delta_cols: IndexMap<String, String> = delta_cols_types
            .iter()
            .map(|(c, t)| (c.clone(), get_pd_type_from_db_type(t, true)))
            .collect();
        let delta_cols_str = delta_cols
            .keys()
            .map(|c| q(c))
            .collect::<Vec<_>>()
            .join(", ");

        let select_joined_query = comparison.joined(&delta_cols);
        if !upsert
            && let Err(e) = stage(&mut tx, &mut staged_tables, "joined", &select_joined_query).await
        {
            fail!(e);
        }

        let (select_unseen_query, select_update_query) =
            comparison.unseen_and_update(&delta_cols, &delta_cols_types);
        if !upsert {
            if let Err(e) = stage(&mut tx, &mut staged_tables, "unseen", &select_unseen_query).await
            {
                fail!(e);
            }
            if let Err(e) = stage(&mut tx, &mut staged_tables, "update", &select_update_query).await
            {
                fail!(e);
            }
        }

        let schema = self.get_pipe_schema(&sp);
        let db_version = if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
            self.db_version().await
        } else {
            None
        };
        let mut args = UpdateQueriesArgs::new(
            &target,
            &temp_tables["update"],
            on_cols.keys().cloned().collect(),
            flavor,
        );
        args.upsert = upsert;
        args.schema = schema.as_deref();
        args.patch_schema = isch;
        args.target_cols_types = target_cols_types;
        args.patch_cols_types = delta_cols_types.clone();
        args.datetime_col = dt_col.as_deref();
        args.null_indices = sp.null_indices();
        args.cast_columns = sp.enforce();
        args.db_version = db_version.as_deref();
        if upsert {
            // The unique key's own columns / expressions; where that key treats NULL keys as
            // distinct, the statements compare them.
            let (target, key_null_safe) =
                match self.upsert_conflict_target(&sp, &args.join_cols).await {
                    Some((target, null_safe)) => (Some(target), null_safe),
                    None => (None, false),
                };
            args.conflict_target = target;
            args.null_safe_upsert = sp.null_indices()
                && pipe.connector_keys() != "mrsm"
                && (matches!(flavor, Flavor::Mysql | Flavor::Mariadb) || !key_null_safe);
            args.changed_only = sp.upsert_changed_only();
        }
        let apply_update_queries = get_update_queries(&args);

        observe!(if upsert {
            // Keep physical upsert counts, but notify dependants only of logical row changes
            // when `check_existing` is enabled.
            match &select_delta_query {
                Some(delta_sql) => format!(
                    "SELECT {observed_col} FROM ({delta_sql}){alias_as} {}",
                    q("_mrsm_changed")
                ),
                None => format!("SELECT {observed_col} FROM {}", names["update"]),
            }
        } else {
            format!(
                "SELECT {observed_col} FROM {} UNION ALL SELECT {observed_col} FROM {}",
                names["unseen"], names["update"]
            )
        });
        if let Err(e) = self.begin_merge(&mut tx).await {
            fail!(e);
        }
        let mut unseen_count = 0;
        if !upsert {
            let apply_unseen_query = format!(
                "INSERT INTO {pipe_name} ({delta_cols_str})\nSELECT {delta_cols_str}\nFROM {}",
                names["unseen"]
            );
            self.log(&apply_unseen_query);
            unseen_count = match session_execute(self, &mut tx, &apply_unseen_query, flavor).await {
                Ok(n) => n,
                Err(e) => fail!(e),
            };
        }
        let mut update_count = 0;
        let count_all = upsert && sp.upsert_changed_only() && flavor.supports_upsert_changed_only();
        for (i, query) in apply_update_queries.iter().enumerate() {
            self.log(query);
            match session_execute(self, &mut tx, query, flavor).await {
                // PARITY: only the first statement's rowcount is reported (`_pipes.py:2905`).
                Ok(n) if count_all => update_count += n,
                Ok(n) if i == 0 => update_count = n,
                Ok(_) => {}
                Err(e) => fail!(e),
            }
        }
        commit!();
        let msg = if !upsert {
            format!(
                "Inserted {}, updated {} rows.",
                thousands(unseen_count),
                thousands(update_count)
            )
        } else {
            format!(
                "Upserted {} row{}.",
                thousands(update_count),
                if update_count != 1 { "s" } else { "" }
            )
        };
        SuccessTuple::ok(msg)
    }
}

/// A digest of the pipe's parameters (its definition, columns and dtypes among them).
fn parameters_digest(pipe: &Pipe) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    Value::Map(pipe.parameters().clone())
        .json_dumps()
        .hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests;
