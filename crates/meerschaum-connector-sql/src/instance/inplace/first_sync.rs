//! First-sync staging and target creation. The caller owns the SQLite write transaction,
//! settlement of staged tables, index creation and final row count.

use super::super::{SqlConnector, frame_docs, kv_str};
use super::InplaceObserver;
use super::sqlite_storage::{sqlite_canonical_updates, untyped};
use super::staged::RecordedTables;
use crate::flavor::Flavor;
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::table::{
    CreateTableOptions, QueryOrDtypes, get_create_schema_if_not_exists_queries,
    get_create_table_queries,
};
use indexmap::IndexMap;
use meerschaum_core::SuccessTuple;

pub(super) struct FirstTable<'a> {
    pub(super) sp: &'a SqlPipe,
    pub(super) pipe_name: &'a str,
    pub(super) metadef: String,
    pub(super) opts: CreateTableOptions,
    pub(super) stage_options: &'a CreateTableOptions,
    pub(super) staged: &'a String,
    pub(super) staged_name: &'a str,
    pub(super) observed_col: &'a str,
    pub(super) observer: Option<&'a dyn InplaceObserver>,
    pub(super) recorded: &'a RecordedTables,
}

/// A statement failure and a failure to build SQL may require different cleanup.
pub(super) enum FirstFailure {
    BeforeStaging(SuccessTuple),
    Cleanup {
        result: SuccessTuple,
        ready_to_drop: bool,
    },
}

pub(super) enum FirstWrite {
    Created,
    /// Only the caller opens, settles and commits the transaction for these statements.
    InsertTyped {
        create: Vec<String>,
        insert: String,
    },
}

impl FirstTable<'_> {
    async fn stage(
        &self,
        conn: &SqlConnector,
        staged_tables: &mut Vec<String>,
        mut stage: Vec<String>,
    ) -> Result<(), FirstFailure> {
        let pipe = self.sp.pipe();
        match get_create_table_queries(
            &QueryOrDtypes::Query(self.metadef.clone()),
            self.staged,
            conn.flavor,
            self.stage_options,
        ) {
            Ok(q) => stage.extend(q),
            Err(e) => {
                return Err(FirstFailure::BeforeStaging(SuccessTuple::fail(
                    e.to_string(),
                )));
            }
        }
        staged_tables.push(self.staged.clone());
        conn.record_apart(self.staged, self.recorded).await;
        if !conn.exec_queries_all(&stage, false, true).await {
            return Err(FirstFailure::Cleanup {
                result: SuccessTuple::fail(format!(
                    "Could not stage new data for {pipe} from its SQL query definition."
                )),
                ready_to_drop: false,
            });
        }
        Ok(())
    }

    async fn observe(&self, conn: &SqlConnector) -> Result<(), FirstFailure> {
        if let Some(o) = self.observer {
            let observed_col = self.observed_col;
            let staged_name = self.staged_name;
            let query = format!("SELECT {observed_col} FROM {staged_name}");
            let observed = match conn.driver().read_frame(&query).await {
                Ok(delta) => o.before_merge(&delta).await,
                Err(e) => Err(e.to_string()),
            };
            if let Err(e) = observed {
                return Err(FirstFailure::Cleanup {
                    result: SuccessTuple::fail(e),
                    ready_to_drop: false,
                });
            }
        }
        Ok(())
    }
}

impl SqlConnector {
    pub(super) async fn create_first_table(
        &self,
        table: FirstTable<'_>,
        staged_tables: &mut Vec<String>,
        sqlite_dt_cols: &[String],
        explicit_dtypes: &IndexMap<String, String>,
        partition_by: Option<&str>,
    ) -> Result<FirstWrite, FirstFailure> {
        let flavor = self.flavor;
        if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
            return self
                .create_first_sqlite(table, staged_tables, sqlite_dt_cols, explicit_dtypes)
                .await;
        }
        if let Some(dt) = partition_by {
            // Boxed: the in-place sync's future stays small (a debug build's 2 MiB worker
            // stack, see `sync_pipe_inplace_forgetting`).
            return Box::pin(self.create_first_partitioned(table, staged_tables, dt)).await;
        }
        let pipe = table.sp.pipe();
        let target = &table.sp.target;
        let opts = &table.opts;
        let mut queries = match get_create_table_queries(
            &QueryOrDtypes::Query(table.metadef.clone()),
            target,
            flavor,
            opts,
        ) {
            Ok(q) => q,
            Err(e) => {
                return Err(FirstFailure::BeforeStaging(SuccessTuple::fail(
                    e.to_string(),
                )));
            }
        };
        if let Some(s) = opts.schema.as_deref().filter(|s| !s.is_empty())
            && let Ok(mut q) = get_create_schema_if_not_exists_queries(Some(s), flavor)
        {
            q.extend(queries);
            queries = q;
        }

        if table.observer.is_some() {
            // Stage the definition's rows once, so the table is created from exactly the
            // rows the observer saw (CREATE TABLE ... AS keeps the definition's types).
            let stage = get_create_schema_if_not_exists_queries(
                table.stage_options.schema.as_deref(),
                flavor,
            )
            .unwrap_or_default();
            table.stage(self, staged_tables, stage).await?;
            table.observe(self).await?;
            queries = match get_create_table_queries(
                &QueryOrDtypes::Query(format!("SELECT * FROM {}", table.staged_name)),
                target,
                flavor,
                opts,
            ) {
                Ok(q) => q,
                Err(e) => {
                    return Err(FirstFailure::Cleanup {
                        result: SuccessTuple::fail(e.to_string()),
                        ready_to_drop: true,
                    });
                }
            };
            if let Some(s) = opts.schema.as_deref().filter(|s| !s.is_empty())
                && let Ok(mut q) = get_create_schema_if_not_exists_queries(Some(s), flavor)
            {
                q.extend(queries);
                queries = q;
            }
        }
        if !self.exec_queries_all(&queries, false, true).await {
            return Err(FirstFailure::Cleanup {
                result: SuccessTuple::fail(format!(
                    "Could not insert new data into {pipe} from its SQL query definition."
                )),
                ready_to_drop: false,
            });
        }
        Ok(FirstWrite::Created)
    }

    async fn create_first_sqlite(
        &self,
        table: FirstTable<'_>,
        staged_tables: &mut Vec<String>,
        sqlite_dt_cols: &[String],
        explicit_dtypes: &IndexMap<String, String>,
    ) -> Result<FirstWrite, FirstFailure> {
        let flavor = self.flavor;
        let pipe = table.sp.pipe();
        let target = &table.sp.target;
        let isch = table.stage_options.schema.as_deref();
        let staged_name = table.staged_name;
        // Stage the definition's rows, type every column (the pipe's dtypes, the staged
        // declared types, else the values' storage classes), then create the table typed
        // and copy the rows: `CREATE TABLE ... AS SELECT` leaves computed columns untyped.
        table.stage(self, staged_tables, Vec::new()).await?;
        let staged_types = self.get_table_cols_types(table.staged, isch).await;
        let canonical: Vec<String> =
            sqlite_canonical_updates(staged_name, staged_types.keys(), sqlite_dt_cols, flavor);
        if !canonical.is_empty() && !self.exec_queries_all(&canonical, true, true).await {
            return Err(FirstFailure::Cleanup {
                result: SuccessTuple::fail(format!(
                    "Could not normalize the datetimes of new data for {pipe}."
                )),
                ready_to_drop: false,
            });
        }
        table.observe(self).await?;
        let FirstTable {
            opts, pipe_name, ..
        } = table;
        if !staged_types.values().any(|t| untyped(t)) {
            // Every column is typed (plain column references): `CREATE TABLE ... AS` from
            // the staged rows keeps those types, as v4 does.
            let queries = match get_create_table_queries(
                &QueryOrDtypes::Query(format!("SELECT * FROM {staged_name}")),
                target,
                flavor,
                &opts,
            ) {
                Ok(q) => q,
                Err(e) => {
                    return Err(FirstFailure::Cleanup {
                        result: SuccessTuple::fail(e.to_string()),
                        ready_to_drop: true,
                    });
                }
            };
            if !self.exec_queries_all(&queries, false, true).await {
                return Err(FirstFailure::Cleanup {
                    result: SuccessTuple::fail(format!(
                        "Could not insert new data into {pipe} from its SQL query definition."
                    )),
                    ready_to_drop: false,
                });
            }
            return Ok(FirstWrite::Created);
        }
        let db_types = self
            .sqlite_typed_columns(staged_name, &staged_types, explicit_dtypes)
            .await;
        let create = match get_create_table_queries(
            &QueryOrDtypes::Dtypes(db_types.clone()),
            target,
            flavor,
            &CreateTableOptions {
                primary_key_db_type: opts
                    .primary_key
                    .as_ref()
                    .and_then(|pk| db_types.get(pk))
                    .filter(|t| !t.is_empty())
                    .cloned()
                    .or(opts.primary_key_db_type.clone()),
                parse_dtypes: false,
                ..opts
            },
        ) {
            Ok(q) => q,
            Err(e) => {
                return Err(FirstFailure::Cleanup {
                    result: SuccessTuple::fail(e.to_string()),
                    ready_to_drop: true,
                });
            }
        };
        let cols = db_types
            .keys()
            .map(|c| sql_item_name(c, flavor, None))
            .collect::<Vec<_>>()
            .join(", ");
        let insert = format!("INSERT INTO {pipe_name} ({cols})\nSELECT {cols}\nFROM {staged_name}");
        Ok(FirstWrite::InsertTyped { create, insert })
    }

    async fn create_first_partitioned(
        &self,
        table: FirstTable<'_>,
        staged_tables: &mut Vec<String>,
        dt: &str,
    ) -> Result<FirstWrite, FirstFailure> {
        let flavor = self.flavor;
        let pipe = table.sp.pipe();
        let target = &table.sp.target;
        let isch = table.stage_options.schema.as_deref();
        // The frame path partitions this pipe's table by its datetime column (`CREATE
        // TABLE ... PARTITION BY RANGE`, the datetime column folded into the primary key):
        // `CREATE TABLE ... AS` cannot. Stage the definition's rows, create the table
        // with the staged columns' own types, its partitions, then copy the rows.
        let stage = get_create_schema_if_not_exists_queries(isch, flavor).unwrap_or_default();
        table.stage(self, staged_tables, stage).await?;
        table.observe(self).await?;
        let FirstTable {
            sp,
            opts,
            pipe_name,
            staged_name,
            ..
        } = table;
        // The staged columns' types as the catalog formats them for DDL (`integer[]`, an
        // enum's name, `numeric(10,2)`), not `information_schema`'s placeholders.
        let types_query = format!(
            "SELECT a.attname AS \"column\", pg_catalog.format_type(a.atttypid, a.atttypmod) AS \"type\" \
                 FROM pg_catalog.pg_attribute a WHERE a.attrelid = '{}'::regclass \
                 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
            staged_name.replace('\'', "''")
        );
        let db_types: IndexMap<String, String> = match self.read_catalog(&types_query).await {
            Ok(df) => frame_docs(&df)
                .iter()
                .filter_map(|d| Some((kv_str(d.get("column"))?, kv_str(d.get("type"))?)))
                .collect(),
            Err(e) => {
                return Err(FirstFailure::Cleanup {
                    result: SuccessTuple::fail(e.to_string()),
                    ready_to_drop: false,
                });
            }
        };
        let mut queries = match get_create_table_queries(
            &QueryOrDtypes::Dtypes(db_types.clone()),
            target,
            flavor,
            &CreateTableOptions {
                primary_key_db_type: opts
                    .primary_key
                    .as_ref()
                    .and_then(|pk| db_types.get(pk))
                    .cloned()
                    .or(opts.primary_key_db_type.clone()),
                partition_by_column: Some(dt.to_string()),
                parse_dtypes: false,
                ..opts.clone()
            },
        ) {
            Ok(q) => q,
            Err(e) => {
                return Err(FirstFailure::Cleanup {
                    result: SuccessTuple::fail(e.to_string()),
                    ready_to_drop: true,
                });
            }
        };
        if let Some(s) = opts.schema.as_deref().filter(|s| !s.is_empty())
            && let Ok(mut q) = get_create_schema_if_not_exists_queries(Some(s), flavor)
        {
            q.extend(queries);
            queries = q;
        }
        if !self.exec_queries_all(&queries, false, true).await {
            return Err(FirstFailure::Cleanup {
                result: SuccessTuple::fail(format!(
                    "Could not insert new data into {pipe} from its SQL query definition."
                )),
                ready_to_drop: false,
            });
        }
        let dt_name = sql_item_name(dt, flavor, None);
        let bounds = match self
                .driver()
                .read_frame(&format!(
                    "SELECT {dt_name} FROM (SELECT MIN({dt_name}) AS {dt_name} FROM {staged_name} \
                     UNION ALL SELECT MAX({dt_name}) FROM {staged_name}) AS {} WHERE {dt_name} IS NOT NULL",
                    sql_item_name("bounds", flavor, None)
                ))
                .await
            {
                Ok(df) => df,
                Err(e) => {
                    return Err(FirstFailure::Cleanup { result: SuccessTuple::fail(e.to_string()), ready_to_drop: false });
                }
            };
        let partitions = self.create_missing_partitions(sp, &bounds).await;
        if !partitions.success {
            return Err(FirstFailure::Cleanup {
                result: partitions,
                ready_to_drop: false,
            });
        }
        let cols = db_types
            .keys()
            .map(|c| sql_item_name(c, flavor, None))
            .collect::<Vec<_>>()
            .join(", ");
        let insert = format!("INSERT INTO {pipe_name} ({cols})\nSELECT {cols}\nFROM {staged_name}");
        if !self.exec_queries_all(&[insert], false, true).await {
            return Err(FirstFailure::Cleanup {
                result: SuccessTuple::fail(format!(
                    "Could not insert new data into {pipe} from its SQL query definition."
                )),
                ready_to_drop: false,
            });
        }
        Ok(FirstWrite::Created)
    }
}
