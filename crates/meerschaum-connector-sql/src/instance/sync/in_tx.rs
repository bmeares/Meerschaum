//! Transaction-bound pipe reads and writes (`get_pipe_data_in_tx`, `sync_pipe_in_tx`) on an
//! existing [`SqlTransaction`].
//!
//! Every schema probe, registration/lock check, backtrack read, DDL and DML runs on the caller's
//! open transaction connection so multiple pipe operations commit or roll back atomically without
//! deadlocking a second pooled connection (notably SQLite `BEGIN IMMEDIATE`).

use indexmap::IndexMap;
use meerschaum_connector::{ConnectorError, ConnectorResult, DataQuery, SyncOptions};
use meerschaum_core::dtypes::are_dtypes_equal;
use meerschaum_core::{Map, Pipe, SyncResult, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::diff::{
    BacktrackRequest, FilterExistingParams, backtrack_params, filter_existing,
};
use meerschaum_kernel::enforce::{PipeInput, pipe_enforce_dtypes};
use meerschaum_kernel::value::Value as KValue;

use crate::driver::params::{max_bind_params, placeholder, typed_placeholder};
use crate::driver::{SqlParam, SqlTransaction};
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::{sql_item_name, truncate_item_name};
use crate::instance::data::{DataQueryOptions, PipeState, columns_map, pipe_dtypes};
use crate::instance::reflect::sqlite_reflected_type;
use crate::instance::values::{
    ColumnEncoding, encode_copy_field, encode_param, numeric_precision_scale,
};
use crate::instance::{frame_docs, kv_int, kv_str};
use crate::pipe::SqlPipe;
use crate::queries::index::{IndexState, get_create_index_queries};
use crate::queries::table::{
    ColumnTypeRow, CreateTableOptions, QueryOrDtypes, cols_types_from_rows,
    get_create_schema_if_not_exists_queries, get_create_table_queries, get_max_id_query,
    get_reset_autoincrement_queries, get_table_cols_types_query, get_table_exists_query,
    introspection_schema,
};
use crate::queries::templates::has_update_query;
use crate::queries::update::{UpdateQueriesArgs, get_update_queries};

use super::upsert::{
    is_plain_identifier, key_expression_column, last_row_per_key, postgres_major_version,
    sqlite_index_key_list,
};
use super::{
    SqlConnector, be, current_timestamp, get_db_type_from_pd_type, get_numeric_cols,
    get_special_cols, history_db_type, max_chunks, native_binary_dtype, null_marker_columns,
    replace_result,
};

const PG_PATCH_ROWS: usize = 1024;

fn check_tx_flavor(flavor: Flavor) -> ConnectorResult<()> {
    match flavor.driver_family() {
        DriverFamily::Postgres | DriverFamily::Sqlite => Ok(()),
        _ => Err(ConnectorError::NotImplemented(format!(
            "Transaction-bound pipe operations are not supported on flavor '{flavor}'."
        ))),
    }
}

fn sqlite_datetimes_as_text(mut df: Frame) -> Result<Frame, String> {
    use meerschaum_kernel::frame::ColumnData;
    let naive_datetimes: Vec<String> = df
        .columns()
        .iter()
        .filter(|c| {
            let dtype = c.data.dtype_str();
            matches!(c.data, ColumnData::Native(_))
                && dtype.starts_with("datetime64")
                && !dtype.contains(',')
        })
        .map(|c| c.name.clone())
        .collect();
    for name in naive_datetimes {
        let values: Vec<KValue> = df
            .data(&name)
            .map_err(|e| e.to_string())?
            .values()
            .into_iter()
            .map(|v| match v {
                KValue::Datetime(d) => {
                    KValue::Str(d.utc.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
                }
                other => other,
            })
            .collect();
        df.set(&name, ColumnData::object(values))
            .map_err(|e| e.to_string())?;
    }
    Ok(df)
}

fn type_rows(docs: &[IndexMap<String, KValue>]) -> Vec<ColumnTypeRow> {
    docs.iter()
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
        .collect()
}

fn parse_registered_params(value: Option<&KValue>) -> ConnectorResult<Map> {
    match value {
        None | Some(KValue::Null) | Some(KValue::NA) => Ok(Map::new()),
        Some(KValue::Str(text)) if text.trim().is_empty() => Ok(Map::new()),
        Some(KValue::Str(text)) => match Value::from_json_str(text) {
            Ok(Value::Map(map)) => Ok(map),
            Ok(Value::Null) => Ok(Map::new()),
            _ => Err(be(
                "Registered pipe parameters are not a valid JSON object.",
            )),
        },
        Some(KValue::Json(v)) => match v.to_json() {
            serde_json::Value::Null => Ok(Map::new()),
            obj @ serde_json::Value::Object(_) => {
                Ok(meerschaum_connector::pipe_ops::json_to_core(&obj).to_map())
            }
            _ => Err(be("Registered pipe parameters are not a JSON object.")),
        },
        _ => Err(be("Registered pipe parameters have an unexpected type.")),
    }
}

impl SqlConnector {
    /// Drop cached catalog entries for `table` after a transaction that created or altered it
    /// commits or rolls back.
    pub fn forget_tx_target(&self, table: &str) {
        self.forget_catalog_table(table);
    }

    /// Read a pipe's data inside an active [`SqlTransaction`] (`tx`), observing uncommitted writes
    /// made earlier in the same transaction. Returns `None` when the pipe's table does not exist.
    pub async fn get_pipe_data_in_tx(
        &self,
        tx: &mut SqlTransaction,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        check_tx_flavor(self.flavor)?;
        let sp = self.sql_pipe(pipe)?;
        let state = self.pipe_state_in_tx(tx, &sp).await?;
        if !state.exists {
            return Ok(None);
        }
        self.get_pipe_data_in_tx_with_state(tx, &sp, &state, query)
            .await
    }

    /// Sync `input` into a registered pipe inside an active [`SqlTransaction`] (`tx`).
    ///
    /// Enforces protected-connector checks, registration and parameter locks (`LockOp::Sync` /
    /// `LockOp::Replace`) read on `tx`, `dtypes` enforcement, `static` column restrictions,
    /// `replace` window / `params` restrictions, `upsert` and keyed updates/inserts on `tx` so
    /// every effect commits or rolls back atomically with the surrounding transaction.
    pub async fn sync_pipe_in_tx(
        &self,
        tx: &mut SqlTransaction,
        pipe: &Pipe,
        input: PipeInput,
        opts: &SyncOptions,
    ) -> ConnectorResult<SyncResult> {
        check_tx_flavor(self.flavor)?;
        if let Some(refused) = self.protected_refusal(pipe, "sync") {
            return Ok(SyncResult::new(false, refused.message));
        }
        if pipe.temporary {
            return Ok(SyncResult::new(
                false,
                format!(
                    "Cannot sync temporary {pipe} inside a transaction: a registered pipe is required."
                ),
            ));
        }
        let Some(registered_params) = self.registered_pipe_parameters_in_tx(tx, pipe).await? else {
            return Ok(SyncResult::new(
                false,
                format!("Cannot sync {pipe} inside a transaction: it is not registered."),
            ));
        };
        if let Some(refused) = meerschaum_connector::locks::refusal_of(
            pipe,
            Some(&registered_params),
            meerschaum_connector::locks::sync_op(opts.replace),
        ) {
            return Ok(refused.into());
        }

        let mut pipe = pipe.clone();
        pipe.set_parameters(registered_params);
        let sp = self.sql_pipe(&pipe)?;
        let mut state = self.pipe_state_in_tx(tx, &sp).await?;

        let ctx = self.dtypes_ctx(&sp, &state);
        let mut df = pipe_enforce_dtypes(input, &ctx).map_err(be)?;
        let mut opts = opts.clone();
        if sp.autotime() {
            let dt_col = sp.column("datetime");
            let ts_col = dt_col
                .clone()
                .unwrap_or_else(|| self.settings.pipe_defaults.autotime_column.clone());
            let ts_typ = state
                .dtypes
                .get(&ts_col)
                .cloned()
                .unwrap_or_else(|| "datetime".into());
            if !df.contains(&ts_col) {
                let unit = sp.precision_unit().map_err(be)?;
                let now = current_timestamp(unit, are_dtypes_equal(&ts_typ, "int"));
                let n = df.height();
                df.set_column(meerschaum_kernel::Column::object(&ts_col, vec![now; n]))
                    .map_err(be)?;
                df = pipe_enforce_dtypes(PipeInput::Frame(df), &ctx).map_err(be)?;
                opts.check_existing = dt_col.is_some();
            }
        }

        if let Some(params) = opts.params.as_ref().filter(|p| !p.is_empty())
            && state.exists
        {
            for col in params.keys() {
                if !state.cols_types.contains_key(col) {
                    return Ok(SyncResult::new(
                        false,
                        format!("Filter column '{col}' does not exist on {pipe}."),
                    ));
                }
            }
        }

        let exists = state.exists;
        let is_new = !exists;
        if exists {
            if sp.is_static() {
                let keep: Vec<String> = df
                    .names()
                    .into_iter()
                    .filter(|c| state.cols_types.contains_key(c))
                    .collect();
                if keep.is_empty() && df.width() > 0 {
                    return Ok(SyncResult::new(
                        false,
                        format!("Incoming rows contain no columns belonging to static {pipe}."),
                    ));
                }
                if keep.len() != df.width() {
                    df = df.select(&keep).map_err(be)?;
                }
            } else {
                let incoming_types = self.df_cols_types_refined(&df);
                let add_cols_queries =
                    self.add_columns_queries_for(&sp, &incoming_types, &state.cols_types);
                if !add_cols_queries.is_empty() {
                    for q in &add_cols_queries {
                        self.log(q);
                        tx.exec(q).await.map_err(be)?;
                    }
                    state = self.pipe_state_in_tx(tx, &sp).await?;
                }
            }
        }

        let literal_cols = null_marker_columns(&sp, &state);
        let flavor = self.flavor;
        let upsert = sp.upsert()
            && !columns_map(&sp).is_empty()
            && has_update_query(&format!("{}-upsert", flavor.as_str()));
        let mut check_existing = opts.check_existing && !is_new && !upsert;

        let replace = opts.replace;
        let mut replace_skipped = 0usize;
        let mut replace_delete: Option<String> = None;
        if replace {
            check_existing = false;
            if sp.column("datetime").is_none() && (opts.begin.is_some() || opts.end.is_some()) {
                return Ok(SyncResult::new(
                    false,
                    meerschaum_connector::replace::no_datetime_window(&pipe),
                ));
            }
            let (resolved_begin, resolved_end) = match meerschaum_connector::replace::resolve_window(
                &pipe,
                &df,
                meerschaum_connector::replace::WindowBound::given_or_from_rows(opts.begin.clone()),
                meerschaum_connector::replace::WindowBound::given_or_from_rows(opts.end.clone()),
            ) {
                Ok(bounds) => bounds,
                Err(msg) => return Ok(SyncResult::new(false, msg)),
            };
            opts.begin = resolved_begin;
            opts.end = resolved_end;
            if exists {
                let query = DataQuery {
                    begin: opts.begin.clone(),
                    end: opts.end.clone(),
                    params: opts.params.clone(),
                    ..Default::default()
                };
                replace_delete = Some(self.replace_delete_query(&sp, &state, &query)?);
            }
        } else if let Some(params) = opts.params.as_ref().filter(|p| !p.is_empty()) {
            let filter_opts = SyncOptions {
                params: Some(params.clone()),
                ..Default::default()
            };
            let (filtered, _) = meerschaum_connector::replace::rows_in_window(
                None,
                &df,
                &filter_opts,
                &literal_cols,
            )
            .map_err(be)?;
            df = filtered;
        }

        let (mut unseen_df, mut update_df) = if replace {
            let (inside, skipped) = meerschaum_connector::replace::rows_in_window(
                sp.column("datetime").as_deref(),
                &df,
                &opts,
                &literal_cols,
            )
            .map_err(be)?;
            replace_skipped = skipped;
            if is_new && inside.height() == 0 {
                return Ok(replace_result(0, 0, skipped, true));
            }
            (inside, None)
        } else if is_new {
            if df.height() == 0 && df.width() == 0 {
                return Ok(SyncResult::new(true, "No data to sync."));
            }
            (df, None)
        } else if upsert {
            (df.clear(), Some(df))
        } else if check_existing {
            let (u, up, _d) = self.filter_existing_in_tx(tx, &sp, &state, df).await?;
            (u, Some(up))
        } else {
            (df, None)
        };

        let primary_key = sp.column("primary");
        let autoincrement = sp.autoincrement()
            || (is_new
                && primary_key
                    .as_ref()
                    .is_some_and(|pk| !state.dtypes.contains_key(pk) && !unseen_df.contains(pk)));
        let pk_has_values = |f: &Frame| -> bool {
            primary_key.as_ref().is_some_and(|pk| {
                f.data(pk)
                    .map(|d| d.is_null_mask().iter().any(|n| !n))
                    .unwrap_or(false)
            })
        };
        let autoincrement_needs_reset = autoincrement
            && primary_key
                .as_ref()
                .is_some_and(|pk| unseen_df.contains(pk))
            && pk_has_values(&unseen_df);
        if autoincrement && let Some(pk) = &primary_key {
            for f in [Some(&mut unseen_df), update_df.as_mut()]
                .into_iter()
                .flatten()
            {
                if f.contains(pk)
                    && !f
                        .data(pk)
                        .map(|d| d.is_null_mask().iter().any(|n| !n))
                        .unwrap_or(false)
                {
                    f.drop(pk);
                }
            }
        }

        if is_new {
            self.create_pipe_table_and_indices_in_tx(tx, &sp, &unseen_df, &state)
                .await?;
            state = self.pipe_state_in_tx(tx, &sp).await?;
        }

        let schema = self.get_pipe_schema(&sp);
        let mut replaced_rows = 0u64;
        if let Some(delete_sql) = &replace_delete {
            self.log(delete_sql);
            replaced_rows = tx.exec(delete_sql).await.map_err(be)?;
        }

        if unseen_df.height() > 0 {
            let dtype = self.get_to_sql_dtype(&sp, &unseen_df, &state, true);
            self.insert_frame_in_tx(
                tx,
                &sp.target,
                schema.as_deref(),
                &unseen_df,
                &dtype,
                &literal_cols,
                opts.chunksize,
            )
            .await?;
        }

        if autoincrement_needs_reset && let Some(pk) = &primary_key {
            let max_id_query = get_max_id_query(&sp.target, pk, flavor, schema.as_deref());
            let max_df = tx.read_frame(&max_id_query).await.map_err(be)?;
            let max_id = frame_docs(&max_df)
                .first()
                .and_then(|row| kv_int(row.get("max_id")));
            let queries =
                get_reset_autoincrement_queries(&sp.target, pk, flavor, schema.as_deref(), max_id);
            for q in &queries {
                self.log(q);
                tx.exec(q).await.map_err(be)?;
            }
        }

        let mut update_count = 0u64;
        if let Some(update) = update_df.as_ref().filter(|u| u.height() > 0) {
            update_count = self
                .apply_update_in_tx(tx, &sp, &state, update, upsert, autoincrement)
                .await?;
        }

        let unseen_count = unseen_df.height() as u64;
        if replace {
            return Ok(replace_result(
                replaced_rows,
                unseen_count,
                replace_skipped,
                true,
            ));
        }

        let message = if !upsert {
            format!(
                "Inserted {}, updated {} rows.",
                meerschaum_core::pyfmt::thousands(unseen_count as i64),
                meerschaum_core::pyfmt::thousands(update_count as i64)
            )
        } else {
            format!(
                "Upserted {} row{}.",
                meerschaum_core::pyfmt::thousands(update_count as i64),
                if update_count != 1 { "s" } else { "" }
            )
        };
        let mut result = SyncResult::new(true, message);
        if upsert {
            result.upserted = update_count;
        } else {
            result.inserted = unseen_count;
            result.updated = update_count;
        }
        Ok(result)
    }

    async fn registered_pipe_parameters_in_tx(
        &self,
        tx: &mut SqlTransaction,
        pipe: &Pipe,
    ) -> ConnectorResult<Option<Map>> {
        let instance_schema = if self.flavor.no_schema() {
            None
        } else {
            self.instance_schema()
        };
        if !self
            .table_exists_in_tx(tx, "mrsm_pipes", instance_schema)
            .await?
        {
            return Ok(None);
        }
        let table = self.instance_table_name("mrsm_pipes");
        let p1 = placeholder(self.flavor, 1);
        let p2 = placeholder(self.flavor, 2);
        let (sql, params) = match pipe.location_key() {
            Some(lk) => {
                let p3 = placeholder(self.flavor, 3);
                (
                    format!(
                        "SELECT pipe_id, parameters FROM {table} \
                         WHERE connector_keys = {p1} AND metric_key = {p2} AND location_key = {p3} LIMIT 1"
                    ),
                    vec![
                        SqlParam::Text(pipe.connector_keys().to_string()),
                        SqlParam::Text(pipe.metric_key().to_string()),
                        SqlParam::Text(lk.to_string()),
                    ],
                )
            }
            None => (
                format!(
                    "SELECT pipe_id, parameters FROM {table} \
                     WHERE connector_keys = {p1} AND metric_key = {p2} AND location_key IS NULL LIMIT 1"
                ),
                vec![
                    SqlParam::Text(pipe.connector_keys().to_string()),
                    SqlParam::Text(pipe.metric_key().to_string()),
                ],
            ),
        };
        let df = tx.read_frame_with(&sql, &params).await.map_err(be)?;
        let docs = frame_docs(&df);
        let Some(row) = docs.first() else {
            return Ok(None);
        };
        parse_registered_params(row.get("parameters")).map(Some)
    }

    async fn table_exists_in_tx(
        &self,
        tx: &mut SqlTransaction,
        table: &str,
        schema: Option<&str>,
    ) -> ConnectorResult<bool> {
        let query = get_table_exists_query(table, self.flavor, schema);
        let df = tx.read_frame(&query).await.map_err(be)?;
        Ok(df.height() > 0)
    }

    async fn table_cols_types_in_tx(
        &self,
        tx: &mut SqlTransaction,
        table: &str,
        schema: Option<&str>,
    ) -> ConnectorResult<IndexMap<String, String>> {
        let esc = |s: &str| s.replace('\'', "''");
        let table_trunc = truncate_item_name(table, self.flavor);
        match self.flavor.driver_family() {
            DriverFamily::Sqlite => {
                let query = format!(
                    "SELECT name AS \"column\", type AS \"type\" \
                     FROM pragma_table_info('{}') ORDER BY cid",
                    esc(&table_trunc)
                );
                let df = tx.read_frame(&query).await.map_err(be)?;
                Ok(frame_docs(&df)
                    .iter()
                    .filter_map(|d| {
                        Some((
                            kv_str(d.get("column"))?,
                            sqlite_reflected_type(&kv_str(d.get("type")).unwrap_or_default()),
                        ))
                    })
                    .collect())
            }
            DriverFamily::Postgres => {
                let query = get_table_cols_types_query(table, self.flavor);
                let scoped = introspection_schema(self.flavor, schema)
                    .map(|s| format!("{query} AND table_schema = '{}'", esc(&s)));
                let df = match scoped {
                    Some(q) => {
                        let first = tx.read_frame(&q).await.map_err(be)?;
                        if first.height() > 0 {
                            first
                        } else {
                            tx.read_frame(&query).await.map_err(be)?
                        }
                    }
                    None => tx.read_frame(&query).await.map_err(be)?,
                };
                let rows = type_rows(&frame_docs(&df));
                let geometry = IndexMap::new();
                Ok(cols_types_from_rows(
                    &rows,
                    self.flavor,
                    schema,
                    None,
                    &geometry,
                ))
            }
            _ => Err(ConnectorError::NotImplemented(format!(
                "Transaction-bound table inspection is not supported on flavor '{}'.",
                self.flavor
            ))),
        }
    }

    async fn pipe_state_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
    ) -> ConnectorResult<PipeState> {
        let schema = self.get_pipe_schema(sp);
        let exists = self
            .table_exists_in_tx(tx, &sp.target, schema.as_deref())
            .await?;
        let cols_types = if exists {
            self.table_cols_types_in_tx(tx, &sp.target, schema.as_deref())
                .await?
        } else {
            IndexMap::new()
        };
        Ok(PipeState {
            exists,
            dtypes: pipe_dtypes(sp, &cols_types, true),
            explicit_dtypes: pipe_dtypes(sp, &cols_types, false),
            cols_types,
        })
    }

    async fn get_pipe_data_in_tx_with_state(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        state: &PipeState,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        let sql = self
            .build_data_query(sp, state, query, &DataQueryOptions::default())
            .await?;
        self.log(&sql);
        let df = tx.read_frame(&sql).await.map_err(be)?;

        let user_select: Vec<String> = query
            .select_columns
            .clone()
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| df.names());
        let omit = query.omit_columns.clone().unwrap_or_default();
        let keep: Vec<String> = df
            .names()
            .into_iter()
            .filter(|c| !omit.contains(c) && user_select.contains(c))
            .collect();
        let mut df = if keep.len() != df.width() {
            df.select(&keep).map_err(be)?
        } else {
            df
        };
        let cols_to_add: IndexMap<String, String> = user_select
            .iter()
            .filter(|c| !df.contains(c) && !omit.contains(c))
            .map(|c| {
                (
                    c.clone(),
                    state
                        .dtypes
                        .get(c)
                        .cloned()
                        .unwrap_or_else(|| "string".into()),
                )
            })
            .collect();
        if !cols_to_add.is_empty() {
            df = meerschaum_kernel::diff::add_missing_cols(&df, &{
                let mut all: IndexMap<String, String> = df.dtypes();
                all.extend(cols_to_add);
                all
            });
        }
        let ctx = self.dtypes_ctx(sp, state);
        if !ctx.enforce && matches!(self.flavor, Flavor::Sqlite | Flavor::Geopackage) {
            df = sqlite_datetimes_as_text(df).map_err(be)?;
        }
        let df = pipe_enforce_dtypes(PipeInput::Frame(df), &ctx).map_err(be)?;
        Ok(Some(df))
    }

    async fn filter_existing_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        state: &PipeState,
        df: Frame,
    ) -> ConnectorResult<(Frame, Frame, Frame)> {
        let fe_params = FilterExistingParams {
            columns: columns_map(sp),
            configured_dtypes: state.dtypes.clone(),
            dtypes_ctx: self.dtypes_ctx(sp, state),
            autoincrement: sp.autoincrement(),
            autotime: sp.autotime(),
            static_: sp.is_static(),
            include_unchanged_columns: false,
            date_bound_only: false,
            enforce_dtypes: false,
            filter_params_index_limit: self.settings.filter_params_index_limit,
            literal_null_markers: null_marker_columns(sp, state),
        };
        let mut request: Option<BacktrackRequest> = None;
        let _ = filter_existing(PipeInput::Frame(df.clone()), &fe_params, |req| {
            request = Some(req.clone());
            None
        });
        let backtrack = match &request {
            Some(req) if state.exists => {
                let q = DataQuery {
                    begin: meerschaum_connector::DateBound::from_value(&req.begin),
                    end: meerschaum_connector::DateBound::from_value(&req.end),
                    params: Some(backtrack_params(req)),
                    ..Default::default()
                };
                self.get_pipe_data_in_tx_with_state(tx, sp, state, &q)
                    .await?
            }
            _ => None,
        };
        filter_existing(PipeInput::Frame(df), &fe_params, move |_| backtrack).map_err(be)
    }

    async fn create_pipe_table_and_indices_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        df: &Frame,
        state: &PipeState,
    ) -> ConnectorResult<()> {
        let flavor = self.flavor;
        let schema = self.get_pipe_schema(sp);
        if let Some(schema_name) = schema.as_deref() {
            for q in
                get_create_schema_if_not_exists_queries(Some(schema_name), flavor).map_err(be)?
            {
                self.log(&q);
                tx.exec(&q).await.map_err(be)?;
            }
        }
        let pipe_dtypes = &state.dtypes;
        let df_dtypes = df.dtypes();
        let primary_key = sp.column("primary");
        let primary_key_typ = primary_key.as_ref().map(|pk| {
            pipe_dtypes
                .get(pk)
                .cloned()
                .unwrap_or_else(|| df_dtypes.get(pk).cloned().unwrap_or_else(|| "int".into()))
        });
        let primary_key_db_type = primary_key_typ
            .as_ref()
            .map(|t| get_db_type_from_pd_type(t, Some(flavor)));
        let mut new_dtypes: IndexMap<String, String> = df_dtypes.clone();
        for (ix, col) in columns_map(sp) {
            if ix != "primary" {
                new_dtypes.insert(
                    col.clone(),
                    df_dtypes.get(&col).cloned().unwrap_or_else(|| "int".into()),
                );
            }
        }
        for (c, t) in get_special_cols(df) {
            new_dtypes.insert(c, t);
        }
        for (c, t) in pipe_dtypes {
            new_dtypes.insert(c.clone(), t.clone());
        }
        let autoincrement = sp.autoincrement()
            || primary_key
                .as_ref()
                .is_some_and(|pk| !new_dtypes.contains_key(pk));
        if autoincrement && let Some(pk) = &primary_key {
            new_dtypes.shift_remove(pk);
        }
        let opts = CreateTableOptions {
            schema: schema.clone(),
            primary_key: primary_key.clone(),
            primary_key_db_type,
            autoincrement,
            datetime_column: sp.column("datetime"),
            parse_dtypes: true,
            ..Default::default()
        };
        let create_queries = get_create_table_queries(
            &QueryOrDtypes::Dtypes(new_dtypes),
            &sp.target,
            flavor,
            &opts,
        )
        .map_err(be)?;
        for q in &create_queries {
            self.log(q);
            tx.exec(q).await.map_err(be)?;
        }

        let created_state = self.pipe_state_in_tx(tx, sp).await?;
        let nulls_not_distinct = self.supports_nulls_not_distinct_in_tx(tx).await;
        let index_state = IndexState {
            existing_cols_types: created_state.cols_types,
            nulls_not_distinct,
            ..Default::default()
        };
        let index_queries = get_create_index_queries(&self.ctx(), sp, &index_state).map_err(be)?;
        for queries in index_queries.into_values() {
            for q in queries {
                self.log(&q);
                tx.exec(&q).await.map_err(be)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_frame_in_tx(
        &self,
        tx: &mut SqlTransaction,
        table: &str,
        schema: Option<&str>,
        df: &Frame,
        dtype: &IndexMap<String, String>,
        keep_null_markers: &[String],
        chunksize: Option<i64>,
    ) -> ConnectorResult<()> {
        let flavor = self.flavor;
        let cols = df.names();
        let n = df.height();
        if n == 0 || cols.is_empty() {
            return Ok(());
        }
        let schema = schema.or(self.schema());
        let truncated = truncate_item_name(table, flavor);
        let table_name = sql_item_name(&truncated, flavor, schema);
        let numeric_cols = get_numeric_cols(df);
        let encodings: Vec<ColumnEncoding> = cols
            .iter()
            .map(|c| {
                let db_type = dtype.get(c).cloned().unwrap_or_default();
                let is_numeric_dtype = db_type.to_lowercase().contains("numeric");
                let numeric = if is_numeric_dtype {
                    Some(
                        numeric_precision_scale(&db_type)
                            .map(|(p, s)| (Some(p), Some(s)))
                            .unwrap_or((None, None)),
                    )
                } else if numeric_cols.contains(c) {
                    Some(crate::dtypes::get_numeric_precision_scale(
                        Some(flavor),
                        None,
                    ))
                } else {
                    None
                };
                ColumnEncoding {
                    name: c.clone(),
                    numeric,
                    keep_null_markers: keep_null_markers.contains(c),
                }
            })
            .collect();
        let columns: Vec<_> = df.columns().iter().map(|c| &c.data).collect();
        let mut chunk = match chunksize {
            Some(-1) => Some(self.settings.chunksize),
            other => other,
        };
        if let (Some(c), Some(max)) = (chunk, max_chunks(flavor))
            && c > max
        {
            chunk = Some(max);
        }
        let max_rows_per_stmt = (max_bind_params(flavor) / cols.len()).max(1);
        let rows_per_stmt = chunk
            .map(|c| (c.max(1) as usize).min(max_rows_per_stmt))
            .unwrap_or(max_rows_per_stmt);
        let col_names: Vec<String> = cols
            .iter()
            .map(|c| sql_item_name(c, flavor, None))
            .collect();
        let mut start = 0;
        while start < n {
            let end = (start + rows_per_stmt).min(n);
            let mut params = Vec::with_capacity((end - start) * cols.len());
            let mut groups = Vec::with_capacity(end - start);
            #[allow(clippy::needless_range_loop)]
            for i in start..end {
                let mut cells = Vec::with_capacity(cols.len());
                for (j, enc) in encodings.iter().enumerate() {
                    let param = encode_param(&columns[j].value_ref(i), flavor, enc);
                    cells.push(typed_placeholder(
                        flavor,
                        params.len() + 1,
                        &param,
                        dtype.get(&cols[j]).map(String::as_str).unwrap_or(""),
                    ));
                    params.push(param);
                }
                groups.push(format!("({})", cells.join(", ")));
            }
            let sql = format!(
                "INSERT INTO {table_name} ({}) VALUES {}",
                col_names.join(", "),
                groups.join(", ")
            );
            self.log(&sql);
            tx.exec_with(&sql, &params).await.map_err(be)?;
            start = end;
        }
        Ok(())
    }

    async fn supports_nulls_not_distinct_in_tx(&self, tx: &mut SqlTransaction) -> bool {
        if self.flavor.driver_family() != DriverFamily::Postgres || self.flavor == Flavor::Citus {
            return false;
        }
        let Ok(df) = tx
            .read_frame("SELECT current_setting('server_version') AS v")
            .await
        else {
            return false;
        };
        frame_docs(&df)
            .first()
            .and_then(|d| kv_str(d.get("v")))
            .and_then(|v| postgres_major_version(&v))
            .is_some_and(|major| major >= 15)
    }

    async fn sqlite_version_in_tx(&self, tx: &mut SqlTransaction) -> Option<String> {
        let df = tx.read_frame("SELECT sqlite_version() AS v").await.ok()?;
        frame_docs(&df).first().and_then(|d| kv_str(d.get("v")))
    }

    async fn upsert_conflict_target_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        join_cols: &[String],
    ) -> Option<(String, bool)> {
        if join_cols.is_empty() {
            return None;
        }
        let flavor = self.flavor;
        let table = truncate_item_name(&sp.target, flavor);
        let mut indices: Vec<(String, Vec<String>)> = Vec::new();
        let mut nulls_not_distinct: Vec<String> = Vec::new();
        match flavor.driver_family() {
            DriverFamily::Postgres => {
                let schema = self.get_pipe_schema(sp);
                let nnd = if self.supports_nulls_not_distinct_in_tx(tx).await {
                    "ix.indnullsnotdistinct"
                } else {
                    "false"
                };
                let sql = format!(
                    "SELECT i.relname AS \"index\", k.k AS \"position\", \
                     pg_catalog.pg_get_indexdef(ix.indexrelid, k.k, true) AS \"expr\", \
                     {nnd} AS \"nnd\" \
                     FROM pg_catalog.pg_index ix \
                     JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid \
                     JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace \
                     CROSS JOIN LATERAL generate_series(1, ix.indnkeyatts::int) AS k(k) \
                     WHERE ix.indisunique AND ix.indpred IS NULL AND t.relname = $1 \
                     AND n.nspname = COALESCE($2, current_schema()) \
                     ORDER BY i.relname, k.k"
                );
                let params = [
                    SqlParam::Text(table.clone()),
                    match schema {
                        Some(s) => SqlParam::Text(truncate_item_name(&s, flavor)),
                        None => SqlParam::Null,
                    },
                ];
                let df = tx.read_frame_with(&sql, &params).await.ok()?;
                for doc in frame_docs(&df) {
                    let (Some(name), Some(expr)) =
                        (kv_str(doc.get("index")), kv_str(doc.get("expr")))
                    else {
                        continue;
                    };
                    if matches!(doc.get("nnd"), Some(KValue::Bool(true)))
                        && !nulls_not_distinct.contains(&name)
                    {
                        nulls_not_distinct.push(name.clone());
                    }
                    match indices.iter_mut().find(|(n, _)| *n == name) {
                        Some((_, exprs)) => exprs.push(expr),
                        None => indices.push((name, vec![expr])),
                    }
                }
            }
            DriverFamily::Sqlite => {
                let sql = "SELECT name, sql FROM sqlite_master WHERE type = 'index' \
                           AND tbl_name = ? AND sql IS NOT NULL";
                let df = tx
                    .read_frame_with(sql, &[SqlParam::Text(table.clone())])
                    .await
                    .ok()?;
                for doc in frame_docs(&df) {
                    let (Some(name), Some(sql)) = (kv_str(doc.get("name")), kv_str(doc.get("sql")))
                    else {
                        continue;
                    };
                    if !sql
                        .trim_start()
                        .to_uppercase()
                        .starts_with("CREATE UNIQUE INDEX")
                    {
                        continue;
                    }
                    if let Some(exprs) = sqlite_index_key_list(&sql) {
                        indices.push((name, exprs));
                    }
                }
            }
            _ => return None,
        }
        let wanted: std::collections::BTreeSet<String> =
            join_cols.iter().map(|c| c.to_lowercase()).collect();
        let matching: Vec<&(String, Vec<String>)> = indices
            .iter()
            .filter(|(_, exprs)| {
                let cols: Option<std::collections::BTreeSet<String>> = exprs
                    .iter()
                    .map(|e| key_expression_column(e).map(|c| c.to_lowercase()))
                    .collect();
                cols.is_some_and(|c| c == wanted && c.len() == exprs.len())
            })
            .collect();
        let null_safe = |(name, exprs): &&(String, Vec<String>)| {
            nulls_not_distinct.contains(name) || exprs.iter().any(|e| !is_plain_identifier(e))
        };
        let chosen = matching
            .iter()
            .find(|i| null_safe(i))
            .or_else(|| matching.first())?;
        Some((
            chosen
                .1
                .iter()
                .map(|e| {
                    if is_plain_identifier(e) || flavor.driver_family() == DriverFamily::Sqlite {
                        e.clone()
                    } else {
                        format!("({e})")
                    }
                })
                .collect::<Vec<_>>()
                .join(", "),
            null_safe(chosen),
        ))
    }

    async fn apply_update_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        state: &PipeState,
        update_df: &Frame,
        upsert: bool,
        autoincrement: bool,
    ) -> ConnectorResult<u64> {
        let flavor = self.flavor;
        let input_count = update_df.height() as u64;
        let existing_cols = state.cols_types.clone();
        let dt_col = sp.column("datetime");
        let primary_key = sp.column("primary");
        let partition_upsert = dt_col.as_ref().is_some_and(|c| update_df.contains(c))
            && (flavor.is_timescaledb() || self.should_partition(sp));
        let join_cols: Vec<String> = match &primary_key {
            Some(pk) => {
                if partition_upsert {
                    vec![dt_col.clone().unwrap_or_default(), pk.clone()]
                } else {
                    vec![pk.clone()]
                }
            }
            None => columns_map(sp)
                .into_iter()
                .map(|(_, c)| c)
                .filter(|c| existing_cols.contains_key(c))
                .collect(),
        };
        let (conflict_target, key_null_safe) = if upsert {
            match self.upsert_conflict_target_in_tx(tx, sp, &join_cols).await {
                Some((target, null_safe)) => (Some(target), null_safe),
                None => (None, false),
            }
        } else {
            (None, false)
        };
        let null_safe_upsert = upsert
            && sp.null_indices()
            && !key_null_safe
            && join_cols
                .iter()
                .filter(|c| Some(*c) != dt_col.as_ref())
                .any(|c| {
                    update_df
                        .data(c)
                        .map(|d| d.is_null_mask().iter().any(|n| *n))
                        .unwrap_or(false)
                });
        let deduplicated;
        let update_df = if null_safe_upsert {
            deduplicated = last_row_per_key(update_df, &join_cols);
            &deduplicated
        } else {
            update_df
        };
        let stage = truncate_item_name(
            &format!("_mrsm_tx_stage_{}", uuid::Uuid::new_v4().simple()),
            flavor,
        );
        let pipe_dtypes = &state.dtypes;
        let mut update_dtypes: IndexMap<String, String> = update_df.dtypes();
        for (c, t) in get_special_cols(update_df) {
            update_dtypes.insert(c, t);
        }
        for col in update_df.names() {
            if let Some(t) = pipe_dtypes.get(&col) {
                let all_null = update_df
                    .data(&col)
                    .map(|d| d.is_null_mask().iter().all(|n| *n))
                    .unwrap_or(false);
                if all_null {
                    update_dtypes.insert(col.clone(), t.clone());
                }
            }
        }
        let patch_cols_types: IndexMap<String, String> = update_dtypes
            .iter()
            .map(|(c, t)| {
                let dtype = if flavor == Flavor::Sqlite && native_binary_dtype(t) {
                    "bytes"
                } else {
                    t
                };
                (c.clone(), history_db_type(sp, flavor, dtype))
            })
            .collect();
        let schema = self.get_pipe_schema(sp);
        let db_version = if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
            self.sqlite_version_in_tx(tx).await
        } else {
            None
        };
        let datetime_col = dt_col.as_deref().filter(|c| update_df.contains(c));
        let mut args = UpdateQueriesArgs::new(&sp.target, &stage, join_cols, flavor);
        args.upsert = upsert;
        args.schema = schema.as_deref();
        args.target_cols_types = existing_cols;
        args.patch_cols_types = patch_cols_types;
        args.datetime_col = datetime_col;
        args.identity_insert = autoincrement
            && primary_key
                .as_ref()
                .is_some_and(|pk| update_df.contains(pk));
        args.null_indices = sp.null_indices();
        args.cast_columns = sp.enforce();
        args.db_version = db_version.as_deref();
        if upsert {
            args.conflict_target = conflict_target;
            args.null_safe_upsert = null_safe_upsert;
            args.changed_only = sp.upsert_changed_only();
        }
        let count_all = upsert && sp.upsert_changed_only() && flavor.supports_upsert_changed_only();

        let written = match flavor.driver_family() {
            DriverFamily::Postgres => {
                self.apply_postgres_patch_in_tx(tx, sp, state, update_df, &mut args)
                    .await?
            }
            DriverFamily::Sqlite => {
                self.apply_sqlite_patch_in_tx(tx, sp, state, update_df, &mut args)
                    .await?
            }
            _ => {
                return Err(ConnectorError::NotImplemented(format!(
                    "Transaction-bound pipe updates are not supported on flavor '{flavor}'."
                )));
            }
        };
        Ok(if count_all { written } else { input_count })
    }

    async fn apply_postgres_patch_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        state: &PipeState,
        frame: &Frame,
        args: &mut UpdateQueriesArgs<'_>,
    ) -> ConnectorResult<u64> {
        let flavor = self.flavor;
        let markers = null_marker_columns(sp, state);
        let mut columns = Vec::new();
        let mut bindings = Vec::new();
        let mut casts = Vec::new();
        let mut names = Vec::new();
        for (i, (col, typ)) in args.patch_cols_types.iter().enumerate() {
            let name = sql_item_name(col, flavor, None);
            let encoding = ColumnEncoding {
                name: col.clone(),
                numeric: numeric_precision_scale(typ).map(|(p, s)| (Some(p), Some(s))),
                keep_null_markers: markers.contains(col),
            };
            columns.push((frame.data(col).map_err(be)?, encoding));
            bindings.push(format!("${}::text[]", i + 1));
            casts.push(format!("CAST({name} AS {typ}) AS {name}"));
            names.push(name);
        }
        let patch = sql_item_name(args.patch, flavor, None);
        let names = names.join(", ");
        let select = format!(
            "SELECT {} FROM unnest({}) AS cells({names})",
            casts.join(", "),
            bindings.join(", "),
        );
        let params = |start: usize, end: usize| {
            columns
                .iter()
                .map(|(data, enc)| {
                    SqlParam::TextArray(
                        (start..end)
                            .map(|row| encode_copy_field(&data.value_ref(row), enc))
                            .collect(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut written = 0;
        if frame.height() <= PG_PATCH_ROWS {
            args.patch_schema = Some("");
            let params = params(0, frame.height());
            for query in get_update_queries(args) {
                let statement = format!("WITH {patch} AS ({select})\n{query}");
                self.log(&statement);
                written += tx.exec_with(&statement, &params).await.map_err(be)?;
            }
        } else {
            args.patch_schema = Some("pg_temp");
            let ddl = args
                .patch_cols_types
                .iter()
                .map(|(col, typ)| format!("{} {typ}", sql_item_name(col, flavor, None)))
                .collect::<Vec<_>>()
                .join(", ");
            let create = format!("CREATE TEMP TABLE {patch} ({ddl}) ON COMMIT DROP");
            self.log(&create);
            tx.exec(&create).await.map_err(be)?;
            let insert = format!("INSERT INTO pg_temp.{patch} ({names}) {select}");
            for start in (0..frame.height()).step_by(PG_PATCH_ROWS) {
                tx.exec_with(
                    &insert,
                    &params(start, (start + PG_PATCH_ROWS).min(frame.height())),
                )
                .await
                .map_err(be)?;
            }
            for query in get_update_queries(args) {
                self.log(&query);
                written += tx.exec(&query).await.map_err(be)?;
            }
            let drop = format!("DROP TABLE IF EXISTS pg_temp.{patch}");
            self.log(&drop);
            tx.exec(&drop).await.map_err(be)?;
        }
        Ok(written)
    }

    async fn apply_sqlite_patch_in_tx(
        &self,
        tx: &mut SqlTransaction,
        sp: &SqlPipe,
        state: &PipeState,
        frame: &Frame,
        args: &mut UpdateQueriesArgs<'_>,
    ) -> ConnectorResult<u64> {
        let flavor = self.flavor;
        if args.schema.is_none() {
            args.schema = Some("main");
        }
        args.patch_schema = Some("temp");
        let stage_name = sql_item_name(args.patch, flavor, Some("temp"));
        let ddl = args
            .patch_cols_types
            .iter()
            .map(|(col, typ)| format!("{} {typ}", sql_item_name(col, flavor, None)))
            .collect::<Vec<_>>()
            .join(", ");
        let create = format!("CREATE TEMP TABLE {stage_name} ({ddl})");
        self.log(&create);
        tx.exec(&create).await.map_err(be)?;
        let literal_cols = null_marker_columns(sp, state);
        self.insert_frame_in_tx(
            tx,
            args.patch,
            Some("temp"),
            frame,
            &args.patch_cols_types,
            &literal_cols,
            None,
        )
        .await?;
        let mut written = 0u64;
        for query in get_update_queries(args) {
            self.log(&query);
            written += tx.exec(&query).await.map_err(be)?;
        }
        let drop = format!("DROP TABLE IF EXISTS {stage_name}");
        self.log(&drop);
        tx.exec(&drop).await.map_err(be)?;
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_connector::InstanceConnector;
    use meerschaum_core::access::{Lock, Locks};

    async fn sqlite_connector(dir: &std::path::Path) -> SqlConnector {
        let uri = format!("sqlite:///{}", dir.join("in_tx.db").display());
        SqlConnector::from_uri("local", &uri).await.unwrap()
    }

    fn docs(rows: serde_json::Value) -> PipeInput {
        let arr = rows.as_array().unwrap();
        let docs = arr
            .iter()
            .map(|row| {
                row.as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| {
                        let core_val: Value = serde_json::from_value(v.clone()).unwrap();
                        (k.clone(), KValue::from(core_val))
                    })
                    .collect::<IndexMap<String, KValue>>()
            })
            .collect();
        PipeInput::Docs(docs)
    }

    #[tokio::test]
    async fn sqlite_tx_sync_commits_rolls_back_updates_and_enforces_locks_and_static() {
        let dir = tempfile::tempdir().unwrap();
        let conn = sqlite_connector(dir.path()).await;
        let params: Map = serde_json::from_value(serde_json::json!({
            "columns": {"id": "id"},
            "dtypes": {"id": "int", "device": "string", "status": "string"},
            "upsert": true,
            "static": true,
        }))
        .unwrap();
        let pipe = Pipe::builder("plugin:cmdq", "commands")
            .instance("sql:local")
            .parameters(params)
            .build()
            .unwrap();

        // Unregistered pipe is refused inside a transaction.
        {
            let mut tx = conn.driver().begin_write().await.unwrap();
            let refused = conn
                .sync_pipe_in_tx(
                    &mut tx,
                    &pipe,
                    docs(serde_json::json!([{"id": 1, "device": "d1", "status": "pending"}])),
                    &SyncOptions::default(),
                )
                .await
                .unwrap();
            assert!(!refused.success);
            assert!(
                refused.message.contains("not registered"),
                "{}",
                refused.message
            );
            tx.rollback().await.unwrap();
        }

        assert!(conn.register_pipe(&pipe).await.success);

        // First commit: creates table, ignores extra column on static pipe, and updates in same tx.
        {
            let mut tx = conn.driver().begin_write().await.unwrap();
            let first = conn
                .sync_pipe_in_tx(
                    &mut tx,
                    &pipe,
                    docs(serde_json::json!([
                        {"id": 1, "device": "d1", "status": "pending"},
                        {"id": 2, "device": "d1", "status": "pending"}
                    ])),
                    &SyncOptions::default(),
                )
                .await
                .unwrap();
            assert!(first.success, "{}", first.message);

            // Second write inside the SAME tx updates row 1 and ignores unknown column on static pipe.
            let second = conn
                .sync_pipe_in_tx(
                    &mut tx,
                    &pipe,
                    docs(serde_json::json!([
                        {"id": 1, "device": "d1", "status": "sent", "ignored_col": "nope"}
                    ])),
                    &SyncOptions::default(),
                )
                .await
                .unwrap();
            assert!(second.success, "{}", second.message);

            let seen = conn
                .get_pipe_data_in_tx(&mut tx, &pipe, &DataQuery::default())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(seen.height(), 2);
            assert!(!seen.contains("ignored_col"));
            let rows = frame_docs(&seen);
            assert_eq!(kv_str(rows[0].get("status")).as_deref(), Some("sent"));
            assert_eq!(kv_str(rows[1].get("status")).as_deref(), Some("pending"));

            // Tampered client-side parameters (`static: false`, redirected `target`) must be
            // ignored in favor of the authoritative registered parameters.
            let tampered_params: Map = serde_json::from_value(serde_json::json!({
                "columns": {"id": "id"},
                "dtypes": {"id": "int", "device": "string", "status": "string"},
                "upsert": true,
                "static": false,
                "target": "hijacked_target",
            }))
            .unwrap();
            let tampered = Pipe::builder("plugin:cmdq", "commands")
                .instance("sql:local")
                .parameters(tampered_params)
                .build()
                .unwrap();
            let third = conn
                .sync_pipe_in_tx(
                    &mut tx,
                    &tampered,
                    docs(serde_json::json!([
                        {"id": 1, "device": "d1", "status": "verified", "sneaky_col": "nope"}
                    ])),
                    &SyncOptions::default(),
                )
                .await
                .unwrap();
            assert!(third.success, "{}", third.message);
            assert!(
                !conn
                    .table_exists_in_tx(&mut tx, "hijacked_target", None)
                    .await
                    .unwrap()
            );
            let after_tamper = conn
                .get_pipe_data_in_tx(&mut tx, &pipe, &DataQuery::default())
                .await
                .unwrap()
                .unwrap();
            assert!(!after_tamper.contains("sneaky_col"));
            let after_rows = frame_docs(&after_tamper);
            assert_eq!(
                kv_str(after_rows[0].get("status")).as_deref(),
                Some("verified")
            );
            tx.commit().await.unwrap();
        }

        // Rollback discards uncommitted updates.
        {
            let mut tx = conn.driver().begin_write().await.unwrap();
            let updated = conn
                .sync_pipe_in_tx(
                    &mut tx,
                    &pipe,
                    docs(serde_json::json!([
                        {"id": 2, "device": "d1", "status": "acked"}
                    ])),
                    &SyncOptions::default(),
                )
                .await
                .unwrap();
            assert!(updated.success, "{}", updated.message);
            tx.rollback().await.unwrap();
        }
        let after_rb = conn
            .get_pipe_data(&pipe, &DataQuery::default())
            .await
            .unwrap()
            .unwrap();
        let rows = frame_docs(&after_rb);
        assert_eq!(kv_str(rows[1].get("status")).as_deref(), Some("pending"));

        // Locked pipe refuses tx sync.
        assert!(
            conn.lock_pipe(&pipe, &Locks::of(&[Lock::Sync]))
                .await
                .success
        );
        {
            let mut tx = conn.driver().begin_write().await.unwrap();
            let locked = conn
                .sync_pipe_in_tx(
                    &mut tx,
                    &pipe,
                    docs(serde_json::json!([{"id": 2, "device": "d1", "status": "sent"}])),
                    &SyncOptions::default(),
                )
                .await
                .unwrap();
            assert!(!locked.success);
            assert!(locked.message.contains("locked"), "{}", locked.message);
            tx.rollback().await.unwrap();
        }
    }
}
