//! Table creation and schema evolution (`create_pipe_table_from_df`, add/alter columns) for [`SqlConnector`].

use super::*;

impl SqlConnector {
    /// `create_pipe_table_from_df(pipe, df)`: create the target table from the pipe's dtypes
    /// and the incoming frame (hypertables, Hypercore, native partitions included).
    pub(crate) async fn create_pipe_table_from_df(
        &self,
        sp: &SqlPipe,
        df: &Frame,
        state: &PipeState,
        history_datetime_precision: bool,
    ) -> SuccessTuple {
        let flavor = self.flavor;
        let pipe_dtypes = &state.dtypes;
        let df_dtypes = df.dtypes();
        let primary_key = sp.column("primary");
        let primary_key_typ = primary_key.as_ref().map(|pk| {
            pipe_dtypes
                .get(pk)
                .cloned()
                .unwrap_or_else(|| df_dtypes.get(pk).cloned().unwrap_or_else(|| "int".into()))
        });
        let mut primary_key_db_type = primary_key_typ
            .as_ref()
            .map(|t| get_db_type_from_pd_type(t, Some(flavor)));
        let dt_col = sp.column("datetime");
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
        // Internal state keys must be indexable on engines which disallow TEXT keys.
        // Keep the public pipe dtype unchanged; only the physical key type is bounded.
        let internal_key_types = sp.pipe().connector_keys() == "mrsm"
            && matches!(
                flavor,
                Flavor::Mysql | Flavor::Mariadb | Flavor::Mssql | Flavor::Oracle
            );
        let precise_history = matches!(flavor, Flavor::Mysql | Flavor::Mariadb)
            && (mysql_engine_history(sp, flavor) || history_datetime_precision);
        let physical_types = internal_key_types || precise_history;
        if physical_types {
            let keys = columns_map(sp);
            for (column, dtype) in &mut new_dtypes {
                let db_type = history_db_type(sp, flavor, dtype);
                *dtype = if precise_history && db_type == "DATETIME" {
                    "DATETIME(6)".into()
                } else if internal_key_types
                    && keys.values().any(|key| key == column)
                    && matches!(
                        db_type.as_str(),
                        "TEXT" | "NVARCHAR(MAX)" | "VARCHAR(MAX)" | "NVARCHAR2(2000)"
                    )
                {
                    match flavor {
                        Flavor::Mssql => "NVARCHAR(255)",
                        Flavor::Oracle => "NVARCHAR2(255)",
                        _ => "VARCHAR(255)",
                    }
                    .into()
                } else {
                    db_type
                };
            }
            // The Syncing Engine's state tables (new in v5, no v4 layout to keep) hold free text
            // (planner reasons, sync messages): declare utf8mb4 so a database whose default
            // charset is not (MySQL 5.7 defaults to latin1) still records every row.
            if matches!(flavor, Flavor::Mysql | Flavor::Mariadb)
                && meerschaum_connector::pipe_ops::engine_state_parameters(sp.pipe().metric_key())
                    .is_some()
            {
                for dtype in new_dtypes.values_mut() {
                    let upper = dtype.to_ascii_uppercase();
                    let textual = [
                        "TEXT",
                        "TINYTEXT",
                        "MEDIUMTEXT",
                        "LONGTEXT",
                        "VARCHAR",
                        "CHAR",
                    ]
                    .iter()
                    .any(|t| upper == *t || upper.starts_with(&format!("{t}(")));
                    if textual {
                        dtype.push_str(" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin");
                    }
                }
            }
            primary_key_db_type = primary_key
                .as_ref()
                .and_then(|key| new_dtypes.get(key).cloned());
        }
        let schema = self.get_pipe_schema(sp);

        let hypertable = flavor.is_timescaledb() && sp.hypertable() && dt_col.is_some();
        let hypercore = hypertable && sp.hypercore();
        let (mut chunk_str, mut segmentby, mut orderby) = (None, None, None);
        if hypercore {
            if let Ok(ci) = sp.chunk_interval() {
                chunk_str = Some(match ci {
                    ChunkInterval::Int(i) => i.to_string(),
                    ChunkInterval::Delta(d) => {
                        format!("{} minutes", (d.num_seconds() as f64 / 60.0) as i64)
                    }
                });
            }
            let settings = get_compress_settings(flavor, sp);
            segmentby = Some(settings.segmentby).filter(|s| !s.is_empty());
            orderby = Some(settings.orderby).filter(|s| !s.is_empty());
        }

        let mut partition_by_column = crate::queries::partition::get_partition_column(flavor, sp);
        let partition_bounds = if partition_by_column.is_some() && self.inline_partitions() {
            Some(self.initial_partition_bounds(sp, df))
        } else {
            None
        };
        if partition_by_column.is_some()
            && self.inline_partitions()
            && partition_bounds.as_ref().is_none_or(|b| b.is_empty())
        {
            partition_by_column = None;
        }

        // MSSQL partitions through a function + scheme created before the table; its clustered
        // index is placed on the scheme.
        let (partition_scheme_name, partition_creation_queries) =
            if partition_by_column.is_some() && flavor == Flavor::Mssql {
                let (name, queries) = self.mssql_partition_creation(sp, df);
                (Some(name), queries)
            } else {
                (None, Vec::new())
            };

        let build = |chunk: Option<String>| -> crate::Result<Vec<String>> {
            let opts = CreateTableOptions {
                unlogged_staging: false,
                schema: schema.clone(),
                primary_key: primary_key.clone(),
                primary_key_db_type: primary_key_db_type.clone(),
                autoincrement: false,
                datetime_column: dt_col.clone(),
                hypertable_segmentby: if chunk.is_some() {
                    segmentby.clone()
                } else {
                    None
                },
                hypertable_orderby: if chunk.is_some() {
                    orderby.clone()
                } else {
                    None
                },
                hypertable_chunk_interval: chunk,
                partition_by_column: partition_by_column.clone(),
                partition_bounds: partition_bounds.clone(),
                partition_scheme_name: partition_scheme_name.clone(),
                parse_dtypes: !physical_types,
            };
            let mut queries = get_create_table_queries(
                &QueryOrDtypes::Dtypes(new_dtypes.clone()),
                &sp.target,
                flavor,
                &opts,
            )?;
            if !partition_creation_queries.is_empty() {
                let mut q = partition_creation_queries.clone();
                q.extend(queries);
                queries = q;
            }
            if let Some(s) = schema.as_deref().filter(|s| !s.is_empty()) {
                let mut q = get_create_schema_if_not_exists_queries(Some(s), flavor)?;
                if sp.pipe().temporary
                    && sp.pipe().connector_keys() == "mrsm"
                    && flavor == Flavor::Mssql
                    && !q.is_empty()
                {
                    // Different internal targets have different initialization locks but
                    // may create their shared schema together. Lock only while it is absent,
                    // using the existing create-table transaction, then check again. MSSQL's
                    // generic CREATE SCHEMA error 2759 cannot distinguish a duplicate from a
                    // permission failure, so no schema/DDL errors are suppressed.
                    use sha2::{Digest, Sha256};

                    let schema = truncate_item_name(s, flavor);
                    let name = schema.replace('\'', "''");
                    let create = format!("CREATE SCHEMA {}", sql_item_name(&schema, flavor, None))
                        .replace('\'', "''");
                    let mut digest = Sha256::new();
                    digest.update(b"meerschaum:internal-schema-initialization:");
                    digest.update(schema.to_lowercase().as_bytes());
                    let key = hex::encode(digest.finalize());
                    let limit = crate::driver::connect::connect_timeout(self.spec());
                    let timeout_ms = i32::try_from(limit.as_millis()).unwrap_or(i32::MAX);
                    q = vec![format!(
                        "IF SCHEMA_ID(N'{name}') IS NULL\n\
                         BEGIN\n\
                             DECLARE @mrsm_schema_lock int;\n\
                             EXEC @mrsm_schema_lock = sys.sp_getapplock \
                                 @Resource = N'{key}', @LockMode = 'Exclusive', \
                                 @LockOwner = 'Transaction', @LockTimeout = {timeout_ms}, \
                                 @DbPrincipal = 'public';\n\
                             IF @mrsm_schema_lock < 0\n\
                                 THROW 50000, 'Could not acquire internal schema initialization lock.', 1;\n\
                             IF SCHEMA_ID(N'{name}') IS NULL\n\
                                 EXEC(N'{create}');\n\
                         END;"
                    )];
                }
                if sp.pipe().temporary
                    && sp.is_static()
                    && sp.pipe().connector_keys() == "mrsm"
                    && flavor.driver_family() == DriverFamily::Postgres
                    && flavor != Flavor::Cockroachdb
                {
                    use sha2::{Digest, Sha256};

                    // Distinct target locks do not protect creation of their common
                    // schema. Lock only while an absent schema is created, in the same
                    // transaction as its DDL. Existing schemas take no schema lock.
                    let schema = truncate_item_name(s, flavor);
                    let mut digest = Sha256::new();
                    digest.update(b"meerschaum:internal-schema-initialization:");
                    digest.update(schema.as_bytes());
                    let key =
                        i64::from_be_bytes(digest.finalize()[..8].try_into().expect("eight bytes"));
                    q.insert(0, format!(
                        "SELECT pg_advisory_xact_lock({key}) WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = '{}')",
                        schema.replace('\'', "''"),
                    ));
                }
                q.extend(queries);
                queries = q;
            }
            Ok(queries)
        };
        let queries = match build(chunk_str.clone()) {
            Ok(q) => q,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let mut success = self.exec_queries_all(&queries, true, true).await;
        if !success && hypercore {
            // Declarative hypertable syntax unsupported; retry as a plain table.
            if let Ok(queries) = build(None) {
                success = self.exec_queries_all(&queries, true, true).await;
            }
        }
        if !success && self.table_exists(&sp.target, schema.as_deref()).await {
            // Another connection created the table between our existence check and the
            // CREATE (two writers' first sync of a new pipe, e.g. the engine's state pipes):
            // the table is there, so the rows can be written to it.
            tracing::debug!("{} was created concurrently.", self.pipe_table_name(sp));
            return SuccessTuple::ok("Success");
        }
        if success && hypercore && !self.set_integer_now_func(sp).await {
            tracing::warn!(
                "Could not register an `integer_now` function for {}; its columnstore policy will fail on every run.",
                sp.pipe()
            );
        }
        if success && flavor == Flavor::Geopackage {
            return self.init_geopackage_pipe(sp, &new_dtypes, df).await;
        }
        if success {
            SuccessTuple::ok("Success")
        } else {
            SuccessTuple::fail(format!("Failed to create {}.", self.pipe_table_name(sp)))
        }
    }

    /// `df.dtypes` with object columns refined from their first value (`get_add_columns_queries`).
    pub(super) fn df_cols_types_refined(&self, df: &Frame) -> IndexMap<String, String> {
        let mut out = df.dtypes();
        for (col, typ) in &mut out {
            if self.flavor == Flavor::Sqlite && native_binary_dtype(typ) {
                // Resolve typed binary columns before SQL's generic object fallback.
                *typ = "bytes".into();
                continue;
            }
            if typ != "object" || df.height() == 0 {
                continue;
            }
            let Ok(data) = df.data(col) else { continue };
            if self.flavor == Flavor::Sqlite
                && let meerschaum_kernel::frame::ColumnData::Object(values) = data
            {
                let mut present = values.iter().filter(|value| !value.is_na());
                if matches!(present.next(), Some(KValue::Bytes(_)))
                    && present.all(|value| matches!(value, KValue::Bytes(_)))
                {
                    *typ = "bytes".into();
                    continue;
                }
            }
            match data.get(0) {
                KValue::Json(_) => *typ = "json".into(),
                KValue::Decimal(_) => *typ = "numeric".into(),
                KValue::Str(_) => *typ = "str".into(),
                _ => {}
            }
        }
        out
    }

    /// `get_add_columns_queries(pipe, df)`: `ALTER TABLE ... ADD` for columns new to the table.
    ///
    /// PARITY: Python iterates a `set` of new columns (hash order); Rust keeps frame order.
    pub async fn get_add_columns_queries(&self, sp: &SqlPipe, df: &Frame) -> Vec<String> {
        let schema = self.get_pipe_schema(sp);
        if !self.table_exists(&sp.target, schema.as_deref()).await
            || (sp.is_static() && !engine_history(sp))
        {
            return Vec::new();
        }
        let df_cols_types = self.df_cols_types_refined(df);
        let db_cols_types = self
            .get_table_cols_types(&sp.target, schema.as_deref())
            .await;
        self.add_columns_queries_for(sp, &df_cols_types, &db_cols_types)
    }

    pub(super) fn columns_to_add(
        &self,
        sp: &SqlPipe,
        df_cols_types: &IndexMap<String, String>,
        db_cols_types: &IndexMap<String, String>,
    ) -> Vec<(String, String)> {
        if sp.is_static() && !engine_history(sp) {
            return Vec::new();
        }
        let flavor = self.flavor;
        let declared = sp.dtypes();
        let declared_history;
        let incoming = if engine_history(sp) {
            // An empty initializer has no incoming Arrow columns. Its declared schema still
            // has to be made ready, without fabricating values for existing legacy rows.
            let mut types = df_cols_types.clone();
            for (column, dtype) in &declared {
                types.insert(column.clone(), dtype.py_str());
            }
            declared_history = types;
            &declared_history
        } else {
            df_cols_types
        };
        incoming
            .iter()
            .filter(|(c, t)| !db_cols_types.contains_key(*c) && !c.is_empty() && !t.is_empty())
            // Managed static history may gain new declared fields, such as selection or
            // registration provenance. Unrecognized incoming fields retain static semantics.
            .filter(|(column, _)| !sp.is_static() || declared.contains_key(*column))
            .map(|(c, t)| (c.clone(), history_db_type(sp, flavor, t)))
            .collect()
    }

    /// The pure part of `get_add_columns_queries`: the incoming pandas dtypes against the
    /// table's database types.
    pub fn add_columns_queries_for(
        &self,
        sp: &SqlPipe,
        df_cols_types: &IndexMap<String, String>,
        db_cols_types: &IndexMap<String, String>,
    ) -> Vec<String> {
        let flavor = self.flavor;
        let new_cols = self.columns_to_add(sp, df_cols_types, db_cols_types);
        if new_cols.is_empty() {
            return Vec::new();
        }
        let mut alter = format!("ALTER TABLE {}", self.pipe_table_name(sp));
        let mut queries = Vec::new();
        for (col, typ) in &new_cols {
            let add = format!("\nADD {} {typ},", sql_item_name(col, flavor, None));
            if flavor.single_alter_table() {
                queries.push(format!("{alter}{}", &add[..add.len() - 1]));
            } else {
                alter.push_str(&add);
            }
        }
        if queries.is_empty() {
            alter.pop();
            queries.push(alter);
        }
        queries
    }

    /// `get_alter_columns_queries(pipe, df)`: retype columns whose incoming dtype conflicts with
    /// the table (explicitly declared `pipe.dtypes` columns alter directly to their target SQL
    /// type; undeclared columns widen to `NUMERIC` or `TEXT`). May persist numeric dtypes.
    pub async fn get_alter_columns_queries(
        &self,
        pipe: &mut Pipe,
        df: &Frame,
        new_special_cols: Option<&IndexMap<String, String>>,
    ) -> Vec<String> {
        let Ok(sp) = self.sql_pipe(pipe) else {
            return Vec::new();
        };
        let schema = self.get_pipe_schema(&sp);
        if !self.table_exists(&sp.target, schema.as_deref()).await || sp.is_static() {
            return Vec::new();
        }
        let state = self.pipe_state(&sp).await;
        self.alter_columns_with_state(pipe, df, new_special_cols, &state)
            .await
    }

    pub(super) async fn alter_columns_with_state(
        &self,
        pipe: &mut Pipe,
        df: &Frame,
        new_special_cols: Option<&IndexMap<String, String>>,
        state: &PipeState,
    ) -> Vec<String> {
        let Ok(sp) = self.sql_pipe(pipe) else {
            return Vec::new();
        };
        if !state.exists || sp.is_static() {
            return Vec::new();
        }
        let input = self.build_alter_columns_input(df, new_special_cols, state);
        let mut plan = self.alter_columns_plan(&sp, &input, None);
        if !plan.explicit_alters.is_empty()
            && matches!(self.flavor, Flavor::Sqlite | Flavor::Geopackage)
        {
            let sqlite_ctx = self.load_sqlite_rebuild_context(&sp).await;
            plan = self.alter_columns_plan(&sp, &input, Some(&sqlite_ctx));
        }
        self.persist_numeric_dtypes(pipe, &input, plan.new_dtypes)
            .await;
        plan.queries
    }

    /// Plan and execute column alterations for `pipe` during a frame sync.
    ///
    /// Explicitly declared `pipe.dtypes` mismatches alter directly to their declared SQL type and
    /// propagate errors cleanly without falling back to `TEXT`; undeclared columns keep automatic
    /// widening. Returns `Ok(true)` if any alteration DDL was executed.
    pub(super) async fn apply_alter_columns_with_state(
        &self,
        pipe: &mut Pipe,
        df: &Frame,
        new_special_cols: Option<&IndexMap<String, String>>,
        state: &PipeState,
    ) -> Result<bool, String> {
        let Ok(sp) = self.sql_pipe(pipe) else {
            return Ok(false);
        };
        if !state.exists || sp.is_static() {
            return Ok(false);
        }
        let input = self.build_alter_columns_input(df, new_special_cols, state);
        let (altered, new_dtypes) = Box::pin(self.execute_alter_columns(&sp, &input)).await?;
        self.persist_numeric_dtypes(pipe, &input, new_dtypes).await;
        Ok(altered)
    }

    fn build_alter_columns_input(
        &self,
        df: &Frame,
        new_special_cols: Option<&IndexMap<String, String>>,
        state: &PipeState,
    ) -> AlterColumnsInput {
        AlterColumnsInput {
            df_cols_types: df.dtypes(),
            numeric_cols: get_numeric_cols(df),
            db_cols_types: state.cols_types.clone(),
            pipe_dtypes: state.dtypes.clone(),
            explicit_dtypes: state.explicit_dtypes.clone(),
            new_special_cols: new_special_cols.cloned().unwrap_or_default(),
            keep_stored: Vec::new(),
            session_id: meerschaum_core::users::generate_password(3)
                .unwrap_or_else(|_| "000".into()),
        }
    }

    async fn persist_numeric_dtypes(
        &self,
        pipe: &mut Pipe,
        input: &AlterColumnsInput,
        new_dtypes: Option<IndexMap<String, String>>,
    ) {
        if let Some(explicit) = new_dtypes {
            pipe.set_dtypes(
                explicit
                    .into_iter()
                    .map(|(k, v)| (k, Value::Str(v)))
                    .collect(),
            );
            if !pipe.temporary {
                let res = self.edit_pipe(pipe, false).await;
                // A `parameters` lock keeps the parameters as they are; the sync goes on.
                if !res.success && !meerschaum_connector::locks::refused_by_lock(&res) {
                    tracing::warn!(
                        "Failed to update dtypes for numeric columns {}:\n{}",
                        crate::instance::values::items_str(&input.numeric_cols),
                        res.message
                    );
                }
            }
        }
    }

    /// Execute planned column alterations for `sp`.
    ///
    /// Explicit `pipe.dtypes` alterations validate casts (on SQLite) and run transactionally,
    /// returning a descriptive error on failure instead of silently falling back to `TEXT`.
    /// Undeclared column widenings retain v4 best-effort behavior.
    pub(in crate::instance) async fn execute_alter_columns(
        &self,
        sp: &SqlPipe,
        input: &AlterColumnsInput,
    ) -> Result<(bool, Option<IndexMap<String, String>>), String> {
        let mut plan = self.alter_columns_plan(sp, input, None);
        if plan.queries.is_empty() {
            return Ok((false, plan.new_dtypes));
        }
        if plan.explicit_alters.is_empty() {
            if !self.exec_queries_all(&plan.queries, false, true).await {
                tracing::warn!("Failed to alter columns for {}.", sp.pipe());
            }
            return Ok((true, plan.new_dtypes));
        }

        if matches!(self.flavor, Flavor::Sqlite | Flavor::Geopackage) {
            self.sqlite_validate_explicit_casts(sp, &plan.explicit_alters)
                .await?;
            let sqlite_ctx = self.load_sqlite_rebuild_context(sp).await;
            plan = self.alter_columns_plan(sp, input, Some(&sqlite_ctx));
        }
        if self.flavor == Flavor::Mssql {
            let columns: Vec<&str> = plan
                .explicit_alters
                .iter()
                .map(|alter| alter.column.as_str())
                .collect();
            let (dropped, created) =
                self.mssql_index_statements(sp, &columns)
                    .await
                    .map_err(|e| {
                        format_explicit_alter_error(sp, &plan.explicit_alters, &e.to_string())
                    })?;
            plan.queries.splice(0..0, dropped);
            plan.queries.extend(created);
        }

        let mut tx =
            self.driver().begin_write().await.map_err(|e| {
                format_explicit_alter_error(sp, &plan.explicit_alters, &e.to_string())
            })?;
        for q in &plan.queries {
            self.log(q);
            self.note_catalog_statement(q);
            if let Err(e) = tx.exec(q).await {
                let _ = tx.rollback().await;
                self.forget_catalog_table(&sp.target);
                return Err(format_explicit_alter_error(
                    sp,
                    &plan.explicit_alters,
                    &e.to_string(),
                ));
            }
        }
        if let Err(e) = tx.commit().await {
            self.forget_catalog_table(&sp.target);
            return Err(format_explicit_alter_error(
                sp,
                &plan.explicit_alters,
                &e.to_string(),
            ));
        }
        self.forget_catalog_table(&sp.target);
        Ok((true, plan.new_dtypes))
    }

    async fn load_sqlite_rebuild_context(&self, sp: &SqlPipe) -> SqliteRebuildContext {
        let escaped = sp.target.replace('\'', "''");
        let indexes = match self
            .read(&format!(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = '{escaped}' \
                 AND sql IS NOT NULL"
            ))
            .await
        {
            Ok(df) => super::super::frame_docs(&df)
                .iter()
                .filter_map(|d| super::super::kv_str(d.get("sql")))
                .collect(),
            Err(_) => Vec::new(),
        };
        let columns = self.schema_columns(sp, None).await.unwrap_or_default();
        let autoincrement = self
            .value(&format!(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = '{escaped}'"
            ))
            .await
            .is_some_and(|v| v.to_string().to_uppercase().contains("AUTOINCREMENT"));
        SqliteRebuildContext {
            indexes,
            columns,
            autoincrement,
        }
    }

    async fn sqlite_validate_explicit_casts(
        &self,
        sp: &SqlPipe,
        alters: &[ExplicitColumnAlter],
    ) -> Result<(), String> {
        let flavor = self.flavor;
        let table = self.pipe_table_name(sp);
        for alt in alters {
            let is_bool = are_dtypes_equal(&alt.target_dtype, "bool");
            let target_class = crate::queries::schema::classify(flavor, &alt.target_sql_type);
            let needs_int =
                !is_bool && matches!(target_class, crate::queries::schema::TypeClass::Int(_));
            let needs_float = !is_bool
                && matches!(
                    target_class,
                    crate::queries::schema::TypeClass::Float(_)
                        | crate::queries::schema::TypeClass::Numeric(_)
                );
            if !is_bool && !needs_int && !needs_float {
                continue;
            }
            let c = sql_item_name(&alt.column, flavor, None);
            // Reject binary blobs for any numeric/boolean conversion.
            let blob_sql = format!(
                "SELECT 1 AS bad FROM {table} WHERE {c} IS NOT NULL AND typeof({c}) = 'blob' LIMIT 1"
            );
            if self.value(&blob_sql).await.is_some() {
                return Err(format_explicit_alter_error(
                    sp,
                    std::slice::from_ref(alt),
                    "existing binary value cannot be cast",
                ));
            }
            if is_bool {
                let bad_sql = format!(
                    "SELECT {c} AS v FROM {table} \
                     WHERE {c} IS NOT NULL AND typeof({c}) = 'text' \
                     AND lower(trim({c})) NOT IN \
                     ('true', 't', 'yes', '1', '1.0', 'false', 'f', 'no', '0', '0.0') \
                     LIMIT 1"
                );
                if let Some(bad) = self.value(&bad_sql).await {
                    return Err(format_explicit_alter_error(
                        sp,
                        std::slice::from_ref(alt),
                        &format!("value '{}' cannot be cast to bool", bad),
                    ));
                }
                continue;
            }
            if needs_int {
                let bad_sql = format!(
                    "SELECT {c} AS v FROM {table} \
                     WHERE {c} IS NOT NULL AND typeof({c}) = 'text' \
                     AND (\
                         trim({c}) = '' \
                         OR trim({c}) GLOB '*[^0-9+-]*' \
                         OR (substr(trim({c}), 1, 1) IN ('+', '-') \
                             AND (length(trim({c})) = 1 OR substr(trim({c}), 2) GLOB '*[^0-9]*')) \
                         OR (substr(trim({c}), 1, 1) NOT IN ('+', '-') \
                             AND trim({c}) GLOB '*[^0-9]*')\
                     ) \
                     LIMIT 1"
                );
                if let Some(bad) = self.value(&bad_sql).await {
                    return Err(format_explicit_alter_error(
                        sp,
                        std::slice::from_ref(alt),
                        &format!("value '{}' cannot be cast to {}", bad, alt.target_dtype),
                    ));
                }
                continue;
            }
            if needs_float {
                let unsigned = format!(
                    "CASE WHEN substr(trim({c}), 1, 1) IN ('+', '-') \
                     THEN substr(trim({c}), 2) ELSE trim({c}) END"
                );
                let dot = format!("instr(({unsigned}), '.')");
                let bad_sql = format!(
                    "SELECT DISTINCT {c} AS v FROM {table} \
                     WHERE {c} IS NOT NULL AND typeof({c}) = 'text' \
                     AND (\
                         trim({c}) = '' \
                         OR trim({c}) GLOB '*[^0-9eE.+-]*' \
                         OR (\
                             NOT (({unsigned}) != '' AND NOT (({unsigned}) GLOB '*[^0-9]*')) \
                             AND NOT (\
                                 {dot} > 0 AND length(({unsigned})) > 1 \
                                 AND NOT (substr(({unsigned}), 1, {dot} - 1) GLOB '*[^0-9]*') \
                                 AND NOT (substr(({unsigned}), {dot} + 1) GLOB '*[^0-9]*')\
                             )\
                         )\
                     ) \
                     LIMIT 64"
                );
                if let Ok(df) = self.read(&bad_sql).await {
                    for doc in super::super::frame_docs(&df) {
                        if let Some(raw) = super::super::kv_str(doc.get("v"))
                            && !raw.trim().parse::<f64>().is_ok_and(f64::is_finite)
                        {
                            return Err(format_explicit_alter_error(
                                sp,
                                std::slice::from_ref(alt),
                                &format!("value '{raw}' cannot be cast to {}", alt.target_dtype),
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The pure part of `get_alter_columns_queries`. Returns the queries and, when numeric
    /// columns were detected, the explicit dtypes Python persists with `pipe.edit()`.
    pub fn alter_columns_queries_for(
        &self,
        sp: &SqlPipe,
        input: &AlterColumnsInput,
    ) -> (Vec<String>, Option<IndexMap<String, String>>) {
        let plan = self.alter_columns_plan(sp, input, None);
        (plan.queries, plan.new_dtypes)
    }

    pub(in crate::instance) fn alter_columns_plan(
        &self,
        sp: &SqlPipe,
        input: &AlterColumnsInput,
        sqlite_ctx: Option<&SqliteRebuildContext>,
    ) -> AlterColumnsPlan {
        if sp.is_static() {
            return AlterColumnsPlan::default();
        }
        let flavor = self.flavor;
        let schema = self.get_pipe_schema(sp);
        let target = sp.target.clone();
        let session_id = input.session_id.clone();
        let mut numeric_cols = input.numeric_cols.clone();
        let df_cols_types = &input.df_cols_types;
        let db_cols_types: IndexMap<String, String> = input
            .db_cols_types
            .iter()
            .map(|(c, t)| (c.clone(), get_pd_type_from_db_type(t, true)))
            .collect();
        let pipe_dtypes = &input.pipe_dtypes;

        // 1. Columns explicitly declared by the user in `parameters["dtypes"]` (role keys
        //    resolved via `columns`). These alter directly to their declared SQL type and never
        //    silently widen to TEXT.
        let explicit_declared =
            explicit_declared_dtypes(sp, &input.db_cols_types, &input.new_special_cols);
        let mut explicit_alters: Vec<ExplicitColumnAlter> = Vec::new();
        let mut incompatible_explicit: Vec<String> = Vec::new();
        for (col, declared_dtype) in &explicit_declared {
            let Some(raw_db_type) = input.db_cols_types.get(col) else {
                continue;
            };
            let db_pd = get_pd_type_from_db_type(raw_db_type, true);
            let target_sql_type = get_db_type_from_pd_type(declared_dtype, Some(flavor));
            if explicit_dtype_matches(
                flavor,
                raw_db_type,
                &db_pd,
                declared_dtype,
                &target_sql_type,
            ) || input.keep_stored.contains(col)
            {
                if let Some(df_typ) = df_cols_types.get(col)
                    && !are_dtypes_equal(df_typ, &db_pd.to_lowercase())
                    && !are_dtypes_equal(df_typ, declared_dtype)
                    && !are_dtypes_equal(&db_pd, "string")
                    && !(are_dtypes_equal(declared_dtype, "bool")
                        && (are_dtypes_equal("int", df_typ)
                            || are_dtypes_equal("float", df_typ)
                            || are_dtypes_equal("numeric", df_typ)))
                {
                    incompatible_explicit.push(col.clone());
                }
                continue;
            }
            explicit_alters.push(ExplicitColumnAlter {
                column: col.clone(),
                current_db_type: raw_db_type.clone(),
                target_dtype: declared_dtype.clone(),
                target_sql_type,
            });
        }

        // 2. Undeclared columns: preserve v4 automatic widening (NUMERIC / TEXT).
        let pipe_bool_cols: Vec<&String> = pipe_dtypes
            .iter()
            .filter(|(_, t)| are_dtypes_equal(t, "bool"))
            .map(|(c, _)| c)
            .collect();
        let mut aliases: Vec<(&str, &str)> = vec![
            ("int", "bool"),
            ("float", "bool"),
            ("numeric", "bool"),
            ("guid", "object"),
        ];
        match flavor {
            Flavor::Oracle => {
                aliases.retain(|(k, _)| !matches!(*k, "int" | "numeric"));
                aliases.extend([("int", "numeric"), ("date", "datetime"), ("numeric", "int")]);
            }
            Flavor::Geopackage => aliases.extend([("geometry", "bytes"), ("bytes", "geometry")]),
            _ => {}
        }
        let db_typ_of = |c: &str| {
            db_cols_types
                .get(c)
                .cloned()
                .unwrap_or_else(|| "object".into())
        };
        let mut altered_cols: IndexMap<String, (String, String)> = df_cols_types
            .iter()
            .filter(|(c, t)| {
                if explicit_declared.contains_key(*c) {
                    return false;
                }
                let db = db_typ_of(c);
                !are_dtypes_equal(t, &db.to_lowercase()) && !are_dtypes_equal(&db, "string")
            })
            .map(|(c, t)| (c.clone(), (db_typ_of(c), t.clone())))
            .collect();
        let new_special = input.new_special_cols.clone();
        for (c, t) in &new_special {
            if !explicit_declared.contains_key(c) {
                altered_cols.insert(c.clone(), (db_typ_of(c), t.clone()));
            }
        }
        // NOTE: Sometimes bools are coerced into ints or floats.
        let mut ignore: Vec<String> = Vec::new();
        for (col, (db_typ, df_typ)) in &altered_cols {
            for (db_alias, df_alias) in &aliases {
                if db_typ.to_lowercase().contains(db_alias)
                    && df_typ.to_lowercase().contains(df_alias)
                    && !new_special.contains_key(col)
                {
                    ignore.push(col.clone());
                }
            }
        }
        let bool_compat = |t: &str| {
            are_dtypes_equal("int", t)
                || are_dtypes_equal("float", t)
                || are_dtypes_equal("numeric", t)
                || are_dtypes_equal("bool", t)
        };
        for bool_col in pipe_bool_cols {
            if let Some((db, dft)) = altered_cols.get(bool_col)
                && bool_compat(db)
                && bool_compat(dft)
            {
                ignore.push(bool_col.clone());
            }
        }
        for c in &ignore {
            altered_cols.shift_remove(c);
        }

        if altered_cols.is_empty() && explicit_alters.is_empty() {
            return AlterColumnsPlan {
                incompatible_explicit,
                ..Default::default()
            };
        }

        let mut new_dtypes = None;
        if !altered_cols.is_empty() {
            numeric_cols.retain(|c| !explicit_declared.contains_key(c));
            if !numeric_cols.is_empty() {
                let mut explicit = input.explicit_dtypes.clone();
                for c in &numeric_cols {
                    explicit.insert(c.clone(), "numeric".into());
                }
                new_dtypes = Some(explicit);
            } else {
                numeric_cols.extend(
                    pipe_dtypes
                        .iter()
                        .filter(|(c, t)| {
                            !explicit_declared.contains_key(*c) && t.starts_with("numeric")
                        })
                        .map(|(c, _)| c.clone()),
                );
            }
        }
        let numeric_type = get_db_type_from_pd_type("numeric", Some(flavor));
        let text_type = get_db_type_from_pd_type("str", Some(flavor));
        let mut altered_types: IndexMap<String, String> = altered_cols
            .keys()
            .map(|c| {
                (
                    c.clone(),
                    if numeric_cols.contains(c) {
                        numeric_type.clone()
                    } else {
                        text_type.clone()
                    },
                )
            })
            .collect();
        let explicit_by_col: IndexMap<&str, &ExplicitColumnAlter> = explicit_alters
            .iter()
            .map(|a| (a.column.as_str(), a))
            .collect();
        for alt in &explicit_alters {
            altered_types.insert(alt.column.clone(), alt.target_sql_type.clone());
        }

        let q = |c: &str| sql_item_name(c, flavor, None);
        let target_name = sql_item_name(&target, flavor, schema.as_deref());

        if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
            let queries = if explicit_alters.is_empty() {
                // PARITY: preserve exact v4 rebuild queries for undeclared columns.
                let temp_table_name = format!("-{session_id}_{target}");
                let rename_query = format!(
                    "ALTER TABLE {target_name} RENAME TO {}",
                    q(&temp_table_name)
                );
                let mut create_query = format!("CREATE TABLE {target_name} (\n");
                for (col, typ) in &db_cols_types {
                    let t = altered_types.get(col).unwrap_or(typ);
                    create_query.push_str(&format!("{} {t},\n", q(col)));
                }
                create_query.truncate(create_query.len() - 2);
                create_query.push_str("\n)");
                let cols: Vec<String> = db_cols_types.keys().map(|c| q(c)).collect();
                let mut insert_query =
                    format!("INSERT INTO {target_name} ({})\nSELECT\n", cols.join(", "));
                for col in db_cols_types.keys() {
                    let s = match altered_types.get(col) {
                        Some(t) => format!("CAST({} AS {t})", q(col)),
                        None => q(col),
                    };
                    insert_query.push_str(&format!("{s},\n"));
                }
                insert_query.truncate(insert_query.len() - 2);
                insert_query.push_str(&format!(
                    "\nFROM {}",
                    sql_item_name(&temp_table_name, flavor, schema.as_deref())
                ));
                let if_exists = if flavor.drop_if_exists() {
                    "IF EXISTS"
                } else {
                    ""
                };
                let drop_query = format!(
                    "DROP TABLE {if_exists}{}",
                    sql_item_name(&temp_table_name, flavor, schema.as_deref())
                );
                vec![rename_query, create_query, insert_query, drop_query]
            } else {
                build_sqlite_explicit_rebuild(&SqliteExplicitRebuild {
                    flavor,
                    target: &target,
                    target_name: &target_name,
                    schema: schema.as_deref(),
                    session_id: &session_id,
                    raw_db_cols_types: &input.db_cols_types,
                    altered_types: &altered_types,
                    explicit_by_col: &explicit_by_col,
                    sqlite_ctx,
                })
            };
            return AlterColumnsPlan {
                queries,
                new_dtypes,
                explicit_alters,
                incompatible_explicit,
            };
        }

        if flavor == Flavor::Oracle {
            let mut queries = Vec::new();
            if explicit_alters.is_empty() {
                // `_pipes.py:3843`: Oracle cannot change a populated column's type in place (and
                // has no `TYPE` clause), so each altered column goes through a temporary column.
                let temp = |c: &str| q(&format!("{c}_temp"));
                for (col, typ) in &altered_types {
                    queries.push(format!(
                        "ALTER TABLE {target_name}\nADD {} {typ}",
                        temp(col)
                    ));
                }
                for col in altered_types.keys() {
                    queries.push(format!(
                        "UPDATE {target_name}\nSET {} = {}",
                        temp(col),
                        q(col)
                    ));
                }
                for col in altered_types.keys() {
                    queries.push(format!("UPDATE {target_name}\nSET {} = NULL", q(col)));
                }
                for (col, typ) in &altered_types {
                    queries.push(format!(
                        "ALTER TABLE {target_name}\nMODIFY {} {typ}",
                        q(col)
                    ));
                }
                for col in altered_types.keys() {
                    queries.push(format!(
                        "UPDATE {target_name}\nSET {} = {}",
                        q(col),
                        temp(col)
                    ));
                }
                for col in altered_types.keys() {
                    queries.push(format!(
                        "ALTER TABLE {target_name}\nDROP COLUMN {}",
                        temp(col)
                    ));
                }
            } else {
                for (col, typ) in &altered_types {
                    let tmp = q(&truncate_item_name(&format!("{col}_mrsm_tmp"), flavor));
                    queries.push(format!("ALTER TABLE {target_name}\nADD {tmp} {typ}"));
                    queries.push(format!(
                        "UPDATE {target_name}\nSET {tmp} = CAST({} AS {typ})",
                        q(col)
                    ));
                    queries.push(format!("UPDATE {target_name}\nSET {} = NULL", q(col)));
                    queries.push(format!(
                        "ALTER TABLE {target_name}\nMODIFY {} {typ}",
                        q(col)
                    ));
                    queries.push(format!("UPDATE {target_name}\nSET {} = {tmp}", q(col)));
                    queries.push(format!("ALTER TABLE {target_name}\nDROP COLUMN {tmp}"));
                }
            }
            return AlterColumnsPlan {
                queries,
                new_dtypes,
                explicit_alters,
                incompatible_explicit,
            };
        }

        let mut queries = Vec::new();
        let mut query = format!("ALTER TABLE {target_name}");
        for (col, typ) in &altered_types {
            let suffix = if let Some(alt) = explicit_by_col.get(col.as_str()) {
                match flavor.driver_family() {
                    DriverFamily::Postgres => {
                        let col_q = q(col);
                        let using = pg_explicit_using_expr(&col_q, &alt.current_db_type, typ);
                        format!("\nALTER COLUMN {col_q} TYPE {typ} USING {using},")
                    }
                    DriverFamily::Duckdb => {
                        format!("\nALTER COLUMN {} SET DATA TYPE {typ},", q(col))
                    }
                    DriverFamily::Mysql => {
                        format!("\nMODIFY COLUMN {} {typ},", q(col))
                    }
                    DriverFamily::Mssql => {
                        format!("\nALTER COLUMN {} {typ},", q(col))
                    }
                    DriverFamily::Sqlite | DriverFamily::Oracle => {
                        unreachable!("handled above")
                    }
                }
            } else {
                let prefix = if flavor.mysql_partition() {
                    "MODIFY"
                } else {
                    "ALTER"
                };
                let type_prefix =
                    if matches!(flavor, Flavor::Mssql | Flavor::Mariadb | Flavor::Mysql) {
                        ""
                    } else {
                        "TYPE "
                    };
                format!("\n{prefix} COLUMN {} {type_prefix}{typ},", q(col))
            };
            if !flavor.single_alter_table() {
                query.push_str(&suffix);
            } else {
                queries.push(format!("{query}{}", &suffix[..suffix.len() - 1]));
            }
        }
        if !flavor.single_alter_table() {
            query.pop();
            queries.push(query);
        }
        AlterColumnsPlan {
            queries,
            new_dtypes,
            explicit_alters,
            incompatible_explicit,
        }
    }

    /// `get_to_sql_dtype(pipe, df, update_dtypes)`: column → database type for `to_sql`.
    pub fn get_to_sql_dtype(
        &self,
        sp: &SqlPipe,
        df: &Frame,
        state: &PipeState,
        update_dtypes: bool,
    ) -> IndexMap<String, String> {
        let mut df_dtypes = df.dtypes();
        for (c, t) in get_special_cols(df) {
            df_dtypes.insert(c, t);
        }
        if update_dtypes {
            for (c, t) in &state.dtypes {
                df_dtypes.insert(c.clone(), t.clone());
            }
        }
        df_dtypes
            .into_iter()
            .filter(|(c, t)| !c.is_empty() && !t.is_empty())
            .map(|(c, t)| (c, history_db_type(sp, self.flavor, &t)))
            .collect()
    }
}

/// One explicitly declared `pipe.dtypes` column being altered in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::instance) struct ExplicitColumnAlter {
    /// Column name in the table.
    pub column: String,
    /// Existing database column type.
    pub current_db_type: String,
    /// User-declared Meerschaum dtype.
    pub target_dtype: String,
    /// Target flavor-specific SQL type.
    pub target_sql_type: String,
}

/// Additional SQLite metadata used to preserve constraints and indexes during an explicit rebuild.
#[derive(Debug, Clone, Default)]
pub(in crate::instance) struct SqliteRebuildContext {
    /// Existing `CREATE [UNIQUE] INDEX` statements from `sqlite_master`.
    pub indexes: Vec<String>,
    /// Table column definitions (`pragma_table_info`) when available.
    pub columns: Vec<crate::queries::schema::ColumnInfo>,
    /// Whether the existing table used `AUTOINCREMENT`.
    pub autoincrement: bool,
}

/// Planned column alterations separating explicit `pipe.dtypes` changes from undeclared widenings.
#[derive(Debug, Clone, Default)]
pub(in crate::instance) struct AlterColumnsPlan {
    /// DDL statements to run.
    pub queries: Vec<String>,
    /// Explicit numeric dtypes to persist when undeclared numeric columns were detected.
    pub new_dtypes: Option<IndexMap<String, String>>,
    /// Columns altered directly to their declared `pipe.dtypes` SQL type.
    pub explicit_alters: Vec<ExplicitColumnAlter>,
    /// Explicitly declared columns whose stored type already matches `pipe.dtypes`, but whose
    /// incoming frame column carries an incompatible dtype (used by window preflight to refuse
    /// unguarded schema mismatches without falling back to `TEXT`).
    pub incompatible_explicit: Vec<String>,
}

/// Resolve user-configured `parameters["dtypes"]` (including role-keyed entries through `columns`)
/// for columns already present in `db_cols_types`, excluding auto-detected `new_special_cols` and
/// synthesized `Pipe::dtypes()` defaults (such as implicit `datetime`/`primary` roles).
pub(in crate::instance) fn explicit_declared_dtypes(
    sp: &SqlPipe,
    db_cols_types: &IndexMap<String, String>,
    new_special_cols: &IndexMap<String, String>,
) -> IndexMap<String, String> {
    let Some(raw_dtypes) = sp.pipe().param("dtypes").and_then(Value::as_map) else {
        return IndexMap::new();
    };
    let columns = columns_map(sp);
    let mut out = IndexMap::new();
    for (key, value) in raw_dtypes {
        if key.is_empty() || !value.truthy() {
            continue;
        }
        let dtype = match value {
            Value::Str(s) => meerschaum_core::dtypes::resolve_alias(s).to_string(),
            other => meerschaum_core::pyfmt::py_str(other),
        };
        if dtype.is_empty() || dtype == "None" {
            continue;
        }
        let column = match columns.get(key) {
            Some(role_col) if !db_cols_types.contains_key(key) => role_col.clone(),
            _ => key.clone(),
        };
        if !db_cols_types.contains_key(&column)
            || new_special_cols
                .get(&column)
                .is_some_and(|detected| detected == &dtype)
        {
            continue;
        }
        if !crate::instance::schema::known_dtype(&dtype) {
            continue;
        }
        out.insert(column, dtype);
    }
    out
}

/// Whether an existing database column already satisfies a declared `pipe.dtypes` entry without
/// needing an `ALTER COLUMN`.
fn explicit_dtype_matches(
    flavor: Flavor,
    raw_db_type: &str,
    db_pd: &str,
    declared_dtype: &str,
    target_sql_type: &str,
) -> bool {
    if are_dtypes_equal(db_pd, declared_dtype) {
        return true;
    }
    let actual_class = crate::queries::schema::classify(flavor, raw_db_type);
    let target_class = crate::queries::schema::classify(flavor, target_sql_type);
    crate::queries::schema::compare(flavor, declared_dtype, &target_class, &actual_class)
        == crate::queries::schema::Verdict::Same
}

/// The `USING` expression for an explicit PostgreSQL-family `ALTER COLUMN ... TYPE`.
pub(in crate::instance) fn pg_explicit_using_expr(
    col_quoted: &str,
    current_db_type: &str,
    target_sql_type: &str,
) -> String {
    use crate::queries::schema::{TypeClass, classify};
    let actual = classify(Flavor::Postgresql, current_db_type);
    let target = classify(Flavor::Postgresql, target_sql_type);
    match (&actual, &target) {
        (TypeClass::Int(_) | TypeClass::Float(_) | TypeClass::Numeric(_), TypeClass::Bool) => {
            format!("{col_quoted} <> 0")
        }
        (TypeClass::Bool, TypeClass::Int(_)) => {
            format!("CASE WHEN {col_quoted} THEN 1 ELSE 0 END")
        }
        (TypeClass::Bool, TypeClass::Float(_) | TypeClass::Numeric(_)) => {
            format!("CASE WHEN {col_quoted} THEN 1.0 ELSE 0.0 END")
        }
        (
            TypeClass::Int(_) | TypeClass::Float(_) | TypeClass::Numeric(_) | TypeClass::Bool,
            TypeClass::Jsonb,
        ) => format!("to_jsonb({col_quoted})"),
        (
            TypeClass::Int(_) | TypeClass::Float(_) | TypeClass::Numeric(_) | TypeClass::Bool,
            TypeClass::Json,
        ) => format!("to_json({col_quoted})"),
        (TypeClass::Datetime { tz: false }, TypeClass::Datetime { tz: true })
        | (TypeClass::Datetime { tz: true }, TypeClass::Datetime { tz: false }) => {
            format!("{col_quoted} AT TIME ZONE 'UTC'")
        }
        _ => format!("{col_quoted}::{target_sql_type}"),
    }
}

/// The `SELECT` cast expression for one altered column in a SQLite/GeoPackage rebuild.
fn sqlite_cast_expr(col_quoted: &str, target_dtype: &str, target_sql_type: &str) -> String {
    use crate::queries::schema::{TypeClass, classify};
    if are_dtypes_equal(target_dtype, "bool") {
        return format!(
            "CASE WHEN typeof({col_quoted}) = 'text' AND lower(trim({col_quoted})) IN \
             ('true', 't', 'yes', '1', '1.0') THEN 1.0 \
             WHEN typeof({col_quoted}) = 'text' AND lower(trim({col_quoted})) IN \
             ('false', 'f', 'no', '0', '0.0') THEN 0.0 \
             ELSE CAST({col_quoted} AS {target_sql_type}) END"
        );
    }
    if matches!(
        classify(Flavor::Sqlite, target_sql_type),
        TypeClass::Date | TypeClass::Datetime { .. }
    ) {
        // SQLite treats DATE/DATETIME/TIMESTAMP as NUMERIC affinity in CAST, which would truncate
        // ISO-8601 strings to the leading year integer; store them as text instead.
        return format!("CAST({col_quoted} AS TEXT)");
    }
    format!("CAST({col_quoted} AS {target_sql_type})")
}

struct SqliteExplicitRebuild<'a> {
    flavor: Flavor,
    target: &'a str,
    target_name: &'a str,
    schema: Option<&'a str>,
    session_id: &'a str,
    raw_db_cols_types: &'a IndexMap<String, String>,
    altered_types: &'a IndexMap<String, String>,
    explicit_by_col: &'a IndexMap<&'a str, &'a ExplicitColumnAlter>,
    sqlite_ctx: Option<&'a SqliteRebuildContext>,
}

fn build_sqlite_explicit_rebuild(cfg: &SqliteExplicitRebuild<'_>) -> Vec<String> {
    let q = |c: &str| sql_item_name(c, cfg.flavor, None);
    let temp_table_name = format!("-{}_{}", cfg.session_id, cfg.target);
    let temp_name = sql_item_name(&temp_table_name, cfg.flavor, cfg.schema);
    let rename_query = format!(
        "ALTER TABLE {} RENAME TO {}",
        cfg.target_name,
        q(&temp_table_name)
    );

    let (create_query, col_names): (String, Vec<String>) =
        if let Some(ctx) = cfg.sqlite_ctx.filter(|c| !c.columns.is_empty()) {
            let mut pk: Vec<&crate::queries::schema::ColumnInfo> =
                ctx.columns.iter().filter(|c| c.pk > 0).collect();
            pk.sort_by_key(|c| c.pk);
            let single_pk = pk.len() == 1;
            let mut defs = Vec::new();
            let mut names = Vec::new();
            for c in &ctx.columns {
                let typ = cfg
                    .altered_types
                    .get(&c.name)
                    .map(String::as_str)
                    .unwrap_or(c.db_type.as_str());
                let mut def = q(&c.name);
                if !typ.is_empty() {
                    def.push(' ');
                    def.push_str(typ);
                }
                if single_pk && c.pk > 0 {
                    def.push_str(" PRIMARY KEY");
                    if ctx.autoincrement {
                        def.push_str(" AUTOINCREMENT");
                    }
                }
                if !c.nullable {
                    def.push_str(" NOT NULL");
                }
                if let Some(d) = &c.default {
                    def.push_str(&format!(" DEFAULT {d}"));
                }
                defs.push(def);
                names.push(c.name.clone());
            }
            if pk.len() > 1 {
                defs.push(format!(
                    "PRIMARY KEY ({})",
                    pk.iter().map(|c| q(&c.name)).collect::<Vec<_>>().join(", ")
                ));
            }
            (
                format!(
                    "CREATE TABLE {} (\n    {}\n)",
                    cfg.target_name,
                    defs.join(",\n    ")
                ),
                names,
            )
        } else {
            let defs: Vec<String> = cfg
                .raw_db_cols_types
                .iter()
                .map(|(col, typ)| {
                    let t = cfg.altered_types.get(col).unwrap_or(typ);
                    if t.is_empty() {
                        q(col)
                    } else {
                        format!("{} {t}", q(col))
                    }
                })
                .collect();
            (
                format!(
                    "CREATE TABLE {} (\n    {}\n)",
                    cfg.target_name,
                    defs.join(",\n    ")
                ),
                cfg.raw_db_cols_types.keys().cloned().collect(),
            )
        };

    let cols_list = col_names
        .iter()
        .map(|c| q(c))
        .collect::<Vec<_>>()
        .join(", ");
    let select_exprs: Vec<String> = col_names
        .iter()
        .map(|col| {
            let col_q = q(col);
            if let Some(alt) = cfg.explicit_by_col.get(col.as_str()) {
                sqlite_cast_expr(&col_q, &alt.target_dtype, &alt.target_sql_type)
            } else if let Some(t) = cfg.altered_types.get(col) {
                format!("CAST({col_q} AS {t})")
            } else {
                col_q
            }
        })
        .collect();
    let insert_query = format!(
        "INSERT INTO {} ({cols_list})\nSELECT\n    {}\nFROM {temp_name}",
        cfg.target_name,
        select_exprs.join(",\n    ")
    );
    let drop_query = format!("DROP TABLE IF EXISTS {temp_name}");
    let mut queries = vec![rename_query, create_query, insert_query, drop_query];
    if let Some(ctx) = cfg.sqlite_ctx {
        queries.extend(ctx.indexes.iter().cloned());
    }
    queries
}

fn format_explicit_alter_error(
    sp: &SqlPipe,
    alters: &[ExplicitColumnAlter],
    cause: &str,
) -> String {
    let desc: Vec<String> = alters
        .iter()
        .map(|a| {
            format!(
                "'{}' to dtype '{}' ({})",
                a.column, a.target_dtype, a.target_sql_type
            )
        })
        .collect();
    format!(
        "Failed to alter column{} {} on {}: {cause}",
        if desc.len() == 1 { "" } else { "s" },
        desc.join(", "),
        sp.pipe()
    )
}

#[cfg(test)]
mod explicit_alter_tests {
    use super::*;
    use crate::instance::InstanceSettings;
    use crate::uri::{ConnectionSpec, ConnectorAttributes};

    fn offline_conn(flavor: Flavor) -> SqlConnector {
        let attrs = if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage | Flavor::Duckdb) {
            ConnectorAttributes {
                label: Some(format!("test_{}", flavor.as_str())),
                flavor: Some(flavor),
                database: Some(":memory:".into()),
                ..Default::default()
            }
        } else {
            ConnectorAttributes {
                label: Some(format!("test_{}", flavor.as_str())),
                flavor: Some(flavor),
                host: Some("localhost".into()),
                username: Some("u".into()),
                password: Some("p".into()),
                database: Some("db".into()),
                ..Default::default()
            }
        };
        let spec = ConnectionSpec::from_attributes(&attrs).expect("spec");
        SqlConnector::connect_lazy("test", spec, InstanceSettings::defaults(flavor))
            .expect("lazy connector")
    }

    fn pipe_with(params_json: &str) -> Pipe {
        let map = Value::from_json_str(params_json).unwrap().to_map();
        Pipe::builder("sql:src", "m")
            .parameters(map)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn explicit_dtypes_emit_targeted_ddl_per_flavor() {
        let pipe = pipe_with(
            r#"{"target": "tbl", "columns": {"datetime": "ts", "value": "v"}, "dtypes": {"value": "int", "f": "float"}}"#,
        );
        let db_cols: IndexMap<String, String> = [
            ("ts".into(), "TIMESTAMPTZ".into()),
            ("v".into(), "TEXT".into()),
            ("f".into(), "BIGINT".into()),
        ]
        .into_iter()
        .collect();
        let input = AlterColumnsInput {
            df_cols_types: [
                ("ts".into(), "datetime64[us, UTC]".into()),
                ("v".into(), "Int64".into()),
                ("f".into(), "float64".into()),
            ]
            .into_iter()
            .collect(),
            db_cols_types: db_cols,
            session_id: "abc".into(),
            ..Default::default()
        };

        // PostgreSQL: ALTER COLUMN ... TYPE ... USING col::type
        let pg = offline_conn(Flavor::Postgresql);
        let sp = pg.sql_pipe(&pipe).unwrap();
        let plan = pg.alter_columns_plan(&sp, &input, None);
        assert_eq!(plan.explicit_alters.len(), 2);
        assert_eq!(plan.queries.len(), 1);
        assert!(
            plan.queries[0].contains(r#"ALTER COLUMN "v" TYPE BIGINT USING "v"::BIGINT"#),
            "{}",
            plan.queries[0]
        );
        assert!(
            plan.queries[0]
                .contains(r#"ALTER COLUMN "f" TYPE DOUBLE PRECISION USING "f"::DOUBLE PRECISION"#),
            "{}",
            plan.queries[0]
        );

        // DuckDB: ALTER COLUMN ... SET DATA TYPE ...
        let duck = offline_conn(Flavor::Duckdb);
        let sp = duck.sql_pipe(&pipe).unwrap();
        let plan = duck.alter_columns_plan(&sp, &input, None);
        assert_eq!(plan.queries.len(), 2);
        assert!(
            plan.queries[0].contains(r#"ALTER COLUMN "v" SET DATA TYPE BIGINT"#),
            "{}",
            plan.queries[0]
        );
        assert!(
            plan.queries[1].contains(r#"ALTER COLUMN "f" SET DATA TYPE DOUBLE PRECISION"#),
            "{}",
            plan.queries[1]
        );

        // MySQL: MODIFY COLUMN
        let mysql = offline_conn(Flavor::Mysql);
        let sp = mysql.sql_pipe(&pipe).unwrap();
        let plan = mysql.alter_columns_plan(&sp, &input, None);
        assert!(
            plan.queries[0].contains("MODIFY COLUMN `v` BIGINT"),
            "{}",
            plan.queries[0]
        );

        // MSSQL: ALTER COLUMN
        let mssql = offline_conn(Flavor::Mssql);
        let sp = mssql.sql_pipe(&pipe).unwrap();
        let plan = mssql.alter_columns_plan(&sp, &input, None);
        assert!(
            plan.queries[0].contains("ALTER COLUMN [v] BIGINT"),
            "{}",
            plan.queries[0]
        );

        // Oracle: temp column add + UPDATE CAST + NULL + MODIFY + restore + DROP tmp
        #[cfg(feature = "oracle")]
        {
            let oracle = offline_conn(Flavor::Oracle);
            let sp = oracle.sql_pipe(&pipe).unwrap();
            let plan = oracle.alter_columns_plan(&sp, &input, None);
            assert!(plan.queries.iter().any(|q| q.contains("CAST(v AS INT)")));
            assert!(plan.queries.iter().any(|q| q.contains("MODIFY")));
        }

        // SQLite: rebuild with CAST and preserved indexes
        let sqlite = offline_conn(Flavor::Sqlite);
        let sp = sqlite.sql_pipe(&pipe).unwrap();
        let ctx = SqliteRebuildContext {
            indexes: vec![r#"CREATE INDEX "IX_tbl_ts" ON "tbl" ("ts")"#.into()],
            ..Default::default()
        };
        let plan = sqlite.alter_columns_plan(&sp, &input, Some(&ctx));
        assert!(
            plan.queries
                .iter()
                .any(|q| q.contains(r#"CAST("v" AS BIGINT)"#))
        );
        assert!(
            plan.queries
                .iter()
                .any(|q| q.contains("CREATE INDEX \"IX_tbl_ts\""))
        );
    }

    #[tokio::test]
    async fn equivalent_dtype_spellings_do_not_spuriously_alter() {
        let pipe = pipe_with(
            r#"{"target": "tbl", "columns": {"datetime": "ts"}, "dtypes": {"ts": "datetime64[us, UTC]", "n": "int64"}}"#,
        );
        let pg = offline_conn(Flavor::Postgresql);
        let sp = pg.sql_pipe(&pipe).unwrap();
        let input = AlterColumnsInput {
            df_cols_types: [
                ("ts".into(), "datetime64[us, UTC]".into()),
                ("n".into(), "Int64".into()),
            ]
            .into_iter()
            .collect(),
            db_cols_types: [
                ("ts".into(), "TIMESTAMPTZ".into()),
                ("n".into(), "BIGINT".into()),
            ]
            .into_iter()
            .collect(),
            session_id: "abc".into(),
            ..Default::default()
        };
        let plan = pg.alter_columns_plan(&sp, &input, None);
        assert!(
            plan.explicit_alters.is_empty(),
            "{:?}",
            plan.explicit_alters
        );
        assert!(plan.queries.is_empty(), "{:?}", plan.queries);
    }
}
