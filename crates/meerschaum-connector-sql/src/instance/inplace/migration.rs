//! Reconcile staged columns with the target on the connector's DDL connection.

use super::super::data::PipeState;
use super::super::{SqlConnector, data, sync};
use super::InplaceObserver;
use crate::flavor::DriverFamily;
use crate::pipe::SqlPipe;
use indexmap::IndexMap;
use meerschaum_core::Value;
use meerschaum_core::dtypes::{get_pd_type_from_db_type, is_dtype_numeric};

impl SqlConnector {
    pub(super) async fn migrate_staged_columns(
        &self,
        sp: &SqlPipe,
        mut state: PipeState,
        new_cols: &IndexMap<String, String>,
        observer: Option<&dyn InplaceObserver>,
    ) -> Result<(SqlPipe, PipeState), String> {
        let flavor = self.flavor;
        let pipe = sp.pipe();
        let target = &sp.target;
        let is_static = sp.is_static();
        let pipe_schema = self.get_pipe_schema(sp);
        // PARITY: a static pipe's table is never changed by a sync (v4's
        // `get_add_columns_queries` / `get_alter_columns_queries` return `[]` for it,
        // `_pipes.py:3509` / `3626`), so its columns are not read again. Otherwise the table is
        // read once, and again only after a column was added.
        let mut table_cols_types = if is_static {
            state.cols_types.clone()
        } else {
            self.get_table_cols_types(target, pipe_schema.as_deref())
                .await
        };
        let add_cols_queries = self.add_columns_queries_for(sp, new_cols, &table_cols_types);

        if !add_cols_queries.is_empty() {
            let _ = self.exec_queries(&add_cols_queries, false, true).await;
            table_cols_types = self
                .get_table_cols_types(target, pipe_schema.as_deref())
                .await;
            state = Box::pin(self.pipe_state(sp)).await;
        }
        // PostgreSQL can store integer, floating and decimal SQL expressions in an existing
        // unbounded NUMERIC column. A CASE expression may promote NUMERIC to DOUBLE PRECISION;
        // that does not require rewriting the destination as TEXT (and Timescale cannot do
        // that while chunks are compressed). Keep the actual staged types for comparisons.
        let migration_cols = new_cols
            .iter()
            .map(|(col, dtype)| {
                let compatible = table_cols_types.get(col).filter(|stored| {
                    flavor.driver_family() == DriverFamily::Postgres
                        && matches!(
                            stored.trim().to_ascii_uppercase().as_str(),
                            "NUMERIC" | "DECIMAL"
                        )
                        && is_dtype_numeric(dtype)
                });
                let dtype = compatible
                    .map(|stored| get_pd_type_from_db_type(stored, true))
                    .unwrap_or_else(|| dtype.clone());
                (col.clone(), dtype)
            })
            .collect();
        let input = sync::AlterColumnsInput {
            numeric_cols: new_cols
                .iter()
                .filter(|(_, t)| t.starts_with("numeric"))
                .map(|(c, _)| c.clone())
                .collect(),
            df_cols_types: migration_cols,
            pipe_dtypes: state.dtypes.clone(),
            explicit_dtypes: state.explicit_dtypes.clone(),
            new_special_cols: IndexMap::new(),
            keep_stored: self.numeric_floats(sp, &table_cols_types),
            db_cols_types: table_cols_types,
            session_id: meerschaum_core::users::generate_password(3)
                .unwrap_or_else(|_| "000".into()),
        };
        let (altered, new_dtypes) = Box::pin(self.execute_alter_columns(sp, &input)).await?;
        let mut updated = pipe.clone();
        let new_dtypes_set = new_dtypes.is_some() || !add_cols_queries.is_empty();
        if let Some(explicit) = new_dtypes {
            updated.set_dtypes(
                explicit
                    .into_iter()
                    .map(|(k, v)| (k, Value::Str(v)))
                    .collect(),
            );
            if !updated.temporary {
                let _ = self.edit_pipe(&updated, false).await;
            }
        }
        let sp = match self.sql_pipe(&updated) {
            Ok(sp) => sp,
            Err(e) => return Err(e.to_string()),
        };
        // The table is read again only after it was altered; new explicit dtypes only change
        // how its columns are typed.
        let state = if altered {
            Box::pin(self.pipe_state(&sp)).await
        } else {
            data::PipeState {
                exists: state.exists,
                dtypes: data::pipe_dtypes(&sp, &state.cols_types, true),
                explicit_dtypes: data::pipe_dtypes(&sp, &state.cols_types, false),
                cols_types: state.cols_types,
            }
        };
        if let Some(o) = observer.filter(|_| altered || new_dtypes_set) {
            o.pipe_dtypes(&self.dtypes_ctx(&sp, &state));
        }
        Ok((sp, state))
    }
}
