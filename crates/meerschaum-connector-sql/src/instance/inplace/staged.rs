//! The staged table of an in-place sync: its column types, and how they meet the declared ones.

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
use super::session_execute;

impl SqlConnector {
    /// Drop the staged tables in the sync's own transaction (`true`), so they cost no commit of
    /// their own, or leave them to the clean-up after it (`false`): where DDL would commit the
    /// transaction. An error may have aborted the transaction, which must not be committed.
    pub(super) async fn drop_staged(
        &self,
        tx: &mut Option<SqlTransaction>,
        tables: &[String],
    ) -> Result<bool, String> {
        let names: Vec<String> = tables
            .iter()
            .map(|table| sql_item_name(table, self.flavor, self.internal_schema()))
            .collect();
        let queries = match self.flavor.driver_family() {
            DriverFamily::Postgres if !names.is_empty() => {
                vec![format!("DROP TABLE IF EXISTS {}", names.join(", "))]
            }
            DriverFamily::Sqlite => names
                .iter()
                .map(|name| format!("DROP TABLE IF EXISTS {name}"))
                .collect(),
            _ => return Ok(false),
        };
        for query in &queries {
            self.log(query);
            session_execute(self, tx, query, self.flavor).await?;
        }
        Ok(true)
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
