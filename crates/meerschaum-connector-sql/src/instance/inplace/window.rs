//! Replacement windows and backtrack bounds from the staged datetime axis.

use super::super::data::{DataQueryOptions, PipeState, subtract_interval};
use super::super::values::{kernel_datetime, sync_time_from_sql};
use super::super::{SqlConnector, frame_docs};
use super::matching::{Columns, StagedColumns, upsert_comparable_value};
use crate::dateadd::{DateArg, Number, dateadd_for_execution as dateadd_str};
use crate::driver::{SqlTransaction, SqlValue};
use crate::flavor::{DriverFamily, Flavor};
use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;
use crate::queries::metadef::Bound;
use meerschaum_connector::{DataQuery, DateBound};
use meerschaum_core::Map;

pub(super) struct SyncWindow<'a> {
    pub(super) begin: &'a Bound,
    pub(super) end: &'a Bound,
    pub(super) check_existing: bool,
    pub(super) params: Option<&'a Map>,
}

pub(super) struct Backtrack<'a> {
    pub(super) staged: StagedColumns<'a>,
    pub(super) staged_name: &'a str,
    pub(super) dt_col: Option<&'a str>,
    pub(super) dt_col_name: Option<&'a str>,
    pub(super) dt_db_type: Option<&'a str>,
    pub(super) upsert: bool,
    pub(super) observed: bool,
}

fn explicit_bound(bound: &Bound) -> Option<DateBound> {
    match bound {
        Bound::DateTime(d) => Some(DateBound::Datetime(kernel_datetime(d))),
        Bound::Int(i) => Some(DateBound::Int(*i)),
        Bound::Default | Bound::None | Bound::Str(_) => None,
    }
}

impl SyncWindow<'_> {
    pub(super) async fn replacement(
        &self,
        conn: &SqlConnector,
        sp: &SqlPipe,
        state: &PipeState,
    ) -> Result<(Option<DateBound>, Option<DateBound>), String> {
        let window_begin = match self.begin {
            // As `build_data_query` resolves the default `begin`.
            Bound::Default => match conn.sync_time(sp, state, None, true).await {
                Some(b) => match sp.backtrack_interval(self.check_existing) {
                    Ok(bt) => conn
                        .parse_date_bound(sp, &state.dtypes, Some(subtract_interval(b, bt)))
                        .ok()
                        .flatten(),
                    Err(e) => return Err(e.to_string()),
                },
                None => None,
            },
            bound => explicit_bound(bound),
        };
        Ok((window_begin, explicit_bound(self.end)))
    }
}

impl SqlConnector {
    pub(super) async fn backtrack_definition(
        &self,
        tx: Option<&mut SqlTransaction>,
        sp: &SqlPipe,
        state: &PipeState,
        window: SyncWindow<'_>,
        source: Backtrack<'_>,
    ) -> Result<Option<String>, String> {
        let SyncWindow {
            begin,
            end,
            check_existing,
            params,
        } = window;
        let Backtrack {
            staged,
            staged_name,
            dt_col,
            dt_col_name,
            dt_db_type,
            upsert,
            observed,
        } = source;
        let flavor = self.flavor;
        let q = |c: &str| sql_item_name(c, flavor, None);
        let target_cols_types = &state.cols_types;
        let new_cols_types = staged.converted;
        let get_col_typ = |col: &str, types: &Columns| staged.column_type(col, types);
        let prune_upsert_history = check_existing
            && upsert
            && observed
            && !sp.null_indices()
            && flavor.driver_family() == DriverFamily::Postgres
            && dt_col.is_some_and(|column| {
                new_cols_types.contains_key(column)
                    && target_cols_types.get(column).is_some_and(|typ| {
                        let typ = typ.to_ascii_uppercase();
                        typ.starts_with("TIMESTAMP")
                            || matches!(typ.as_str(), "DATE" | "SMALLINT" | "INTEGER" | "BIGINT")
                    })
            });
        let mut begin_bound = explicit_bound(begin);
        let mut end_bound = explicit_bound(end);
        if let (Some(dt_name), true) = (dt_col_name, !upsert || prune_upsert_history) {
            let da = |agg: &str| {
                if prune_upsert_history {
                    let column = dt_col.expect("a bounded datetime column");
                    let value = upsert_comparable_value(
                        dt_name,
                        &get_col_typ(column, new_cols_types),
                        &get_col_typ(column, target_cols_types),
                        flavor,
                    );
                    return Ok(format!("{agg}({value})"));
                }
                dateadd_str(
                    Some(flavor),
                    Some("day"),
                    Number::Int(0),
                    &DateArg::Str(format!("{agg}({dt_name})")),
                    dt_db_type,
                )
            };
            let (min_da, max_da) = match (da("MIN"), da("MAX")) {
                (Ok(a), Ok(b)) => (a, b),
                (Err(e), _) | (_, Err(e)) => {
                    return Err(format!(
                        "Could not determine in-place datetime bounds:\n{e}"
                    ));
                }
            };
            let bounds_query = format!(
                "SELECT\n    {min_da} AS {},\n    {max_da} AS {}\nFROM {}\nWHERE {dt_name} IS NOT NULL",
                q("min_dt"),
                q("max_dt"),
                staged_name
            );
            self.log(&bounds_query);
            let df = match tx {
                Some(t) => t.read_frame(&bounds_query).await,
                None => return Err("Could not determine in-place datetime bounds.".to_string()),
            };
            let df = match df {
                Ok(df) => df,
                Err(e) => {
                    return Err(format!(
                        "Could not determine in-place datetime bounds:\nFailed to execute queries.\n{e}"
                    ));
                }
            };
            let doc = frame_docs(&df).into_iter().next().unwrap_or_default();
            let to_bound = |k: &str| {
                doc.get(k).and_then(|v| {
                    let sv = match v {
                        meerschaum_kernel::Value::Datetime(dt) => {
                            return Some(DateBound::Datetime(dt.clone()));
                        }
                        meerschaum_kernel::Value::Int(i) => SqlValue::Int(*i),
                        meerschaum_kernel::Value::Str(s) => SqlValue::Text(s.clone()),
                        meerschaum_kernel::Value::Date(d) => SqlValue::Date(*d),
                        meerschaum_kernel::Value::Float(f) => SqlValue::Float(*f),
                        _ => return None,
                    };
                    sync_time_from_sql(&sv)
                })
            };
            begin_bound = to_bound("min_dt");
            end_bound = to_bound("max_dt");
        }

        // MSSQL cannot add minutes to a `DATE` (`DATEADD(minute, 1, CAST(... AS DATE))` fails):
        // a date-only datetime column takes the next day as its exclusive end instead.
        let date_only_dt = flavor == Flavor::Mssql
            && dt_col
                .and_then(|c| state.cols_types.get(c))
                .is_some_and(|t| t.eq_ignore_ascii_case("date"));
        if date_only_dt && let Some(DateBound::Datetime(d)) = end_bound.as_mut() {
            d.utc += chrono::TimeDelta::days(1);
        }
        let backtrack_def = if !upsert || prune_upsert_history {
            let backtrack_query = DataQuery {
                begin: begin_bound,
                end: end_bound,
                params: if prune_upsert_history {
                    None
                } else {
                    params.cloned()
                },
                ..Default::default()
            };
            match self
                .build_data_query(
                    sp,
                    state,
                    &backtrack_query,
                    &DataQueryOptions {
                        end_add_minutes: if date_only_dt { 0 } else { 1 },
                        no_order: true,
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(q) => Some(q),
                Err(e) => return Err(e.to_string()),
            }
        } else {
            None
        };
        Ok(backtrack_def)
    }
}
