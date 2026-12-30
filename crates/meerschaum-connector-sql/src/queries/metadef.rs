//! The SQL fetch metadefinition: `get_pipe_query` and `get_pipe_metadef`
//! (`meerschaum/connectors/sql/_fetch.py:88-410`).

use chrono::{DateTime, TimeDelta, Utc};
use indexmap::IndexMap;

use crate::dateadd::{DateArg, Number, dateadd_str};
use crate::dtypes::{get_db_type_from_pd_type, precision_unit_alias, precision_unit_scalar};
use crate::error::Result;
use crate::flavor::Flavor;
use crate::ident::sql_item_name;
use crate::pipe::{ChunkInterval, SqlPipe, total_seconds};
use crate::queries::cte::{
    ColsToSelect, format_cte_subquery, mentions_table, replace_tables, wrap_query_with_cte,
};
use crate::where_clause::build_where;
use meerschaum_core::Value;
use meerschaum_core::pyfmt::{PyDateTime, dedent, py_strip};

/// `get_pipe_query(pipe)`: the first of `fetch.definition`, `definition`, `query`, `sql`,
/// dedented and stripped. `{{ Pipe(...) }}` substitution happens before this (core templating).
pub fn get_pipe_query(pipe: &SqlPipe) -> Option<String> {
    let truthy_str =
        |v: Option<&Value>| -> Option<String> { v.filter(|v| v.truthy()).map(Value::py_str) };
    let definition = truthy_str(pipe.param("fetch").and_then(|f| f.get("definition")))
        .or_else(|| truthy_str(pipe.param("definition")))
        .or_else(|| truthy_str(pipe.param("query")))
        .or_else(|| truthy_str(pipe.param("sql")))?;
    Some(dedent(py_strip(&definition)))
}

/// A `begin`/`end` bound for the metadefinition.
#[derive(Debug, Clone, PartialEq)]
pub enum Bound {
    /// `''`: use the sync time minus the backtrack interval (the `begin` default).
    Default,
    /// `None`: unbounded.
    None,
    /// A `datetime`.
    DateTime(PyDateTime),
    /// An integer-axis value.
    Int(i64),
    /// A raw string (`'now'` or a timestamp / SQL expression).
    Str(String),
}

impl Bound {
    fn is_unset(&self) -> bool {
        matches!(self, Bound::Default | Bound::None)
    }

    fn to_date_arg(&self) -> DateArg {
        match self {
            Bound::Default | Bound::None => DateArg::None,
            Bound::DateTime(d) => DateArg::DateTime(*d),
            Bound::Int(i) => DateArg::Int(*i),
            Bound::Str(s) => DateArg::Str(s.clone()),
        }
    }

    fn ge(&self, other: &Bound) -> Option<bool> {
        match (self, other) {
            (Bound::Int(a), Bound::Int(b)) => Some(a >= b),
            (Bound::DateTime(a), Bound::DateTime(b)) => Some(match (a, b) {
                (PyDateTime::Aware(x), PyDateTime::Aware(y)) => x >= y,
                _ => a.naive_local() >= b.naive_local(),
            }),
            (Bound::Str(a), Bound::Str(b)) => Some(a >= b),
            _ => None,
        }
    }
}

/// The parent pipe's attributes used for predicate pushdown (`pipe.parent`).
#[derive(Debug, Clone, PartialEq)]
pub struct ParentSpec {
    /// `parent.target`.
    pub target: String,
    /// `parent.instance_connector.get_pipe_schema(parent)` (`None` for non-SQL instances).
    pub schema: Option<String>,
    /// `parent.columns.get('datetime')`.
    pub dt_col: Option<String>,
    /// `parent.dtypes.get(dt_col, 'datetime')`.
    pub dt_typ: Option<String>,
    /// `parent.precision['unit']`.
    pub precision_unit: String,
}

/// Arguments of `get_pipe_metadef(pipe, params, begin, end, check_existing)`.
#[derive(Debug, Clone)]
pub struct MetadefArgs<'a> {
    /// The pipe (its definition comes from [`get_pipe_query`]).
    pub pipe: &'a SqlPipe,
    /// `params`.
    pub params: Option<&'a IndexMap<String, Value>>,
    /// `begin` (default [`Bound::Default`]).
    pub begin: Bound,
    /// `end` (default [`Bound::None`]).
    pub end: Bound,
    /// `check_existing`.
    pub check_existing: bool,
    /// `pipe.get_sync_time()`, used when `begin` is [`Bound::Default`].
    pub sync_time: Bound,
    /// Declared parents, in definition order.
    pub parents: &'a [ParentSpec],
}

impl<'a> MetadefArgs<'a> {
    /// Python's defaults: `begin=''`, `end=None`, `check_existing=True`, no sync time, no parent.
    pub fn new(pipe: &'a SqlPipe) -> Self {
        MetadefArgs {
            pipe,
            params: None,
            begin: Bound::Default,
            end: Bound::None,
            check_existing: true,
            sync_time: Bound::None,
            parents: &[],
        }
    }
}

/// `get_current_timestamp(unit, _now=dt, as_int=True)`: a datetime as an integer epoch.
///
/// PARITY: for nanosecond precision Python ignores a `datetime` `_now` and returns
/// `time.time_ns()` (`utils/dtypes/__init__.py:1226`); reproduced here.
pub fn datetime_to_epoch_int(dt: &PyDateTime, precision_unit: &str) -> i64 {
    let unit = precision_unit_alias(precision_unit)
        .map(str::to_string)
        .unwrap_or_else(|| precision_unit.to_string());
    if unit == "nanosecond" {
        return Utc::now().timestamp_nanos_opt().unwrap_or(0);
    }
    let Some(scalar) = precision_unit_scalar(&unit) else {
        return 0;
    };
    let delta_us: i64 = match unit.as_str() {
        "microsecond" => 1,
        "millisecond" => 1_000,
        "second" => 1_000_000,
        "minute" => 60_000_000,
        "hour" => 3_600_000_000,
        "day" => 86_400_000_000,
        _ => 1,
    };
    // `round_time(dt, delta, 'down')` on wall-clock time, then `coerce_timezone` (naive = UTC).
    let local = dt.naive_local();
    let min = chrono::NaiveDate::from_ymd_opt(1, 1, 1)
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .expect("valid");
    let total_us = (local - min).num_microseconds().unwrap_or(0);
    let rounded_us = total_us.div_euclid(delta_us) * delta_us;
    let rounded_local = local + TimeDelta::microseconds(rounded_us - total_us);
    let utc: DateTime<Utc> = match dt {
        PyDateTime::Naive(_) => rounded_local.and_utc(),
        PyDateTime::Aware(a) => rounded_local
            .and_local_timezone(*a.offset())
            .single()
            .expect("fixed offset")
            .with_timezone(&Utc),
    };
    let epoch_us = utc.timestamp_micros();
    let ts = epoch_us as f64 / 1e6;
    (ts * scalar.as_f64()) as i64
}

fn bound_to_int(b: &Bound, unit: &str) -> Bound {
    match b {
        Bound::DateTime(dt) => Bound::Int(datetime_to_epoch_int(dt, unit)),
        other => other.clone(),
    }
}

/// The text SQLAlchemy (and so v4 and v5's own inserts) stores a SQLite datetime as:
/// `YYYY-MM-DD HH:MM:SS.ffffff` (a `T` separator is accepted).
pub(crate) const SQLITE_CANONICAL_DATETIME_GLOB: &str = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][ T][0-9][0-9]:[0-9][0-9]:[0-9][0-9].[0-9][0-9][0-9][0-9][0-9][0-9]";

/// [`SQLITE_CANONICAL_DATETIME_GLOB`] with only the space separator: the exact form stored.
pub(crate) const SQLITE_STORED_DATETIME_GLOB: &str = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9].[0-9][0-9][0-9][0-9][0-9][0-9]";

/// A SQLite expression for a datetime value in its canonical text form
/// (`YYYY-MM-DD HH:MM:SS.ffffff`, what `to_sql` writes): canonical text is kept (a `T`
/// separator becomes a space), other date / datetime text (`'2024-01-03'` from `date()`,
/// `'2024-01-03 10:00:00'` from `datetime()`, ISO text with an offset, which becomes UTC) is
/// rewritten through `strftime` (millisecond precision), and anything else (numbers, text that
/// is not a date) is left as it is. Canonical text compares chronologically as text, also with
/// the `datetime(...)` bounds the query builders render.
pub(crate) fn sqlite_canonical_datetime(col: &str) -> String {
    format!(
        "(CASE WHEN typeof({col}) != 'text' THEN {col} \
         WHEN {col} GLOB '{SQLITE_CANONICAL_DATETIME_GLOB}' THEN substr({col}, 1, 10) || ' ' || substr({col}, 12) \
         ELSE COALESCE(strftime('%Y-%m-%d %H:%M:%f', {col}) || '000', {col}) END)"
    )
}

/// `col {op} bound` for a SQLite datetime column holding text in any ISO-like form: a coarse
/// date-prefix range (index-friendly, a superset whatever the form or offset) and the exact
/// comparison of the canonical form.
fn sqlite_datetime_bound(col: &str, op: &str, bound: &str) -> String {
    let coarse = if op == ">=" {
        format!("date({bound}, '-1 day')")
    } else {
        format!("date({bound}, '+2 day')")
    };
    format!(
        "\n    {col}\n    {op}\n    {coarse}\n    AND {}\n    {op}\n    {bound}\n",
        sqlite_canonical_datetime(col)
    )
}

/// `get_pipe_metadef(...)`: the fetch query wrapping the pipe's definition in
/// `WITH "definition" AS (...)` with begin/end/backtrack bounds and `params`.
///
/// Returns `Ok(None)` when the pipe has no definition (Python raises `ValueError`).
pub fn get_pipe_metadef(flavor: Flavor, args: &MetadefArgs<'_>) -> Result<Option<String>> {
    metadef_impl(flavor, args, false, false)
}

/// Runtime query variant for driver-specific, semantically equivalent expressions.
pub(crate) fn get_pipe_metadef_for_execution(
    flavor: Flavor,
    args: &MetadefArgs<'_>,
) -> Result<Option<String>> {
    metadef_impl(flavor, args, true, false)
}

/// The query a sync runs ([`get_pipe_metadef_for_execution`] plus the sync corrections, which
/// `SQLConnector.get_pipe_metadef()` does not show): SQLite / GeoPackage compare the datetime
/// column in its canonical text form ([`sqlite_canonical_datetime`]), and `params` on the
/// pipe's declared text / index columns match null-like strings as text.
pub(crate) fn get_pipe_metadef_for_sync(
    flavor: Flavor,
    args: &MetadefArgs<'_>,
) -> Result<Option<String>> {
    metadef_impl(flavor, args, true, true)
}

fn metadef_impl(
    flavor: Flavor,
    args: &MetadefArgs<'_>,
    execution: bool,
    sync: bool,
) -> Result<Option<String>> {
    let dateadd_str = if execution {
        crate::dateadd::dateadd_for_execution
    } else {
        dateadd_str
    };
    let pipe = args.pipe;
    let Some(mut definition) = get_pipe_query(pipe) else {
        return Ok(None);
    };
    // PARITY 531-PARENT-PUSHDOWN: v4 bounds a definition whose parent keeps its table on the
    // parent's column, which the definition may have renamed.
    let keeps_table = |parent: &ParentSpec| {
        pipe.column("datetime").is_some()
            && mentions_table(&definition, flavor, &parent.target)
            && replace_parent(&definition, parent, flavor, "definition").is_none()
    };
    let parent = match args.parents {
        [only] if !keeps_table(only) => Some(only),
        _ => None,
    };
    let parent_dt_col = parent.and_then(|p| p.dt_col.clone());
    let parent_dt_typ = parent_dt_col.as_ref().map(|_| {
        parent
            .and_then(|p| p.dt_typ.clone())
            .unwrap_or_else(|| "datetime".to_string())
    });
    let mut dt_col = parent_dt_col.clone().or_else(|| pipe.column("datetime"));
    let dt_typ = parent_dt_typ.clone().unwrap_or_else(|| {
        dt_col
            .as_ref()
            .and_then(|c| pipe.dtype(c))
            .unwrap_or_else(|| "datetime".to_string())
    });
    let db_dt_typ = if dt_typ.is_empty() {
        None
    } else {
        Some(get_db_type_from_pd_type(&dt_typ, Some(flavor)))
    };
    let precision_unit = if parent_dt_typ.is_some() {
        parent.map(|p| p.precision_unit.clone()).unwrap_or_default()
    } else {
        pipe.precision_unit()?.name().to_string()
    };
    let is_guess = dt_col.is_none();
    if is_guess {
        dt_col = pipe.guess_datetime();
    }
    let dt_name = dt_col.as_deref().map(|c| sql_item_name(c, flavor, None));

    let mut begin = args.begin.clone();
    let mut end = args.end.clone();
    if (!begin.is_unset() || end != Bound::None) && is_guess {
        if dt_col.is_none() {
            tracing::warn!("Unable to determine a datetime column. Ignoring begin and end...");
            begin = Bound::Default;
            end = Bound::None;
        } else {
            tracing::warn!(
                "A datetime wasn't specified. Using column \"{}\" for datetime bounds...",
                dt_col.clone().unwrap_or_default()
            );
        }
    }

    let apply_backtrack = begin == Bound::Default && args.check_existing;
    let backtrack_interval = pipe.backtrack_interval(args.check_existing)?;
    let mut btm: i64 = match backtrack_interval {
        ChunkInterval::Delta(d) => (total_seconds(d) / 60.0) as i64,
        ChunkInterval::Int(i) => i,
    };
    if begin == Bound::Default {
        begin = args.sync_time.clone();
    }

    let is_int_typ = dt_typ.to_lowercase().contains("int");
    if is_int_typ {
        begin = bound_to_int(&begin, &precision_unit);
        end = bound_to_int(&end, &precision_unit);
        if let ChunkInterval::Delta(d) = backtrack_interval {
            let true_unit = precision_unit_alias(&precision_unit)
                .map(str::to_string)
                .unwrap_or_else(|| precision_unit.clone());
            if let Some(scalar) = precision_unit_scalar(&true_unit) {
                btm = (total_seconds(d) * scalar.as_f64()) as i64;
            }
        }
    }

    if !begin.is_unset() && end != Bound::None && begin.ge(&end) == Some(true) {
        begin = Bound::None;
    }

    let mut begin_da: Option<String> = None;
    let mut end_da: Option<String> = None;
    if dt_name.is_some() {
        if !begin.is_unset() {
            let datepart = if matches!(begin, Bound::Int(_)) {
                None
            } else {
                Some("minute")
            };
            let number = if apply_backtrack { -btm } else { 0 };
            begin_da = Some(dateadd_str(
                Some(flavor),
                datepart,
                Number::Int(number),
                &begin.to_date_arg(),
                db_dt_typ.as_deref(),
            )?);
        }
        if end != Bound::None {
            let datepart = if matches!(end, Bound::Int(_)) {
                None
            } else {
                Some("minute")
            };
            end_da = Some(dateadd_str(
                Some(flavor),
                datepart,
                Number::Int(0),
                &end.to_date_arg(),
                db_dt_typ.as_deref(),
            )?);
        }
    }

    let definition_name = sql_item_name("definition", flavor, None);
    let mut pushdowns = Vec::new();
    let mut unbounded_parent = false;
    for parent in args.parents {
        if begin.is_unset() && end == Bound::None {
            break;
        }
        let Some(parent_dt_col) = parent.dt_col.as_deref() else {
            continue;
        };
        let parent_dt_typ = parent.dt_typ.as_deref().unwrap_or("datetime");
        let name = if pushdowns.is_empty() {
            "_mrsm_pushdown".to_string()
        } else {
            format!("_mrsm_{}_pushdown", pushdowns.len() + 1)
        };
        let Some(body) = replace_parent(&definition, parent, flavor, &name) else {
            unbounded_parent |= mentions_table(&definition, flavor, &parent.target);
            continue;
        };
        definition = body;
        let parent_dt_name = sql_item_name(parent_dt_col, flavor, None);
        let parent_db_dt_typ = get_db_type_from_pd_type(parent_dt_typ, Some(flavor));
        let (mut p_begin, mut p_end, mut p_btm) = (begin.clone(), end.clone(), btm);
        let parent_is_int = parent_dt_typ.to_lowercase().contains("int");
        if parent_is_int || is_int_typ {
            let p_precision_unit = &parent.precision_unit;
            let scalar_for = |unit: &str| {
                precision_unit_scalar(precision_unit_alias(unit).unwrap_or(unit))
                    .map(|s| s.as_f64())
                    .unwrap_or(1.0)
            };
            let to_dt = |b: &Bound| -> Option<PyDateTime> {
                match b {
                    Bound::DateTime(d) => Some(*d),
                    Bound::Int(i) => {
                        let secs = *i as f64 / scalar_for(&precision_unit);
                        let us = (secs * 1e6).round() as i64;
                        DateTime::<Utc>::from_timestamp_micros(us).map(PyDateTime::utc)
                    }
                    _ => None,
                }
            };
            let convert = |b: &Bound| match to_dt(b) {
                Some(d) if parent_is_int => Bound::Int(datetime_to_epoch_int(&d, p_precision_unit)),
                Some(d) => Bound::DateTime(d),
                None => b.clone(),
            };
            p_begin = convert(&begin);
            p_end = convert(&end);
            if let ChunkInterval::Delta(d) = backtrack_interval {
                p_btm = if parent_is_int {
                    (total_seconds(d) * scalar_for(p_precision_unit)) as i64
                } else {
                    (total_seconds(d) / 60.0) as i64
                };
            }
        }

        // PARITY: Python always passes `datepart='minute'` here, even for integer bounds.
        let parent_begin_da = if p_begin.is_unset() {
            None
        } else {
            Some(dateadd_str(
                Some(flavor),
                Some("minute"),
                Number::Int(if apply_backtrack { -p_btm } else { 0 }),
                &p_begin.to_date_arg(),
                Some(&parent_db_dt_typ),
            )?)
        };
        let parent_end_da = if p_end == Bound::None {
            None
        } else {
            Some(dateadd_str(
                Some(flavor),
                Some("minute"),
                Number::Int(0),
                &p_end.to_date_arg(),
                Some(&parent_db_dt_typ),
            )?)
        };

        let parent_item_name_full = sql_item_name(&parent.target, flavor, parent.schema.as_deref());
        let mut pushdown_where = String::new();
        let parent_text_datetimes =
            sync && matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) && !parent_is_int;
        if let Some(b) = &parent_begin_da {
            if parent_text_datetimes {
                pushdown_where.push_str(&sqlite_datetime_bound(&parent_dt_name, ">=", b));
            } else {
                pushdown_where.push_str(&format!("\n    {parent_dt_name} >= {b}"));
            }
        }
        if parent_begin_da.is_some() && parent_end_da.is_some() {
            pushdown_where.push_str("\n    AND");
        }
        if let Some(e) = &parent_end_da {
            if parent_text_datetimes {
                pushdown_where.push_str(&sqlite_datetime_bound(&parent_dt_name, "<", e));
            } else {
                pushdown_where.push_str(&format!("\n    {parent_dt_name} < {e}"));
            }
        }
        let pushdown_query =
            format!("SELECT *\nFROM {parent_item_name_full}\nWHERE {pushdown_where}");
        pushdowns.push((name, pushdown_query));
    }
    // The rows of a parent that keeps its table still need the bounds.
    let handled_bounding = !pushdowns.is_empty() && !unbounded_parent;
    for (name, query) in pushdowns.into_iter().rev() {
        definition = wrap_query_with_cte(&query, &definition, flavor, &name)?;
    }

    // The experimental `join_fetch` path (`_join_fetch_query`) is not ported: the setting
    // `system.experimental.join_fetch` is ignored (`PARITY.md` W16P1-005; `mrsm doctor` flags it).
    let mut meta_def = format_cte_subquery(
        &definition,
        flavor,
        "definition",
        &ColsToSelect::Raw("*".to_string()),
    )?;

    let lower = meta_def.to_lowercase();
    // `meta_def.lower()[meta_def.lower().rfind('definition'):]` (`-1` slices the last char).
    let tail_start = lower
        .rfind("definition")
        .or_else(|| lower.char_indices().last().map(|(i, _)| i))
        .unwrap_or(0);
    let mut has_where = lower[tail_start..].contains("where");
    // SQLite compares datetimes as text, so a definition's `date(ts)` ('2024-01-03') is
    // "before" the bound '2024-01-03 00:00:00'. In a sync the datetime column is compared in its
    // canonical form ([`sqlite_canonical_datetime`]), behind a coarse date-prefix range that
    // keeps any index on the column usable.
    let sqlite_text_datetimes =
        sync && matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) && !is_int_typ;
    if dt_name.is_some() && (begin_da.is_some() || end_da.is_some()) && !handled_bounding {
        let definition_dt_name =
            format!("{definition_name}.{}", dt_name.clone().unwrap_or_default());
        meta_def.push('\n');
        meta_def.push_str(if has_where { "AND" } else { "WHERE" });
        meta_def.push(' ');
        has_where = true;
        if let Some(b) = &begin_da {
            if sqlite_text_datetimes {
                meta_def.push_str(&sqlite_datetime_bound(&definition_dt_name, ">=", b));
            } else {
                meta_def.push_str(&format!("\n    {definition_dt_name}\n    >=\n    {b}\n"));
            }
        }
        if begin_da.is_some() && end_da.is_some() {
            meta_def.push_str("    AND");
        }
        if let Some(e) = &end_da {
            if sqlite_text_datetimes {
                meta_def.push_str(&sqlite_datetime_bound(&definition_dt_name, "<", e));
            } else {
                meta_def.push_str(&format!("\n    {definition_dt_name}\n    <\n    {e}\n"));
            }
        }
    }

    if let Some(params) = args.params {
        // In a sync, the pipe's declared text / index columns match null-like strings as text.
        let params_where = if sync {
            let explicit = crate::pipe::str_map(&pipe.dtypes());
            let index: Vec<String> = crate::pipe::str_map(&pipe.columns())
                .into_values()
                .collect();
            let literal = meerschaum_core::dtypes::null_marker_text_columns(
                explicit.iter(),
                index.iter(),
                |c| explicit.get(c).cloned(),
            );
            crate::where_clause::build_where_literal(
                params,
                flavor,
                false,
                Default::default(),
                &literal,
            )
        } else {
            build_where(params, flavor, false)
        };
        meta_def.push_str("\n    ");
        meta_def.push_str(if has_where { "AND" } else { "WHERE" });
        meta_def.push_str("    ");
        meta_def.push_str(&params_where);
    }

    Ok(Some(
        meerschaum_core::pyfmt::py_rstrip(&meta_def).to_string(),
    ))
}

/// Rewrite references before inserting any CTEs, so a second parent cannot rewrite
/// the source table of an earlier one. `None`: no pushdown.
fn replace_parent(
    definition: &str,
    parent: &ParentSpec,
    flavor: Flavor,
    name: &str,
) -> Option<String> {
    let plain = |name: &str| {
        name.chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | ' ' | '-' | '.' | ':'))
            && !name.contains("--")
    };
    if !plain(&parent.target) || !parent.schema.as_deref().is_none_or(plain) {
        return None;
    }
    // Whether `\'` ends a string on MySQL depends on the server's `sql_mode`.
    if flavor.no_cte() && definition.contains('\\') {
        return None;
    }
    let target = parent.target.as_str();
    let quoted = sql_item_name(target, flavor, None);
    let full = sql_item_name(target, flavor, parent.schema.as_deref());
    let cte = sql_item_name(name, flavor, None);
    let bare = match parent.schema.as_deref() {
        Some(schema) => format!("{schema}.{target}"),
        None => target.to_string(),
    };
    let names = [full.as_str(), bare.as_str(), quoted.as_str(), target];
    replace_tables(definition, flavor, &names, &cte, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replaced(definition: &str, target: &str, flavor: Flavor) -> Option<String> {
        let parent = ParentSpec {
            target: target.into(),
            schema: None,
            dt_col: None,
            dt_typ: None,
            precision_unit: "second".into(),
        };
        replace_parent(definition, &parent, flavor, "cte")
    }

    #[test]
    fn a_parent_is_replaced_only_as_a_whole_name() {
        let duck = |definition| replaced(definition, "readings", Flavor::Duckdb);
        assert_eq!(
            duck("SELECT readings.x, 'FROM readings' FROM readings JOIN readings_2 USING (x)")
                .as_deref(),
            Some("SELECT \"cte\".x, 'FROM readings' FROM \"cte\" JOIN readings_2 USING (x)")
        );
        assert_eq!(
            duck(
                "SELECT [readings.x, 1], '$.a', '$.b' FROM other o, readings, readings r \
                 ORDER BY 1, readings.x"
            )
            .as_deref(),
            Some(
                "SELECT [\"cte\".x, 1], '$.a', '$.b' FROM other o, \"cte\", \"cte\" r \
                 ORDER BY 1, \"cte\".x"
            )
        );
        // `FROM` in an argument or a comparison is not followed by a table.
        assert_eq!(
            duck(
                "SELECT EXTRACT(HOUR FROM readings.ts), trim (BOTH ' ' FROM readings.x), \
                 readings.x IS DISTINCT FROM readings.y, \
                 EXTRACT(DAY FROM (SELECT max(ts) FROM readings)) FROM readings"
            )
            .as_deref(),
            Some(
                "SELECT EXTRACT(HOUR FROM \"cte\".ts), trim (BOTH ' ' FROM \"cte\".x), \
                 \"cte\".x IS DISTINCT FROM \"cte\".y, \
                 EXTRACT(DAY FROM (SELECT max(ts) FROM \"cte\")) FROM \"cte\""
            )
        );
        for definition in [
            "SELECT $$\"$$, 1 AS \"a FROM readings \"",
            "SELECT 1 FROM readings_2",
            "SELECT 1 -- FROM readings",
            // Each of these could be read in two ways.
            "SELECT 1 /* a /* b */ c */ FROM readings",
            "SELECT 1 -- a\r FROM readings\n FROM readings",
            "SELECT 1 FROM readings'a'",
            // The name also stands for something the replacement would leave behind.
            "SELECT 1 FROM readings UNION ALL SELECT 1 FROM Readings",
            "SELECT 1 FROM readings UNION ALL SELECT 1 FROM main.\"readings\"",
            "SELECT readings.x FROM readings AS readings",
            "SELECT E'\\'', ' \" ', \"a FROM readings\"\" b \"",
        ] {
            assert_eq!(duck(definition), None, "{definition}");
        }
        for (definition, flavor) in [
            ("SELECT [a]]b] FROM readings", Flavor::Mssql),
            ("SELECT '\\' FROM readings", Flavor::Mysql),
            ("SELECT 1 # FROM readings", Flavor::Mariadb),
        ] {
            assert_eq!(replaced(definition, "readings", flavor), None);
        }
    }

    #[test]
    fn a_parent_whose_name_is_sql_is_not_replaced() {
        for target in ["--", "/*", "'", "\"", "a--b", "a\nb", "a;b", "$$"] {
            let definition = format!("SELECT 1 FROM {target} FROM \"{target}\"");
            assert_eq!(
                replaced(&definition, target, Flavor::Sqlite),
                None,
                "{target:?}"
            );
        }
    }
}
