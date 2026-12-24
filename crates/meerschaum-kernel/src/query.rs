//! `query_df` (`meerschaum/utils/dataframe.py`): filter a frame with the `params` grammar and
//! `begin` / `end` bounds.
//!
//! `params` grammar (the same as `build_where` for SQL): a single value, a list (`IN`), a `_`
//! prefix for negation (`NOT IN`), mixed lists, `None` / `'None'` (and other null-like strings)
//! for nulls, and `'_None'`. Any negation switches the whole query to string comparison
//! (`coerce_types`), as v4 does.
//!
//! On the columns of [`QueryOptions::literal_null_markers`] (a pipe's declared text columns and
//! text index columns, `meerschaum_core::dtypes::null_marker_text_columns`) a null-like string
//! such as `'None'` or `'NA'` is a value: `{'id': 'NA'}` matches the text `NA`. Python `None`
//! still matches nulls there.

use std::collections::HashSet;

use indexmap::IndexMap;
use polars::prelude::DataType;

use crate::cast::{coerce_timezone, value_is_null};
use crate::dtypes::are_dtypes_equal;
use crate::enforce::{EnforceError, EnforceOptions, enforce_dtypes_with_path};
use crate::frame::{ColumnData, Frame};
use crate::value::{DateTimeValue, Value, parse_datetime_value};

/// A `params` value: a scalar or a list (`list`, `tuple` or `set` in Python).
#[derive(Clone, Debug)]
pub enum ParamValue {
    One(Value),
    Many(Vec<Value>),
}

impl From<&meerschaum_core::Value> for ParamValue {
    /// A `params` entry as `build_where` receives it: a list is `IN`, anything else one value.
    fn from(v: &meerschaum_core::Value) -> Self {
        match v {
            meerschaum_core::Value::List(items) => {
                ParamValue::Many(items.iter().map(Value::from).collect())
            }
            other => ParamValue::One(Value::from(other)),
        }
    }
}

/// Convert a `params` map shared with the SQL `build_where` into `query_df` params.
pub fn params_from_core(params: &meerschaum_core::Map) -> IndexMap<String, ParamValue> {
    params
        .iter()
        .map(|(k, v)| (k.clone(), ParamValue::from(v)))
        .collect()
}

/// The keyword arguments of `query_df`.
#[derive(Clone, Debug, Default)]
pub struct QueryOptions {
    pub params: IndexMap<String, ParamValue>,
    /// Inclusive lower bound (a datetime, an int, or an ISO string).
    pub begin: Option<Value>,
    /// Exclusive upper bound.
    pub end: Option<Value>,
    pub datetime_column: Option<String>,
    pub select_columns: Option<Vec<String>>,
    pub omit_columns: Option<Vec<String>>,
    pub reset_index: bool,
    pub coerce_types: bool,
    /// Columns on which a null-like string param (`'None'`, `'NA'`, `'nan'`, `''`, ...) is
    /// matched as text instead of as a null (see the module docs). Empty: v4's rule everywhere.
    pub literal_null_markers: Vec<String>,
}

/// The filtered frame and the row labels pandas would show (`df.index`).
#[derive(Clone, Debug)]
pub struct QueryResult {
    pub frame: Frame,
    /// Positions of the result rows in the input frame, or `0..n` when v4 resets the index
    /// (`reset_index=True`, or when dtype enforcement rebuilds the frame through Polars).
    pub index: Vec<usize>,
}

/// Python truthiness for the `begin` / `end` checks (`not begin`).
fn truthy(v: &Option<Value>) -> bool {
    match v {
        None => false,
        Some(Value::Null) => false,
        Some(Value::Int(0)) => false,
        Some(Value::Float(f)) => *f != 0.0,
        Some(Value::Str(s)) => !s.is_empty(),
        Some(Value::Bool(b)) => *b,
        Some(_) => true,
    }
}

/// `separate_negation_values()` for one param.
fn split_negation(vals: &[Value]) -> (Vec<Value>, Vec<Value>) {
    let mut inc = Vec::new();
    let mut exc = Vec::new();
    for v in vals {
        let s = v.py_str();
        match s.strip_prefix('_') {
            Some(rest) => exc.push(Value::Str(rest.to_string())),
            None => inc.push(v.clone()),
        }
    }
    (inc, exc)
}

fn as_list(p: &ParamValue) -> Vec<Value> {
    match p {
        ParamValue::One(v) => vec![v.clone()],
        ParamValue::Many(v) => v.clone(),
    }
}

/// `Series.astype(str)` for one cell (`None` for nulls, which pandas 3 keeps as `NaN`).
fn astype_str(v: &Value) -> Option<String> {
    if v.is_na() {
        return None;
    }
    Some(v.py_str())
}

fn select_omit(df: &mut Frame, select: Option<&Vec<String>>, omit: Option<&Vec<String>>) {
    if let Some(sel) = select.filter(|s| !s.is_empty()) {
        for col in df.names() {
            if !sel.contains(&col) {
                df.drop(&col);
            }
        }
    }
    if let Some(om) = omit.filter(|s| !s.is_empty()) {
        for col in df.names() {
            if om.contains(&col) {
                df.drop(&col);
            }
        }
    }
}

/// Shorter lists are scanned: a few comparisons cost less than hashing the cell.
const MIN_HASHED_MEMBERS: usize = 8;

/// The non-null values of a list param, for membership tests against many cells.
struct Members<'a> {
    values: Vec<&'a Value>,
    /// The same values hashed, when that gives the scan's answers (see [`Members::new`]).
    hashed: Option<HashSet<&'a Value>>,
    has_na: bool,
}

impl<'a> Members<'a> {
    /// A list of one type is hashed. A mixed list is scanned, because `Value` equality is not
    /// transitive across types (`2**53` and `2**53 + 1` both equal the float `2.0**53`), and so
    /// is JSON, which hashes its text but ignores key order when compared.
    fn new(vals: &'a [Value]) -> Self {
        let values: Vec<&Value> = vals.iter().filter(|v| !v.is_na()).collect();
        let hashable = values.len() >= MIN_HASHED_MEMBERS
            && !matches!(values[0], Value::Json(_))
            && values
                .iter()
                .all(|v| std::mem::discriminant(*v) == std::mem::discriminant(values[0]));
        Members {
            hashed: hashable.then(|| values.iter().copied().collect()),
            has_na: values.len() < vals.len(),
            values,
        }
    }

    fn contains(&self, cell: &Value) -> bool {
        match &self.hashed {
            Some(hashed) => hashed.contains(cell),
            None => self.values.contains(&cell),
        }
    }
}

fn compare_bound(cell: &Value, bound: &Value) -> Result<Option<std::cmp::Ordering>, EnforceError> {
    if cell.is_na() {
        return Ok(None);
    }
    Ok(match (cell, bound) {
        (Value::Datetime(a), Value::Datetime(b)) => {
            if a.tz.is_some() != b.tz.is_some() {
                return Err(EnforceError::Raised(
                    "TypeError: Invalid comparison between tz-naive and tz-aware datetimes".into(),
                ));
            }
            Some(a.utc.cmp(&b.utc))
        }
        (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
        (Value::Int(a), Value::Float(b)) => (*a as f64).partial_cmp(b),
        (Value::Float(a), Value::Int(b)) => a.partial_cmp(&(*b as f64)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
        (Value::Date(a), Value::Date(b)) => Some(a.cmp(b)),
        (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
        _ => {
            return Err(EnforceError::Raised(format!(
                "TypeError: Invalid comparison between {} and {}",
                cell.type_name(),
                bound.type_name()
            )));
        }
    })
}

/// `query_df(df, params, begin, end, datetime_column, select_columns, omit_columns,
/// reset_index=..., coerce_types=...)`.
pub fn query_df(df: &Frame, opts: &QueryOptions) -> Result<QueryResult, EnforceError> {
    if opts.params.is_empty() && !truthy(&opts.begin) && !truthy(&opts.end) {
        let mut out = df.clone();
        // PARITY: on this early path `select_columns=['*']` is not normalized, so it removes
        // every column (meerschaum/utils/dataframe.py, `query_df`).
        select_omit(
            &mut out,
            opts.select_columns.as_ref(),
            opts.omit_columns.as_ref(),
        );
        return Ok(QueryResult {
            index: (0..out.height()).collect(),
            frame: out,
        });
    }

    let mut coerce_types = opts.coerce_types;
    if opts
        .params
        .values()
        .any(|p| !split_negation(&as_list(p)).1.is_empty())
    {
        coerce_types = true;
    }
    let mut params: IndexMap<String, Vec<Value>> = IndexMap::new();
    for (key, val) in &opts.params {
        let vals = match val {
            ParamValue::Many(vals) => {
                let mut v: Vec<Value> = vals.clone();
                if v.iter().any(|x| matches!(x, Value::Null)) {
                    v.retain(|x| !matches!(x, Value::Null));
                    v.push(Value::NA);
                }
                v
            }
            ParamValue::One(v) => vec![if value_is_null(v)
                && !(matches!(v, Value::Str(_)) && opts.literal_null_markers.contains(key))
            {
                Value::NA
            } else {
                v.clone()
            }],
        };
        let vals = if coerce_types {
            vals.iter().map(|v| Value::Str(v.py_str())).collect()
        } else {
            vals
        };
        params.insert(key.clone(), vals);
    }

    let dtypes = df.dtypes();
    let parse_bound = |b: &Option<Value>| -> Option<Value> {
        match b {
            Some(Value::Str(s)) => Some(
                parse_datetime_value(s)
                    .map(Value::Datetime)
                    .unwrap_or(Value::Str(s.clone())),
            ),
            Some(Value::Null) | None => None,
            Some(v) => Some(v.clone()),
        }
    };
    let mut begin = parse_bound(&opts.begin);
    let mut end = parse_bound(&opts.end);
    let dt_col = opts.datetime_column.clone().filter(|c| df.contains(c));
    if (begin.is_some() || end.is_some()) && dt_col.is_none() {
        begin = None;
        end = None;
    }
    if let Some(col) = &dt_col
        && (begin.is_some() || end.is_some())
    {
        let data = df.data(col)?;
        let df_is_dt = are_dtypes_equal(&data.dtype_str(), "datetime");
        if df_is_dt {
            let df_tz = match data.polars_dtype() {
                Some(DataType::Datetime(_, tz)) => tz.clone(),
                _ => None,
            };
            let from_int = |v: Option<Value>| -> Option<Value> {
                match v {
                    Some(Value::Int(i)) => chrono::DateTime::from_timestamp(i, 0)
                        .map(|d| Value::Datetime(DateTimeValue::naive(d.naive_utc()))),
                    other => other,
                }
            };
            begin = from_int(begin);
            end = from_int(end);
            let strip = df_tz.is_none();
            let had_begin = begin.is_some();
            begin = match begin {
                Some(b) => Some(
                    coerce_timezone(&b, strip).map_err(|e| EnforceError::Raised(e.to_string()))?,
                ),
                None => None,
            };
            // PARITY: `end` is coerced only `if begin is not None`, so an `end`-only bound on
            // a datetime column is dropped (meerschaum/utils/dataframe.py, `query_df`).
            end = if had_begin {
                match end {
                    Some(e) => Some(
                        coerce_timezone(&e, strip)
                            .map_err(|e| EnforceError::Raised(e.to_string()))?,
                    ),
                    None => None,
                }
            } else {
                None
            };
        }
    }

    let n = df.height();
    let mut mask: Option<Vec<bool>> = None;
    let mut and_mask = |m: Vec<bool>| {
        mask = Some(match mask.take() {
            None => m,
            Some(prev) => prev.iter().zip(m.iter()).map(|(a, b)| *a && *b).collect(),
        });
    };
    if let Some(col) = &dt_col {
        let values = df.data(col)?.values();
        if let Some(b) = &begin {
            let m: Result<Vec<bool>, EnforceError> = values
                .iter()
                .map(|v| Ok(compare_bound(v, b)?.is_some_and(|o| o.is_ge())))
                .collect();
            and_mask(m?);
        }
        if let Some(e) = &end {
            let m: Result<Vec<bool>, EnforceError> = values
                .iter()
                .map(|v| Ok(compare_bound(v, e)?.is_some_and(|o| o.is_lt())))
                .collect();
            and_mask(m?);
        }
    }
    for (col, vals) in &params {
        let Ok(data) = df.data(col) else { continue };
        let (in_vals, ex_vals) = split_negation(vals);
        let is_float = matches!(
            data.polars_dtype(),
            Some(DataType::Float32 | DataType::Float64)
        );
        let cells = data.values_ref();
        if in_vals.is_empty() && ex_vals.is_empty() {
            continue;
        }
        let m: Vec<bool> = if coerce_types {
            let texts = |vals: &[Value]| vals.iter().map(Value::py_str).collect::<HashSet<_>>();
            let (in_set, ex_set) = (texts(&in_vals), texts(&ex_vals));
            cells
                .iter()
                .map(|c| {
                    let text = astype_str(c);
                    let isin =
                        |set: &HashSet<String>| text.as_ref().is_some_and(|t| set.contains(t));
                    (in_set.is_empty() || isin(&in_set)) && !isin(&ex_set)
                })
                .collect()
        } else {
            // A negated value turns on `coerce_types`, so there are only `in_vals` here.
            let members = Members::new(&in_vals);
            cells
                .iter()
                .map(|c| {
                    if c.is_na() {
                        // PARITY: NaN in a float64 column never matches `pd.NA`; other nullable
                        // columns (`Int64`, `boolean`, `str`, `object`) do.
                        !is_float && members.has_na
                    } else {
                        members.contains(c)
                    }
                })
                .collect()
        };
        and_mask(m);
    }

    let (mut result, mut index) = match &mask {
        None => (df.clone(), (0..n).collect::<Vec<usize>>()),
        Some(m) => {
            let ix: Vec<usize> = m
                .iter()
                .enumerate()
                .filter(|(_, b)| **b)
                .map(|(i, _)| i)
                .collect();
            (df.take(&ix), ix)
        }
    };
    if opts.reset_index {
        index = (0..result.height()).collect();
    }
    let (enforced, native) = enforce_dtypes_with_path(
        &result,
        &dtypes,
        &EnforceOptions {
            explicit_dtypes: IndexMap::new(),
            coerce_numeric: false,
            coerce_timezone: false,
            strip_timezone: false,
        },
    )?;
    result = enforced;
    if native {
        index = (0..result.height()).collect();
    }

    let select = opts
        .select_columns
        .clone()
        .filter(|s| !(s.len() == 1 && s[0] == "*"));
    if select.as_ref().is_none_or(|s| s.is_empty())
        && opts.omit_columns.as_ref().is_none_or(|s| s.is_empty())
    {
        let original = df.names();
        result = result.select(&original)?;
    } else {
        select_omit(&mut result, select.as_ref(), opts.omit_columns.as_ref());
    }
    // Object columns of nulls stay object columns, as pandas keeps them.
    for col in result.columns_mut() {
        if let ColumnData::Object(values) = &mut col.data {
            if !values.iter().any(|v| matches!(v, Value::Null)) {
                continue;
            }
            for v in std::sync::Arc::make_mut(values).iter_mut() {
                if matches!(v, Value::Null) {
                    *v = Value::NA;
                }
            }
        }
    }
    Ok(QueryResult {
        frame: result,
        index,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::Column;

    fn frame() -> Frame {
        Frame::new(vec![
            Column::object(
                "id",
                vec![
                    Value::Str("None".into()),
                    Value::Str("NA".into()),
                    Value::Null,
                    Value::Str("x".into()),
                ],
            ),
            Column::object(
                "other",
                vec![
                    Value::Str("None".into()),
                    Value::Str("NA".into()),
                    Value::Null,
                    Value::Str("x".into()),
                ],
            ),
        ])
        .expect("frame")
    }

    fn ids(params: &[(&str, ParamValue)], literal: &[&str]) -> Vec<usize> {
        let opts = QueryOptions {
            params: params
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            literal_null_markers: literal.iter().map(|c| c.to_string()).collect(),
            ..Default::default()
        };
        query_df(&frame(), &opts).expect("query").index
    }

    #[test]
    fn null_like_strings_are_text_on_literal_columns() {
        let none = ParamValue::One(Value::Str("None".into()));
        let na = ParamValue::One(Value::Str("NA".into()));
        let null = ParamValue::One(Value::Null);
        // v4's rule: `'None'` is a null.
        assert_eq!(ids(&[("id", none.clone())], &[]), vec![2]);
        // A declared text / index column: `'None'` and `'NA'` are values, `None` is a null.
        assert_eq!(ids(&[("id", none.clone())], &["id"]), vec![0]);
        assert_eq!(ids(&[("id", na)], &["id"]), vec![1]);
        assert_eq!(ids(&[("id", null)], &["id"]), vec![2]);
        // Other columns keep v4's rule.
        assert_eq!(ids(&[("other", none)], &["id"]), vec![2]);
    }
    /// Hashing a list answers exactly as scanning it does, for every pair of values that
    /// equality or hashing treats specially.
    #[test]
    fn hashed_members_match_a_scan() {
        let big = 1_i64 << 53;
        let json = |text: &str| Value::json(serde_json::from_str(text).unwrap());
        let decimal = |text: &str| Value::Decimal(crate::decimal::Decimal::parse(text).unwrap());
        let ints: Vec<Value> = (0..8).chain([big, big + 1]).map(Value::Int).collect();
        let floats: Vec<Value> = (0..8)
            .map(|i| Value::Float(i as f64))
            .chain([Value::Float(-0.0), Value::Float(big as f64)])
            .collect();
        let texts: Vec<Value> = (0..9).map(|i| Value::Str(i.to_string())).collect();
        let decimals: Vec<Value> = (0..9).map(|i| decimal(&format!("1.{i}"))).collect();
        let jsons: Vec<Value> = (0..9)
            .map(|i| json(&format!(r#"{{"a": {i}, "b": 2}}"#)))
            .collect();
        let mixed = [ints.clone(), vec![Value::Float(big as f64)]].concat();
        let mut cells = vec![
            Value::Bool(true),
            Value::Bool(false),
            Value::Float(0.5),
            Value::Int(big + 2),
            json(r#"{"b": 2, "a": 1}"#),
            decimal("1.10"),
        ];
        for list in [&ints, &floats, &texts, &decimals, &jsons] {
            cells.extend(list.iter().cloned());
        }
        for (list, hashed) in [
            (&ints, true),
            (&floats, true),
            (&texts, true),
            (&decimals, true),
            (&jsons, false),
            (&mixed, false),
            (&ints[..3].to_vec(), false),
        ] {
            let members = Members::new(list);
            assert_eq!(members.hashed.is_some(), hashed, "{list:?}");
            for cell in &cells {
                assert_eq!(
                    members.contains(cell),
                    list.contains(cell),
                    "{cell:?} in {list:?}"
                );
            }
        }
    }
}
