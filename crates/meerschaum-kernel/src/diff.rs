//! `filter_unseen_df` (`meerschaum/utils/dataframe.py`) and the DataFrame part of
//! `Pipe.filter_existing` (`meerschaum/core/Pipe/_sync.py`), including `_get_delta_bounds`.
//!
//! `filter_unseen_df` is a left anti-join of the new frame against the old one on *every*
//! column, after reconciling dtypes and serializing special values (JSON with sorted keys,
//! numerics as `f"{x:f}"` strings) so they compare as v4 compares them. `filter_existing` then
//! splits the delta into `unseen` (index not in the backtrack frame) and `update` (index present)
//! with a left merge on the index columns.
//!
//! Partial rows: `delta`/`update` keep only the columns the incoming frame had, so a partial-row
//! sync updates those columns without nulling the others (design §4.4).

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use chrono::{Datelike, Duration};
use indexmap::IndexMap;
use once_cell::sync::Lazy;
use regex::Regex;

use crate::cast::{
    RoundTo, attempt_cast_to_bytes, attempt_cast_to_numeric, attempt_cast_to_uuid, none_if_null,
    round_time,
};
use crate::detect::{
    get_bytes_cols, get_geometry_cols, get_json_cols, get_numeric_cols, get_unhashable_cols,
    get_uuid_cols,
};
use crate::dtypes::{
    are_dtypes_equal, get_numeric_precision_scale, polars_dtype_for_pandas, to_pandas_dtype,
};
use crate::enforce::{
    EnforceError, PipeDtypesContext, PipeInput, apply_result, pandas_astype, pipe_enforce_dtypes,
    series_attempt_cast_to_geometry, series_coerce_timezone,
};
use crate::frame::{ColumnData, Frame, json_to_value, values_to_series};
use crate::merge_dtype::{Kind, column_kind, merge_kind};
use crate::serialize::compact_json_sorted;
use crate::value::Value;
use meerschaum_core::pyfmt::float_repr;

/// A target for the per-column casts in `filter_unseen_df`: a pandas dtype string or
/// `attempt_cast_to_numeric` (the mixed int/float rule).
#[derive(Clone, Debug, PartialEq)]
enum CastSpec {
    Pandas(String),
    Numeric,
}

impl CastSpec {
    /// `str(dtype)` as v4 sees it (a function's repr never starts with `datetime64`).
    fn as_str(&self) -> &str {
        match self {
            CastSpec::Pandas(s) => s,
            CastSpec::Numeric => "<function attempt_cast_to_numeric>",
        }
    }
}

/// `add_missing_cols_to_df(df, dtypes)`: append null columns for dtypes missing from `df`.
pub fn add_missing_cols(df: &Frame, dtypes: &IndexMap<String, String>) -> Frame {
    let df_cols: HashSet<String> = df.names().into_iter().collect();
    let dtype_cols: HashSet<String> = dtypes.keys().cloned().collect();
    if df_cols == dtype_cols {
        return df.clone();
    }
    let mut out = df.clone();
    let n = df.height();
    for (col, typ) in dtypes {
        if df_cols.contains(col) {
            continue;
        }
        let pd_type = to_pandas_dtype(typ);
        let data = match polars_dtype_for_pandas(&pd_type) {
            Some(dtype) => ColumnData::Native(polars::prelude::Series::full_null(
                col.as_str().into(),
                n,
                &dtype,
            )),
            None => ColumnData::object(vec![Value::NA; n]),
        };
        let _ = out.set(col, data);
    }
    out
}

/// `json.dumps(x, sort_keys=True, separators=(',', ':'), default=str)`.
fn json_dumps_sorted(v: &Value) -> String {
    match v {
        Value::Json(j) => compact_json_sorted(&j.to_json()),
        Value::Null => "null".into(),
        Value::Bool(b) => if *b { "true" } else { "false" }.into(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) if f.is_nan() => "NaN".into(),
        Value::Float(f) if f.is_infinite() => {
            if *f > 0.0 { "Infinity" } else { "-Infinity" }.into()
        }
        Value::Float(f) => float_repr(*f),
        Value::Str(s) => compact_json_sorted(&serde_json::Value::String(s.clone())),
        other => compact_json_sorted(&serde_json::Value::String(other.py_str())),
    }
}

static NA_PATTERN: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?i)^(none|nan|na|nat|natz|<na>)$").expect("valid regex"));

/// A native string column with its null-like strings (`None`, `NaN`, `<NA>`, ...) nulled.
fn normalize_string_series(s: &polars::prelude::Series) -> polars::prelude::Series {
    use polars::prelude::{IntoSeries, NewChunkedArray, StringChunked};
    let Ok(chunked) = s.str() else {
        return s.clone();
    };
    if !chunked.iter().flatten().any(is_na_string) {
        return s.clone();
    }
    StringChunked::from_iter_options(
        s.name().clone(),
        chunked.iter().map(|v| v.filter(|t| !is_na_string(t))),
    )
    .into_series()
}

/// `normalize_nulls()` of the delta rows, with the dtypes `merge` gives the columns: null-like
/// strings in string/object columns become `NA`, and each column takes its merge dtype
/// (`kinds`; see [`crate::merge_dtype`]): `object` columns that pandas infers as `int64`,
/// `float64`, `bool`, `str` or `datetime64` become native, native columns whose merge is
/// `object` become object columns.
fn normalize_delta(df: &Frame, kinds: &HashMap<String, Kind>, literal: &[String]) -> Frame {
    use polars::prelude::DataType;
    let mut out = df.clone();
    for col in df.columns() {
        let kind = kinds
            .get(&col.name)
            .cloned()
            .unwrap_or_else(|| column_kind(&col.data));
        // A literal column's null-like strings are values.
        let normalize = !literal.contains(&col.name);
        let data = match &col.data {
            ColumnData::Native(s) if matches!(s.dtype(), DataType::String) => {
                if kind.is_object() {
                    ColumnData::object(
                        col.data
                            .values()
                            .into_iter()
                            .map(|v| match &v {
                                Value::Str(t) if normalize && is_na_string(t) => Value::NA,
                                _ => v,
                            })
                            .collect(),
                    )
                } else if normalize {
                    ColumnData::Native(normalize_string_series(s))
                } else {
                    continue;
                }
            }
            ColumnData::Native(_) if kind.is_object() => ColumnData::object(col.data.values()),
            ColumnData::Native(_) => continue,
            ColumnData::Object(values) => {
                let values: Vec<Value> = values
                    .iter()
                    .map(|v| match v {
                        Value::Str(s) if normalize && is_na_string(s) => Value::NA,
                        _ => v.clone(),
                    })
                    .collect();
                let native = (!kind.is_object())
                    .then(|| polars_dtype_for_pandas(&kind.dtype))
                    .flatten()
                    .and_then(|dtype| values_to_series(&col.name, &values, &dtype));
                match native {
                    Some(series) => ColumnData::Native(series),
                    None => ColumnData::object(values),
                }
            }
        };
        let _ = out.set(&col.name, data);
    }
    out
}

/// The column `Series.apply(func)` returns for these values: pandas infers its dtype like
/// `infer_objects()` (all-`int` results are `int64`, `str` results `str`, ...).
fn applied_column(name: &str, values: Vec<Value>) -> ColumnData {
    let kind = crate::merge_dtype::infer_objects(&values);
    let native = (!kind.is_object())
        .then(|| polars_dtype_for_pandas(&kind.dtype))
        .flatten()
        .and_then(|dtype| values_to_series(name, &values, &dtype));
    match native {
        Some(series) => ColumnData::Native(series),
        None => ColumnData::object(values),
    }
}

fn row_keys(df: &Frame, cols: &[String]) -> Vec<Vec<Value>> {
    let datas: Vec<Vec<Value>> = cols
        .iter()
        .map(|c| df.data(c).map(|d| d.values()).unwrap_or_default())
        .collect();
    (0..df.height())
        .map(|i| datas.iter().map(|d| d[i].clone()).collect())
        .collect()
}

/// Whether `s` is a null-like string `normalize_nulls` replaces with `NA`.
fn is_na_string(s: &str) -> bool {
    // Every alternative is at most 5 characters (20 bytes in UTF-8): skip the regex otherwise.
    s.len() <= 20 && NA_PATTERN.is_match(s)
}

/// One column of the anti-join key, as `normalize_nulls` would leave it, compared with
/// [`Value`]'s key semantics (`PartialEq` / `Hash`): nulls of any kind match each other, `NaN`
/// is null, numbers compare numerically.
///
/// When the old and new columns are native with the same dtype, the comparison runs on the
/// physical values (integers, timestamps and dates as `i64`, floats as canonical bits, strings
/// and bytes by reference), which is equivalent within one dtype. Any other pairing compares
/// materialized [`Value`]s.
enum KeyCol<'a> {
    Int(Vec<Option<i64>>),
    /// Float bits with `NaN` as null and `-0.0` as `0.0`.
    Float(Vec<Option<u64>>),
    Str(Vec<Option<&'a str>>),
    Bytes(Vec<Option<&'a [u8]>>),
    Values(Vec<Value>),
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn hash_one<T: std::hash::Hash + ?Sized>(v: &T) -> u64 {
    use std::hash::{BuildHasher, BuildHasherDefault};
    BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default().hash_one(v)
}

const NULL_KEY_HASH: u64 = 0x5bd1_e995_5bd1_e995;

impl KeyCol<'_> {
    fn hash_at(&self, i: usize) -> u64 {
        match self {
            KeyCol::Int(v) => v[i].map_or(NULL_KEY_HASH, |x| splitmix64(x as u64)),
            KeyCol::Float(v) => v[i].map_or(NULL_KEY_HASH, splitmix64),
            KeyCol::Str(v) => v[i].map_or(NULL_KEY_HASH, hash_one),
            KeyCol::Bytes(v) => v[i].map_or(NULL_KEY_HASH, hash_one),
            KeyCol::Values(v) => hash_one(&v[i]),
        }
    }

    fn eq_at(&self, i: usize, other: &Self, j: usize) -> bool {
        match (self, other) {
            (KeyCol::Int(a), KeyCol::Int(b)) => a[i] == b[j],
            (KeyCol::Float(a), KeyCol::Float(b)) => a[i] == b[j],
            (KeyCol::Str(a), KeyCol::Str(b)) => a[i] == b[j],
            (KeyCol::Bytes(a), KeyCol::Bytes(b)) => a[i] == b[j],
            (KeyCol::Values(a), KeyCol::Values(b)) => a[i] == b[j],
            _ => false,
        }
    }
}

fn values_key(data: &ColumnData, normalize: bool) -> KeyCol<'static> {
    let stringish = matches!(data, ColumnData::Object(_))
        || matches!(data.polars_dtype(), Some(polars::prelude::DataType::String));
    let mut values = data.values();
    if stringish && normalize {
        for v in values.iter_mut() {
            if matches!(v, Value::Str(s) if is_na_string(s)) {
                *v = Value::NA;
            }
        }
    }
    KeyCol::Values(values)
}

/// The typed key of a native column, or `None` when the dtype has no typed comparison.
/// `normalize`: null-like strings are nulls (`normalize_nulls`).
fn typed_key(s: &polars::prelude::Series, normalize: bool) -> Option<KeyCol<'_>> {
    use polars::prelude::DataType as D;
    Some(match s.dtype() {
        D::Int8 | D::Int16 | D::Int32 | D::Int64 | D::UInt8 | D::UInt16 | D::UInt32 => {
            let ints = s.cast(&D::Int64).ok()?;
            KeyCol::Int(ints.i64().ok()?.iter().collect())
        }
        // `Value::Int(v as i64)`: the wrap-around is injective, so equality is unchanged.
        D::UInt64 => KeyCol::Int(s.u64().ok()?.iter().map(|v| v.map(|x| x as i64)).collect()),
        D::Boolean => KeyCol::Int(s.bool().ok()?.iter().map(|v| v.map(i64::from)).collect()),
        D::Datetime(..) | D::Date => {
            let phys = s.to_physical_repr().into_owned();
            let ints = phys.cast(&D::Int64).ok()?;
            KeyCol::Int(ints.i64().ok()?.iter().collect())
        }
        D::Float32 | D::Float64 => {
            let floats = s.cast(&D::Float64).ok()?;
            KeyCol::Float(
                floats
                    .f64()
                    .ok()?
                    .iter()
                    .map(|v| {
                        v.filter(|f| !f.is_nan())
                            .map(|f| if f == 0.0 { 0u64 } else { f.to_bits() })
                    })
                    .collect(),
            )
        }
        D::String => KeyCol::Str(
            s.str()
                .ok()?
                .iter()
                .map(|v| v.filter(|t| !normalize || !is_na_string(t)))
                .collect(),
        ),
        D::Binary => KeyCol::Bytes(s.binary().ok()?.iter().collect()),
        _ => return None,
    })
}

/// The positions of the rows of `new` with no equal row in `old` on `cols`
/// (`merge(how='left', indicator=True)` / the Polars anti-join), compared after
/// `normalize_nulls`.
fn anti_join_rows(new: &Frame, old: &Frame, cols: &[String], literal: &[String]) -> Vec<usize> {
    let mut new_keys: Vec<KeyCol<'_>> = Vec::with_capacity(cols.len());
    let mut old_keys: Vec<KeyCol<'_>> = Vec::with_capacity(cols.len());
    for col in cols {
        let normalize = !literal.contains(col);
        let (Ok(n), Ok(o)) = (new.data(col), old.data(col)) else {
            let empty = ColumnData::object(vec![]);
            let n = new.data(col).unwrap_or(&empty);
            let o = old.data(col).unwrap_or(&empty);
            new_keys.push(values_key(n, normalize));
            old_keys.push(values_key(o, normalize));
            continue;
        };
        let typed = match (n, o) {
            (ColumnData::Native(ns), ColumnData::Native(os)) if ns.dtype() == os.dtype() => {
                typed_key(ns, normalize).zip(typed_key(os, normalize))
            }
            _ => None,
        };
        match typed {
            Some((nk, ok)) => {
                new_keys.push(nk);
                old_keys.push(ok);
            }
            None => {
                new_keys.push(values_key(n, normalize));
                old_keys.push(values_key(o, normalize));
            }
        }
    }
    let row_hashes = |keys: &[KeyCol<'_>], height: usize| -> Vec<u64> {
        let mut hashes = vec![0u64; height];
        for key in keys {
            for (i, h) in hashes.iter_mut().enumerate() {
                *h = splitmix64(h.rotate_left(5) ^ key.hash_at(i));
            }
        }
        hashes
    };
    let old_hashes = row_hashes(&old_keys, old.height());
    let new_hashes = row_hashes(&new_keys, new.height());

    // Chained buckets: `head[hash]` is the last old row with that hash, `next[i]` the previous.
    let mut head: HashMap<u64, usize, std::hash::BuildHasherDefault<IdentityHasher>> =
        HashMap::with_capacity_and_hasher(old_hashes.len(), Default::default());
    let mut next: Vec<usize> = vec![usize::MAX; old_hashes.len()];
    for (i, h) in old_hashes.iter().enumerate() {
        if let Some(prev) = head.insert(*h, i) {
            next[i] = prev;
        }
    }
    let rows_equal = |j: usize, i: usize| -> bool {
        new_keys
            .iter()
            .zip(old_keys.iter())
            .all(|(nk, ok)| nk.eq_at(j, ok, i))
    };
    new_hashes
        .iter()
        .enumerate()
        .filter(|(j, h)| {
            let mut cursor = head.get(*h).copied();
            while let Some(i) = cursor {
                if rows_equal(*j, i) {
                    return false;
                }
                cursor = (next[i] != usize::MAX).then_some(next[i]);
            }
            true
        })
        .map(|(j, _)| j)
        .collect()
}

/// A `Hasher` for keys that are already well-mixed `u64` hashes.
#[derive(Default)]
struct IdentityHasher(u64);

impl std::hash::Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0 << 8) | u64::from(*b);
        }
    }

    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

/// Options for [`filter_unseen_df`].
#[derive(Clone, Debug)]
pub struct FilterUnseenOptions {
    /// The frames' dtypes (`None`: use the old frame's dtypes).
    pub dtypes: Option<IndexMap<String, String>>,
    /// Cast mixed int/float columns to `numeric` (`Decimal`).
    pub coerce_mixed_numerics: bool,
    /// Columns whose null-like strings (`'None'`, `'NA'`, ...) are values, not nulls: they are
    /// compared and returned as text (`normalize_nulls` skips them). A pipe's declared text
    /// columns and text index columns (`meerschaum_core::dtypes::null_marker_text_columns`).
    pub literal_null_markers: Vec<String>,
}

impl Default for FilterUnseenOptions {
    fn default() -> Self {
        Self {
            dtypes: None,
            coerce_mixed_numerics: true,
            literal_null_markers: Vec::new(),
        }
    }
}

fn cast_column(data: &ColumnData, spec: &CastSpec, name: &str) -> Result<ColumnData, String> {
    match spec {
        CastSpec::Pandas(t) => pandas_astype(name, data, t),
        CastSpec::Numeric => {
            // PARITY: v4 runs `Series.apply(attempt_cast_to_numeric)`; for an integer column
            // with nulls (pandas' Arrow or masked integer dtypes) pandas hands `apply` floats,
            // so `3` becomes `Decimal('3.0')`. A column without nulls keeps its integers.
            let int_with_nulls = matches!(
                data,
                ColumnData::Native(s) if s.dtype().is_integer() && s.null_count() > 0
            );
            Ok(ColumnData::object(
                data.values()
                    .iter()
                    .map(|v| {
                        let v = match v {
                            Value::Int(i) if int_with_nulls => Value::Float(*i as f64),
                            other => other.clone(),
                        };
                        attempt_cast_to_numeric(&v, false, None, None).unwrap_or(v)
                    })
                    .collect(),
            ))
        }
    }
}

/// `filter_unseen_df(old_df, new_df, dtypes=..., coerce_mixed_numerics=...)`: the rows of `new`
/// not present in `old`.
///
/// Without `old` the new frame comes back as it is (CRS included). Otherwise the result carries
/// no geometry CRS.
// PARITY: v4 builds the delta with `new_df.merge(old_df, ..., indicator=True)`
// (meerschaum/utils/dataframe.py, `filter_unseen_df`), and the merge of two GeoDataFrames is a
// plain DataFrame: its geometry columns lose their CRS. The update path of `sync_pipe` types its
// temporary table from the delta (`get_special_cols(update_df)`), so on PostGIS a bare
// `geometry` column updated from a GeoDataFrame keeps SRID 0, as the rows inserted first do.
pub fn filter_unseen_df(old: Option<&Frame>, new: &Frame, opts: &FilterUnseenOptions) -> Frame {
    let Some(old) = old else {
        return new.clone();
    };
    let mut delta = filter_unseen_df_against(old, new, opts);
    for column in delta.columns_mut() {
        column.crs = None;
    }
    delta
}

fn filter_unseen_df_against(old: &Frame, new: &Frame, opts: &FilterUnseenOptions) -> Frame {
    let mut old = old.clone();
    let mut new = new.clone();
    let mut new_dtypes = new.dtypes();
    let new_cols = new.names();
    let mut old_dtypes = old.dtypes();

    let new_set: HashSet<String> = new_dtypes.keys().cloned().collect();
    let old_set: HashSet<String> = old_dtypes.keys().cloned().collect();
    if new_set != old_set {
        new = add_missing_cols(&new, &old_dtypes);
        old = add_missing_cols(&old, &new_dtypes);
        let new_missing: Vec<(String, String)> = new_dtypes
            .iter()
            .filter(|(c, _)| !old_dtypes.contains_key(*c))
            .map(|(c, t)| (c.clone(), t.clone()))
            .collect();
        let old_missing: Vec<(String, String)> = old_dtypes
            .iter()
            .filter(|(c, _)| !new_dtypes.contains_key(*c))
            .map(|(c, t)| (c.clone(), t.clone()))
            .collect();
        old_dtypes.extend(new_missing);
        new_dtypes.extend(old_missing);
    } else if new.width() == 0 {
        return new;
    }

    // `new_df = new_df[old_df.columns]` (order matters when checking equality).
    let Ok(reordered) = new.select(&old.names()) else {
        return new
            .select(&new_dtypes.keys().cloned().collect::<Vec<_>>())
            .unwrap_or(new);
    };
    new = reordered;

    let given = opts.dtypes.clone().unwrap_or_else(|| old.dtypes());
    let numeric_ps: HashMap<String, (Option<i64>, Option<i64>)> = given
        .iter()
        .filter(|(c, t)| !c.is_empty() && t.to_lowercase().starts_with("numeric"))
        .map(|(c, t)| (c.clone(), get_numeric_precision_scale(Some(t))))
        .collect();
    let mut dtypes: IndexMap<String, CastSpec> = given
        .iter()
        .filter(|(c, _)| new_dtypes.contains_key(*c) && old_dtypes.contains_key(*c))
        .map(|(c, t)| (c.clone(), CastSpec::Pandas(to_pandas_dtype(t))))
        .collect();
    for (c, t) in &new_dtypes {
        dtypes
            .entry(c.clone())
            .or_insert_with(|| CastSpec::Pandas(t.clone()));
    }
    let dt_cols: Vec<String> = dtypes
        .iter()
        .filter(|(_, s)| are_dtypes_equal(s.as_str(), "datetime"))
        .map(|(c, _)| c.clone())
        .collect();

    // `new_df.astype(non_dt_dtypes)` is all-or-nothing.
    let mut cast_non_dt = true;
    {
        let mut casted = new.clone();
        let mut ok = true;
        for (col, spec) in &dtypes {
            if dt_cols.contains(col) {
                continue;
            }
            let Ok(data) = new.data(col) else { continue };
            match cast_column(data, spec, col) {
                Ok(d) => {
                    let _ = casted.set(col, d);
                }
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            new = casted;
            cast_non_dt = false;
        }
    }

    let strip_for = |dtypes: &IndexMap<String, CastSpec>, col: &str| -> bool {
        let s = dtypes.get(col).map(CastSpec::as_str).unwrap_or("datetime");
        s.starts_with("datetime64") && !s.to_lowercase().contains("utc")
    };
    let mut cast_dt = true;
    let dt_result: Result<(), ()> = (|| {
        for col in &dt_cols {
            let strip = strip_for(&dtypes, col);
            let spec = dtypes[col].clone();
            for frame in [&mut old, &mut new] {
                if let Ok(data) = frame.data(col) {
                    let coerced = series_coerce_timezone(data, strip).map_err(|_| ())?;
                    let casted = cast_column(&coerced, &spec, col).map_err(|_| ())?;
                    frame.set(col, casted).map_err(|_| ())?;
                }
            }
        }
        Ok(())
    })();
    if dt_result.is_ok() {
        cast_dt = false;
    }
    let mut cast_cols = cast_dt || cast_non_dt;

    let new_numeric_existing = get_numeric_cols(&new);
    let old_numeric = get_numeric_cols(&old);
    let none = "None".to_string();
    for col in dtypes.keys().cloned().collect::<Vec<_>>() {
        let nt = new_dtypes.get(&col).unwrap_or(&none);
        let ot = old_dtypes.get(&col).unwrap_or(&none);
        if are_dtypes_equal(nt, ot) {
            continue;
        }
        let new_numericish = are_dtypes_equal(nt, "float")
            || are_dtypes_equal(nt, "int")
            || new_numeric_existing.contains(&col);
        let old_numericish = are_dtypes_equal(ot, "float")
            || are_dtypes_equal(ot, "int")
            || old_numeric.contains(&col);
        if opts.coerce_mixed_numerics && new_numericish && old_numericish {
            dtypes.insert(col, CastSpec::Numeric);
        } else {
            // PARITY: "Detected different types ... falling back to 'object'".
            dtypes.insert(col, CastSpec::Pandas("object".into()));
        }
        cast_cols = true;
    }

    if cast_cols {
        for (col, spec) in &dtypes {
            for frame in [&mut new, &mut old] {
                if let Ok(data) = frame.data(col)
                    && let Ok(d) = cast_column(data, spec, col)
                {
                    let _ = frame.set(col, d);
                }
            }
        }
    }

    // Serialize JSON (sorted keys) and numerics (`f"{x:f}"`) so they compare as strings.
    let new_json = get_json_cols(&new);
    let old_json = get_json_cols(&old);
    let json_cols: HashSet<String> = new_json.iter().chain(old_json.iter()).cloned().collect();
    for (frame, cols) in [(&mut old, &old_json), (&mut new, &new_json)] {
        for col in cols {
            let values: Vec<Value> = frame
                .data(col)
                .map(|d| d.values())
                .unwrap_or_default()
                .iter()
                .map(|v| Value::Str(json_dumps_sorted(v)))
                .collect();
            let _ = frame.set(col, ColumnData::object(values));
        }
    }
    let new_numeric = get_numeric_cols(&new);
    let numeric_cols: HashSet<String> = new_numeric
        .iter()
        .chain(old_numeric.iter())
        .cloned()
        .collect();
    for (frame, cols) in [(&mut old, &old_numeric), (&mut new, &new_numeric)] {
        for col in cols {
            let values: Vec<Value> = frame
                .data(col)
                .map(|d| d.values())
                .unwrap_or_default()
                .into_iter()
                .map(|v| match &v {
                    Value::Decimal(d) if d.is_nan() => Value::Null,
                    Value::Decimal(d) => Value::Str(d.to_plain_string()),
                    _ => v,
                })
                .collect();
            let _ = frame.set(col, ColumnData::object(values));
        }
    }
    for frame in [&mut old, &mut new] {
        let dt_frame_cols: Vec<String> = frame
            .columns()
            .iter()
            .filter(|c| are_dtypes_equal(&c.data.dtype_str(), "datetime"))
            .map(|c| c.name.clone())
            .collect();
        for col in dt_frame_cols {
            let strip = strip_for(&dtypes, &col);
            if let Ok(data) = frame.data(&col)
                && let Ok(d) = series_coerce_timezone(data, strip)
            {
                let _ = frame.set(&col, d);
            }
        }
    }

    let uuid_cols: HashSet<String> = get_uuid_cols(&new)
        .into_iter()
        .chain(get_uuid_cols(&old))
        .collect();
    let bytes_cols: HashSet<String> = get_bytes_cols(&new)
        .into_iter()
        .chain(get_bytes_cols(&old))
        .collect();
    let geometry_cols: HashSet<String> = get_geometry_cols(&new)
        .into_iter()
        .chain(get_geometry_cols(&old))
        .collect();

    // `normalize_nulls` is applied per value, so the keys normalize on the fly and only the
    // delta rows of the new frame are normalized (`normalize(new).take(keep)`).
    let all_cols = new.names();
    let keep = anti_join_rows(&new, &old, &all_cols, &opts.literal_null_markers);
    // The dtype of each result column is the dtype of `merge(new, old)` after `infer_objects()`
    // (PARITY.md rows 17 and 18), decided on the whole columns, not on the delta rows.
    let kinds: HashMap<String, Kind> = new
        .columns()
        .iter()
        .filter_map(|c| {
            let o = old.column(&c.name)?;
            Some((
                c.name.clone(),
                merge_kind(&column_kind(&c.data), &column_kind(&o.data)),
            ))
        })
        .collect();
    let normalized_delta = normalize_delta(&new.take(&keep), &kinds, &opts.literal_null_markers);
    let mut delta = normalized_delta
        .select(&new_cols)
        .unwrap_or_else(|_| normalized_delta.clone());

    // Deserialize the special columns in the delta.
    let delta_json = get_json_cols(&delta);
    for col in &json_cols {
        if delta_json.contains(col) || !delta.contains(col) {
            continue;
        }
        let values = delta.data(col).map(|d| d.values()).unwrap_or_default();
        let parsed: Result<Vec<Value>, ()> = values
            .into_iter()
            .map(|v| match &v {
                Value::Str(s) => serde_json::from_str(s).map(json_to_value).map_err(|_| ()),
                _ => Ok(v),
            })
            .collect();
        if let Ok(values) = parsed {
            let _ = delta.set(col, applied_column(col, values));
        }
    }
    let delta_numeric = get_numeric_cols(&delta);
    for col in &numeric_cols {
        if delta_numeric.contains(col) || !delta.contains(col) {
            continue;
        }
        let (p, s) = numeric_ps.get(col).cloned().unwrap_or((None, None));
        let values = delta.data(col).map(|d| d.values()).unwrap_or_default();
        let casted: Result<Vec<Value>, String> = values
            .iter()
            .map(|v| attempt_cast_to_numeric(v, true, p, s))
            .collect();
        if let Ok(values) = casted {
            let _ = delta.set(col, applied_column(col, values));
        }
    }
    let delta_uuid = get_uuid_cols(&delta);
    for col in &uuid_cols {
        if delta_uuid.contains(col) || !delta.contains(col) {
            continue;
        }
        let values: Vec<Value> = delta
            .data(col)
            .map(|d| d.values())
            .unwrap_or_default()
            .iter()
            .map(attempt_cast_to_uuid)
            .collect();
        let _ = delta.set(col, applied_column(col, values));
    }
    let delta_bytes = get_bytes_cols(&delta);
    for col in &bytes_cols {
        if delta_bytes.contains(col) || !delta.contains(col) {
            continue;
        }
        let values: Vec<Value> = delta
            .data(col)
            .map(|d| d.values())
            .unwrap_or_default()
            .iter()
            .map(attempt_cast_to_bytes)
            .collect();
        let _ = delta.set(col, applied_column(col, values));
    }
    let delta_geometry = get_geometry_cols(&delta);
    for col in &geometry_cols {
        if delta_geometry.contains(col) || !delta.contains(col) {
            continue;
        }
        if let Some(column) = delta.column(col).cloned()
            && let Ok(c) = series_attempt_cast_to_geometry(&column)
        {
            let _ = delta.set_column(c);
        }
    }
    delta
}

// ---------------------------------------------------------------------------------------------
// filter_existing

/// The `get_data()` request `filter_existing` issues for the backtrack frame.
#[derive(Clone, Debug, PartialEq)]
pub struct BacktrackRequest {
    /// `begin` (a datetime, an int, or `Null`).
    pub begin: Value,
    /// `end` (a datetime, an int, or `Null`).
    pub end: Value,
    /// `params`: unique index values per index column (`none_if_null` applied).
    pub params: IndexMap<String, Vec<Value>>,
}

/// A backtrack request's `params` as `build_where` params: integers, floats and booleans keep
/// their type, nulls become `None` and everything else its `str()`.
pub fn backtrack_params(req: &BacktrackRequest) -> meerschaum_core::Map {
    req.params
        .iter()
        .map(|(k, vals)| {
            let items = vals
                .iter()
                .map(|v| match v {
                    v if v.is_na() => meerschaum_core::Value::Null,
                    Value::Int(i) => meerschaum_core::Value::Int(*i),
                    Value::Float(f) => meerschaum_core::Value::Float(*f),
                    Value::Bool(b) => meerschaum_core::Value::Bool(*b),
                    other => meerschaum_core::Value::Str(other.py_str()),
                })
                .collect();
            (k.clone(), meerschaum_core::Value::List(items))
        })
        .collect()
}

/// The pipe attributes `filter_existing` reads.
#[derive(Clone, Debug)]
pub struct FilterExistingParams {
    /// `pipe.columns` (role → column).
    pub columns: IndexMap<String, String>,
    /// `parameters['dtypes']` (configured dtypes; the datetime axis type comes from here).
    pub configured_dtypes: IndexMap<String, String>,
    /// `Pipe.get_dtypes()` and friends, for enforcement.
    pub dtypes_ctx: PipeDtypesContext,
    pub autoincrement: bool,
    pub autotime: bool,
    /// `Pipe.static` (disables the mixed int/float → numeric rule).
    pub static_: bool,
    pub include_unchanged_columns: bool,
    pub date_bound_only: bool,
    /// Run `Pipe.enforce_dtypes` on the input, backtrack, delta and update frames.
    pub enforce_dtypes: bool,
    /// `pipes:sync:filter_params_index_limit` (default 250).
    pub filter_params_index_limit: usize,
    /// The pipe's columns whose null-like strings are values
    /// (`meerschaum_core::dtypes::null_marker_text_columns`): the backtrack request matches them
    /// as text and the diff compares them as text. Empty: v4's rule everywhere.
    pub literal_null_markers: Vec<String>,
}

/// `(unseen, update, delta)`.
pub type FilterExistingResult = (Frame, Frame, Frame);

/// [`FilterExistingParams::literal_null_markers`] of a pipe: its declared text columns and its
/// text index columns (`columns`: role → column).
pub fn literal_null_markers(
    columns: &IndexMap<String, String>,
    ctx: &PipeDtypesContext,
) -> Vec<String> {
    meerschaum_core::dtypes::null_marker_text_columns(
        ctx.explicit_dtypes.iter(),
        columns.values(),
        |c| ctx.dtypes.get(c).cloned(),
    )
}

/// Min and max of a column's non-null values in one pass (datetimes and ints compare natively).
/// Values that do not compare tie, and the first of tied values is kept.
fn column_bounds(data: &ColumnData) -> (Value, Value) {
    let compare = |a: &Value, b: &Value| match (a, b) {
        (Value::Datetime(x), Value::Datetime(y)) => x.utc.cmp(&y.utc),
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Date(x), Value::Date(y)) => x.cmp(y),
        (Value::Str(x), Value::Str(y)) => x.cmp(y),
        _ => Ordering::Equal,
    };
    let values = data.values_ref();
    let mut present = values.iter().filter(|v| !v.is_na());
    let Some(first) = present.next() else {
        return (Value::Null, Value::Null);
    };
    let (mut min, mut max) = (first, first);
    for v in present {
        if compare(v, min).is_lt() {
            min = v;
        }
        if compare(v, max).is_gt() {
            max = v;
        }
    }
    (min.clone(), max.clone())
}

/// `_get_delta_bounds(min_dt_val, max_dt_val, dt_type, dt_col)`.
pub fn get_delta_bounds(
    min_val: &Value,
    max_val: &Value,
    dt_type: Option<&str>,
    dt_col: Option<&str>,
) -> (Value, Value) {
    let is_dt_type = dt_type.is_some_and(|t| are_dtypes_equal(t, "datetime"));
    let coerce = |v: &Value| -> Value {
        if v.is_na() {
            return Value::Null;
        }
        if is_dt_type {
            return match crate::cast::to_datetime(v, true, None) {
                Ok(Value::Datetime(d)) => Value::Datetime(d),
                Ok(Value::Int(i)) => Value::Int(i),
                Ok(_) => Value::Null,
                Err(_) => {
                    if let Value::Int(i) = v {
                        // `pd.to_datetime(int, utc=True)` reads nanoseconds since the epoch.
                        return crate::value::DateTimeValue::from_timestamp(
                            *i,
                            polars::prelude::TimeUnit::Nanoseconds,
                            Some(crate::value::TzInfo::Utc),
                        )
                        .map(Value::Datetime)
                        .unwrap_or(Value::Null);
                    }
                    Value::Null
                }
            };
        }
        v.clone()
    };
    let keep = |v: Value| -> Value {
        match v {
            Value::Datetime(_) | Value::Int(_) => v,
            _ => Value::Null,
        }
    };
    let min_dt = keep(coerce(min_val));
    let max_dt = keep(coerce(max_val));
    let int_axis = dt_type.is_some_and(|t| t.to_lowercase().contains("int"));
    let minute = 60_000_000;
    let mut begin = match &min_dt {
        Value::Datetime(d) => {
            let rounded = round_time(d, minute, RoundTo::Down);
            let mut b = rounded.clone();
            b.utc = rounded
                .utc
                .checked_sub_signed(Duration::minutes(1))
                // PARITY: Python catches OverflowError at years 1..9999; chrono accepts
                // year zero, which would send an invalid PostgreSQL backtrack bound.
                .filter(|bound| (1..=9999).contains(&bound.year()))
                .unwrap_or(rounded.utc);
            Value::Datetime(b)
        }
        _ if int_axis => min_dt.clone(),
        _ => Value::Null,
    };
    let _ = dt_col;
    let end = match &max_dt {
        Value::Datetime(d) => {
            let mut e = round_time(d, minute, RoundTo::Down);
            e.utc += Duration::minutes(1);
            Value::Datetime(e)
        }
        Value::Int(i) if int_axis => Value::Int(i + 1),
        _ => Value::Null,
    };
    match (&begin, &end) {
        (Value::Datetime(b), Value::Datetime(e)) if b.utc > e.utc => {
            let mut nb = e.clone();
            nb.utc -= Duration::minutes(1);
            begin = Value::Datetime(nb);
        }
        (Value::Int(b), Value::Int(e)) if b > e => begin = Value::Int(e - 1),
        _ => {}
    }
    (begin, end)
}

/// The distinct values in first-seen order, or `None` once there are more than `limit`.
fn unique_in_order(values: &[Value], limit: usize) -> Option<Vec<Value>> {
    let mut seen: HashSet<&Value> = HashSet::new();
    let mut out = Vec::new();
    for v in values {
        if seen.insert(v) {
            if out.len() == limit {
                return None;
            }
            out.push(v.clone());
        }
    }
    Some(out)
}

/// `get_empty_df()`: an empty frame with the incoming columns plus the pipe's dtypes.
fn get_empty_df(df: Option<&Frame>, params: &FilterExistingParams) -> Frame {
    let mut dtypes: IndexMap<String, String> = df.map(|d| d.dtypes()).unwrap_or_default();
    if params.dtypes_ctx.enforce {
        for (c, t) in &params.dtypes_ctx.dtypes {
            dtypes.insert(c.clone(), t.clone());
        }
    }
    let pd: IndexMap<String, String> = dtypes
        .iter()
        .map(|(c, t)| (c.clone(), to_pandas_dtype(t)))
        .collect();
    add_missing_cols(&Frame::empty(), &pd)
}

/// Left merge of `left` with `right` on `on` (NA keys match), returning for each output row the
/// left row index and whether it matched (`both`) — one row per matching right row.
fn left_merge_indices(left: &Frame, right: &Frame, on: &[String]) -> Vec<(usize, Option<usize>)> {
    let right_keys = row_keys(right, on);
    let mut index: HashMap<Vec<Value>, Vec<usize>> = HashMap::new();
    for (i, k) in right_keys.into_iter().enumerate() {
        index.entry(k).or_default().push(i);
    }
    let mut out = Vec::new();
    for (i, k) in row_keys(left, on).into_iter().enumerate() {
        match index.get(&k) {
            Some(matches) => out.extend(matches.iter().map(|m| (i, Some(*m)))),
            None => out.push((i, None)),
        }
    }
    out
}

/// pandas' `merge(on=...)` refuses key columns whose datetimes do not match: a timezone-aware
/// column against a timezone-naive one, or a datetime column against a numeric, boolean, string
/// or bytes one (`_maybe_coerce_merge_keys`). v4 lets the `ValueError` escape from
/// `Pipe.filter_existing()`, so a `sync()` of a timezone-naive axis into a UTC table raises.
///
/// With `tz_must_agree == false` the timezone rule is skipped: `filter_unseen_df` puts every
/// datetime column of both frames in UTC before its own merge.
///
/// PARITY: only the datetime rules are modeled (`object` columns, which `infer_objects()` could
/// not narrow, are not compared). The message is pandas' own: left (new rows) dtype first.
fn check_merge_keys(
    left: &Frame,
    right: &Frame,
    on: &[String],
    tz_must_agree: bool,
) -> Result<(), EnforceError> {
    use crate::merge_dtype::Class;
    if left.is_empty() || right.is_empty() {
        return Ok(());
    }
    for col in on {
        let (Ok(l), Ok(r)) = (left.data(col), right.data(col)) else {
            continue;
        };
        let (lk, rk) = (column_kind(l), column_kind(r));
        let comparable = |c: Class| {
            matches!(
                c,
                Class::Int | Class::Float | Class::Bool | Class::Str | Class::Bytes
            )
        };
        let mismatch = match (lk.class, rk.class) {
            (Class::Datetime, Class::Datetime) => {
                tz_must_agree && lk.dtype.contains(',') != rk.dtype.contains(',')
            }
            (Class::Datetime, other) | (other, Class::Datetime) => comparable(other),
            _ => false,
        };
        if mismatch {
            let shown = |k: &Kind| {
                if tz_must_agree || k.class != Class::Datetime || k.dtype.contains(',') {
                    k.dtype.clone()
                } else {
                    // `filter_unseen_df` has already made the datetimes UTC-aware.
                    k.dtype.replace(']', ", UTC]")
                }
            };
            return Err(EnforceError::Raised(format!(
                "You are trying to merge on {} and {} columns for key '{col}'. \
                 If you wish to proceed you should use pd.concat",
                shown(&lk),
                shown(&rk)
            )));
        }
    }
    Ok(())
}

/// `Pipe.filter_existing(df, ...)` with the instance access factored out: `get_backtrack`
/// receives the `get_data()` request and returns the backtrack frame (or `None`).
pub fn filter_existing(
    input: PipeInput,
    params: &FilterExistingParams,
    get_backtrack: impl FnOnce(&BacktrackRequest) -> Option<Frame>,
) -> Result<FilterExistingResult, EnforceError> {
    let enforce = |f: Frame| pipe_enforce_dtypes(PipeInput::Frame(f), &params.dtypes_ctx);
    let mut df = match input {
        PipeInput::Frame(f) if !params.enforce_dtypes => f,
        other => pipe_enforce_dtypes(other, &params.dtypes_ctx)?,
    };
    let columns = params.columns.clone();
    let primary = columns.get("primary").filter(|c| !c.is_empty()).cloned();
    let dt_col = columns.get("datetime").filter(|c| !c.is_empty()).cloned();
    let dt_type = dt_col.as_ref().map(|c| {
        params
            .configured_dtypes
            .get(c)
            .cloned()
            .unwrap_or_else(|| "datetime".into())
    });

    // PARITY: v4 drops an all-null autoincrement / autotime column and then pops the column
    // *name* from the role-keyed `columns` dict, which is a no-op
    // (meerschaum/core/Pipe/_sync.py, `filter_existing`).
    if let Some(pk) = &primary
        && params.autoincrement
        && df.contains(pk)
        && df.data(pk)?.is_null_mask().iter().all(|n| *n)
    {
        df.drop(pk);
    }
    if let Some(dt) = &dt_col
        && params.autotime
        && df.contains(dt)
        && df.data(dt)?.is_null_mask().iter().all(|n| *n)
    {
        df.drop(dt);
    }

    if df.is_empty() {
        return Ok((df.clone(), df.clone(), df));
    }
    if params.autoincrement
        && primary.is_some()
        && primary == dt_col
        && !dt_col.as_ref().is_some_and(|c| df.contains(c))
    {
        let empty = get_empty_df(Some(&df), params);
        let df = if params.enforce_dtypes {
            enforce(df)?
        } else {
            df
        };
        return Ok((df.clone(), empty, df));
    }
    if params.autotime && dt_col.as_ref().is_some_and(|c| !df.contains(c)) {
        let empty = get_empty_df(Some(&df), params);
        let df = if params.enforce_dtypes {
            enforce(df)?
        } else {
            df
        };
        return Ok((df.clone(), empty, df));
    }

    let (min_val, max_val) = match &dt_col {
        Some(c) if df.contains(c) => column_bounds(df.data(c)?),
        _ => (Value::Null, Value::Null),
    };
    let (begin, end) = get_delta_bounds(&min_val, &max_val, dt_type.as_deref(), dt_col.as_deref());

    let mut req_params: IndexMap<String, Vec<Value>> = IndexMap::new();
    if !params.date_bound_only {
        let index_cols: Vec<String> = match &primary {
            Some(pk) => vec![pk.clone()],
            None => columns.values().cloned().collect(),
        };
        for col in index_cols {
            if !df.contains(&col) || Some(&col) == dt_col.as_ref() || req_params.contains_key(&col)
            {
                continue;
            }
            let values = df.data(&col)?.values_ref();
            if let Some(uniques) = unique_in_order(&values, params.filter_params_index_limit) {
                let values = if params.literal_null_markers.contains(&col) {
                    uniques
                        .iter()
                        .map(|v| if v.is_na() { Value::Null } else { v.clone() })
                        .collect()
                } else {
                    uniques.iter().map(none_if_null).collect()
                };
                req_params.insert(col, values);
            }
        }
    }
    let request = BacktrackRequest {
        begin,
        end,
        params: req_params,
    };
    let Some(mut backtrack) = get_backtrack(&request) else {
        let empty = get_empty_df(Some(&df), params);
        return Ok((df.clone(), empty, df));
    };
    if params.enforce_dtypes {
        backtrack = enforce(backtrack)?;
    }

    let on_cols: Vec<String> = match &primary {
        Some(pk) => vec![pk.clone()],
        None => columns
            .iter()
            .filter(|(role, col)| {
                !col.is_empty() && role.as_str() != "value" && backtrack.contains(col)
            })
            .map(|(_, col)| col.clone())
            .collect(),
    };
    let self_dtypes: IndexMap<String, String> = if params.dtypes_ctx.enforce {
        params.dtypes_ctx.dtypes.clone()
    } else {
        IndexMap::new()
    };
    let on_cols_dtypes: IndexMap<String, String> = self_dtypes
        .iter()
        .filter(|(c, _)| on_cols.contains(c))
        .map(|(c, t)| (c.clone(), to_pandas_dtype(t)))
        .collect();
    let unseen_dtypes: IndexMap<String, String> = self_dtypes
        .iter()
        .map(|(c, t)| (c.clone(), to_pandas_dtype(t)))
        .collect();
    if !params.dtypes_ctx.enforce {
        // Without enforcement v4 hands `filter_unseen_df` no dtypes to cast to, so its merge sees
        // the frames as they are.
        let common: Vec<String> = df
            .names()
            .into_iter()
            .filter(|c| backtrack.contains(c))
            .collect();
        check_merge_keys(&df, &backtrack, &common, false)?;
    }
    let mut delta = add_missing_cols(
        &filter_unseen_df(
            Some(&backtrack),
            &df,
            &FilterUnseenOptions {
                dtypes: Some(unseen_dtypes),
                coerce_mixed_numerics: !params.static_,
                literal_null_markers: params.literal_null_markers.clone(),
            },
        ),
        &on_cols_dtypes,
    );
    if params.enforce_dtypes {
        delta = enforce(delta)?;
    }
    for (col, typ) in &on_cols_dtypes {
        for frame in [&mut delta, &mut backtrack] {
            let data = frame.data(col)?.clone();
            let casted = pandas_astype(col, &data, typ).map_err(EnforceError::Raised)?;
            frame.set(col, casted)?;
        }
    }

    // Serialize unhashable (dict / list) columns so they can be merged.
    let unhashable_delta = get_unhashable_cols(&delta);
    let unhashable_backtrack = get_unhashable_cols(&backtrack);
    for (frame, cols) in [
        (&mut delta, &unhashable_delta),
        (&mut backtrack, &unhashable_backtrack),
    ] {
        for col in cols {
            let values: Vec<Value> = frame
                .data(col)?
                .values()
                .iter()
                .map(|v| Value::Str(json_dumps_sorted(v)))
                .collect();
            frame.set(col, ColumnData::object(values))?;
        }
    }
    let casted_cols: Vec<String> = unhashable_delta
        .iter()
        .chain(unhashable_backtrack.iter())
        .cloned()
        .map(|c| (c, ()))
        .collect::<IndexMap<String, ()>>()
        .into_keys()
        .collect();
    let deserialize = |frame: &mut Frame| -> Result<(), EnforceError> {
        for col in &casted_cols {
            if let Ok(data) = frame.data(col) {
                let values: Vec<Value> = data
                    .values()
                    .into_iter()
                    .map(|v| match &v {
                        Value::Str(s) => serde_json::from_str(s).map(json_to_value).unwrap_or(v),
                        _ => v,
                    })
                    .collect();
                frame.set(col, apply_result(col, values))?;
            }
        }
        Ok(())
    };

    let cols = delta.names();
    let (unseen, mut update) = if on_cols.is_empty() {
        deserialize(&mut delta)?;
        (delta.clone(), get_empty_df(Some(&df), params))
    } else {
        check_merge_keys(&delta, &backtrack, &on_cols, true)?;
        let merged = left_merge_indices(&delta, &backtrack, &on_cols);
        deserialize(&mut delta)?;
        let unseen_ix: Vec<usize> = merged
            .iter()
            .filter(|(_, m)| m.is_none())
            .map(|(i, _)| *i)
            .collect();
        let update_ix: Vec<usize> = merged
            .iter()
            .filter(|(_, m)| m.is_some())
            .map(|(i, _)| *i)
            .collect();
        (
            delta.take(&unseen_ix).select(&cols)?,
            delta.take(&update_ix).select(&cols)?,
        )
    };

    if params.include_unchanged_columns && !on_cols.is_empty() {
        let update_names = update.names();
        let unchanged: Vec<String> = backtrack
            .names()
            .into_iter()
            .filter(|c| on_cols.contains(c) || !update_names.contains(c))
            .collect();
        if params.enforce_dtypes {
            update = enforce(update)?;
        }
        let left = backtrack.select(&unchanged)?;
        // Inner merge: left (backtrack) order, one row per matching update row.
        let right_keys = row_keys(&update, &on_cols);
        let mut index: HashMap<Vec<Value>, Vec<usize>> = HashMap::new();
        for (i, k) in right_keys.into_iter().enumerate() {
            index.entry(k).or_default().push(i);
        }
        let mut left_ix = Vec::new();
        let mut right_ix = Vec::new();
        for (i, k) in row_keys(&left, &on_cols).into_iter().enumerate() {
            if let Some(ms) = index.get(&k) {
                for m in ms {
                    left_ix.push(i);
                    right_ix.push(*m);
                }
            }
        }
        let mut merged = left.take(&left_ix);
        let right = update.take(&right_ix);
        for c in right.columns() {
            if on_cols.contains(&c.name) {
                continue;
            }
            merged.set_column(c.clone())?;
        }
        update = merged;
    }

    Ok((unseen, update, delta))
}

#[cfg(test)]
mod tests {
    use super::{column_bounds, get_delta_bounds, unique_in_order};
    use crate::value::{DateTimeValue, Value};
    use chrono::{Duration, NaiveDate};

    #[test]
    fn delta_bounds_keep_the_python_minimum_and_backtrack_other_datetimes() {
        let datetime = |year, month, day, hour, minute| {
            NaiveDate::from_ymd_opt(year, month, day)
                .unwrap()
                .and_hms_opt(hour, minute, 0)
                .unwrap()
        };
        for (minimum, expected_begin) in [
            (datetime(1, 1, 1, 0, 0), datetime(1, 1, 1, 0, 0)),
            (datetime(1, 1, 1, 0, 1), datetime(1, 1, 1, 0, 0)),
            (datetime(2024, 1, 1, 0, 0), datetime(2023, 12, 31, 23, 59)),
            (
                datetime(9999, 12, 31, 23, 58),
                datetime(9999, 12, 31, 23, 57),
            ),
        ] {
            let axis = Value::Datetime(DateTimeValue::utc(minimum));
            let (begin, end) = get_delta_bounds(&axis, &axis, Some("datetime64[ms]"), Some("ts"));
            let Value::Datetime(begin) = begin else {
                panic!("expected a datetime lower bound");
            };
            let Value::Datetime(end) = end else {
                panic!("expected a datetime upper bound");
            };
            assert_eq!(begin.utc, expected_begin);
            assert_eq!(end.utc, minimum + Duration::minutes(1));
        }
    }
    #[test]
    fn distinct_values_stop_past_the_limit() {
        let ints = |values: &[i64]| values.iter().map(|i| Value::Int(*i)).collect::<Vec<_>>();
        let values = ints(&[2, 1, 2, 3, 1, 3]);
        assert_eq!(unique_in_order(&values, 3), Some(ints(&[2, 1, 3])));
        assert_eq!(unique_in_order(&values, 2), None);
        assert_eq!(unique_in_order(&values, 0), None);
        assert_eq!(unique_in_order(&[], 0), Some(vec![]));
        // Every null is one value, whatever its kind; the first of equal values is kept.
        let mixed = [
            Value::NA,
            Value::Null,
            Value::Str("None".into()),
            Value::Float(f64::NAN),
            Value::Float(1.0),
            Value::Int(1),
        ];
        assert!(matches!(
            &unique_in_order(&mixed, 3).unwrap()[..],
            [Value::NA, Value::Str(_), Value::Float(_)]
        ));
    }

    #[test]
    fn bounds_keep_the_first_of_tied_values() {
        let bounds = |values: Vec<Value>| {
            let (min, max) = column_bounds(&crate::frame::Column::object("c", values).data);
            (min.py_str(), max.py_str())
        };
        let null = Value::Null.py_str();
        assert_eq!(bounds(vec![Value::NA, Value::NaT]), (null.clone(), null));
        assert_eq!(
            bounds([3, 1, 5, 2].map(Value::Int).to_vec()),
            ("1".into(), "5".into())
        );
        // Types that do not compare tie with whatever came first.
        let mixed = vec![
            Value::NA,
            Value::Str("b".into()),
            Value::Int(9),
            Value::Str("a".into()),
        ];
        assert_eq!(bounds(mixed), ("a".into(), "b".into()));
    }
}
