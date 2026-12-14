//! Response serialization of pipe data: `to_json(df, date_format, date_unit, double_precision,
//! geometry_format)` (`GET .../data`), `df.to_csv(index=False)` (`GET .../csv`), documents
//! (`GET .../docs`) and `json_serialize_value` bounds.
//!
//! Cells go through `meerschaum_connector_api::wire::to_json_value` (the pandas `to_json` port) except
//! native datetime columns, which pandas renders itself: ISO 8601 with the `date_unit`'s
//! fractional digits and a `Z` suffix for tz-aware columns, or epoch integers in `date_unit`.

use std::fmt::Write as _;

use meerschaum_connector::DateBound;
use meerschaum_connector_api::wire::{ToJsonOptions, to_json_value, ujson_string};
use meerschaum_kernel::Frame;
use meerschaum_kernel::frame::ColumnData;
use meerschaum_kernel::serialize::GeometryFormat;
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};

/// `date_unit` (`s`, `ms`, `us`, `ns`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateUnit {
    /// Seconds.
    S,
    /// Milliseconds.
    Ms,
    /// Microseconds (the default).
    Us,
    /// Nanoseconds.
    Ns,
}

impl DateUnit {
    /// Parse `date_unit` (pandas raises `ValueError` otherwise).
    pub fn parse(s: &str) -> Option<DateUnit> {
        match s {
            "s" => Some(DateUnit::S),
            "ms" => Some(DateUnit::Ms),
            "us" => Some(DateUnit::Us),
            "ns" => Some(DateUnit::Ns),
            _ => None,
        }
    }
}

/// The options of `GET .../data`.
#[derive(Debug, Clone, Copy)]
pub struct DataJsonOptions {
    /// `date_format='epoch'` instead of `'iso'`.
    pub epoch: bool,
    /// `date_unit`.
    pub date_unit: DateUnit,
    /// `double_precision` (at most 15).
    pub double_precision: u32,
    /// `geometry_format`.
    pub geometry_format: GeometryFormat,
}

fn write_native_datetime(
    out: &mut String,
    dt: &DateTimeValue,
    aware: bool,
    opts: &DataJsonOptions,
) {
    let micros = dt.utc.and_utc().timestamp_micros();
    if opts.epoch {
        let v = match opts.date_unit {
            DateUnit::S => micros.div_euclid(1_000_000),
            DateUnit::Ms => micros.div_euclid(1_000),
            DateUnit::Us => micros,
            DateUnit::Ns => micros.saturating_mul(1_000),
        };
        let _ = write!(out, "{v}");
        return;
    }
    out.push('"');
    let _ = write!(out, "{}", dt.utc.format("%Y-%m-%dT%H:%M:%S"));
    let frac_micros = micros.rem_euclid(1_000_000);
    match opts.date_unit {
        DateUnit::S => {}
        DateUnit::Ms => {
            let _ = write!(out, ".{:03}", frac_micros / 1000);
        }
        DateUnit::Us => {
            let _ = write!(out, ".{frac_micros:06}");
        }
        DateUnit::Ns => {
            let _ = write!(out, ".{:09}", frac_micros * 1000);
        }
    }
    if aware {
        out.push('Z');
    }
    out.push('"');
}

#[cfg(test)]
fn native_datetime(dt: &DateTimeValue, aware: bool, opts: &DataJsonOptions) -> String {
    let mut out = String::with_capacity(32);
    write_native_datetime(&mut out, dt, aware, opts);
    out
}

/// `meerschaum.utils.dataframe.to_json(df, orient='records', ...)` for `GET .../data`.
pub fn data_to_json(df: &Frame, opts: &DataJsonOptions) -> String {
    let wire_opts = ToJsonOptions {
        columns_orient: false,
        double_precision: opts.double_precision.min(15),
        geometry_format: opts.geometry_format,
        epoch_dates: opts.epoch,
    };
    let columns: Vec<(String, bool, bool, &ColumnData)> = df
        .columns()
        .iter()
        .map(|c| {
            let dtype = c.data.dtype_str();
            let native_dt =
                matches!(c.data, ColumnData::Native(_)) && dtype.starts_with("datetime64");
            let aware = native_dt && dtype.contains(',');
            let mut key_prefix = ujson_string(&c.name);
            key_prefix.push(':');
            (key_prefix, native_dt, aware, &c.data)
        })
        .collect();
    let height = df.height();
    let est = height
        .saturating_mul(columns.len().saturating_mul(24).max(2))
        .saturating_add(2)
        .min(16 * 1024 * 1024);
    let mut out = String::with_capacity(est);
    out.push('[');
    for i in 0..height {
        if i > 0 {
            out.push(',');
        }
        out.push('{');
        for (j, (key_prefix, native_dt, aware, data)) in columns.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            out.push_str(key_prefix);
            let v = data.value_ref(i);
            match v.as_ref() {
                KValue::Datetime(dt) if *native_dt => {
                    write_native_datetime(&mut out, dt, *aware, opts);
                }
                other => {
                    out.push_str(&to_json_value(other, &wire_opts));
                }
            }
        }
        out.push('}');
    }
    out.push(']');
    out
}

/// `csv.QUOTE_MINIMAL` quoting directly into `out`.
fn write_csv_quoted(out: &mut String, s: &str) {
    if s.contains([',', '"', '\n', '\r']) {
        out.push('"');
        for ch in s.chars() {
            if ch == '"' {
                out.push('"');
            }
            out.push(ch);
        }
        out.push('"');
    } else {
        out.push_str(s);
    }
}

/// Write one CSV cell as pandas' `to_csv` writes it (`str()` of the value, nulls empty,
/// timestamps as `str(pd.Timestamp)`).
fn write_csv_cell(out: &mut String, v: &KValue) {
    if v.is_na() {
        return;
    }
    match v {
        KValue::Str(s) => write_csv_quoted(out, s),
        KValue::Int(i) => {
            let _ = write!(out, "{i}");
        }
        KValue::Bool(b) => out.push_str(if *b { "True" } else { "False" }),
        KValue::Float(f) => out.push_str(&meerschaum_core::pyfmt::float_repr(*f)),
        other => write_csv_quoted(out, &other.py_str()),
    }
}

#[cfg(test)]
fn csv_cell(v: &KValue) -> String {
    let mut out = String::new();
    write_csv_cell(&mut out, v);
    out
}

#[cfg(test)]
fn csv_quote(s: &str) -> String {
    let mut out = String::new();
    write_csv_quoted(&mut out, s);
    out
}

/// `df.to_csv(index=False)`.
pub fn to_csv(df: &Frame) -> String {
    let cols = df.columns();
    let height = df.height();
    let est = height
        .saturating_mul(cols.len().saturating_mul(12).max(2))
        .saturating_add(cols.len().saturating_mul(12))
        .min(16 * 1024 * 1024);
    let mut out = String::with_capacity(est);
    for (j, col) in cols.iter().enumerate() {
        if j > 0 {
            out.push(',');
        }
        write_csv_quoted(&mut out, &col.name);
    }
    out.push('\n');
    for i in 0..height {
        for (j, col) in cols.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            let v = col.data.value_ref(i);
            write_csv_cell(&mut out, v.as_ref());
        }
        out.push('\n');
    }
    out
}

/// `json_serialize_value(bound)`: `isoformat()` for timestamps, the integer otherwise.
pub fn bound_json(b: &Option<DateBound>) -> meerschaum_core::Value {
    match b {
        None => meerschaum_core::Value::Null,
        Some(DateBound::Int(i)) => meerschaum_core::Value::Int(*i),
        Some(DateBound::Datetime(dt)) => meerschaum_core::Value::Str(dt.isoformat()),
    }
}

/// Python's `str(bound)` (`2024-01-01 00:00:00+00:00`).
pub fn bound_str(b: &DateBound) -> String {
    b.py_str()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn pandas_native_datetimes() {
        let dt = DateTimeValue::utc(
            NaiveDate::from_ymd_opt(2024, 1, 2)
                .unwrap()
                .and_hms_milli_opt(12, 30, 0, 250)
                .unwrap(),
        );
        let mut o = DataJsonOptions {
            epoch: false,
            date_unit: DateUnit::Us,
            double_precision: 15,
            geometry_format: GeometryFormat::WkbHex,
        };
        assert_eq!(
            native_datetime(&dt, true, &o),
            "\"2024-01-02T12:30:00.250000Z\""
        );
        o.date_unit = DateUnit::Ms;
        assert_eq!(
            native_datetime(&dt, false, &o),
            "\"2024-01-02T12:30:00.250\""
        );
        o.date_unit = DateUnit::S;
        assert_eq!(native_datetime(&dt, true, &o), "\"2024-01-02T12:30:00Z\"");
        o.epoch = true;
        assert_eq!(native_datetime(&dt, true, &o), "1704198600");
        o.date_unit = DateUnit::Ms;
        assert_eq!(native_datetime(&dt, true, &o), "1704198600250");
    }

    #[test]
    fn csv_quoting() {
        assert_eq!(csv_quote("a,b"), "\"a,b\"");
        assert_eq!(csv_quote("plain"), "plain");
        assert_eq!(csv_cell(&KValue::Float(1e20)), "1e+20");
        assert_eq!(csv_cell(&KValue::Null), "");
    }
}
