//! Integer and ISO datetime bounds with dependency-free timestamp conversion.

use super::{Result, error};
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq)]
pub enum Bound {
    Int(i64),
    Datetime(String),
}

impl serde::Serialize for Bound {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Int(n) => serializer.serialize_i64(*n),
            Self::Datetime(s) => serializer.serialize_str(s),
        }
    }
}

impl<'de> serde::Deserialize<'de> for Bound {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        bound(&value)
            .map_err(serde::de::Error::custom)?
            .ok_or_else(|| serde::de::Error::custom("null bound"))
    }
}

include!("../shared/bound.rs");

impl Bound {
    /// The ISO text of a datetime bound.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Bound::Datetime(s) => Some(s),
            Bound::Int(_) => None,
        }
    }
    /// A datetime bound as Unix seconds (a timestamp without an offset is UTC).
    pub fn timestamp(&self) -> Result<i64> {
        self.timestamp_millis().map(|ms| ms.div_euclid(1000))
    }
    /// A datetime bound as Unix milliseconds (a timestamp without an offset is UTC).
    pub fn timestamp_millis(&self) -> Result<i64> {
        match self {
            Bound::Datetime(text) => iso_millis(text)
                .ok_or_else(|| error(format!("'{text}' is not an ISO-8601 timestamp"))),
            Bound::Int(i) => Err(error(format!("{i} is an integer bound, not a datetime"))),
        }
    }
    /// The UTC datetime bound of Unix seconds (`2024-01-01T00:00:00+00:00`).
    pub fn from_timestamp(seconds: i64) -> Bound {
        let (days, secs) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
        let (year, month, day) = civil_from_days(days);
        Bound::Datetime(format!(
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}+00:00",
            secs / 3600,
            secs % 3600 / 60,
            secs % 60
        ))
    }
}

impl From<&str> for Bound {
    fn from(value: &str) -> Self {
        Bound::Datetime(value.into())
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = year - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

/// The date of days since 1970-01-01.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// Unix milliseconds of `YYYY-MM-DD[(T| )HH:MM[:SS[.fff]]][Z|±HH[:]MM]`.
fn iso_millis(text: &str) -> Option<i64> {
    let text = text.trim();
    let number = |s: &str| -> Option<i64> {
        (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse().ok())
            .flatten()
    };
    let (date, rest) = text.split_at(text.len().min(10));
    let mut parts = date.splitn(3, '-');
    let (year, month, day) = (
        number(parts.next()?)?,
        number(parts.next()?)?,
        number(parts.next()?)?,
    );
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let mut millis = days_from_civil(year, month, day) * 86_400_000;
    let rest = rest.strip_prefix(['T', 't', ' ']).unwrap_or(rest);
    if rest.is_empty() {
        return Some(millis);
    }
    let zone_at = rest
        .char_indices()
        .skip(1)
        .find(|(_, c)| matches!(c, 'Z' | 'z' | '+' | '-'))
        .map_or(rest.len(), |(i, _)| i);
    let (time, zone) = rest.split_at(zone_at);
    let mut fields = time.splitn(3, ':');
    let hours = number(fields.next()?)?;
    let minutes = number(fields.next().unwrap_or("0"))?;
    let seconds = fields.next().unwrap_or("0");
    let (seconds, fraction) = seconds.split_once('.').unwrap_or((seconds, ""));
    let seconds = number(seconds)?;
    let fraction = format!("{fraction:0<3}");
    millis += ((hours * 60 + minutes) * 60 + seconds) * 1000
        + if fraction.trim_end_matches('0').is_empty() {
            0
        } else {
            number(&fraction[..3])?
        };
    let offset = match zone {
        "" | "Z" | "z" => 0,
        zone => {
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            let digits: String = zone[1..].chars().filter(|c| *c != ':').collect();
            if digits.len() != 4 {
                return None;
            }
            sign * (number(&digits[..2])? * 60 + number(&digits[2..])?) * 60_000
        }
    };
    Some(millis - offset)
}

pub(super) fn bound(v: &Value) -> Result<Option<Bound>> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) if s.is_empty() => Ok(None),
        Value::String(s) => Ok(Some(Bound::Datetime(s.clone()))),
        _ => v
            .as_i64()
            .map(|n| Some(Bound::Int(n)))
            .ok_or_else(|| error("invalid bound")),
    }
}
