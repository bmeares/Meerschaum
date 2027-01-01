//! Python-compatible formatting and parsing helpers.
//!
//! Several Meerschaum behaviors are defined by Python's own serializers: `MRSM{}` substitution
//! rewrites a `json.dumps` string, `{{ Pipe() }}` templating inserts `json.dumps` / `str()` output,
//! and the `Pipe(...)` argument syntax is parsed with `ast.literal_eval`. This module reproduces
//! those functions for [`Value`]s, plus the Python string semantics the SQL query builders depend
//! on (`str.isspace` / `strip` / `splitlines`, `textwrap.dedent` / `indent` (CPython 3.14),
//! `str.format` with named fields, `datetime.__str__` / `isoformat`).
//!
//! Every crate uses these helpers; none keeps its own copy.

use chrono::{DateTime, Datelike, FixedOffset, NaiveDateTime, Offset, Timelike, Utc};

mod literals;
mod widths;

pub use literals::{literal_eval, literal_eval_constant, parse_arguments_str, string_to_dict};
pub use widths::{collapse_widths, ratio_distribute, ratio_reduce};

use crate::value::{Map, Value};

/// Python's `repr(float)` (and `json.dumps` for finite floats).
pub fn float_repr(f: f64) -> String {
    if f.is_nan() {
        return "nan".to_string();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0" } else { "0.0" }.to_string();
    }
    // Rust's `{:e}` yields the shortest round-trip digits, like Python's `repr` (mode 'r').
    let sci = format!("{:e}", f.abs());
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let sign = if f < 0.0 { "-" } else { "" };
    let decpt = exp + 1;
    if decpt <= -4 || decpt > 16 {
        // Exponent notation: d[.ddd]e+XX
        let mut out = String::from(sign);
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.abs()));
        out
    } else if decpt <= 0 {
        format!(
            "{sign}0.{}{}",
            "0".repeat(usize::try_from(-decpt).unwrap_or(0)),
            digits
        )
    } else {
        let decpt = usize::try_from(decpt).unwrap_or(0);
        if digits.len() <= decpt {
            format!("{sign}{}{}.0", digits, "0".repeat(decpt - digits.len()))
        } else {
            format!("{sign}{}.{}", &digits[..decpt], &digits[decpt..])
        }
    }
}

/// Separator and indentation style for [`json_dumps`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonStyle {
    /// `json.dumps(x)`: `', '` and `': '`.
    Default,
    /// `json.dumps(x, separators=(',', ':'))`.
    Compact,
    /// `json.dumps(x, indent=n)`: `','` plus newlines and `': '`.
    Indent(usize),
}

/// Python's `json.dumps(value, ensure_ascii=..., ...)` for [`Value`]s.
pub fn json_dumps(value: &Value, style: JsonStyle, ensure_ascii: bool) -> String {
    let mut out = String::new();
    write_json(value, style, ensure_ascii, 0, &mut out);
    out
}

/// Python's `json.dumps` of a string (with `ensure_ascii`).
pub fn json_dumps_str(s: &str, ensure_ascii: bool) -> String {
    let mut out = String::new();
    write_json_str(s, ensure_ascii, &mut out);
    out
}

fn write_json_str(s: &str, ensure_ascii: bool, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c if ensure_ascii && !(' '..='~').contains(&c) => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{:04x}", unit));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A float as `json.dumps` writes it (`NaN`, `Infinity` and `-Infinity` included).
pub fn json_float(f: f64) -> String {
    if f.is_nan() {
        "NaN".to_string()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity" } else { "-Infinity" }.to_string()
    } else {
        float_repr(f)
    }
}

fn write_json(value: &Value, style: JsonStyle, ascii: bool, level: usize, out: &mut String) {
    let (item_sep, key_sep) = match style {
        JsonStyle::Default => (", ", ": "),
        JsonStyle::Compact => (",", ":"),
        JsonStyle::Indent(_) => (",", ": "),
    };
    let newline = |out: &mut String, level: usize| {
        if let JsonStyle::Indent(n) = style {
            out.push('\n');
            out.push_str(&" ".repeat(n * level));
        }
    };
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int(i) => out.push_str(&i.to_string()),
        Value::Float(f) => out.push_str(&json_float(*f)),
        Value::Str(s) => write_json_str(s, ascii, out),
        Value::List(items) => {
            if items.is_empty() {
                out.push_str("[]");
                return;
            }
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(item_sep);
                }
                newline(out, level + 1);
                write_json(item, style, ascii, level + 1, out);
            }
            newline(out, level);
            out.push(']');
        }
        Value::Map(map) => {
            if map.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push('{');
            for (i, (k, v)) in map.iter().enumerate() {
                if i > 0 {
                    out.push_str(item_sep);
                }
                newline(out, level + 1);
                write_json_str(k, ascii, out);
                out.push_str(key_sep);
                write_json(v, style, ascii, level + 1, out);
            }
            newline(out, level);
            out.push('}');
        }
    }
}

/// Python's `repr(str)`.
pub fn str_repr(s: &str) -> String {
    let quote = if s.contains('\'') && !s.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::new();
    out.push(quote);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if !is_printable(c) => {
                let code = c as u32;
                if code < 0x100 {
                    out.push_str(&format!("\\x{code:02x}"));
                } else if code < 0x10000 {
                    out.push_str(&format!("\\u{code:04x}"));
                } else {
                    out.push_str(&format!("\\U{code:08x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Approximation of Python's `str.isprintable()` for a single character.
///
/// Python consults the full Unicode database; this covers control, format, separator and
/// private-use characters, which is what appears in practice.
fn is_printable(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    if c.is_control() || c.is_whitespace() {
        return false;
    }
    let code = c as u32;
    !matches!(
        code,
        0xAD | 0x600..=0x605 | 0x61C | 0x6DD | 0x70F | 0x200B..=0x200F | 0x202A..=0x202E
            | 0x2060..=0x2064 | 0x2066..=0x206F | 0xFEFF | 0xFFF9..=0xFFFB
            | 0xE000..=0xF8FF | 0xF0000..=0x10FFFF | 0xD800..=0xDFFF
    )
}

/// Python's `repr()` of a [`Value`].
pub fn py_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(b) => if *b { "True" } else { "False" }.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => float_repr(*f),
        Value::Str(s) => str_repr(s),
        Value::List(items) => {
            let inner: Vec<String> = items.iter().map(py_repr).collect();
            format!("[{}]", inner.join(", "))
        }
        Value::Map(map) => {
            let inner: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{}: {}", str_repr(k), py_repr(v)))
                .collect();
            format!("{{{}}}", inner.join(", "))
        }
    }
}

/// Python's `str()` of a [`Value`] (strings unquoted, everything else `repr`).
pub fn py_str(value: &Value) -> String {
    match value {
        Value::Str(s) => s.clone(),
        other => py_repr(other),
    }
}

/// Python's `int(str)` for base-10 strings: surrounding whitespace, an optional sign, and
/// single underscores between digits are accepted.
pub fn parse_py_int(s: &str) -> Option<i64> {
    let t = py_strip(s);
    let (neg, body) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    if !valid_digit_run(body, |c| c.is_ascii_digit()) {
        return None;
    }
    let digits: String = body.chars().filter(|c| *c != '_').collect();
    let v: i64 = digits.parse().ok()?;
    Some(if neg { -v } else { v })
}

/// `True` if `s` is a non-empty run of digits with single underscores between digits.
fn valid_digit_run(s: &str, is_digit: impl Fn(char) -> bool) -> bool {
    if s.is_empty() || s.starts_with('_') || s.ends_with('_') || s.contains("__") {
        return false;
    }
    s.chars().all(|c| c == '_' || is_digit(c))
}

/// Python's `float(str)`.
pub fn parse_py_float(s: &str) -> Option<f64> {
    let t = py_strip(s);
    let lower = t.to_ascii_lowercase();
    let (neg, body) = match lower.as_bytes().first()? {
        b'-' => (true, &lower[1..]),
        b'+' => (false, &lower[1..]),
        _ => (false, lower.as_str()),
    };
    let v = match body {
        "inf" | "infinity" => f64::INFINITY,
        "nan" => f64::NAN,
        _ => {
            // Validate underscores: only between digits.
            let b = body.as_bytes();
            for (i, ch) in b.iter().enumerate() {
                if *ch == b'_' {
                    let prev_ok = i > 0 && b[i - 1].is_ascii_digit();
                    let next_ok = i + 1 < b.len() && b[i + 1].is_ascii_digit();
                    if !prev_ok || !next_ok {
                        return None;
                    }
                }
            }
            let cleaned: String = body.chars().filter(|c| *c != '_').collect();
            if cleaned.is_empty()
                || !cleaned
                    .chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | '+' | '-'))
            {
                return None;
            }
            cleaned.parse::<f64>().ok()?
        }
    };
    Some(if neg { -v } else { v })
}

/// Port of `meerschaum.utils.misc.is_int`: `float(s).is_integer()`.
pub fn is_int(s: &str) -> bool {
    parse_py_float(s).is_some_and(|f| f.is_finite() && f.fract() == 0.0)
}

/// Python's `int(value)` for a [`Value`] (`int` of a float truncates; strings are parsed).
pub fn py_int(value: &Value) -> Option<i64> {
    match value {
        Value::Int(i) => Some(*i),
        Value::Bool(b) => Some(i64::from(*b)),
        Value::Float(f) if f.is_finite() => Some(f.trunc() as i64),
        Value::Str(s) => parse_py_int(s),
        _ => None,
    }
}

/// The key `json.dumps` writes for a non-string dict key (`1` -> `"1"`, `True` -> `"true"`).
pub fn json_key(key: &Value) -> String {
    match key {
        Value::Str(s) => s.clone(),
        Value::Null => "null".to_string(),
        Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => json_float(*f),
        other => py_repr(other),
    }
}

// ---------------------------------------------------------------------------------------------
// Python string semantics (`str.isspace`, `strip`, `splitlines`, `textwrap`, `str.format`)
// ---------------------------------------------------------------------------------------------

/// CPython's `str.isspace()` for one character.
///
/// This differs from [`char::is_whitespace`] for U+001C..U+001F, which Python treats as
/// whitespace (bidirectional class B/S).
pub fn py_isspace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n'
            | '\u{0b}'
            | '\u{0c}'
            | '\r'
            | '\u{1c}'
            | '\u{1d}'
            | '\u{1e}'
            | '\u{1f}'
            | ' '
            | '\u{85}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'
            ..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}'
    )
}

/// `str.isspace()` for a whole string (`False` for the empty string).
pub fn py_str_isspace(s: &str) -> bool {
    !s.is_empty() && s.chars().all(py_isspace)
}

/// `str.strip()` with no arguments.
pub fn py_strip(s: &str) -> &str {
    s.trim_matches(py_isspace)
}

/// `str.lstrip()` with no arguments.
pub fn py_lstrip(s: &str) -> &str {
    s.trim_start_matches(py_isspace)
}

/// `str.rstrip()` with no arguments.
pub fn py_rstrip(s: &str) -> &str {
    s.trim_end_matches(py_isspace)
}

/// `str.splitlines(keepends)`, splitting on every boundary Python recognizes.
pub fn py_splitlines(s: &str, keepends: bool) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes_len = s.len();
    let mut start = 0;
    let mut iter = s.char_indices().peekable();
    while let Some((i, c)) = iter.next() {
        let is_break = matches!(
            c,
            '\n' | '\r'
                | '\u{0b}'
                | '\u{0c}'
                | '\u{1c}'
                | '\u{1d}'
                | '\u{1e}'
                | '\u{85}'
                | '\u{2028}'
                | '\u{2029}'
        );
        if !is_break {
            continue;
        }
        let mut end = i + c.len_utf8();
        if c == '\r'
            && let Some(&(_, '\n')) = iter.peek()
        {
            iter.next();
            end += 1;
        }
        out.push(if keepends {
            &s[start..end]
        } else {
            &s[start..i]
        });
        start = end;
    }
    if start < bytes_len {
        out.push(&s[start..]);
    }
    out
}

/// `textwrap.dedent` as implemented in CPython 3.14.
///
/// The margin is the common `' '`/`'\t'` prefix of the lexicographically smallest and largest
/// non-blank lines; whitespace-only lines become empty.
pub fn dedent(text: &str) -> String {
    let lines: Vec<&str> = text.split('\n').collect();
    let non_blank: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| !l.is_empty() && !py_str_isspace(l))
        .collect();
    // Python compares strings by code point, which is also UTF-8 byte order.
    let l1 = non_blank.iter().min().copied().unwrap_or("");
    let l2 = non_blank.iter().max().copied().unwrap_or("");
    let l2_chars: Vec<char> = l2.chars().collect();
    let mut margin = 0usize;
    for (i, c) in l1.chars().enumerate() {
        margin = i;
        if l2_chars.get(i) != Some(&c) || !(c == ' ' || c == '\t') {
            break;
        }
    }
    let out: Vec<String> = lines
        .iter()
        .map(|l| {
            if py_str_isspace(l) {
                String::new()
            } else {
                l.chars().skip(margin).collect()
            }
        })
        .collect();
    out.join("\n")
}

/// `textwrap.indent(text, prefix)` with the default predicate.
pub fn indent(text: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(text.len() + prefix.len() * 4);
    for line in py_splitlines(text, true) {
        if !py_str_isspace(line) {
            out.push_str(prefix);
        }
        out.push_str(line);
    }
    out
}

/// `textwrap.dedent(s).lstrip().rstrip()`, the idiom used across `utils/sql.py`.
pub fn dedent_strip(s: &str) -> String {
    py_strip(&dedent(s)).to_string()
}

/// `str.format(**kwargs)` for templates with named fields only (`{name}`, `{{`, `}}`).
///
/// Unknown fields are left untouched (Python would raise `KeyError`; the crate's templates never
/// reference unknown fields).
pub fn py_format(template: &str, args: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(template.len() + 64);
    let mut chars = template.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '{' => {
                if let Some(&(_, '{')) = chars.peek() {
                    chars.next();
                    out.push('{');
                    continue;
                }
                let rest = &template[i + 1..];
                if let Some(close) = rest.find('}') {
                    let key = &rest[..close];
                    if let Some((_, val)) = args.iter().find(|(k, _)| *k == key) {
                        out.push_str(val);
                        // Skip the key and the closing brace.
                        for _ in 0..key.chars().count() + 1 {
                            chars.next();
                        }
                        continue;
                    }
                }
                out.push('{');
            }
            '}' => {
                if let Some(&(_, '}')) = chars.peek() {
                    chars.next();
                }
                out.push('}');
            }
            c => out.push(c),
        }
    }
    out
}

/// `repr(datetime.timedelta(microseconds=us))`.
pub(crate) fn timedelta_repr(us: i64) -> String {
    let days = us.div_euclid(86_400_000_000);
    let rest = us.rem_euclid(86_400_000_000);
    let (seconds, micro) = (rest / 1_000_000, rest % 1_000_000);
    let mut parts: Vec<String> = Vec::new();
    if days != 0 {
        parts.push(format!("days={days}"));
    }
    if seconds != 0 {
        parts.push(format!("seconds={seconds}"));
    }
    if micro != 0 {
        parts.push(format!("microseconds={micro}"));
    }
    if parts.is_empty() {
        parts.push("0".to_string());
    }
    format!("datetime.timedelta({})", parts.join(", "))
}

/// A Python `datetime.datetime`: naive or with a fixed UTC offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PyDateTime {
    /// `tzinfo is None`.
    Naive(NaiveDateTime),
    /// Timezone-aware with a fixed offset.
    Aware(DateTime<FixedOffset>),
}

impl PyDateTime {
    /// A UTC-aware datetime.
    pub fn utc(dt: DateTime<Utc>) -> Self {
        PyDateTime::Aware(dt.with_timezone(&Utc.fix()))
    }

    /// Whether `tzinfo is not None`.
    pub fn is_aware(&self) -> bool {
        matches!(self, PyDateTime::Aware(_))
    }

    /// The wall-clock (local) naive datetime.
    pub fn naive_local(&self) -> NaiveDateTime {
        match self {
            PyDateTime::Naive(n) => *n,
            PyDateTime::Aware(a) => a.naive_local(),
        }
    }

    /// Microseconds (Python datetimes have microsecond resolution).
    pub fn microsecond(&self) -> u32 {
        self.naive_local().nanosecond() / 1_000
    }

    /// `dt.astimezone(timezone.utc)` for aware values; naive values are returned unchanged.
    pub fn to_utc(&self) -> Self {
        match self {
            PyDateTime::Naive(_) => *self,
            PyDateTime::Aware(a) => PyDateTime::Aware(a.with_timezone(&Utc.fix())),
        }
    }

    /// `dt.replace(tzinfo=None)`.
    pub fn strip_tz(&self) -> Self {
        PyDateTime::Naive(self.naive_local())
    }

    fn date_time_part(&self, sep: char) -> String {
        let n = self.naive_local();
        let mut s = format!(
            "{:04}-{:02}-{:02}{}{:02}:{:02}:{:02}",
            n.year(),
            n.month(),
            n.day(),
            sep,
            n.hour(),
            n.minute(),
            n.second()
        );
        let us = self.microsecond();
        if us != 0 {
            s.push_str(&format!(".{:06}", us));
        }
        s
    }

    fn offset_part(&self) -> String {
        match self {
            PyDateTime::Naive(_) => String::new(),
            PyDateTime::Aware(a) => {
                let secs = a.offset().local_minus_utc();
                let sign = if secs < 0 { '-' } else { '+' };
                let secs = secs.abs();
                let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
                if s != 0 {
                    format!("{sign}{h:02}:{m:02}:{s:02}")
                } else {
                    format!("{sign}{h:02}:{m:02}")
                }
            }
        }
    }

    /// `str(dt)`: `YYYY-MM-DD HH:MM:SS[.ffffff][+HH:MM]`.
    pub fn py_str(&self) -> String {
        format!("{}{}", self.date_time_part(' '), self.offset_part())
    }

    /// `dt.isoformat()`: `YYYY-MM-DDTHH:MM:SS[.ffffff][+HH:MM]`.
    pub fn isoformat(&self) -> String {
        format!("{}{}", self.date_time_part('T'), self.offset_part())
    }

    /// `dt.strftime('%Y-%m-%d %H:%M:%S.%f')`.
    pub fn strftime_full(&self) -> String {
        let n = self.naive_local();
        format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
            n.year(),
            n.month(),
            n.day(),
            n.hour(),
            n.minute(),
            n.second(),
            self.microsecond()
        )
    }

    /// `dt.strftime('%Y%m%d%H%M%S')`.
    pub fn strftime_compact(&self) -> String {
        let n = self.naive_local();
        format!(
            "{:04}{:02}{:02}{:02}{:02}{:02}",
            n.year(),
            n.month(),
            n.day(),
            n.hour(),
            n.minute(),
            n.second()
        )
    }

    /// Parse Python's `isoformat()` output (the fixture encoding).
    pub fn parse_isoformat(s: &str) -> Option<Self> {
        if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
            return Some(PyDateTime::Aware(dt));
        }
        for fmt in ["%Y-%m-%dT%H:%M:%S%.f%:z", "%Y-%m-%d %H:%M:%S%.f%:z"] {
            if let Ok(dt) = DateTime::parse_from_str(s, fmt) {
                return Some(PyDateTime::Aware(dt));
            }
        }
        for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
            if let Ok(n) = NaiveDateTime::parse_from_str(s, fmt) {
                return Some(PyDateTime::Naive(n));
            }
        }
        None
    }
}

/// Python's `str.isupper()`: at least one cased character and no lowercase ones.
pub fn py_isupper(s: &str) -> bool {
    let mut cased = false;
    for c in s.chars() {
        if c.is_lowercase() {
            return false;
        }
        if c.is_uppercase() {
            cased = true;
        }
    }
    cased
}

/// Python's `repr(bytes)`.
pub fn bytes_repr(b: &[u8]) -> String {
    let quote = if b.contains(&b'\'') && !b.contains(&b'"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from("b");
    out.push(quote);
    for &c in b {
        match c {
            b'\\' => out.push_str("\\\\"),
            b'\t' => out.push_str("\\t"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            c if c == quote as u8 => {
                out.push('\\');
                out.push(c as char);
            }
            0x20..=0x7e => out.push(c as char),
            _ => out.push_str(&format!("\\x{c:02x}")),
        }
    }
    out.push(quote);
    out
}

/// Python's `repr()` of a JSON document parsed with `serde_json` (`{'a': 1, 'b': [True, None]}`).
///
/// Unlike converting to a [`Value`] first, integers beyond `i64` keep their digits.
pub fn py_repr_json(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "None".to_string(),
        serde_json::Value::Bool(b) => if *b { "True" } else { "False" }.to_string(),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(u) = n.as_u64() {
                u.to_string()
            } else {
                float_repr(n.as_f64().unwrap_or(f64::NAN))
            }
        }
        serde_json::Value::String(s) => str_repr(s),
        serde_json::Value::Array(a) => format!(
            "[{}]",
            a.iter().map(py_repr_json).collect::<Vec<_>>().join(", ")
        ),
        serde_json::Value::Object(o) => format!(
            "{{{}}}",
            o.iter()
                .map(|(k, v)| format!("{}: {}", str_repr(k), py_repr_json(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

// ---------------------------------------------------------------------------------------------
// Number and duration text (`f"{n:,}"`, `humanfriendly.format_timespan`), URL quoting
// ---------------------------------------------------------------------------------------------

/// `f"{n:,}"`: an integer with comma thousands separators.
pub fn thousands(n: impl Into<i128>) -> String {
    let n: i128 = n.into();
    let digits = n.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if n < 0 {
        out.push('-');
    }
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `humanfriendly.format_timespan(seconds)` (`detailed=False`, `max_units=3`), as
/// `interval_str(timedelta)` and the sync summaries use it.
pub fn format_timespan(seconds: f64) -> String {
    fn round_number(x: f64) -> String {
        let s = format!("{x:.2}");
        let s = s.trim_end_matches('0');
        s.trim_end_matches('.').to_string()
    }
    fn pluralize(count: &str, singular: &str) -> String {
        let n: f64 = count.parse().unwrap_or(0.0);
        if n.floor() == 1.0 {
            format!("{count} {singular}")
        } else {
            format!("{count} {singular}s")
        }
    }
    if seconds < 60.0 {
        return pluralize(&round_number(seconds), "second");
    }
    let units: [(&str, f64); 6] = [
        ("year", 31_536_000.0),
        ("week", 604_800.0),
        ("day", 86_400.0),
        ("hour", 3_600.0),
        ("minute", 60.0),
        ("second", 1.0),
    ];
    let mut remaining = seconds;
    let mut parts = Vec::new();
    for (i, (name, divider)) in units.iter().enumerate() {
        let count = remaining / divider;
        remaining %= divider;
        let text = if i + 1 < units.len() {
            (count.trunc() as i64).to_string()
        } else {
            round_number(count)
        };
        if text != "0" {
            parts.push(pluralize(&text, name));
        }
    }
    if parts.len() == 1 {
        return parts.remove(0);
    }
    parts.truncate(3);
    let last = parts.pop().unwrap_or_default();
    if parts.is_empty() {
        last
    } else {
        format!("{} and {last}", parts.join(", "))
    }
}

/// `urllib.parse.quote_plus(s)` with the default `safe=''`: unreserved characters
/// (`A-Za-z0-9_.-~`) stay, spaces become `+`, everything else is percent-encoded from UTF-8
/// with upper-case hex.
pub fn quote_plus(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thousands_matches_python_format_spec() {
        assert_eq!(thousands(0i64), "0");
        assert_eq!(thousands(999u64), "999");
        assert_eq!(thousands(1_234_567i64), "1,234,567");
        assert_eq!(thousands(-1000i64), "-1,000");
        assert_eq!(thousands(u64::MAX), "18,446,744,073,709,551,615");
        assert_eq!(thousands(i64::MIN), "-9,223,372,036,854,775,808");
    }

    #[test]
    fn format_timespan_matches_humanfriendly() {
        assert_eq!(format_timespan(0.48), "0.48 seconds");
        assert_eq!(format_timespan(1.0), "1 second");
        assert_eq!(format_timespan(1.5), "1.5 second");
        assert_eq!(format_timespan(0.0), "0 seconds");
        assert_eq!(format_timespan(61.0), "1 minute and 1 second");
        assert_eq!(format_timespan(3723.5), "1 hour, 2 minutes and 3.5 seconds");
        assert_eq!(format_timespan(90_061.0), "1 day, 1 hour and 1 minute");
    }

    #[test]
    fn quote_plus_matches_urllib() {
        assert_eq!(quote_plus("a b/c~d"), "a+b%2Fc~d");
        assert_eq!(quote_plus("p@ss:wörd"), "p%40ss%3Aw%C3%B6rd");
    }

    #[test]
    fn json_float_spells_non_finite_values_like_json_dumps() {
        assert_eq!(json_float(f64::NAN), "NaN");
        assert_eq!(json_float(f64::INFINITY), "Infinity");
        assert_eq!(json_float(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(json_float(1.5), "1.5");
    }

    #[test]
    fn float_reprs() {
        for (f, s) in [
            (1e16, "1e+16"),
            (1e-5, "1e-05"),
            (0.0001, "0.0001"),
            (1.5, "1.5"),
            (123456789.123, "123456789.123"),
            (-0.0, "-0.0"),
            (2.5e-300, "2.5e-300"),
            (1.0, "1.0"),
            (1e15, "1000000000000000.0"),
            (0.1 + 0.2, "0.30000000000000004"),
            (-12.0, "-12.0"),
            (1.0 / 60.0, "0.016666666666666666"),
            (1.0 / 86400.0, "1.1574074074074073e-05"),
            (123456789.125, "123456789.125"),
            (1e20, "1e+20"),
            (9007199254740993.0, "9007199254740992.0"),
        ] {
            assert_eq!(float_repr(f), s);
        }
    }

    #[test]
    fn json_and_repr() {
        let v = Value::from_json_str(r#"{"a": "é\u007f", "b": [1.0, null, true]}"#).unwrap();
        assert_eq!(
            json_dumps(&v, JsonStyle::Default, true),
            r#"{"a": "\u00e9\u007f", "b": [1.0, null, true]}"#
        );
        let v = Value::from_json_str(r#"{"a":"it's","b":"x\"y","c":"both'\"","d":"\u0000\té"}"#)
            .unwrap();
        assert_eq!(
            py_repr(&v),
            r#"{'a': "it's", 'b': 'x"y', 'c': 'both\'"', 'd': '\x00\té'}"#
        );
    }

    #[test]
    fn ints() {
        assert_eq!(parse_py_int(" +1_000 "), Some(1000));
        assert_eq!(parse_py_int("1__0"), None);
        assert!(is_int("4326.0"));
        assert!(!is_int("inf"));
        // Python strips `str.isspace()` characters, including U+001C..U+001F.
        assert_eq!(parse_py_int("\u{1c}7\u{1f}"), Some(7));
    }

    #[test]
    fn dedent_like_python() {
        assert_eq!(dedent("    a\n      b\n    c"), "a\n  b\nc");
        assert_eq!(dedent("  a\n\n  b"), "a\n\nb");
        assert_eq!(dedent("a\n    b"), "a\n    b");
        assert_eq!(dedent("   \n  x"), "\nx");
    }

    #[test]
    fn indent_like_python() {
        assert_eq!(indent("a\n\nb", "    "), "    a\n\n    b");
        assert_eq!(indent("a\r\nb\n", "  "), "  a\r\n  b\n");
    }

    #[test]
    fn format_fields() {
        assert_eq!(py_format("a {x} {{y}} {z}", &[("x", "1")]), "a 1 {y} {z}");
    }

    #[test]
    fn datetime_strings() {
        let dt = PyDateTime::parse_isoformat("2024-01-02T03:04:05.000006+00:00").unwrap();
        assert_eq!(dt.py_str(), "2024-01-02 03:04:05.000006+00:00");
        let n = PyDateTime::parse_isoformat("2024-01-02T03:04:05").unwrap();
        assert_eq!(n.isoformat(), "2024-01-02T03:04:05");
    }

    #[test]
    fn bytes_and_upper() {
        assert_eq!(bytes_repr(b"a\x00'"), "b\"a\\x00'\"");
        assert!(py_isupper("TEXT PRIMARY"));
        assert!(!py_isupper("Text"));
        assert!(!py_isupper("123"));
    }
}
