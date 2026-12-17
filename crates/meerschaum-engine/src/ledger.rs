//! The dirty-range ledger, edge cursors and the definition hash (§5.4).
//!
//! - A parent writes a [`LedgerEntry`] (a sequence number and the interval its sync changed,
//!   bucketed onto its epoch-aligned chunk grid) **before** committing data.
//! - Each edge keeps an [`EdgeCursor`]: the last parent sequence number the child consumed and
//!   the parent watermark at that moment. A child advances it only **after** its sync succeeds.
//! - During planning the unconsumed entries are combined into intervals ([`dirty_intervals`]),
//!   mapped onto the child's axis and grid ([`map_to_child`]) and drive `backfill`.
//! - Entries every child has consumed are compacted away ([`compaction_scope`], [`consumed`]),
//!   down to each parent's newest entry.

use chrono::{DateTime, Utc};
use meerschaum_core::dtypes::PrecisionUnit;
use meerschaum_core::success::Bound;
use meerschaum_core::{Map, Value};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use crate::axis::{Axis, AxisKind, Interval, Rounding, convert, grid_floor, occupied_cells, union};
use crate::graph::{EdgeOptions, EdgeRole};
use crate::node::PipeRef;

/// One row of the `mrsm:engine_ledger` pipe: datetime `created`, ids `pipe_ref` and `seq`,
/// columns `begin` and `end`. `begin` / `end` are `None` for pipes without a datetime column
/// (the entry carries only its sequence number).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// The parent that changed.
    pub pipe_ref: PipeRef,
    /// The per-pipe sequence number assigned by the instance (monotonically increasing).
    pub seq: i64,
    /// Inclusive lower bound of the changed interval (grid-aligned).
    pub begin: Option<Bound>,
    /// Exclusive upper bound of the changed interval (grid-aligned).
    pub end: Option<Bound>,
    /// When the entry was written (the Unix epoch when omitted in a fixture).
    #[serde(default = "crate::state::epoch")]
    pub created: DateTime<Utc>,
}

/// One row of the `mrsm:engine_cursors` pipe (primary key `(parent_ref, child_ref)`, upsert).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EdgeCursor {
    /// The parent.
    pub parent_ref: PipeRef,
    /// The child.
    pub child_ref: PipeRef,
    /// The last parent sequence number the child consumed.
    pub seq: i64,
    /// The parent's watermark when the cursor last moved.
    pub parent_watermark_at_cursor: Option<Bound>,
    /// The dependency role consumed by this cursor; older cursors are data dependencies.
    #[serde(default, skip_serializing_if = "EdgeRole::is_data")]
    pub role: EdgeRole,
}

/// Canonical JSON of a value: object keys sorted (by code point), no whitespace. Two parameter
/// trees that differ only in key order produce the same text.
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int(i) => out.push_str(&i.to_string()),
        Value::Float(f) => {
            out.push_str(&serde_json::to_string(f).unwrap_or_else(|_| "null".to_string()))
        }
        Value::Str(s) => out.push_str(&serde_json::to_string(s).expect("strings serialize")),
        Value::List(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        Value::Map(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).expect("strings serialize"));
                out.push(':');
                write_canonical(&m[k], out);
            }
            out.push('}');
        }
    }
}

/// The scheme prefix of [`definition_hash`]. A stored hash with a scheme this build does not
/// know was computed by a different scheme and is treated as unknown rather than as a change.
pub const DEFINITION_HASH_SCHEME: &str = "v3:";

/// The `v2:` scheme, which hashed `columns.{datetime,id,primary}`, `dtypes`, `fetch` and raw `sql`.
/// A stored `v2:` hash is compared against [`v2_definition_hash`] so upgrading never triggers a
/// spurious definition change, and is replaced by a `v3:` hash after the next successful sync.
pub const V2_DEFINITION_HASH_SCHEME: &str = "v2:";

/// The `v1:` scheme, which hashed `dtypes`, `fetch` and raw `sql` only. A stored `v1:` hash is
/// compared against [`legacy_definition_hash`] so upgrading never triggers a spurious definition
/// change, and is replaced by a `v3:` hash after the next successful sync.
pub const LEGACY_DEFINITION_HASH_SCHEME: &str = "v1:";

/// The parameters a definition change is detected in (`v3:` drops `dtypes` and normalizes SQL
/// comments and whitespace).
const DEFINITION_KEYS: [&str; 3] = ["columns", "fetch", "sql"];

/// The `columns` roles that are part of the definition: a changed or renamed `datetime`, `id` or
/// `primary` column changes what the table is keyed and ordered by. Other roles (`value`, custom
/// index roles) and a column set to `null` / `''` do not: adding an index must not trigger a
/// definition change.
const DEFINITION_COLUMN_ROLES: [&str; 3] = ["datetime", "id", "primary"];

/// `columns` as the definition hash sees it: each of [`DEFINITION_COLUMN_ROLES`] with its column
/// name, `null` when the role is unset (a null, empty or non-string value is unset).
fn definition_columns(columns: Option<&Value>) -> Value {
    let mut m = Map::new();
    for role in DEFINITION_COLUMN_ROLES {
        let column = match columns {
            Some(Value::Map(cols)) => match cols.get(role) {
                Some(Value::Str(name)) if !name.is_empty() => Value::Str(name.clone()),
                _ => Value::Null,
            },
            _ => Value::Null,
        };
        m.insert(role.to_string(), column);
    }
    Value::Map(m)
}

/// If `bytes[start..]` starts a PostgreSQL dollar-quote delimiter (`$$` or `$tag$` where `tag`
/// begins with an ASCII letter or `_` and continues with ASCII alphanumerics or `_`), return its
/// byte length (including both `$` delimiters).
fn dollar_quote_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    let next = *bytes.get(start + 1)?;
    if next == b'$' {
        return Some(2);
    }
    if !(next.is_ascii_alphabetic() || next == b'_') {
        return None;
    }
    let mut i = start + 2;
    while let Some(&b) = bytes.get(i) {
        if b == b'$' {
            return Some(i - start + 1);
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        i += 1;
    }
    None
}

/// Normalize a SQL string for `v3:` definition hashing: strip line comments (`-- ...`) and
/// (possibly nested) block comments (`/* ... */`), collapse runs of ASCII whitespace into a single
/// space, and trim leading/trailing whitespace while preserving content inside single-quoted
/// literals (`'...'` with `''` escapes), double-quoted identifiers (`"..."` with `""` escapes),
/// backtick identifiers (`` `...` ``), bracket identifiers (`[...]`), and PostgreSQL dollar-quoted
/// strings (`$tag$...$tag$`).
pub(crate) fn normalize_sql(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;
    let mut pending_space = false;

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }

        if pending_space {
            out.push(' ');
            pending_space = false;
        }

        if matches!(b, b'\'' | b'"' | b'`') {
            let quote = b;
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        if b == b'[' {
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == b']' {
                    if bytes.get(i + 1) == Some(&b']') {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        if b == b'$'
            && let Some(tag_len) = dollar_quote_tag_len(bytes, i)
        {
            let start = i;
            let tag = &sql[i..i + tag_len];
            i += tag_len;
            if let Some(rel) = sql[i..].find(tag) {
                i += rel + tag_len;
            } else {
                i = len;
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        let ch = sql[i..].chars().next().expect("i < len");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn normalized_fetch(fetch: Option<&Value>) -> Value {
    match fetch {
        Some(Value::Map(map)) => {
            let mut normalized = map.clone();
            if let Some(Value::Str(def)) = normalized.get("definition") {
                let norm = normalize_sql(def);
                normalized.insert("definition".to_string(), Value::Str(norm));
            }
            Value::Map(normalized)
        }
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

fn normalized_sql_value(sql: Option<&Value>) -> Value {
    match sql {
        Some(Value::Str(s)) => Value::Str(normalize_sql(s)),
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

/// The keys of the `v2:` scheme.
const V2_DEFINITION_KEYS: [&str; 4] = ["columns", "dtypes", "fetch", "sql"];

/// The keys of the `v1:` scheme.
const LEGACY_DEFINITION_KEYS: [&str; 3] = ["dtypes", "fetch", "sql"];

fn hash_map(m: Map, scheme: &str) -> String {
    let digest = Sha256::digest(canonical_json(&Value::Map(m)).as_bytes());
    let mut hex = String::with_capacity(scheme.len() + 64);
    hex.push_str(scheme);
    for byte in digest {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

/// The definition hash of a pipe's **registered** parameters: SHA-256 over the canonical JSON
/// of `{"columns": {"datetime", "id", "primary"}, "fetch": ..., "sql": ...}` (missing keys are
/// `null`, `dtypes` excluded, SQL in `sql` and `fetch.definition` comment/whitespace-normalized),
/// prefixed with the scheme (`v3:`). Templates and `MRSM{}` symlinks are hashed as written,
/// unresolved.
pub fn definition_hash(parameters: &Map) -> String {
    let mut m = Map::new();
    for key in DEFINITION_KEYS {
        let value = match key {
            "columns" => definition_columns(parameters.get("columns")),
            "fetch" => normalized_fetch(parameters.get("fetch")),
            "sql" => normalized_sql_value(parameters.get("sql")),
            _ => parameters.get(key).cloned().unwrap_or(Value::Null),
        };
        m.insert(key.to_string(), value);
    }
    hash_map(m, DEFINITION_HASH_SCHEME)
}

/// The `v2:` hash, over `columns.{datetime,id,primary}`, `dtypes`, raw `fetch`, and raw `sql`.
pub fn v2_definition_hash(parameters: &Map) -> String {
    let mut m = Map::new();
    for key in V2_DEFINITION_KEYS {
        let value = if key == "columns" {
            definition_columns(parameters.get("columns"))
        } else {
            parameters.get(key).cloned().unwrap_or(Value::Null)
        };
        m.insert(key.to_string(), value);
    }
    hash_map(m, V2_DEFINITION_HASH_SCHEME)
}

/// The `v1:` hash, over `dtypes`, raw `fetch`, and raw `sql` only.
pub fn legacy_definition_hash(parameters: &Map) -> String {
    let mut m = Map::new();
    for key in LEGACY_DEFINITION_KEYS {
        let value = parameters.get(key).cloned().unwrap_or(Value::Null);
        m.insert(key.to_string(), value);
    }
    hash_map(m, LEGACY_DEFINITION_HASH_SCHEME)
}

/// Whether a stored hash differs from the current parameters under the stored hash's scheme.
/// No stored hash, or a scheme this build does not know, is a baseline and not a change; a
/// stored `v1:` or `v2:` hash is compared with its own scheme so upgrading never triggers a
/// spurious definition change on an unmodified pipe.
pub fn definition_changed(stored: Option<&str>, parameters: &Map) -> bool {
    match stored {
        Some(s) if s.starts_with(DEFINITION_HASH_SCHEME) => s != definition_hash(parameters),
        Some(s) if s.starts_with(V2_DEFINITION_HASH_SCHEME) => s != v2_definition_hash(parameters),
        Some(s) if s.starts_with(LEGACY_DEFINITION_HASH_SCHEME) => {
            s != legacy_definition_hash(parameters)
        }
        _ => false,
    }
}

/// An entry's interval on its pipe's axis. Missing bounds, or bounds of the wrong kind, are
/// unbounded: an entry without an interval dirties everything.
pub fn entry_interval(entry: &LedgerEntry, axis: &Axis) -> Interval {
    if axis.kind == AxisKind::None {
        return Interval::full();
    }
    Interval::new(
        entry.begin.as_ref().and_then(|b| axis.pos(b)),
        entry.end.as_ref().and_then(|e| axis.pos(e)),
    )
}

/// The union of the intervals of unconsumed entries, on the parent's axis.
pub fn dirty_intervals<'a>(
    entries: impl IntoIterator<Item = &'a LedgerEntry>,
    parent_axis: &Axis,
) -> Vec<Interval> {
    union(entries.into_iter().map(|e| entry_interval(e, parent_axis)))
}

/// The intervals a sync's changed rows dirty: the epoch-aligned grid cells that hold at least
/// one changed datetime value, merged into contiguous runs (one ledger entry per run).
pub fn ledger_intervals(positions: impl IntoIterator<Item = i64>, axis: &Axis) -> Vec<Interval> {
    match axis.kind {
        AxisKind::None => vec![Interval::full()],
        _ => occupied_cells(positions, axis.chunk),
    }
}

/// Preserve exact changed extents while bounding ledger size to one entry per occupied chunk.
pub(crate) fn ledger_extents(
    positions: impl IntoIterator<Item = i64>,
    axis: &Axis,
) -> Vec<Interval> {
    if axis.kind == AxisKind::None {
        return vec![Interval::full()];
    }
    let mut extents = BTreeMap::<i64, (i64, i64)>::new();
    for position in positions {
        let extent = extents
            .entry(grid_floor(position, axis.chunk))
            .or_insert((position, position));
        extent.0 = extent.0.min(position);
        extent.1 = extent.1.max(position);
    }
    extents
        .into_values()
        .map(|(begin, end)| Interval::new(Some(begin), end.checked_add(1)))
        .collect()
}

/// Map a position from a parent's axis onto a child's axis. `axis_unit` is the edge's
/// override of the parent's integer unit.
pub fn map_position(
    pos: i64,
    parent: &Axis,
    child: &Axis,
    axis_unit: Option<PrecisionUnit>,
    rounding: Rounding,
) -> Option<i64> {
    match (parent.kind, child.kind) {
        (AxisKind::None, _) | (_, AxisKind::None) => None,
        (AxisKind::Datetime, AxisKind::Datetime) => Some(pos),
        (AxisKind::Int, AxisKind::Int) => {
            // Integer → integer converts only when both units are stated; otherwise the axes
            // are assumed to share a unit.
            match (axis_unit.or(parent.explicit_unit), child.explicit_unit) {
                (Some(from), Some(to)) => Some(convert(pos, from, to, rounding)),
                _ => Some(pos),
            }
        }
        _ => {
            let from = parent.unit(axis_unit)?;
            let to = child.unit(None)?;
            Some(convert(pos, from, to, rounding))
        }
    }
}

/// Map a parent's watermark onto the child's axis (floor).
pub fn map_watermark(
    watermark: &Bound,
    parent: &Axis,
    child: &Axis,
    options: &EdgeOptions,
) -> Option<i64> {
    if options.role == EdgeRole::Lookup {
        return None;
    }
    let pos = parent.pos(watermark)?;
    map_position(pos, parent, child, options.axis_unit, Rounding::Floor)
}

/// Map dirty parent intervals onto a child (§5.4): convert units across the edge, widen by the
/// edge's dependency window, then widen to the child's epoch-aligned chunk grid. With no
/// datetime axis on either side, any dirty range dirties the child's whole range.
///
/// The edge options describe the child's query: `lookback = N` means the child's row at `t`
/// reads parent rows in `[t − N, t]` (a trailing window), so a parent change in `[b, e)` dirties
/// the child in `[b, e + N)`; `lookahead = N` means it reads `[t, t + N]`, which dirties
/// `[b − N, e)`.
pub fn map_to_child(
    intervals: &[Interval],
    parent: &Axis,
    child: &Axis,
    options: &EdgeOptions,
) -> Vec<Interval> {
    map_changes(intervals, parent, child, options, true)
}

/// Map changed extents before deciding whether the change is a new tail or historical data.
pub(crate) fn mapped_changes(
    intervals: &[Interval],
    parent: &Axis,
    child: &Axis,
    options: &EdgeOptions,
) -> Vec<Interval> {
    map_changes(intervals, parent, child, options, false)
}

fn map_changes(
    intervals: &[Interval],
    parent: &Axis,
    child: &Axis,
    options: &EdgeOptions,
    widen: bool,
) -> Vec<Interval> {
    if intervals.is_empty() {
        return Vec::new();
    }
    if (options.role == EdgeRole::Lookup
        && options.lookback.is_none()
        && options.lookahead.is_none())
        || parent.kind == AxisKind::None
        || child.kind == AxisKind::None
    {
        return vec![Interval::full()];
    }
    let lookback = options.lookback.map_or(0, |x| x.to_units(child));
    let lookahead = options.lookahead.map_or(0, |x| x.to_units(child));
    union(intervals.iter().map(|iv| {
        let begin = iv
            .begin
            .and_then(|b| map_position(b, parent, child, options.axis_unit, Rounding::Floor));
        let end = iv
            .end
            .and_then(|e| map_position(e, parent, child, options.axis_unit, Rounding::Ceil));
        let interval = Interval::new(begin, end).extend(lookahead, lookback);
        if widen {
            interval.widen_to_grid(child.chunk)
        } else {
            interval
        }
    }))
}

/// The highest sequence number of a parent that may be pruned: the minimum cursor over its
/// consumers that have a cursor; `None` when none has one.
pub fn compaction_floor(cursor_seqs: impl IntoIterator<Item = Option<i64>>) -> Option<i64> {
    cursor_seqs.into_iter().flatten().min()
}

/// How to compact a parent's ledger on one instance, from the cursor lookups of its consumer
/// edges there: `Some(Some(floor))` through the lowest recorded cursor, `Some(None)` by the
/// unread window (only a parent with zero consumer edges), `None` to keep everything (a failed
/// lookup, or edges where no consumer has recorded a cursor yet). When some siblings have
/// recorded cursors and another has not run yet, [`compaction_floor`] uses the minimum recorded
/// cursor so an unrun sibling does not pin an active parent's ledger indefinitely.
pub fn compaction_scope<E>(
    cursor_seqs: impl IntoIterator<Item = Result<Option<i64>, E>>,
) -> Option<Option<i64>> {
    let mut edges = 0;
    let mut seqs = Vec::new();
    for seq in cursor_seqs {
        edges += 1;
        seqs.push(seq.ok()?);
    }
    if edges == 0 {
        return Some(None);
    }
    compaction_floor(seqs).map(Some)
}

/// Whether compaction may delete `entry` (unless it is its parent's newest): it is at or below
/// the floor, or, with no floor, created before `unread_since`.
pub fn consumed(entry: &LedgerEntry, floor: Option<i64>, unread_since: DateTime<Utc>) -> bool {
    match floor {
        Some(f) => entry.seq <= f,
        None => entry.created < unread_since,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::Extent;
    use chrono::{TimeDelta, TimeZone};

    #[test]
    fn changed_extents_do_not_round_new_tail_rows_back_to_a_chunk_start() {
        let axis = Axis::int("seq", None, 100, 0);
        assert_eq!(
            ledger_extents([108, 105, 107, 205], &axis),
            vec![
                Interval::new(Some(105), Some(109)),
                Interval::new(Some(205), Some(206)),
            ]
        );
        assert_eq!(
            ledger_extents([i64::MAX], &axis),
            vec![Interval::new(Some(i64::MAX), None)]
        );
    }

    fn dt(d: u32, h: u32) -> Bound {
        Bound::Datetime(Utc.with_ymd_and_hms(2026, 10, d, h, 0, 0).unwrap())
    }

    fn us(d: u32, h: u32) -> i64 {
        Utc.with_ymd_and_hms(2026, 10, d, h, 0, 0)
            .unwrap()
            .timestamp_micros()
    }

    #[test]
    fn hash_ignores_key_order_and_other_keys() {
        let a = Value::from_json_str(
            r#"{"sql": "SELECT 1", "fetch": {"a": 1, "b": 2}, "tags": ["x"]}"#,
        )
        .unwrap();
        let b = Value::from_json_str(r#"{"fetch": {"b": 2, "a": 1}, "sql": "SELECT 1"}"#).unwrap();
        let c = Value::from_json_str(r#"{"fetch": {"b": 2, "a": 1}, "sql": "SELECT 2"}"#).unwrap();
        let ha = definition_hash(a.as_map().unwrap());
        assert!(ha.starts_with("v3:") && ha.len() == 67);
        assert_eq!(ha, definition_hash(b.as_map().unwrap()));
        assert_ne!(ha, definition_hash(c.as_map().unwrap()));
        let a = a.as_map().unwrap();
        assert!(!definition_changed(None, a));
        assert!(!definition_changed(Some("v0:abc"), a));
        assert!(definition_changed(Some("v3:abc"), a));
        assert!(!definition_changed(Some(&ha), a));
        assert_eq!(
            canonical_json(&Value::from_json_str(r#"{"b": [1, 2.5, null], "a": "é"}"#).unwrap()),
            r#"{"a":"é","b":[1,2.5,null]}"#
        );
    }

    #[test]
    fn v3_drops_dtypes_from_definition_hash() {
        let json = |s: &str| Value::from_json_str(s).unwrap();
        let base =
            json(r#"{"columns": {"datetime": "ts"}, "dtypes": {"v": "int"}, "sql": "SELECT 1"}"#);
        let edited_dtypes = json(
            r#"{"columns": {"datetime": "ts"}, "dtypes": {"v": "numeric"}, "sql": "SELECT 1"}"#,
        );
        let no_dtypes = json(r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1"}"#);
        let stored = definition_hash(base.as_map().unwrap());
        assert!(!definition_changed(
            Some(&stored),
            edited_dtypes.as_map().unwrap()
        ));
        assert!(!definition_changed(
            Some(&stored),
            no_dtypes.as_map().unwrap()
        ));
    }

    #[test]
    fn normalize_sql_strips_comments_and_collapses_whitespace_while_preserving_literals() {
        assert_eq!(
            normalize_sql(
                "  -- leading\nSELECT   a,\n\t/* block /* nested */ comment */  b  FROM t -- trailing"
            ),
            "SELECT a, b FROM t"
        );
        assert_eq!(normalize_sql("SELECT/*c*/1"), "SELECT 1");
        assert_eq!(normalize_sql("SELECT--c\n1"), "SELECT 1");
        assert_eq!(
            normalize_sql("SELECT 'a  -- keep /* all */' AS s, 'it''s  spaced' FROM t"),
            "SELECT 'a  -- keep /* all */' AS s, 'it''s  spaced' FROM t"
        );
        assert_eq!(
            normalize_sql(r#"SELECT "my  col -- 1", "x""y  z" FROM t"#),
            r#"SELECT "my  col -- 1", "x""y  z" FROM t"#
        );
        assert_eq!(
            normalize_sql("SELECT `my  col /* 1 */`, `a``b  c` FROM t"),
            "SELECT `my  col /* 1 */`, `a``b  c` FROM t"
        );
        assert_eq!(
            normalize_sql("SELECT [my  col -- 1], [a]]b  c] FROM t"),
            "SELECT [my  col -- 1], [a]]b  c] FROM t"
        );
        assert_eq!(
            normalize_sql(
                "SELECT $$hello  -- keep\n/* nested */$$, $tag$a  $other$  b$tag$ FROM t"
            ),
            "SELECT $$hello  -- keep\n/* nested */$$, $tag$a  $other$  b$tag$ FROM t"
        );
        // Positional parameters are not dollar-quoted strings.
        assert_eq!(
            normalize_sql("SELECT $1 +   $2 -- comment"),
            "SELECT $1 + $2"
        );
        // UTF-8 literals and identifiers stay valid.
        assert_eq!(
            normalize_sql("SELECT 'café  -- 1' /* résumé */ AS über FROM t"),
            "SELECT 'café  -- 1' AS über FROM t"
        );
        // Unclosed constructs never panic or loop.
        assert_eq!(
            normalize_sql("SELECT 'unclosed  str"),
            "SELECT 'unclosed  str"
        );
        assert_eq!(normalize_sql("SELECT 1 /* unclosed"), "SELECT 1");
    }

    #[test]
    fn v3_normalizes_sql_and_fetch_definition_comments_and_whitespace() {
        let json = |s: &str| Value::from_json_str(s).unwrap();
        let clean = json(r#"{"sql": "SELECT a, b FROM t WHERE x = '  keep  '"}"#);
        let formatted = json(
            r#"{"sql": "-- query\nSELECT\n  a,\n  /* note /* inner */ */\n  b\nFROM   t\nWHERE x = '  keep  ' -- end"}"#,
        );
        let changed_literal = json(r#"{"sql": "SELECT a, b FROM t WHERE x = ' keep '"}"#);
        let h_clean = definition_hash(clean.as_map().unwrap());
        assert_eq!(h_clean, definition_hash(formatted.as_map().unwrap()));
        assert!(!definition_changed(
            Some(&h_clean),
            formatted.as_map().unwrap()
        ));
        assert!(definition_changed(
            Some(&h_clean),
            changed_literal.as_map().unwrap()
        ));

        let fetch_a =
            json(r#"{"fetch": {"definition": "SELECT 1 FROM t", "backtrack_minutes": 5}}"#);
        let fetch_b = json(
            r#"{"fetch": {"definition": "  SELECT /* c */ 1\nFROM   t  ", "backtrack_minutes": 5}}"#,
        );
        let fetch_c =
            json(r#"{"fetch": {"definition": "SELECT 2 FROM t", "backtrack_minutes": 5}}"#);
        let ha = definition_hash(fetch_a.as_map().unwrap());
        assert_eq!(ha, definition_hash(fetch_b.as_map().unwrap()));
        assert_ne!(ha, definition_hash(fetch_c.as_map().unwrap()));
    }

    #[test]
    fn columns_are_part_of_the_definition() {
        let json = |s: &str| Value::from_json_str(s).unwrap();
        let before = json(r#"{"columns": {"datetime": "ts", "id": "sensor"}, "sql": "SELECT 1"}"#);
        let after = json(r#"{"columns": {"datetime": "time", "id": "sensor"}, "sql": "SELECT 1"}"#);
        let reordered =
            json(r#"{"sql": "SELECT 1", "columns": {"id": "sensor", "datetime": "ts"}}"#);
        let (before, after, reordered) = (
            before.as_map().unwrap(),
            after.as_map().unwrap(),
            reordered.as_map().unwrap(),
        );
        let stored = definition_hash(before);
        assert!(definition_changed(Some(&stored), after));
        assert!(!definition_changed(Some(&stored), reordered));
        assert_ne!(stored, definition_hash(after));
    }

    #[test]
    fn only_the_datetime_id_and_primary_columns_are_part_of_the_definition() {
        let json = |s: &str| Value::from_json_str(s).unwrap();
        let base = json(r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1"}"#);
        let stored = definition_hash(base.as_map().unwrap());
        // Another role, a custom index role and an unset (null / empty) column are not a change.
        for same in [
            r#"{"columns": {"datetime": "ts", "value": "v"}, "sql": "SELECT 1"}"#,
            r#"{"columns": {"datetime": "ts", "station": "s"}, "sql": "SELECT 1"}"#,
            r#"{"columns": {"datetime": "ts", "id": null, "primary": ""}, "sql": "SELECT 1"}"#,
            r#"{"columns": {"datetime": "ts"}, "sql": "SELECT 1", "tags": ["x"]}"#,
        ] {
            let params = json(same);
            assert!(
                !definition_changed(Some(&stored), params.as_map().unwrap()),
                "{same}"
            );
        }
        // A new, renamed or removed datetime / id / primary is.
        for different in [
            r#"{"columns": {"datetime": "ts", "id": "sensor"}, "sql": "SELECT 1"}"#,
            r#"{"columns": {"datetime": "ts", "primary": "pk"}, "sql": "SELECT 1"}"#,
            r#"{"columns": {"datetime": "time"}, "sql": "SELECT 1"}"#,
            r#"{"sql": "SELECT 1"}"#,
        ] {
            let params = json(different);
            assert!(
                definition_changed(Some(&stored), params.as_map().unwrap()),
                "{different}"
            );
        }
    }

    #[test]
    fn legacy_v1_and_v2_hashes_compare_under_their_own_schemes() {
        let json = |s: &str| Value::from_json_str(s).unwrap();
        let params = json(
            r#"{"columns": {"datetime": "ts"}, "dtypes": {"v": "int"}, "sql": "SELECT  1 -- c"}"#,
        );
        let params = params.as_map().unwrap();

        let stored_v1 = legacy_definition_hash(params);
        assert!(stored_v1.starts_with("v1:"));
        // Upgrading never triggers a spurious change when parameters are unchanged.
        assert!(!definition_changed(Some(&stored_v1), params));
        let renamed_col = json(
            r#"{"columns": {"datetime": "time"}, "dtypes": {"v": "int"}, "sql": "SELECT  1 -- c"}"#,
        );
        assert!(!definition_changed(
            Some(&stored_v1),
            renamed_col.as_map().unwrap()
        ));
        let edited_sql =
            json(r#"{"columns": {"datetime": "ts"}, "dtypes": {"v": "int"}, "sql": "SELECT 2"}"#);
        assert!(definition_changed(
            Some(&stored_v1),
            edited_sql.as_map().unwrap()
        ));

        let stored_v2 = v2_definition_hash(params);
        assert!(stored_v2.starts_with("v2:"));
        assert!(!definition_changed(Some(&stored_v2), params));
        assert!(definition_changed(
            Some(&stored_v2),
            renamed_col.as_map().unwrap()
        ));
        assert!(definition_changed(
            Some(&stored_v2),
            edited_sql.as_map().unwrap()
        ));
    }

    #[test]
    fn maps_daily_ranges_with_lookback() {
        let hourly = Axis::datetime("ts", TimeDelta::hours(1), TimeDelta::zero());
        let daily = Axis::datetime("day", TimeDelta::days(1), TimeDelta::zero());
        let entry = LedgerEntry {
            pipe_ref: PipeRef::from_string("x"),
            seq: 1,
            begin: Some(dt(5, 3)),
            end: Some(dt(5, 4)),
            created: Utc::now(),
        };
        let dirty = dirty_intervals([&entry], &hourly);
        let mapped = map_to_child(&dirty, &hourly, &daily, &EdgeOptions::default());
        assert_eq!(mapped, vec![Interval::new(Some(us(5, 0)), Some(us(6, 0)))]);
        let opts = EdgeOptions {
            lookback: Some(Extent::Micros(
                TimeDelta::days(2).num_microseconds().unwrap(),
            )),
            ..Default::default()
        };
        // A two-day trailing window: the change on the 5th dirties the 5th through the 7th.
        let mapped = map_to_child(&dirty, &hourly, &daily, &opts);
        assert_eq!(mapped, vec![Interval::new(Some(us(5, 0)), Some(us(8, 0)))]);
        let opts = EdgeOptions {
            lookahead: Some(Extent::Micros(
                TimeDelta::days(2).num_microseconds().unwrap(),
            )),
            ..Default::default()
        };
        let mapped = map_to_child(&dirty, &hourly, &daily, &opts);
        assert_eq!(mapped, vec![Interval::new(Some(us(3, 0)), Some(us(6, 0)))]);
    }

    #[test]
    fn maps_epoch_millis_onto_datetime() {
        let mut ms = Axis::int("ts_ms", Some(PrecisionUnit::Millisecond), 86_400_000, 0);
        ms.derived_unit = Some(PrecisionUnit::Millisecond);
        let daily = Axis::datetime("ts", TimeDelta::days(1), TimeDelta::zero());
        let begin_ms = us(5, 0) / 1000;
        let iv = Interval::new(Some(begin_ms), Some(begin_ms + 86_400_000));
        assert_eq!(
            map_to_child(&[iv], &ms, &daily, &EdgeOptions::default()),
            vec![Interval::new(Some(us(5, 0)), Some(us(6, 0)))]
        );
        // Without a stated unit, the edge's `axis: {unit: s}` decides.
        let mut unitless = Axis::int("ts_s", None, 86_400, 0);
        unitless.derived_unit = Some(PrecisionUnit::Microsecond);
        let opts = EdgeOptions {
            axis_unit: Some(PrecisionUnit::Second),
            ..Default::default()
        };
        let begin_s = us(5, 0) / 1_000_000;
        let iv = Interval::new(Some(begin_s), Some(begin_s + 3600));
        assert_eq!(
            map_to_child(&[iv], &unitless, &daily, &opts),
            vec![Interval::new(Some(us(5, 0)), Some(us(6, 0)))]
        );
    }

    #[test]
    fn no_axis_dirties_everything() {
        let none = Axis::none();
        let daily = Axis::datetime("ts", TimeDelta::days(1), TimeDelta::zero());
        let iv = Interval::new(Some(0), Some(10));
        assert_eq!(
            map_to_child(&[iv], &none, &daily, &EdgeOptions::default()),
            vec![Interval::full()]
        );
        assert!(map_to_child(&[], &none, &daily, &EdgeOptions::default()).is_empty());
        assert_eq!(ledger_intervals([1, 2], &none), vec![Interval::full()]);
    }

    #[test]
    fn compaction() {
        assert_eq!(compaction_floor([Some(5), None, Some(3)]), Some(3));
        assert_eq!(compaction_floor([None, None]), None);
        let ok = |s: Option<i64>| Ok::<_, ()>(s);
        assert_eq!(
            compaction_scope([ok(Some(5)), ok(None), ok(Some(3))]),
            Some(Some(3))
        );
        assert_eq!(
            compaction_scope(Vec::<Result<Option<i64>, ()>>::new()),
            Some(None)
        );
        // Consumers without a cursor yet read from the start: no unread window for them.
        assert_eq!(compaction_scope([ok(None), ok(None)]), None);
        // Any failed cursor lookup aborts the compaction, partial or complete.
        assert_eq!(compaction_scope([ok(Some(5)), Err(()), ok(Some(9))]), None);
        assert_eq!(
            compaction_scope([Err::<Option<i64>, ()>(()), Err(())]),
            None
        );
        let now = Utc::now();
        let e = |seq, age_minutes| LedgerEntry {
            pipe_ref: PipeRef::from_string("x"),
            seq,
            begin: None,
            end: None,
            created: now - TimeDelta::minutes(age_minutes),
        };
        let hour_ago = now - TimeDelta::hours(1);
        assert!(consumed(&e(3, 0), Some(3), hour_ago));
        assert!(!consumed(&e(4, 600), Some(3), hour_ago));
        assert!(consumed(&e(4, 61), None, hour_ago));
        assert!(!consumed(&e(1, 59), None, hour_ago));
    }
}
