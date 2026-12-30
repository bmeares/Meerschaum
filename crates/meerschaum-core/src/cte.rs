//! Wrapping one SQL query as a `WITH` query of another, as text.
//!
//! In core because two layers need the same text: the SQL connector runs it, and the API's SQL
//! guard checks a pipe's definition as it will run. Indices are code-point indices into the query,
//! like Python string indices.

use crate::pyfmt::{indent, py_lstrip, py_rstrip, py_strip};

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn find_from(chars: &[char], needle: &[char], start: usize) -> Option<usize> {
    if needle.is_empty() || start > chars.len() {
        return None;
    }
    (start..=chars.len().saturating_sub(needle.len())).find(|&i| chars[i..].starts_with(needle))
}

/// Lowercase the query per character so indices line up with the original.
///
/// PARITY: Python lowercases the whole string (`query.lower()`), which can change the length of
/// a handful of non-ASCII characters (e.g. `'İ'`); this keeps one character per character.
fn lower_chars(query: &str) -> Vec<char> {
    query
        .chars()
        .map(|c| c.to_lowercase().next().unwrap_or(c))
        .collect()
}

/// `find_top_level_select_index(query, last)`: the code-point index of the first (or last)
/// top-level `SELECT`, skipping comments, string literals, quoted identifiers and parentheses.
pub fn find_top_level_select_index(query: &str, last: bool) -> Option<usize> {
    let q = lower_chars(query);
    let n = q.len();
    let mut depth: i64 = 0;
    let mut found = None;
    let mut i = 0;
    let select: Vec<char> = "select".chars().collect();
    while i < n {
        let ch = q[i];
        let nxt = if i + 1 < n { Some(q[i + 1]) } else { None };
        if ch == '-' && nxt == Some('-') {
            i = match find_from(&q, &['\n'], i) {
                None => n,
                Some(eol) => eol + 1,
            };
            continue;
        }
        if ch == '/' && nxt == Some('*') {
            i = match find_from(&q, &['*', '/'], i + 2) {
                None => n,
                Some(end) => end + 2,
            };
            continue;
        }
        if ch == '\'' {
            i += 1;
            while i < n {
                if q[i] == '\'' {
                    if i + 1 < n && q[i + 1] == '\'' {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            i += 1;
            continue;
        }
        if ch == '"' || ch == '`' {
            i = match find_from(&q, &[ch], i + 1) {
                None => n,
                Some(end) => end + 1,
            };
            continue;
        }
        if ch == '[' {
            i = match find_from(&q, &[']'], i + 1) {
                None => n,
                Some(end) => end + 1,
            };
            continue;
        }
        if ch == '(' {
            depth += 1;
            i += 1;
            continue;
        }
        if ch == ')' {
            depth -= 1;
            i += 1;
            continue;
        }
        if depth == 0 && ch == 's' && q[i..].starts_with(&select) {
            let before_ok = i == 0 || !is_word_char(q[i - 1]);
            let after_ok = i + 6 == n || !is_word_char(q[i + 6]);
            if before_ok && after_ok {
                if !last {
                    return Some(i);
                }
                found = Some(i);
                i += 6;
                continue;
            }
        }
        i += 1;
    }
    found
}

/// `get_leading_with_index(query)`: the index of a leading `WITH` (after whitespace and
/// comments), or `None`.
pub fn get_leading_with_index(query: &str) -> Option<usize> {
    let q = lower_chars(query);
    let n = q.len();
    let mut i = 0;
    while i < n {
        let ch = q[i];
        let nxt = if i + 1 < n { Some(q[i + 1]) } else { None };
        if matches!(ch, ' ' | '\t' | '\r' | '\n') {
            i += 1;
            continue;
        }
        if ch == '-' && nxt == Some('-') {
            i = match find_from(&q, &['\n'], i) {
                None => n,
                Some(eol) => eol + 1,
            };
            continue;
        }
        if ch == '/' && nxt == Some('*') {
            i = match find_from(&q, &['*', '/'], i + 2) {
                None => n,
                Some(end) => end + 2,
            };
            continue;
        }
        break;
    }
    let with: Vec<char> = "with".chars().collect();
    if i <= n && q[i..].starts_with(&with) && (i + 4 == n || !is_word_char(q[i + 4])) {
        return Some(i);
    }
    None
}

/// Slice a string by code-point indices.
pub fn char_slice(s: &str, start: usize, end: Option<usize>) -> String {
    let it = s.chars().skip(start);
    match end {
        Some(e) => it.take(e.saturating_sub(start)).collect(),
        None => it.collect(),
    }
}

/// `sub_query` as the `WITH` query `cte_name` (already quoted) of `parent_query`, both without
/// leading whitespace. `None`: `sub_query` starts with `WITH` but has no top-level `SELECT`.
pub fn wrap_with_cte(sub_query: &str, parent_query: &str, cte_name: &str) -> Option<String> {
    let lead = if get_leading_with_index(sub_query).is_some() {
        let select_index = find_top_level_select_index(sub_query, false)?;
        let definitions_raw = char_slice(sub_query, 0, Some(select_index));
        let mut definitions = py_rstrip(&definitions_raw).to_string();
        if definitions.ends_with(',') {
            definitions.pop();
            definitions = py_rstrip(&definitions).to_string();
        }
        let body_raw = char_slice(sub_query, select_index, None);
        let body = py_strip(&body_raw);
        format!(
            "{definitions}\n, {cte_name} AS (\n{}\n)",
            indent(body, "    ")
        )
    } else {
        format!("WITH {cte_name} AS (\n{}\n)", indent(sub_query, "    "))
    };

    let Some(parent_with_index) = get_leading_with_index(parent_query) else {
        return Some(format!("{lead}\n{parent_query}"));
    };
    // The parent query declares CTEs of its own: hoist them after the new definition.
    let prefix_raw = char_slice(parent_query, 0, Some(parent_with_index));
    let parent_prefix = py_rstrip(&prefix_raw);
    let rest_raw = char_slice(parent_query, parent_with_index + 4, None);
    let parent_rest = py_lstrip(&rest_raw);
    let prefix = if parent_prefix.is_empty() {
        String::new()
    } else {
        format!("{parent_prefix}\n")
    };
    Some(format!("{prefix}{lead}\n, {parent_rest}"))
}
