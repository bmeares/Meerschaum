//! CTE helpers: `find_top_level_select_index`, `get_leading_with_index`, `wrap_query_with_cte`,
//! `format_cte_subquery` (`meerschaum/utils/sql.py:2687-2940`).
//! The text handling is in [`meerschaum_core::cte`].

use crate::error::{Result, SqlError};
use crate::flavor::Flavor;
use crate::ident::sql_item_name;
pub(crate) use meerschaum_core::cte::char_slice;
use meerschaum_core::cte::wrap_with_cte;
pub use meerschaum_core::cte::{find_top_level_select_index, get_leading_with_index};
use meerschaum_core::pyfmt::py_lstrip;
use regex::Regex;
use std::sync::LazyLock;

/// `wrap_query_with_cte(sub_query, parent_query, flavor, cte_name)`.
pub fn wrap_query_with_cte(
    sub_query: &str,
    parent_query: &str,
    flavor: Flavor,
    cte_name: &str,
) -> Result<String> {
    let sub_query = py_lstrip(sub_query);
    let parent_query = py_lstrip(parent_query);
    let cte_name_quoted = sql_item_name(cte_name, flavor, None);

    if flavor.no_cte() {
        // PARITY 531-PARENT-PUSHDOWN: v4 replaces the name anywhere in the text, also inside a
        // string, a comment or a longer name (`utils/sql.py:2850`).
        let names = [cte_name_quoted.as_str(), cte_name];
        let subquery = format!("(\n{sub_query}\n) AS {cte_name_quoted}");
        let query = replace_tables(parent_query, flavor, &names, &subquery, false);
        return Ok(query.unwrap_or_else(|| parent_query.to_string()));
    }

    wrap_with_cte(sub_query, parent_query, &cte_name_quoted)
        .ok_or_else(|| SqlError::NoTopLevelSelect(sub_query.to_string()))
}

/// The names, strings and comments of a query, as `flavor` reads them.
fn tokens(flavor: Flavor) -> &'static Regex {
    static STANDARD: LazyLock<Regex> = LazyLock::new(|| {
        token_regex(
            r#""(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\]"#,
            r"--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'",
        )
    });
    // `--` needs a space after it, `"` quotes a string and `\` escapes a quote.
    static MYSQL: LazyLock<Regex> = LazyLock::new(|| {
        token_regex(
            r"`(?:``|[^`])*`",
            r#"--(?:[\x00-\x09\x0b-\x20\x7f][^\n]*|\n|$)|#[^\n]*|/\*.*?\*/|'(?:''|\\.|[^'\\])*'|"(?:""|\\.|[^"\\])*""#,
        )
    });
    if flavor.no_cte() { &MYSQL } else { &STANDARD }
}

fn token_regex(quoted_name: &str, other: &str) -> Regex {
    let name = format!(r"(?:{quoted_name}|[\w$]+)");
    Regex::new(&format!(r"(?s){other}|(?P<id>{name}(?:\.(?:{name}|\*))*)")).unwrap()
}

/// The functions whose arguments may contain `FROM`.
const FROM_ARGUMENT: [&str; 5] = ["extract", "trim", "substring", "overlay", "position"];

/// Whether `query` may name the table `target`, however it is quoted, qualified or capitalized.
pub(crate) fn mentions_table(query: &str, flavor: Flavor, target: &str) -> bool {
    let plain = |name: &str| name.trim_matches(['"', '`', '[', ']']).to_lowercase();
    let target = plain(target);
    tokens(flavor)
        .captures_iter(query)
        .filter_map(|captures| captures.name("id"))
        .any(|id| {
            plain(id.as_str()) == target || id.as_str().split('.').any(|p| plain(p) == target)
        })
}

/// `query` with each table called one of `names` (after `FROM` or `JOIN`) replaced by `table`,
/// and with `columns` the `name.` before a column too. `None` when there is no such table, when
/// `columns` is set and the name is also used in some other way (an alias, `FROM a, name`), or when
/// the query could be read in two ways: a replacement must not change what is a string or a comment.
pub(crate) fn replace_tables(
    query: &str,
    flavor: Flavor,
    names: &[&str],
    table: &str,
    columns: bool,
) -> Option<String> {
    // `[a]]b]` is one name on SQL Server, and `tokens` reads two. MySQL runs what is in `/*!`.
    let unclear: &[&str] = match flavor {
        Flavor::Mssql => &["]]"],
        Flavor::Mysql | Flavor::Mariadb => &["/*!", "/*M!"],
        _ => &[],
    };
    if unclear.iter().any(|text| query.contains(text)) {
        return None;
    }
    // `tokens` reads neither `$$...$$` nor `E'\''` as PostgreSQL and DuckDB do.
    if columns && !flavor.no_cte() && (query.matches('$').count() > 1 || query.contains("\\'")) {
        return None;
    }
    let mut out = String::new();
    let mut found = false;
    let mut last = 0;
    let mut relation = false;
    // The open parentheses: whether each is that of `EXTRACT(HOUR FROM ts)` or the like.
    let mut open: Vec<bool> = Vec::new();
    let mut before = "";
    let mut end = 0;
    for captures in tokens(flavor).captures_iter(query) {
        let all = captures.get(0).expect("the whole match");
        for c in query[end..all.start()].chars() {
            match c {
                '(' => open.push(FROM_ARGUMENT.iter().any(|f| before.eq_ignore_ascii_case(f))),
                ')' => drop(open.pop()),
                _ => {}
            }
            if !c.is_whitespace() {
                before = "";
            }
        }
        end = all.end();
        let Some(token) = captures.name("id") else {
            let text = &captures[0];
            let nested = text.starts_with("/*") && text[2..].contains("/*");
            if nested || text.starts_with("--") && text.trim_end().contains('\r') {
                return None;
            }
            continue;
        };
        let text = token.as_str();
        let matched = if relation {
            // `FROM E'...'` is a string, and a new quote must not join the one after it.
            let is_table =
                names.contains(&text) && !query[token.end()..].starts_with(['\'', '"', '`', ']']);
            found |= is_table;
            is_table.then_some(text)
        } else if columns && names.contains(&text) {
            return None;
        } else {
            // Qualified columns may precede the table reference in the SELECT list.
            names.iter().copied().find(|name| {
                columns
                    && text
                        .strip_prefix(name)
                        .is_some_and(|suffix| suffix.starts_with('.'))
            })
        };
        if let Some(prefix) = matched {
            out.push_str(&query[last..token.start()]);
            out.push_str(table);
            last = token.start() + prefix.len();
        }
        // Not a table: `EXTRACT(HOUR FROM ts)`, `a IS DISTINCT FROM b`.
        let from = text.eq_ignore_ascii_case("from")
            && open.last() != Some(&true)
            && !before.eq_ignore_ascii_case("distinct");
        relation = from || text.eq_ignore_ascii_case("join");
        before = text;
    }
    out.push_str(&query[last..]);
    found.then_some(out)
}

/// The `cols_to_select` argument of [`format_cte_subquery`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColsToSelect {
    /// A pre-quoted string inserted verbatim (default `'*'`).
    Raw(String),
    /// Column names to quote and join with commas.
    Columns(Vec<String>),
}

/// `format_cte_subquery(sub_query, flavor, sub_name, cols_to_select)`.
pub fn format_cte_subquery(
    sub_query: &str,
    flavor: Flavor,
    sub_name: &str,
    cols_to_select: &ColsToSelect,
) -> Result<String> {
    let quoted_sub_name = sql_item_name(sub_name, flavor, None);
    let cols_str = match cols_to_select {
        ColsToSelect::Raw(s) => s.clone(),
        ColsToSelect::Columns(cols) => cols
            .iter()
            .map(|c| sql_item_name(c, flavor, None))
            .collect::<Vec<_>>()
            .join(", "),
    };
    let parent_query = format!("SELECT {cols_str}\nFROM {quoted_sub_name}");
    wrap_query_with_cte(sub_query, &parent_query, flavor, sub_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docstring_example() {
        let sub = "WITH foo AS (SELECT 1 AS val) SELECT (val * 2) AS newval FROM foo";
        let parent = "SELECT newval * 3 FROM src";
        assert_eq!(
            wrap_query_with_cte(sub, parent, Flavor::Mssql, "src").unwrap(),
            "WITH foo AS (SELECT 1 AS val)\n, [src] AS (\n    SELECT (val * 2) AS newval FROM foo\n)\nSELECT newval * 3 FROM src"
        );
    }

    #[test]
    fn mysql_replaces_only_tables() {
        let wrap = |parent| wrap_query_with_cte("SELECT 1", parent, Flavor::Mysql, "src").unwrap();
        assert_eq!(
            wrap("SELECT `src`.a, 'src' FROM `src` -- FROM src"),
            "SELECT `src`.a, 'src' FROM (\nSELECT 1\n) AS `src` -- FROM src"
        );
        for parent in [
            "SELECT '--MRSM_SUBQUERY--' FROM a",
            "SELECT 1 # FROM src",
            "SELECT 'a\\' FROM src' FROM a",
            "SELECT \"a\\\" FROM src\" FROM a",
            "SELECT `x FROM src y` FROM a",
            "SELECT 1 /*! FROM src */",
            "SELECT 1 FROM src`a`",
        ] {
            assert_eq!(wrap(parent), parent);
        }
        assert_eq!(
            wrap("SELECT 1--1 FROM src"),
            "SELECT 1--1 FROM (\nSELECT 1\n) AS `src`"
        );
    }

    #[test]
    fn select_index() {
        assert_eq!(
            find_top_level_select_index("-- select\nSELECT 1", false),
            Some(10)
        );
        assert_eq!(
            find_top_level_select_index("WITH a AS (SELECT 1) SELECT * FROM a", true),
            Some(21)
        );
        assert_eq!(find_top_level_select_index("(SELECT 1)", false), None);
        assert_eq!(get_leading_with_index("  /* c */ with x"), Some(10));
        assert_eq!(get_leading_with_index("withx"), None);
    }
}
