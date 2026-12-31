//! What only CockroachDB reads: tables by number, the rows of a statement, its `system` database.

use super::lexer::{DIALECTS, Token};
use super::policy::is_word;

const FLAVOR: &str = "cockroachdb";

/// Whether the server may be CockroachDB: `sql:main` keeps the flavor of its default settings for
/// every URI of PostgreSQL's family. PostgreSQL itself reads `[` only in and after arrays.
pub(super) fn is_possible(flavor: Option<&str>) -> bool {
    flavor.is_some_and(|flavor| {
        DIALECTS
            .iter()
            .any(|d| d.flavors.contains(&FLAVOR) && d.flavors.contains(&flavor))
    })
}

/// Whether a table of `system` holds accounts, or the SQL and values of others. Under another
/// flavor of the family, `system` can be a schema of the user's: only these names count.
pub(super) fn is_system_table(name: &str, flavor: Option<&str>) -> bool {
    flavor == Some(FLAVOR) || is_possible(flavor) && SYSTEM_TABLES.contains(&name)
}

const SYSTEM_TABLES: &[&str] = &[
    "active_session_history",
    "eventlog",
    "external_connections",
    "inspect_errors",
    "job_info",
    "job_message",
    "jobs",
    "join_tokens",
    "prepared_transactions",
    // `system.public.users`.
    "public",
    "rangelog",
    "scheduled_jobs",
    "statement_activity",
    "statement_bundle_chunks",
    "statement_diagnostics",
    "statement_diagnostics_requests",
    "statement_execution_insights",
    "statement_hints",
    "statement_statistics",
    "statements",
    "table_statistics",
    "task_payloads",
    "transaction_activity",
    "transaction_diagnostics",
    "transaction_execution_insights",
    "transaction_statistics",
    "users",
    "web_sessions",
];

/// The words of CockroachDB's `SHOW` that show other sessions' SQL and values of columns.
const SHOW_ROWS: &[&str] = &[
    "backup",
    "backups",
    "cluster",
    "external",
    "histogram",
    "job",
    "jobs",
    "local",
    "queries",
    "range",
    "ranges",
    "schedules",
    "sessions",
    "statements",
    "trace",
    "transactions",
];

/// `sql` with `[...]` as `:(...)`, which every reading takes for SQL and never for a quoted name
/// or a call: `[107 AS t]` becomes `:(107 AS t)`. A number right after `[` is written plainly.
pub(super) fn open_brackets(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut rest = sql;
    while let Some(at) = rest.find(['[', ']']) {
        out.push_str(&rest[..at]);
        let opens = rest[at..].starts_with('[');
        rest = &rest[at + 1..];
        out.push_str(if opens { ":(" } else { ")" });
        if opens {
            let spaces = rest.len() - rest.trim_start().len();
            out.push_str(&rest[..spaces]);
            rest = &rest[spaces..];
            if let Some((plain, end)) = plain_number(rest) {
                out.push_str(plain);
                rest = &rest[end..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// What stands for the number that `text` starts with, and where it ends. The lexer reads the
/// letters in `1e3`, `1_000` and `0x1F` as a name, as if a table had that number.
fn plain_number(text: &str) -> Option<(&'static str, usize)> {
    let end = text
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(text.len());
    let word = text[..end].to_ascii_lowercase();
    let digits = |s: &str| s.chars().all(|c| c.is_ascii_digit() || c == '_');
    let based = ["0x", "0o", "0b"]
        .iter()
        .find_map(|prefix| word.strip_prefix(prefix))
        .is_some_and(|s| s.chars().all(|c| c.is_ascii_hexdigit() || c == '_'));
    if !word.starts_with(|c: char| c.is_ascii_digit()) {
        None
    } else if based || digits(&word) {
        Some(("1", end))
    } else {
        let (whole, power) = word.split_once('e')?;
        (digits(whole) && digits(power)).then_some(("1.0", end))
    }
}

/// Whether SQL from [`open_brackets`] reads a table by its number (`[107 AS t]`) or the rows of a
/// `SHOW` (`[SHOW QUERIES]`, `WITH q AS (SHOW QUERIES)`).
pub(super) fn reads_unnamed_rows(tokens: &[Token]) -> bool {
    (0..tokens.len()).any(|index| {
        let name_follows = |i: usize| matches!(tokens.get(i), Some(Token::Ident { .. }));
        if is_word(tokens, Some(index), &["show"]) {
            let before = tokens[..index]
                .iter()
                .rposition(|token| *token != Token::Punct('('));
            return match before.map(|i| &tokens[i]) {
                None => (index + 1..tokens.len()).any(|i| is_word(tokens, Some(i), SHOW_ROWS)),
                Some(Token::Punct(':')) => name_follows(index + 1),
                Some(_) => {
                    before.is_some_and(|i| i + 1 < index)
                        && is_word(tokens, before, &["as", "materialized"])
                        && name_follows(index + 1)
                }
            };
        }
        if !matches!(
            tokens[index..],
            [
                Token::Punct(':'),
                Token::Punct('('),
                Token::Punct('0'..='9'),
                ..
            ]
        ) {
            return false;
        }
        let digits = tokens[index + 2..]
            .iter()
            .take_while(|token| matches!(token, Token::Punct('0'..='9')))
            .count();
        let next = index + 2 + digits;
        name_follows(next) || tokens.get(next) == Some(&Token::Punct('('))
    })
}
