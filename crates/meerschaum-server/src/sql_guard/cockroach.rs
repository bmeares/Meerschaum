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
    "cluster",
    "histogram",
    "job",
    "jobs",
    "local",
    "queries",
    "sessions",
    "statements",
    "trace",
    "transactions",
];

/// CockroachDB's `[107 AS t]` is the table with that number, `[SHOW QUERIES]` a statement's rows.
/// Most of these are read as one quoted name.
pub(super) fn reads_unnamed_rows(tokens: &[Token]) -> bool {
    let shows = is_word(tokens, Some(0), &["show"])
        && (1..tokens.len()).any(|index| is_word(tokens, Some(index), SHOW_ROWS));
    shows
        || (0..tokens.len()).any(|index| match &tokens[index] {
            Token::Ident { name, quoted: true } => {
                let (first, rest) = name.trim().split_once(' ').unwrap_or_default();
                first.eq_ignore_ascii_case("show")
                    || first.starts_with(|c: char| c.is_ascii_digit())
                        && first.chars().all(char::is_alphanumeric)
                        && rest
                            .trim()
                            .starts_with(|c: char| c.is_alphabetic() || c == '_')
            }
            Token::Punct('[') => {
                let digits = tokens[index + 1..]
                    .iter()
                    .take_while(|token| matches!(token, Token::Punct(c) if c.is_ascii_digit()))
                    .count();
                let next = tokens.get(index + 1 + digits);
                is_word(tokens, Some(index + 1), &["show"])
                    || digits > 0 && matches!(next, Some(Token::Ident { .. } | Token::Punct('(')))
            }
            _ => false,
        })
}
