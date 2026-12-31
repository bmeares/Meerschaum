//! The SQL guard: one scanner and one set of query policies for pipe definitions, MCP
//! `read_sql`, the canonical SQL source broker and native plugins' SQL host calls.
//!
//! A pipe's SQL runs with the source connector's database credentials, not the caller's, so
//! visibility alone cannot keep a definition or query from reading another team's table or
//! Meerschaum's internal tables. [`check_sql`] enforces one [`SqlPolicy`]:
//!
//! - **Pipe SQL definitions** ([`SqlPolicy::PipeDefinition`]): one statement, no `MRSM{...}` config symlinks,
//!   no Meerschaum internal tables (`mrsm_*`, `_mrsm_*`, `sqlite_dbpage`, protected instance
//!   tables) or functions that run query text, no tables of pipes the caller cannot see (bare,
//!   quoted, schema-qualified, or in string literals), and no catalog reads while hidden pipes
//!   exist.
//! - **Read-only API queries** ([`SqlPolicy::ReadOnlyApiQuery`]): one read-only statement (or a
//!   bare table name), v4's protected-table refusal, the internal-table refusal, plus the hidden
//!   table and catalog checks for non-administrators.
//! - **Read-only native plugin queries** ([`SqlPolicy::ReadOnlyHostQuery`]).
//! - **Read-only stdio queries** ([`SqlPolicy::ReadOnlyStdioQuery`]): v4's read-only check and
//!   protected-table refusal for local-trust callers.
//! - **Canonical SQL source-broker queries** ([`SqlPolicy::SourceBrokerQuery`]): read-only, no
//!   internal or hidden tables, only unqualified pure SQL functions, and no `FROM 'file'`.
//! - **Raw API SQL statements** ([`SqlPolicy::RawExec`]): native plugin `exec_sql` calls.
//!
//! The guard does not know the database flavor, and flavors disagree about what is a comment or
//! where a string ends: `#` starts a comment on MySQL but is an operator on PostgreSQL and a
//! temporary table on SQL Server; MySQL needs whitespace after `--`; PostgreSQL and SQL Server
//! nest block comments, the others close them at the first `*/`; MySQL reads `\` escapes in every
//! string, PostgreSQL only in `E'...'`. So every text is read the way each of those dialects
//! reads it, and every reading must pass. Names of Meerschaum's internal tables are refused
//! anywhere in the raw text, comments included.
//!
//! This is best-effort keyword/token scanning, not a full SQL parser: true isolation between
//! teams needs separate connectors (database users) per team, and untrusted read-only callers
//! should use a read-only database role.
//!
//! The submodules are private: `lexer` reads a text the way each SQL dialect does, `policy`
//! holds the checks each [`SqlPolicy`] runs, and this module exposes the interface.

mod cockroach;
mod lexer;
mod policy;
#[cfg(test)]
mod tests;

use std::fmt;

use meerschaum_core::cte::wrap_with_cte;
use meerschaum_core::pipe::is_internal_table;
use meerschaum_core::pyfmt::py_strip;
use meerschaum_core::{Map, Pipe, Value};

use lexer::{Readings, identifier_chains, plain_spaces};
use policy::{
    Step, check_config_reference, check_enclosed, check_hidden_tables, check_internal_tables,
    check_protected_tables, check_read_only, check_server_functions, check_source_broker,
    keeps_table_whole,
};

/// The parameter keys of a pipe's SQL definition, in the order `get_pipe_query` reads them
/// (`fetch.definition` first).
pub(crate) const DEFINITION_KEYS: &[&[&str]] = &[
    &["fetch", "definition"],
    &["definition"],
    &["query"],
    &["sql"],
];

/// v4's `PROTECTED_TABLES`: the instance tables `read_sql` and the pipe tools refuse.
pub(crate) const PROTECTED_TABLES: &[&str] =
    &["mrsm_pipes", "mrsm_plugins", "mrsm_tokens", "mrsm_users"];

/// v4's `_READ_ONLY_STARTS`: the first words of a read-only statement.
pub(crate) const READ_ONLY_STARTS: &[&str] = &[
    "desc", "describe", "explain", "select", "show", "table", "values", "with",
];

/// v4's `_MUTATING_KEYWORDS`.
pub(crate) const MUTATING_KEYWORDS: &[&str] = &[
    "alter",
    "analyze",
    "attach",
    "backup",
    "begin",
    "bulk",
    "call",
    "checkpoint",
    "cluster",
    "comment",
    "commit",
    "copy",
    "create",
    "deallocate",
    "delete",
    "detach",
    "discard",
    "do",
    "drop",
    "dumpfile",
    "exec",
    "execute",
    "export",
    "grant",
    "import",
    "insert",
    "into",
    "kill",
    "listen",
    "load",
    "lock",
    "merge",
    "notify",
    "opendatasource",
    "openquery",
    "openrowset",
    "outfile",
    "pragma",
    "prepare",
    "refresh",
    "reindex",
    "rename",
    "replace",
    "reset",
    "restore",
    "revoke",
    "rollback",
    "savepoint",
    "set",
    "shutdown",
    "start",
    "truncate",
    "unlock",
    "update",
    "upsert",
    "vacuum",
];

/// v4's `_MUTATING_FUNCTIONS`.
pub(crate) const MUTATING_FUNCTIONS: &[&str] = &[
    "dblink",
    "dblink_connect",
    "dblink_connect_u",
    "dblink_exec",
    "fsync",
    "lo_export",
    "lo_import",
    "lo_unlink",
    "load_extension",
    "load_file",
    "nextval",
    "pg_cancel_backend",
    "pg_create_logical_replication_slot",
    "pg_create_physical_replication_slot",
    "pg_create_restore_point",
    "pg_drop_replication_slot",
    "pg_logical_slot_get_changes",
    "pg_logical_slot_peek_changes",
    "pg_ls_dir",
    "pg_promote",
    "pg_read_binary_file",
    "pg_read_file",
    "pg_reload_conf",
    "pg_rotate_logfile",
    "pg_stat_file",
    "pg_switch_wal",
    "pg_terminate_backend",
    "readfile",
    "setval",
    "writefile",
];

/// v4's `_MUTATING_WORD_PREFIXES`: procedural packages.
pub(crate) const MUTATING_WORD_PREFIXES: &[&str] = &["xp_", "sp_", "dbms_", "utl_"];

/// Why a SQL policy refused a query or definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlErrorKind {
    /// Malformed, empty, multi-statement, or non-read-only query (`ValueError` in MCP).
    InvalidQuery,
    /// Access or security refusal: protected/internal/hidden table, catalog, `MRSM{}`, or
    /// disallowed source-broker construct (`PermissionError` in MCP, `403` in HTTP API).
    Forbidden,
}

/// A refusal produced by [`check_sql`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlError {
    /// Whether this is an invalid-query error or a permission/policy refusal.
    pub kind: SqlErrorKind,
    /// Human-readable refusal message (preserving v4 parity wording where frozen).
    pub message: String,
}

impl SqlError {
    fn invalid_query(message: impl Into<String>) -> Self {
        Self {
            kind: SqlErrorKind::InvalidQuery,
            message: message.into(),
        }
    }

    fn forbidden(message: impl Into<String>) -> Self {
        Self {
            kind: SqlErrorKind::Forbidden,
            message: message.into(),
        }
    }

    /// Consume the error and return its message string.
    pub fn into_message(self) -> String {
        self.message
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SqlError {}

/// Which SQL policy profile to enforce in [`check_sql`].
#[derive(Debug, Clone, Copy)]
pub enum SqlPolicy<'a> {
    /// A pipe's SQL definition (raw or resolved) authored by a non-administrator.
    PipeDefinition {
        /// Target tables of pipes the caller cannot see.
        hidden: &'a HiddenTables,
    },
    /// A read-only SQL query from an HTTP MCP caller (`read_sql` over HTTP). `hidden` is `None`
    /// for administrators and `Some(...)` for non-administrators; keeps v4 MCP's protected-table
    /// refusal wording.
    ReadOnlyApiQuery {
        /// Hidden tables for non-administrators (`None` skips only the hidden-table, catalog and
        /// `MRSM{}` checks).
        hidden: Option<&'a HiddenTables>,
        /// The SQL flavor of the database.
        flavor: Option<&'a str>,
    },
    /// A read-only SQL query from a native plugin host call (`read_sql` / `read_sql_with` /
    /// `tx_read_sql`) for an API caller.
    ReadOnlyHostQuery {
        /// Target tables of pipes the caller cannot see.
        hidden: &'a HiddenTables,
    },
    /// A read-only SQL query from a trusted local stdio caller (v4 MCP parity).
    ReadOnlyStdioQuery,
    /// A canonical SQL source-broker query (`routes/source_fetch`).
    SourceBrokerQuery {
        /// Target tables of pipes the caller cannot see on the source instance.
        hidden: &'a HiddenTables,
    },
    /// A raw SQL statement executed by a native plugin for an API caller (`exec_sql`).
    RawExec {
        /// Target tables of pipes the caller cannot see.
        hidden: &'a HiddenTables,
    },
}

/// The definition texts of `parameters` (the non-empty strings at the definition keys).
pub fn definitions(parameters: &Map) -> Vec<String> {
    let mut out = Vec::new();
    for path in DEFINITION_KEYS {
        let mut cur = parameters.get(path[0]);
        for key in &path[1..] {
            cur = cur.and_then(|v| v.get(key));
        }
        if let Some(text) = cur.filter(|v| !v.is_null()).map(Value::py_str)
            && !text.trim().is_empty()
        {
            out.push(text);
        }
    }
    out
}

fn at<'a>(parameters: Option<&'a Map>, path: &[&str]) -> Option<&'a Value> {
    let mut cur = parameters?.get(path[0])?;
    for key in &path[1..] {
        cur = cur.get(key)?;
    }
    Some(cur).filter(|v| !v.is_null())
}

/// Whether `new` sets or changes the SQL definition of a pipe of `connector_keys` (compared with
/// the stored `old`, `None` for a new pipe): a definition key, or (for `sql:` connectors) any
/// `fetch` parameter. Removing a definition is not setting one.
pub fn changes_definition(connector_keys: &str, old: Option<&Map>, new: &Map) -> bool {
    for path in DEFINITION_KEYS {
        if let Some(value) = at(Some(new), path)
            && at(old, path) != Some(value)
        {
            return true;
        }
    }
    let sql_connector = connector_keys.split(':').next() == Some("sql");
    if sql_connector && let Some(fetch) = at(Some(new), &["fetch"]) {
        return at(old, &["fetch"]) != Some(fetch);
    }
    false
}

/// The names (lower case) a definition or query must not mention, besides Meerschaum's internal
/// tables: the target tables of the pipes the caller cannot see.
#[derive(Debug, Clone, Default)]
pub struct HiddenTables {
    names: Vec<String>,
    identifier_byte_limit: Option<usize>,
    flavor: Option<String>,
    pipes: Vec<String>,
}

impl HiddenTables {
    /// From the hidden pipes' target names (any case; duplicates and empty names dropped).
    pub fn new<I, S>(names: I) -> HiddenTables
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut out: Vec<String> = Vec::new();
        for name in names {
            let name = plain_spaces(&name.as_ref().to_lowercase());
            if !name.is_empty() && !out.contains(&name) {
                out.push(name);
            }
        }
        HiddenTables {
            names: out,
            ..Default::default()
        }
    }

    /// The keys of the visible pipes that have one of these tables, through a template or a
    /// `reference`.
    pub(crate) fn with_pipes(mut self, pipes: Vec<String>) -> Self {
        self.pipes = pipes;
        self
    }

    /// The names, in lower case.
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The keys given to [`Self::with_pipes`].
    pub(crate) fn into_pipes(self) -> Vec<String> {
        self.pipes
    }

    /// Whether `pipe` has the table of a hidden pipe, through a template or a `reference`.
    pub(crate) fn has_table_of(&self, pipe: &Pipe) -> bool {
        !self.pipes.is_empty() && self.pipes.contains(&crate::access::keys_ref(pipe))
    }

    /// The SQL flavor of the database, which decides where its strings and comments end.
    pub fn with_flavor(mut self, flavor: Option<&str>) -> Self {
        self.flavor = flavor.map(Into::into);
        self
    }

    /// The one of these tables that `part`, a name in a query, is or holds rows of.
    fn table(&self, part: &str) -> Option<&String> {
        let flavor = self.flavor.as_deref();
        self.names
            .iter()
            .find(|name| *name == part || policy::is_partition(part, name, flavor))
    }

    /// Normalize query identifiers as the database does, so a long spelling cannot alias a
    /// hidden physical table through implicit byte clipping.
    pub fn with_identifier_byte_limit(mut self, limit: Option<usize>) -> Self {
        self.identifier_byte_limit = limit;
        self
    }

    fn normalize_identifier(&self, identifier: &str) -> String {
        let mut end = self
            .identifier_byte_limit
            .unwrap_or(identifier.len())
            .min(identifier.len());
        while !identifier.is_char_boundary(end) {
            end -= 1;
        }
        plain_spaces(&identifier[..end].to_lowercase())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// Whether one of these tables is called one of `targets`.
    pub(crate) fn names_any(&self, targets: &[String]) -> bool {
        !self.is_empty()
            && targets
                .iter()
                .any(|target| self.names.contains(&self.normalize_identifier(target)))
    }
}

/// Check `sql` against a [`SqlPolicy`]. A definition must also pass as a sync rewrites it.
pub fn check_sql(sql: &str, policy: &SqlPolicy<'_>) -> Result<(), SqlError> {
    check_text(sql, policy)?;
    // CockroachDB reads the rows of the statement in `FROM [SELECT ...]`.
    if cockroach::is_possible(policy.flavor()) && sql.contains('[') {
        check_text(&sql.replace('[', "(").replace(']', ")"), policy)?;
    }
    if matches!(policy, SqlPolicy::PipeDefinition { .. }) {
        for rewritten in rewritten_definitions(sql) {
            check_text(&rewritten, policy)?;
        }
    }
    Ok(())
}

/// `sql` as syncs wrap it, on its own and behind the `WITH` query of a parent pipe. The wrapper
/// looks for the main `SELECT` of a `WITH` definition with rules of its own: where it reads quotes
/// and comments unlike the database, the line it adds can end a comment. Two rounds are enough:
/// more only repeat the wrapper's own text.
fn rewritten_definitions(sql: &str) -> Vec<String> {
    let wrap = |query: &str, parent: &str| wrap_with_cte(query, parent, "\"rewritten_definition\"");
    let sql = py_strip(sql).trim_end_matches(';');
    let mut out = Vec::new();
    for text in [Some(sql.to_string()), wrap("SELECT 1", sql)] {
        let once = text.and_then(|text| wrap(&text, "SELECT 1"));
        let twice = once.as_deref().and_then(|text| wrap(text, "SELECT 1"));
        out.extend([once, twice].into_iter().flatten());
    }
    out
}

fn check_text(sql: &str, policy: &SqlPolicy<'_>) -> Result<(), SqlError> {
    let readings = Readings::new(sql);
    let phrasing = policy.phrasing();
    let flavor = policy.flavor();
    for step in policy.steps() {
        match step {
            Step::Lexing => {
                if let Some(reason) = readings.lexing_error(false) {
                    return Err(SqlError::forbidden(format!(
                        "Refusing {}: {reason}",
                        phrasing.subject
                    )));
                }
            }
            Step::Enclosed => check_enclosed(&readings, flavor, phrasing)?,
            Step::ReadOnly => check_read_only(sql, &readings)?,
            Step::ProtectedTables => check_protected_tables(&readings)?,
            Step::InternalTables => {
                check_internal_tables(sql, &readings, flavor, phrasing.internal_context)?;
            }
            Step::ServerFunctions => check_server_functions(&readings, phrasing)?,
            Step::ConfigReference => check_config_reference(sql, phrasing)?,
            Step::HiddenTables => {
                if let Some(hidden) = policy.hidden() {
                    check_hidden_tables(&readings, hidden, phrasing)?;
                }
            }
            Step::SourceBroker => check_source_broker(&readings)?,
        }
    }
    Ok(())
}

/// What stands for the table of a pipe in [`check_table_places`].
pub(crate) const TABLE_MARK: &str = "the_table_of_a_pipe";

/// Check where a definition puts the tables of its `{{ Pipe() }}` templates, given with every such
/// template replaced by a quoted [`TABLE_MARK`]. Another name can take the place of a whole quoted
/// name. Inside a pair of quotes, the name would be read as SQL.
pub(crate) fn check_table_places(sql: &str) -> Result<(), String> {
    if !sql.contains(TABLE_MARK) {
        return Ok(());
    }
    let whole = |sql: &str| keeps_table_whole(&Readings::new(sql));
    if whole(sql) && rewritten_definitions(sql).iter().all(|sql| whole(sql)) {
        return Ok(());
    }
    Err(
        "Refusing a SQL definition with `{{ Pipe(...) }}` or `{{ self }}` inside a quoted name: \
         it is already a whole quoted name."
            .into(),
    )
}

/// Check a table or schema name that a caller who is not an administrator gives a pipe, besides
/// [`check_target`]. `{{ Pipe() }}` puts it into other definitions, where it must not end a string
/// or a comment.
pub fn check_new_name(name: &str) -> Result<(), String> {
    // A pipe with a `reference` to this one could resolve what this one cannot.
    if name.contains("{{") {
        return Err(format!(
            "Refusing a target or schema whose template does not resolve: '{name}'."
        ));
    }
    if name.contains(|c: char| {
        c.is_control() || matches!(c, '\'' | '\\' | ';' | '\u{2028}' | '\u{2029}')
    }) || ["--", "/*", "*/", "MRSM{"]
        .iter()
        .any(|mark| name.contains(mark))
        || name.matches('$').count() > 1
    {
        return Err(format!(
            "Refusing the target or schema '{}': its name may not contain a single quote, a \
             backslash, a semicolon, a line break, two `$`, `--`, `/*`, `*/` or `MRSM{{`.",
            name.escape_debug()
        ));
    }
    Ok(())
}

/// Refuse the `schema` of a pipe that is a schema of the database's catalog.
pub fn check_schema(schema: &str) -> Result<(), String> {
    if !policy::is_catalog_schema(schema) {
        return Ok(());
    }
    Err(format!(
        "Refusing the schema '{schema}': it is the database's catalog."
    ))
}

/// Check a target table name (`target`, `target_name`, `target_table`, `target_table_name`) a
/// caller who is not an administrator gives a pipe: never an internal table, never the table of
/// a pipe the caller cannot see.
pub fn check_target(target: &str, hidden: &HiddenTables) -> Result<(), String> {
    if target.contains("MRSM{") {
        return Err(
            "Refusing a target with an `MRSM{...}` config reference: only administrators may \
             read the server's configuration into pipe parameters."
                .into(),
        );
    }
    let lower = plain_spaces(&target.to_lowercase());
    if lower.is_empty() {
        return Ok(());
    }
    let mut parts = lower
        .rsplit('.')
        .map(|part| part.trim_matches(['"', '`', '[', ']']));
    let last = parts.next().unwrap_or(&lower);
    let schema = parts.next().unwrap_or_default();
    if is_internal_table(&lower) {
        return Err(format!(
            "Refusing to target '{target}': it is one of Meerschaum's internal tables."
        ));
    }
    if policy::is_row_catalog(last) || policy::is_row_view(schema, last, hidden.flavor.as_deref()) {
        return Err(format!(
            "Refusing to target '{target}': it can show rows of other tables."
        ));
    }
    if !hidden.is_empty() && policy::is_catalog_name(last, hidden.flavor.as_deref()) {
        return Err(format!(
            "Refusing to target '{target}': it is part of the database's catalog, and this \
             instance has pipes you cannot see."
        ));
    }
    let readings = Readings::new(target);
    let mut named = readings.tokens().any(|tokens| {
        identifier_chains(tokens, |name| hidden.normalize_identifier(name))
            .iter()
            .any(|chain| {
                chain
                    .last()
                    .is_some_and(|name| hidden.table(name).is_some())
            })
    });
    named |= hidden
        .table(&lower)
        .or_else(|| hidden.table(last))
        .is_some();
    if named {
        return Err(format!(
            "Refusing to target '{target}': it is the table of a pipe you cannot see."
        ));
    }
    Ok(())
}
