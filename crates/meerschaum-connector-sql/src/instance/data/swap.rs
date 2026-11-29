//! Atomic shadow-table flush support on [`SqlConnector`]: capability detection, flavor-safe
//! shadow target naming, transactional swap with dependency checks, and shadow table cleanup.

use meerschaum_connector::{
    ConnectorError, ConnectorResult, ShadowFlushSupport, ShadowSwapOutcome,
};
use meerschaum_core::{Pipe, SuccessTuple, Value};
use sha2::{Digest, Sha256};

use crate::error::SqlError;
use crate::flavor::Flavor;
use crate::ident::{sql_item_name, truncate_item_name};
use crate::instance::{SqlConnector, be, frame_docs, kv_str};
use crate::pipe::SqlPipe;

/// Maximum byte length for a shadow or temporary swap target name, leaving headroom for flavor
/// identifier limits as well as `IX_...` index and `_p_...` partition suffixes.
fn shadow_target_max_bytes(flavor: Flavor) -> usize {
    match flavor {
        Flavor::Postgresql
        | Flavor::Postgis
        | Flavor::Timescaledb
        | Flavor::TimescaledbHa
        | Flavor::Citus
        | Flavor::Cockroachdb => 48,
        Flavor::Mysql | Flavor::Mariadb => 48,
        Flavor::Mssql => 96,
        Flavor::Sqlite | Flavor::Duckdb | Flavor::Geopackage => 64,
        Flavor::Oracle => 24,
    }
}

/// Build a deterministic, collision-free table name `<prefix><token>_<target>` capped to
/// `max_bytes` UTF-8 bytes.
fn build_prefixed_target(prefix: &str, token: &str, target: &str, max_bytes: usize) -> String {
    let mut clean_token: String = token
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(12)
        .collect();
    if clean_token.is_empty() {
        clean_token.push('0');
    }
    let head = format!("{prefix}{clean_token}_");
    let full = format!("{head}{target}");
    if full.len() <= max_bytes {
        return full;
    }

    let mut digest = Sha256::new();
    digest.update(target.as_bytes());
    let hash8 = hex::encode(digest.finalize())[..8].to_string();

    // Reserve space for `_{hash8}` (9 bytes).
    if head.len() + 9 < max_bytes {
        let budget = max_bytes - head.len() - 9;
        let mut end = target.len().min(budget);
        while end > 0 && !target.is_char_boundary(end) {
            end -= 1;
        }
        let stem = target[..end].trim_end_matches('_');
        if !stem.is_empty() {
            return format!("{head}{stem}_{hash8}");
        }
        return format!("{head}{hash8}");
    }

    // Tight limit (e.g. Oracle 24 bytes): keep a 4-char token + 8-char hash.
    let short_token: String = clean_token.chars().take(4).collect();
    let compact = format!("{prefix}{short_token}_{hash8}");
    let mut end = compact.len().min(max_bytes);
    while end > 0 && !compact.is_char_boundary(end) {
        end -= 1;
    }
    compact[..end].to_string()
}

fn swap_old_target_name(target: &str, flavor: Flavor) -> String {
    let token = &uuid::Uuid::new_v4().simple().to_string()[..6];
    build_prefixed_target("_mo_", token, target, shadow_target_max_bytes(flavor))
}

/// Map a shadow-table index name (such as `IX_<shadow>_ts` or `UQ_<shadow>_unique`) back to the
/// canonical live index name (`IX_<live>_ts`, `UQ_<live>_unique`), truncated to `flavor`'s limit.
/// Returns `None` if `old_idx` does not reference `shadow_target` or maps to itself.
fn canonical_index_name(
    old_idx: &str,
    shadow_target: &str,
    live_target: &str,
    flavor: Flavor,
) -> Option<String> {
    if shadow_target.is_empty() || shadow_target == live_target {
        return None;
    }
    let replaced = if let Some(pos) = old_idx.find(shadow_target) {
        format!(
            "{}{live_target}{}",
            &old_idx[..pos],
            &old_idx[pos + shadow_target.len()..]
        )
    } else {
        let lower_idx = old_idx.to_ascii_lowercase();
        let lower_shadow = shadow_target.to_ascii_lowercase();
        let pos = lower_idx.find(&lower_shadow)?;
        if !old_idx.is_char_boundary(pos) || !old_idx.is_char_boundary(pos + shadow_target.len()) {
            return None;
        }
        format!(
            "{}{live_target}{}",
            &old_idx[..pos],
            &old_idx[pos + shadow_target.len()..]
        )
    };
    let canonical = truncate_item_name(&replaced, flavor);
    (canonical != old_idx).then_some(canonical)
}

/// Build a MySQL / MariaDB `ALTER TABLE <live> RENAME INDEX <old> TO <new>` statement.
fn mysql_rename_index_sql(live_q: &str, old_idx: &str, new_idx: &str, flavor: Flavor) -> String {
    let old_idx_q = sql_item_name(old_idx, flavor, None);
    let new_idx_q = sql_item_name(new_idx, flavor, None);
    format!("ALTER TABLE {live_q} RENAME INDEX {old_idx_q} TO {new_idx_q}")
}

/// Build an MSSQL `EXEC sp_rename N'<live>.<old>', N'<new>', N'INDEX'` statement.
fn mssql_rename_index_sql(live_q: &str, old_idx: &str, new_idx: &str) -> String {
    let esc = |s: &str| s.replace('\'', "''");
    let old_idx_q = sql_item_name(old_idx, Flavor::Mssql, None);
    let old_full = format!("{live_q}.{old_idx_q}");
    format!(
        "EXEC sp_rename N'{}', N'{}', N'INDEX'",
        esc(&old_full),
        esc(new_idx),
    )
}

/// Read one SQL identifier (quoted `"..."`, `` `...` ``, `[...]`, or bare token) starting at or
/// after `start`, returning `(unquoted_ident, end_byte_offset)`.
fn next_sql_ident(sql: &str, start: usize) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut i = start;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if i >= bytes.len() {
        return None;
    }
    let b = bytes[i];
    if matches!(b, b'"' | b'`' | b'[') {
        let close = if b == b'[' { b']' } else { b };
        i += 1;
        let mut ident = String::new();
        while i < bytes.len() {
            if bytes[i] == close {
                if close != b']' && bytes.get(i + 1) == Some(&close) {
                    ident.push(close as char);
                    i += 2;
                } else {
                    i += 1;
                    return Some((ident, i));
                }
            } else {
                let ch = sql[i..].chars().next()?;
                ident.push(ch);
                i += ch.len_utf8();
            }
        }
        return None;
    }
    let tok_start = i;
    while i < bytes.len() {
        let ch = sql[i..].chars().next()?;
        if ch.is_ascii_whitespace() || matches!(ch, '(' | ')' | ',' | ';' | '.') {
            break;
        }
        i += ch.len_utf8();
    }
    (i > tok_start).then(|| (sql[tok_start..i].to_string(), i))
}

/// Rewrite a SQLite `CREATE [UNIQUE] INDEX [IF NOT EXISTS] <old_idx> ON <shadow_table> ...`
/// statement to create `<new_idx>` on `<live_target>` with the exact same columns/expressions and
/// optional `WHERE` clause.
fn rewrite_sqlite_create_index_sql(
    sql: &str,
    old_idx: &str,
    new_idx: &str,
    live_target: &str,
) -> Option<String> {
    let (tok, mut pos) = next_sql_ident(sql, 0)?;
    if !tok.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    let (mut tok, next_pos) = next_sql_ident(sql, pos)?;
    pos = next_pos;
    let unique = if tok.eq_ignore_ascii_case("UNIQUE") {
        let (t, p) = next_sql_ident(sql, pos)?;
        tok = t;
        pos = p;
        true
    } else {
        false
    };
    if !tok.eq_ignore_ascii_case("INDEX") {
        return None;
    }
    let (mut idx_tok, mut next_pos) = next_sql_ident(sql, pos)?;
    if idx_tok.eq_ignore_ascii_case("IF") {
        let (not_tok, p1) = next_sql_ident(sql, next_pos)?;
        let (exists_tok, p2) = next_sql_ident(sql, p1)?;
        if !not_tok.eq_ignore_ascii_case("NOT") || !exists_tok.eq_ignore_ascii_case("EXISTS") {
            return None;
        }
        (idx_tok, next_pos) = next_sql_ident(sql, p2)?;
    }
    if !idx_tok.eq_ignore_ascii_case(old_idx) {
        return None;
    }
    let (on_tok, on_end) = next_sql_ident(sql, next_pos)?;
    if !on_tok.eq_ignore_ascii_case("ON") {
        return None;
    }
    let (_tbl_tok, tbl_end) = next_sql_ident(sql, on_end)?;
    let rest = &sql[tbl_end..];
    let unique_kw = if unique { "UNIQUE " } else { "" };
    let new_idx_q = sql_item_name(new_idx, Flavor::Sqlite, None);
    let live_q = sql_item_name(live_target, Flavor::Sqlite, None);
    Some(format!(
        "CREATE {unique_kw}INDEX {new_idx_q} ON {live_q}{rest}"
    ))
}

/// Whether `err` from PostgreSQL / PostGIS / TimescaleDB indicates a dependent object (view,
/// materialized view, continuous aggregate, foreign key) blocked dropping the old table.
fn is_pg_dependency_error(err: &SqlError) -> bool {
    if let SqlError::Driver(sqlx::Error::Database(db_err)) = err
        && db_err.code().as_deref() == Some("2BP01")
    {
        return true;
    }
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("2bp01")
        || lower.contains("cannot drop")
        || lower.contains("depends on")
        || lower.contains("dependent objects")
        || lower.contains("foreign key")
        || lower.contains("view")
}

/// Whether `err` from MySQL / MariaDB indicates a foreign key or dependent object blocked the
/// swap or dropping the old table.
fn is_mysql_dependency_error(err: &SqlError) -> bool {
    if let SqlError::Driver(sqlx::Error::Database(db_err)) = err
        && matches!(db_err.code().as_deref(), Some("3730" | "1217" | "1451"))
    {
        return true;
    }
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("foreign key")
        || lower.contains("referenced by")
        || lower.contains("cannot drop")
        || lower.contains("3730")
        || lower.contains("1217")
}

/// Whether `err` from SQLite indicates a foreign key or dependent object blocked dropping the old
/// table.
fn is_sqlite_dependency_error(err: &SqlError) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("foreign key") || lower.contains("depends on") || lower.contains("view")
}

/// Whether `err` from DuckDB indicates a dependent view or foreign key blocked renaming or
/// dropping the old table.
fn is_duckdb_dependency_error(err: &SqlError) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("depend")
        || lower.contains("foreign key")
        || lower.contains("cannot drop")
        || lower.contains("cannot alter")
        || lower.contains("referenced")
        || lower.contains("view")
}

/// Whether `err` from MSSQL indicates a foreign key or schema-bound view blocked renaming or
/// dropping the old table.
fn is_mssql_dependency_error(err: &SqlError) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("foreign key")
        || lower.contains("referenced by")
        || lower.contains("being referenced")
        || lower.contains("schemabinding")
        || lower.contains("cannot drop")
        || lower.contains("cannot be renamed")
}

/// Strip SQL comments and single-quoted string literals so view-reference detection only inspects
/// SQL structure and identifiers.
fn strip_sql_comments_and_strings(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.push(' ');
        } else if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            out.push(' ');
        } else if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push(' ');
        } else {
            let ch = sql[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// Tokenize SQL identifiers (quoted or bare) and punctuation for view dependency inspection.
fn sql_tokens(sql: &str) -> Vec<String> {
    let cleaned = strip_sql_comments_and_strings(sql);
    let bytes = cleaned.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if matches!(b, b'"' | b'`' | b'[') {
            let close = if b == b'[' { b']' } else { b };
            i += 1;
            let mut ident = String::new();
            while i < bytes.len() {
                if bytes[i] == close {
                    if close != b']' && bytes.get(i + 1) == Some(&close) {
                        ident.push(close as char);
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = cleaned[i..].chars().next().unwrap();
                    ident.push(ch);
                    i += ch.len_utf8();
                }
            }
            tokens.push(ident);
        } else if matches!(b, b'.' | b',' | b'(' | b')' | b';') {
            tokens.push((b as char).to_string());
            i += 1;
        } else {
            let start = i;
            while i < bytes.len() {
                let c = cleaned[i..].chars().next().unwrap();
                if c.is_ascii_whitespace()
                    || matches!(c, '.' | ',' | '(' | ')' | ';' | '"' | '`' | '[')
                {
                    break;
                }
                i += c.len_utf8();
            }
            tokens.push(cleaned[start..i].to_string());
        }
    }
    tokens
}

/// Whether a SQL `CREATE VIEW` statement references table `target` in a `FROM` or `JOIN` clause.
pub(crate) fn view_sql_references_table(view_sql: &str, target: &str) -> bool {
    if target.is_empty() {
        return false;
    }
    let tokens = sql_tokens(view_sql);
    let mut idx = 0;
    while idx < tokens.len() {
        let upper = tokens[idx].to_ascii_uppercase();
        if upper == "FROM" || upper == "JOIN" {
            // Walk table references separated by commas until the next clause keyword.
            idx += 1;
            let mut expect_table = true;
            while idx < tokens.len() {
                let tok = &tokens[idx];
                let tok_upper = tok.to_ascii_uppercase();
                if matches!(
                    tok_upper.as_str(),
                    "WHERE"
                        | "GROUP"
                        | "HAVING"
                        | "ORDER"
                        | "LIMIT"
                        | "OFFSET"
                        | "UNION"
                        | "INTERSECT"
                        | "EXCEPT"
                        | "ON"
                        | "USING"
                        | "INNER"
                        | "LEFT"
                        | "RIGHT"
                        | "FULL"
                        | "CROSS"
                        | "NATURAL"
                        | "JOIN"
                        | "SET"
                        | ";"
                ) {
                    break;
                }
                if tok == "," {
                    expect_table = true;
                    idx += 1;
                    continue;
                }
                if expect_table {
                    if tok == "(" {
                        // Subquery: let the outer loop inspect any FROM/JOIN inside it.
                        break;
                    }
                    // Optional schema qualifier: `schema.table`.
                    let table_tok = if tokens.get(idx + 1).map(String::as_str) == Some(".")
                        && let Some(t) = tokens.get(idx + 2)
                    {
                        idx += 2;
                        t
                    } else {
                        tok
                    };
                    if table_tok.eq_ignore_ascii_case(target) {
                        return true;
                    }
                    expect_table = false;
                }
                idx += 1;
            }
            continue;
        }
        idx += 1;
    }
    false
}

/// Pure flavor/pipe support check for atomic shadow-table swaps.
pub(crate) fn shadow_flush_support_for(flavor: Flavor, pipe: &Pipe) -> ShadowFlushSupport {
    match flavor {
        Flavor::Postgresql
        | Flavor::Postgis
        | Flavor::Timescaledb
        | Flavor::TimescaledbHa
        | Flavor::Sqlite
        | Flavor::Mysql
        | Flavor::Mariadb
        | Flavor::Duckdb => ShadowFlushSupport::Supported,
        Flavor::Mssql => {
            let partitioned = pipe.column("datetime").is_some()
                && pipe.param("hypertable").is_none_or(Value::truthy);
            if partitioned {
                ShadowFlushSupport::Unsupported {
                    reason: "Partitioned MSSQL tables use named partition schemes and \
                             functions that cannot be swapped atomically; set \
                             `hypertable: false` or `flush: { swap: false }`."
                        .into(),
                }
            } else {
                ShadowFlushSupport::Supported
            }
        }
        Flavor::Oracle => ShadowFlushSupport::Unsupported {
            reason: "Oracle DDL auto-commits and cannot atomically swap tables.".into(),
        },
        Flavor::Geopackage => ShadowFlushSupport::Unsupported {
            reason: "GeoPackage tables carry auxiliary spatial catalog and R-tree tables \
                     that cannot be swapped atomically."
                .into(),
        },
        Flavor::Citus => ShadowFlushSupport::Unsupported {
            reason: "Citus distributed tables do not support atomic table swaps.".into(),
        },
        Flavor::Cockroachdb => ShadowFlushSupport::Unsupported {
            reason: "CockroachDB schema changes cannot atomically swap tables in a single \
                     transaction."
                .into(),
        },
    }
}

impl SqlConnector {
    /// Whether this SQL instance supports building `pipe` into a shadow table and atomically
    /// swapping it into place during a clearing flush.
    pub fn shadow_flush_support(&self, pipe: &Pipe) -> ShadowFlushSupport {
        if self.flavor == Flavor::Mssql
            && let Ok(sp) = self.sql_pipe(pipe)
        {
            return if crate::queries::partition::should_partition(self.flavor, &sp) {
                ShadowFlushSupport::Unsupported {
                    reason: "Partitioned MSSQL tables use named partition schemes and \
                             functions that cannot be swapped atomically; set \
                             `hypertable: false` or `flush: { swap: false }`."
                        .into(),
                }
            } else {
                ShadowFlushSupport::Supported
            };
        }
        shadow_flush_support_for(self.flavor, pipe)
    }

    /// Build a deterministic, collision-free, flavor-safe shadow table name `_mf_<token>_<target>`
    /// leaving headroom for index and partition suffixes.
    pub fn shadow_target_name(&self, pipe: &Pipe, token: &str) -> ConnectorResult<String> {
        let target = pipe
            .target(Some(self.flavor.as_str()))
            .map_err(|e| ConnectorError::Invalid(e.to_string()))?;
        Ok(build_prefixed_target(
            "_mf_",
            token,
            &target,
            shadow_target_max_bytes(self.flavor),
        ))
    }

    /// Atomically replace `live`'s target table with the populated `shadow` table and drop the old
    /// table. Returns [`ShadowSwapOutcome::Blocked`] without touching `live` when dependent views
    /// or foreign keys prevent replacing or dropping the old table.
    pub async fn swap_shadow_pipe(
        &self,
        live: &Pipe,
        shadow: &Pipe,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        // Boxed so callers keep compact futures.
        Box::pin(self.swap_shadow_pipe_inner(live, shadow)).await
    }

    async fn swap_shadow_pipe_inner(
        &self,
        live: &Pipe,
        shadow: &Pipe,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        self.ensure_schema().await?;
        if let ShadowFlushSupport::Unsupported { reason } = self.shadow_flush_support(live) {
            return Err(ConnectorError::NotImplemented(reason));
        }
        if let Some(refused) = self.protected_refusal(live, "flush") {
            return Err(be(refused.message));
        }
        if let Some(refused) = self
            .lock_refusal(live, meerschaum_core::access::LockOp::Flush)
            .await
        {
            return Err(be(refused.message));
        }
        let live_sp = self.bind_pipe(live).await?;
        let shadow_sp = self.bind_pipe(shadow).await?;
        if live_sp.target == shadow_sp.target {
            return Err(ConnectorError::Invalid(
                "Shadow pipe target must differ from the live pipe target.".into(),
            ));
        }
        let schema = self.get_pipe_schema(&live_sp);
        let shadow_schema = self.get_pipe_schema(&shadow_sp);
        if schema != shadow_schema {
            return Err(ConnectorError::Invalid(
                "Shadow pipe and live pipe must reside in the same schema.".into(),
            ));
        }
        self.forget_catalog_table(&live_sp.target);
        self.forget_catalog_table(&shadow_sp.target);

        if !self
            .table_exists_checked(&shadow_sp.target, schema.as_deref())
            .await?
        {
            return Err(be(format!(
                "Shadow table {} does not exist.",
                self.pipe_table_name(&shadow_sp)
            )));
        }
        let live_exists = self
            .table_exists_checked(&live_sp.target, schema.as_deref())
            .await?;

        let mut old_target = swap_old_target_name(&live_sp.target, self.flavor);
        if old_target == live_sp.target || old_target == shadow_sp.target {
            old_target = swap_old_target_name(&live_sp.target, self.flavor);
        }

        let outcome = match self.flavor {
            Flavor::Postgresql | Flavor::Postgis | Flavor::Timescaledb | Flavor::TimescaledbHa => {
                self.swap_postgres(
                    &live_sp,
                    &shadow_sp,
                    schema.as_deref(),
                    live_exists,
                    &old_target,
                )
                .await?
            }
            Flavor::Sqlite => {
                self.swap_sqlite(&live_sp, &shadow_sp, live_exists, &old_target)
                    .await?
            }
            Flavor::Mysql | Flavor::Mariadb => {
                self.swap_mysql(
                    &live_sp,
                    &shadow_sp,
                    schema.as_deref(),
                    live_exists,
                    &old_target,
                )
                .await?
            }
            Flavor::Duckdb => {
                self.swap_duckdb(&live_sp, &shadow_sp, live_exists, &old_target)
                    .await?
            }
            Flavor::Mssql => {
                self.swap_mssql(
                    &live_sp,
                    &shadow_sp,
                    schema.as_deref(),
                    live_exists,
                    &old_target,
                )
                .await?
            }
            other => {
                return Err(ConnectorError::NotImplemented(format!(
                    "Atomic shadow-table swap is not supported on flavor '{other}'."
                )));
            }
        };

        self.forget_catalog_table(&live_sp.target);
        self.forget_catalog_table(&shadow_sp.target);
        self.forget_catalog_table(&old_target);

        // On TimescaleDB, reconcile columnstore/compression policies and `integer_now` outside the
        // swap transaction (TimescaleDB requires separate transactions for policy installation).
        if outcome == ShadowSwapOutcome::Swapped && self.flavor.is_timescaledb() {
            let live_clone = live.clone();
            let mut msg = String::new();
            self.check_declared_hypertable(&live_clone, &mut msg).await;
        }

        Ok(outcome)
    }

    async fn swap_postgres(
        &self,
        live_sp: &SqlPipe,
        shadow_sp: &SqlPipe,
        schema: Option<&str>,
        live_exists: bool,
        old_target: &str,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let flavor = self.flavor;
        let live_q = sql_item_name(&live_sp.target, flavor, schema);
        let shadow_q = sql_item_name(&shadow_sp.target, flavor, schema);
        let old_q = sql_item_name(old_target, flavor, schema);
        let live_unq = sql_item_name(&live_sp.target, flavor, None);
        let old_unq = sql_item_name(old_target, flavor, None);

        let mut tx = self.driver().begin_write().await.map_err(be)?;
        if live_exists {
            let rename_live = format!("ALTER TABLE {live_q} RENAME TO {old_unq}");
            self.log(&rename_live);
            if let Err(e) = tx.exec(&rename_live).await {
                let _ = tx.rollback().await;
                if is_pg_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent renaming the live table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to rename live table during swap: {e}")));
            }
        }
        let rename_shadow = format!("ALTER TABLE {shadow_q} RENAME TO {live_unq}");
        self.log(&rename_shadow);
        if let Err(e) = tx.exec(&rename_shadow).await {
            let _ = tx.rollback().await;
            return Err(be(format!(
                "Failed to promote shadow table during swap: {e}"
            )));
        }
        if live_exists {
            // Never use CASCADE: dependent views, continuous aggregates, or foreign keys must
            // block the swap cleanly and roll back without touching the live table.
            let drop_old = format!("DROP TABLE {old_q}");
            self.log(&drop_old);
            if let Err(e) = tx.exec(&drop_old).await {
                let _ = tx.rollback().await;
                if is_pg_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent dropping the old table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to drop old table during swap: {e}")));
            }
        }
        tx.commit().await.map_err(be)?;

        // Best-effort post-swap reconciliation: rename shadow-prefixed indexes on `<live>` back to
        // their canonical `<live>` names when the target name is not already taken.
        let schema_clause = match schema.filter(|s| !s.is_empty()) {
            Some(s) => format!("schemaname = '{}'", s.replace('\'', "''")),
            None => "schemaname = current_schema()".to_string(),
        };
        let live_esc = live_sp.target.replace('\'', "''");
        let idx_query = format!(
            "SELECT indexname FROM pg_indexes WHERE {schema_clause} AND tablename = '{live_esc}'"
        );
        if let Ok(idx_df) = self.driver().read_frame(&idx_query).await {
            let names: Vec<String> = frame_docs(&idx_df)
                .into_iter()
                .filter_map(|doc| kv_str(doc.get("indexname")))
                .collect();
            let mut existing: std::collections::HashSet<String> = names.iter().cloned().collect();
            for old_idx in names {
                let Some(new_idx) =
                    canonical_index_name(&old_idx, &shadow_sp.target, &live_sp.target, flavor)
                else {
                    continue;
                };
                if existing.contains(&new_idx) {
                    continue;
                }
                let old_idx_q = sql_item_name(&old_idx, flavor, schema);
                let new_idx_unq = sql_item_name(&new_idx, flavor, None);
                let rename_idx =
                    format!("ALTER INDEX IF EXISTS {old_idx_q} RENAME TO {new_idx_unq}");
                self.log(&rename_idx);
                if let Err(e) = self.driver().exec(&rename_idx).await {
                    tracing::debug!(
                        "Could not rename shadow index '{}' to '{}' on {}: {e}",
                        old_idx,
                        new_idx,
                        live_sp.pipe()
                    );
                } else {
                    existing.insert(new_idx);
                }
            }
        }

        Ok(ShadowSwapOutcome::Swapped)
    }

    async fn swap_sqlite(
        &self,
        live_sp: &SqlPipe,
        shadow_sp: &SqlPipe,
        live_exists: bool,
        old_target: &str,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let flavor = self.flavor;
        let live_q = sql_item_name(&live_sp.target, flavor, None);
        let shadow_q = sql_item_name(&shadow_sp.target, flavor, None);
        let old_q = sql_item_name(old_target, flavor, None);

        let mut tx = self.driver().begin_write().await.map_err(be)?;

        // Inspect non-auto indexes on the shadow table inside the write transaction so we can
        // recreate shadow-prefixed indexes under their canonical `<live>` names after swapping.
        let shadow_esc = shadow_sp.target.replace('\'', "''");
        let shadow_indexes = tx
            .read_frame(&format!(
                "SELECT name, sql FROM sqlite_master \
                 WHERE type = 'index' AND tbl_name = '{shadow_esc}' AND sql IS NOT NULL"
            ))
            .await
            .map_err(be)?;

        if live_exists {
            // SQLite views are not schema-bound, so check `sqlite_master` explicitly for any view
            // referencing the live table before swapping.
            let views_df = tx
                .read_frame(
                    "SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL",
                )
                .await
                .map_err(be)?;
            for doc in frame_docs(&views_df) {
                if let (Some(view_name), Some(view_sql)) =
                    (kv_str(doc.get("name")), kv_str(doc.get("sql")))
                    && view_sql_references_table(&view_sql, &live_sp.target)
                {
                    let _ = tx.rollback().await;
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: SQLite view '{}' depends on table '{}'.",
                            live_sp.pipe(),
                            view_name,
                            live_sp.target
                        ),
                    });
                }
            }

            // Check foreign keys declared on any other table referencing `live`, regardless of
            // whether `PRAGMA foreign_keys` is currently enabled on this connection. Fail closed if
            // catalog metadata cannot be read.
            let tables_df = tx
                .read_frame(
                    "SELECT name FROM sqlite_master \
                     WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                )
                .await
                .map_err(be)?;
            for doc in frame_docs(&tables_df) {
                let Some(tbl) = kv_str(doc.get("name")) else {
                    continue;
                };
                if tbl.eq_ignore_ascii_case(&live_sp.target)
                    || tbl.eq_ignore_ascii_case(&shadow_sp.target)
                {
                    continue;
                }
                let fk_sql = format!("PRAGMA foreign_key_list(\"{}\")", tbl.replace('"', "\"\""));
                let fk_df = tx.read_frame(&fk_sql).await.map_err(be)?;
                for fk in frame_docs(&fk_df) {
                    if kv_str(fk.get("table"))
                        .is_some_and(|parent| parent.eq_ignore_ascii_case(&live_sp.target))
                    {
                        let _ = tx.rollback().await;
                        return Ok(ShadowSwapOutcome::Blocked {
                            reason: format!(
                                "Cannot swap {}: table '{}' has a foreign key referencing '{}'.",
                                live_sp.pipe(),
                                tbl,
                                live_sp.target
                            ),
                        });
                    }
                }
            }

            let rename_live = format!("ALTER TABLE {live_q} RENAME TO {old_q}");
            self.log(&rename_live);
            if let Err(e) = tx.exec(&rename_live).await {
                let _ = tx.rollback().await;
                if is_sqlite_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent renaming the live table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to rename live table during swap: {e}")));
            }
        }

        let rename_shadow = format!("ALTER TABLE {shadow_q} RENAME TO {live_q}");
        self.log(&rename_shadow);
        if let Err(e) = tx.exec(&rename_shadow).await {
            let _ = tx.rollback().await;
            return Err(be(format!(
                "Failed to promote shadow table during swap: {e}"
            )));
        }

        if live_exists {
            let drop_old = format!("DROP TABLE {old_q}");
            self.log(&drop_old);
            if let Err(e) = tx.exec(&drop_old).await {
                let _ = tx.rollback().await;
                if is_sqlite_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent dropping the old table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to drop old table during swap: {e}")));
            }
        }

        // Rename/recreate shadow-prefixed indexes on `<live>` under their canonical `<live>` names
        // inside the same swap transaction (now that `<old>` and its indexes are dropped).
        let mut created_indices = std::collections::HashSet::new();
        for doc in frame_docs(&shadow_indexes) {
            let (Some(old_idx), Some(create_sql)) =
                (kv_str(doc.get("name")), kv_str(doc.get("sql")))
            else {
                continue;
            };
            let Some(new_idx) =
                canonical_index_name(&old_idx, &shadow_sp.target, &live_sp.target, flavor)
            else {
                continue;
            };
            if !created_indices.insert(new_idx.to_ascii_lowercase()) {
                continue;
            }
            let Some(recreate_sql) =
                rewrite_sqlite_create_index_sql(&create_sql, &old_idx, &new_idx, &live_sp.target)
            else {
                continue;
            };
            let old_idx_q = sql_item_name(&old_idx, flavor, None);
            let drop_idx = format!("DROP INDEX IF EXISTS {old_idx_q}");
            self.log(&drop_idx);
            if let Err(e) = tx.exec(&drop_idx).await {
                let _ = tx.rollback().await;
                return Err(be(format!(
                    "Failed to drop shadow index '{old_idx}' during swap: {e}"
                )));
            }
            self.log(&recreate_sql);
            if let Err(e) = tx.exec(&recreate_sql).await {
                let _ = tx.rollback().await;
                return Err(be(format!(
                    "Failed to recreate canonical index '{new_idx}' during swap: {e}"
                )));
            }
        }

        tx.commit().await.map_err(be)?;
        Ok(ShadowSwapOutcome::Swapped)
    }

    async fn swap_mysql(
        &self,
        live_sp: &SqlPipe,
        shadow_sp: &SqlPipe,
        schema: Option<&str>,
        live_exists: bool,
        old_target: &str,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let flavor = self.flavor;
        let live_q = sql_item_name(&live_sp.target, flavor, schema);
        let shadow_q = sql_item_name(&shadow_sp.target, flavor, schema);
        let old_q = sql_item_name(old_target, flavor, schema);

        if !live_exists {
            let rename_sql = format!("RENAME TABLE {shadow_q} TO {live_q}");
            self.log(&rename_sql);
            self.note_catalog_statement(&rename_sql);
            self.driver()
                .exec(&rename_sql)
                .await
                .map_err(|e| be(format!("Failed to promote shadow table during swap: {e}")))?;
        } else {
            let swap_sql = format!("RENAME TABLE {live_q} TO {old_q}, {shadow_q} TO {live_q}");
            self.log(&swap_sql);
            self.note_catalog_statement(&swap_sql);
            if let Err(e) = self.driver().exec(&swap_sql).await {
                if is_mysql_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent renaming the live table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to atomically rename tables: {e}")));
            }

            let drop_old = format!("DROP TABLE {old_q}");
            self.log(&drop_old);
            self.note_catalog_statement(&drop_old);
            if let Err(drop_err) = self.driver().exec(&drop_old).await {
                // Restore the original live table atomically via compensating RENAME TABLE.
                let revert_sql =
                    format!("RENAME TABLE {live_q} TO {shadow_q}, {old_q} TO {live_q}");
                self.log(&revert_sql);
                self.note_catalog_statement(&revert_sql);
                if let Err(revert_err) = self.driver().exec(&revert_sql).await {
                    return Err(be(format!(
                        "Failed to drop old table during swap ({drop_err}) and failed to restore \
                         live table ({revert_err})."
                    )));
                }
                if is_mysql_dependency_error(&drop_err) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent dropping the old table ({drop_err}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!(
                    "Failed to drop old table during swap (live table restored): {drop_err}"
                )));
            }
        }

        if live_sp.param("compress").is_some_and(Value::truthy) {
            let compress_sql = format!("ALTER TABLE {live_q} ROW_FORMAT=COMPRESSED");
            self.log(&compress_sql);
            self.note_catalog_statement(&compress_sql);
            if let Err(e) = self.driver().exec(&compress_sql).await {
                tracing::warn!(
                    "Failed to reapply ROW_FORMAT=COMPRESSED on {} after shadow swap: {e}",
                    live_sp.pipe()
                );
            }
        }

        // Best-effort post-swap reconciliation: rename shadow-prefixed indexes on `<live>` back to
        // their canonical `<live>` names when the target name is not already taken.
        let schema_clause = match schema.filter(|s| !s.is_empty()) {
            Some(s) => format!("TABLE_SCHEMA = '{}'", s.replace('\'', "''")),
            None => "TABLE_SCHEMA = DATABASE()".to_string(),
        };
        let live_esc = truncate_item_name(&live_sp.target, flavor).replace('\'', "''");
        let idx_query = format!(
            "SELECT DISTINCT INDEX_NAME AS indexname FROM information_schema.STATISTICS \
             WHERE {schema_clause} AND TABLE_NAME = '{live_esc}' AND INDEX_NAME <> 'PRIMARY'"
        );
        if let Ok(idx_df) = self.driver().read_frame(&idx_query).await {
            let names: Vec<String> = frame_docs(&idx_df)
                .into_iter()
                .filter_map(|doc| kv_str(doc.get("indexname")))
                .collect();
            let mut existing: std::collections::HashSet<String> =
                names.iter().map(|n| n.to_ascii_lowercase()).collect();
            for old_idx in names {
                let Some(new_idx) =
                    canonical_index_name(&old_idx, &shadow_sp.target, &live_sp.target, flavor)
                else {
                    continue;
                };
                if existing.contains(&new_idx.to_ascii_lowercase()) {
                    continue;
                }
                let rename_idx = mysql_rename_index_sql(&live_q, &old_idx, &new_idx, flavor);
                self.log(&rename_idx);
                self.note_catalog_statement(&rename_idx);
                if let Err(e) = self.driver().exec(&rename_idx).await {
                    tracing::debug!(
                        "Could not rename shadow index '{}' to '{}' on {}: {e}",
                        old_idx,
                        new_idx,
                        live_sp.pipe()
                    );
                } else {
                    existing.insert(new_idx.to_ascii_lowercase());
                }
            }
        }

        Ok(ShadowSwapOutcome::Swapped)
    }

    async fn swap_duckdb(
        &self,
        live_sp: &SqlPipe,
        shadow_sp: &SqlPipe,
        live_exists: bool,
        old_target: &str,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let flavor = self.flavor;
        let live_q = sql_item_name(&live_sp.target, flavor, None);
        let shadow_q = sql_item_name(&shadow_sp.target, flavor, None);
        let old_q = sql_item_name(old_target, flavor, None);

        let mut tx = self.driver().begin_write().await.map_err(be)?;

        if live_exists {
            // Check for dependent views in the current schema before renaming/dropping.
            // Fail closed if `duckdb_views()` cannot be read.
            let views_df = tx
                .read_frame(
                    "SELECT view_name, sql FROM duckdb_views() \
                     WHERE NOT internal AND schema_name = current_schema()",
                )
                .await
                .map_err(be)?;
            for doc in frame_docs(&views_df) {
                if let (Some(view_name), Some(view_sql)) =
                    (kv_str(doc.get("view_name")), kv_str(doc.get("sql")))
                    && view_sql_references_table(&view_sql, &live_sp.target)
                {
                    let _ = tx.rollback().await;
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: DuckDB view '{}' depends on table '{}'.",
                            live_sp.pipe(),
                            view_name,
                            live_sp.target
                        ),
                    });
                }
            }

            // Native RENAME (never `get_rename_table_queries`, which performs a double CTAS copy).
            let rename_live = format!("ALTER TABLE {live_q} RENAME TO {old_q}");
            self.log(&rename_live);
            if let Err(e) = tx.exec(&rename_live).await {
                let _ = tx.rollback().await;
                if is_duckdb_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent renaming the live table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to rename live table during swap: {e}")));
            }
        }

        let rename_shadow = format!("ALTER TABLE {shadow_q} RENAME TO {live_q}");
        self.log(&rename_shadow);
        if let Err(e) = tx.exec(&rename_shadow).await {
            let _ = tx.rollback().await;
            return Err(be(format!(
                "Failed to promote shadow table during swap: {e}"
            )));
        }

        if live_exists {
            let drop_old = format!("DROP TABLE {old_q}");
            self.log(&drop_old);
            if let Err(e) = tx.exec(&drop_old).await {
                let _ = tx.rollback().await;
                if is_duckdb_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent dropping the old table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to drop old table during swap: {e}")));
            }
        }

        tx.commit().await.map_err(be)?;
        Ok(ShadowSwapOutcome::Swapped)
    }

    async fn swap_mssql(
        &self,
        live_sp: &SqlPipe,
        shadow_sp: &SqlPipe,
        schema: Option<&str>,
        live_exists: bool,
        old_target: &str,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let flavor = self.flavor;
        let live_q = sql_item_name(&live_sp.target, flavor, schema);
        let shadow_q = sql_item_name(&shadow_sp.target, flavor, schema);
        let old_q = sql_item_name(old_target, flavor, schema);
        // `sp_rename` expects an unqualified, unbracketed new object name as its second argument.
        let live_raw = truncate_item_name(&live_sp.target, flavor);
        let old_raw = truncate_item_name(old_target, flavor);
        let esc = |s: &str| s.replace('\'', "''");

        let mut tx = self.driver().begin_write().await.map_err(be)?;
        if live_exists {
            let rename_live = format!("EXEC sp_rename N'{}', N'{}'", esc(&live_q), esc(&old_raw));
            self.log(&rename_live);
            if let Err(e) = tx.exec(&rename_live).await {
                let _ = tx.rollback().await;
                if is_mssql_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent renaming the live table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to rename live table during swap: {e}")));
            }
        }

        let rename_shadow = format!(
            "EXEC sp_rename N'{}', N'{}'",
            esc(&shadow_q),
            esc(&live_raw)
        );
        self.log(&rename_shadow);
        if let Err(e) = tx.exec(&rename_shadow).await {
            let _ = tx.rollback().await;
            return Err(be(format!(
                "Failed to promote shadow table during swap: {e}"
            )));
        }

        if live_exists {
            let drop_old = format!("DROP TABLE {old_q}");
            self.log(&drop_old);
            if let Err(e) = tx.exec(&drop_old).await {
                let _ = tx.rollback().await;
                if is_mssql_dependency_error(&e) {
                    return Ok(ShadowSwapOutcome::Blocked {
                        reason: format!(
                            "Cannot swap {}: dependent objects prevent dropping the old table ({e}).",
                            live_sp.pipe()
                        ),
                    });
                }
                return Err(be(format!("Failed to drop old table during swap: {e}")));
            }
        }

        tx.commit().await.map_err(be)?;

        // Best-effort post-swap reconciliation: rename shadow-prefixed indexes on `<live>` back to
        // their canonical `<live>` names when the target name is not already taken.
        let schema_name = schema.filter(|s| !s.is_empty()).unwrap_or("dbo");
        let idx_query = format!(
            "SELECT i.name AS indexname \
             FROM sys.indexes i \
             INNER JOIN sys.tables t ON i.object_id = t.object_id \
             INNER JOIN sys.schemas s ON t.schema_id = s.schema_id \
             WHERE s.name = N'{}' AND t.name = N'{}' AND i.name IS NOT NULL AND i.type IN (1, 2)",
            esc(schema_name),
            esc(&live_raw),
        );
        if let Ok(idx_df) = self.driver().read_frame(&idx_query).await {
            let names: Vec<String> = frame_docs(&idx_df)
                .into_iter()
                .filter_map(|doc| kv_str(doc.get("indexname")))
                .collect();
            let mut existing: std::collections::HashSet<String> =
                names.iter().map(|n| n.to_ascii_lowercase()).collect();
            for old_idx in names {
                let Some(new_idx) =
                    canonical_index_name(&old_idx, &shadow_sp.target, &live_sp.target, flavor)
                else {
                    continue;
                };
                if existing.contains(&new_idx.to_ascii_lowercase()) {
                    continue;
                }
                let rename_idx = mssql_rename_index_sql(&live_q, &old_idx, &new_idx);
                self.log(&rename_idx);
                if let Err(e) = self.driver().exec(&rename_idx).await {
                    tracing::debug!(
                        "Could not rename shadow index '{}' to '{}' on {}: {e}",
                        old_idx,
                        new_idx,
                        live_sp.pipe()
                    );
                } else {
                    existing.insert(new_idx.to_ascii_lowercase());
                }
            }
        }

        Ok(ShadowSwapOutcome::Swapped)
    }

    /// Drop a temporary shadow table (and its partitions) without touching `mrsm_pipes` or
    /// Syncing Engine state for the live pipe.
    pub async fn cleanup_shadow_pipe(&self, shadow: &Pipe) -> SuccessTuple {
        let result = self.drop_pipe_table(shadow).await;
        if let Ok(sp) = self.sql_pipe(shadow) {
            self.forget_catalog_table(&sp.target);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instance::InstanceSettings;
    use crate::uri::{ConnectionSpec, ConnectorAttributes};

    fn pipe_with(params_json: &str) -> Pipe {
        let map = Value::from_json_str(params_json).unwrap().to_map();
        Pipe::builder("sql:src", "metric")
            .parameters(map)
            .build()
            .unwrap()
    }

    fn offline_conn(flavor: Flavor) -> SqlConnector {
        let attrs = if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage | Flavor::Duckdb) {
            ConnectorAttributes {
                label: Some(format!("test_{}", flavor.as_str())),
                flavor: Some(flavor),
                database: Some(":memory:".into()),
                ..Default::default()
            }
        } else {
            ConnectorAttributes {
                label: Some(format!("test_{}", flavor.as_str())),
                flavor: Some(flavor),
                host: Some("localhost".into()),
                username: Some("u".into()),
                password: Some("p".into()),
                database: Some("db".into()),
                ..Default::default()
            }
        };
        let spec = ConnectionSpec::from_attributes(&attrs).expect("spec");
        SqlConnector::connect_lazy("test", spec, InstanceSettings::defaults(flavor))
            .expect("lazy connector")
    }

    #[tokio::test]
    async fn shadow_flush_support_matrix() {
        let dt_pipe = pipe_with(r#"{"columns": {"datetime": "ts", "id": "id"}}"#);
        let unpart_pipe =
            pipe_with(r#"{"columns": {"datetime": "ts", "id": "id"}, "hypertable": false}"#);
        let nodt_pipe = pipe_with(r#"{"columns": {"id": "id"}}"#);

        for flavor in [
            Flavor::Postgresql,
            Flavor::Postgis,
            Flavor::Timescaledb,
            Flavor::TimescaledbHa,
            Flavor::Sqlite,
            Flavor::Mysql,
            Flavor::Mariadb,
            Flavor::Duckdb,
        ] {
            let conn = offline_conn(flavor);
            assert_eq!(
                conn.shadow_flush_support(&dt_pipe),
                ShadowFlushSupport::Supported,
                "{flavor}"
            );
        }

        let mssql = offline_conn(Flavor::Mssql);
        assert!(matches!(
            mssql.shadow_flush_support(&dt_pipe),
            ShadowFlushSupport::Unsupported { .. }
        ));
        assert_eq!(
            mssql.shadow_flush_support(&unpart_pipe),
            ShadowFlushSupport::Supported
        );
        assert_eq!(
            mssql.shadow_flush_support(&nodt_pipe),
            ShadowFlushSupport::Supported
        );

        for flavor in [Flavor::Geopackage, Flavor::Citus, Flavor::Cockroachdb] {
            let conn = offline_conn(flavor);
            assert!(
                matches!(
                    conn.shadow_flush_support(&dt_pipe),
                    ShadowFlushSupport::Unsupported { .. }
                ),
                "{flavor}"
            );
        }
        assert!(matches!(
            shadow_flush_support_for(Flavor::Oracle, &dt_pipe),
            ShadowFlushSupport::Unsupported { .. }
        ));
    }

    #[tokio::test]
    async fn shadow_target_name_is_deterministic_bounded_and_collision_free() {
        let pg = offline_conn(Flavor::Postgresql);
        let short = pipe_with(r#"{"target": "orders"}"#);
        let name = pg.shadow_target_name(&short, "ab12cd").unwrap();
        assert_eq!(name, "_mf_ab12cd_orders");
        assert!(name.len() <= 48);

        let long_a = pipe_with(
            r#"{"target": "very_long_production_analytics_table_name_for_region_east_v1"}"#,
        );
        let long_b = pipe_with(
            r#"{"target": "very_long_production_analytics_table_name_for_region_east_v2"}"#,
        );
        let na = pg.shadow_target_name(&long_a, "tok999").unwrap();
        let nb = pg.shadow_target_name(&long_b, "tok999").unwrap();
        assert!(na.len() <= 48, "{na}");
        assert!(nb.len() <= 48, "{nb}");
        assert_ne!(na, nb);
        assert_eq!(na, pg.shadow_target_name(&long_a, "tok999").unwrap());

        let mssql = offline_conn(Flavor::Mssql);
        let nm = mssql.shadow_target_name(&long_a, "tok999").unwrap();
        assert!(nm.len() <= 96, "{nm}");
    }

    #[test]
    fn view_sql_reference_detection_avoids_false_positives() {
        assert!(view_sql_references_table(
            r#"CREATE VIEW v AS SELECT * FROM "my_table""#,
            "my_table"
        ));
        assert!(view_sql_references_table(
            r#"CREATE VIEW v AS SELECT a.id FROM other_tbl a JOIN main."my_table" b ON a.id = b.id"#,
            "my_table"
        ));
        assert!(view_sql_references_table(
            r#"CREATE VIEW v AS SELECT * FROM other_tbl, my_table WHERE 1=1"#,
            "my_table"
        ));
        assert!(!view_sql_references_table(
            r#"CREATE VIEW v AS SELECT * FROM "my_table_other""#,
            "my_table"
        ));
        assert!(!view_sql_references_table(
            r#"CREATE VIEW v AS SELECT 'my_table' AS name FROM other_tbl -- FROM my_table"#,
            "my_table"
        ));
    }

    #[test]
    fn canonical_index_name_and_sqlite_sql_rewrite() {
        assert_eq!(
            canonical_index_name(
                "IX__mf_ab12_orders_ts",
                "_mf_ab12_orders",
                "orders",
                Flavor::Postgresql,
            )
            .as_deref(),
            Some("IX_orders_ts")
        );
        assert_eq!(
            canonical_index_name(
                "UQ__mf_ab12_orders_unique",
                "_mf_ab12_orders",
                "orders",
                Flavor::Postgresql,
            )
            .as_deref(),
            Some("UQ_orders_unique")
        );
        assert_eq!(
            canonical_index_name(
                "IX_unrelated_ts",
                "_mf_ab12_orders",
                "orders",
                Flavor::Sqlite
            ),
            None
        );

        assert_eq!(
            rewrite_sqlite_create_index_sql(
                r#"CREATE INDEX "IX__mf_sw01_orders_ts" ON "_mf_sw01_orders" ("ts")"#,
                "IX__mf_sw01_orders_ts",
                "IX_orders_ts",
                "orders",
            )
            .as_deref(),
            Some(r#"CREATE INDEX "IX_orders_ts" ON "orders" ("ts")"#)
        );
        assert_eq!(
            rewrite_sqlite_create_index_sql(
                r#"CREATE UNIQUE INDEX "IX__mf_sw01_orders_unique" ON "_mf_sw01_orders" (COALESCE("id", -1), "ts")"#,
                "IX__mf_sw01_orders_unique",
                "IX_orders_unique",
                "orders",
            )
            .as_deref(),
            Some(r#"CREATE UNIQUE INDEX "IX_orders_unique" ON "orders" (COALESCE("id", -1), "ts")"#)
        );
        assert_eq!(
            mysql_rename_index_sql(
                "`db`.`orders`",
                "IX__mf_sw01_orders_ts",
                "IX_orders_ts",
                Flavor::Mysql,
            ),
            "ALTER TABLE `db`.`orders` RENAME INDEX `IX__mf_sw01_orders_ts` TO `IX_orders_ts`"
        );
        assert_eq!(
            mssql_rename_index_sql("[dbo].[orders]", "IX__mf_sw01_orders_ts", "IX_orders_ts"),
            "EXEC sp_rename N'[dbo].[orders].[IX__mf_sw01_orders_ts]', N'IX_orders_ts', N'INDEX'"
        );
    }
}
