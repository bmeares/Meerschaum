//! Sync internal documents and recover row counts from connector messages.

use super::dtypes::dtypes_context;
use super::values::Doc;
use crate::traits::{InstanceConnector, SyncOptions};
use meerschaum_core::success::SyncResult;
use meerschaum_core::{Pipe, SuccessTuple};
use meerschaum_kernel::enforce::{PipeInput, pipe_enforce_dtypes};

/// The essentials of `Pipe.sync(docs, check_existing=...)` for internal pipes: enforce the
/// pipe's dtypes on the documents, then `instance.sync_pipe()`.
pub async fn sync_docs<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    docs: Vec<Doc>,
    check_existing: bool,
) -> SuccessTuple {
    let ctx = match dtypes_context(conn, pipe, pipe.parameters()).await {
        Ok(c) => c,
        Err(e) => return SuccessTuple::fail(e.to_string()),
    };
    let df = match pipe_enforce_dtypes(PipeInput::Docs(docs), &ctx) {
        Ok(df) => df,
        Err(e) => return SuccessTuple::fail(format!("Failed to enforce dtypes:\n{e}")),
    };
    conn.sync_pipe(
        pipe,
        df,
        &SyncOptions {
            check_existing,
            ..Default::default()
        },
    )
    .await
}

/// The row counts written in a sync message (`"Inserted 1,234, updated 5 rows."`, `"Upserted 3
/// rows."`, `"Replaced 2 rows with 3 rows."`) as a [`SyncResult`]: the trait's `sync_pipe`
/// returns a `SuccessTuple`, and the built-in SQL and Valkey instances write these messages
/// ([`InstanceConnector::sync_pipe_with_counts`]). A failure has no counts.
pub fn sync_result_from_message(success: bool, message: String) -> SyncResult {
    fn number_after(text: &str, word: &str) -> Option<u64> {
        let i = text.find(word)? + word.len();
        let digits: String = text[i..]
            .trim_start()
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == ',')
            .filter(|c| *c != ',')
            .collect();
        digits.parse().ok()
    }
    let mut r = SyncResult::new(success, message);
    if success {
        if let Some(n) = number_after(&r.message, "Upserted ") {
            r.upserted = n;
        } else if let Some(n) = number_after(&r.message, "Replaced ") {
            // A replacing sync: `Replaced {deleted} rows with {inserted} rows.`
            r.deleted = n;
            r.inserted = number_after(&r.message, " with ").unwrap_or(0);
        } else {
            r.inserted = number_after(&r.message, "Inserted ").unwrap_or(0);
            r.updated = number_after(&r.message, "updated ").unwrap_or(0);
        }
    }
    r
}
