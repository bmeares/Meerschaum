//! The default of [`InstanceConnector::get_pipe_rowcount_checked`].

use meerschaum_core::Pipe;

use super::{ConnectorError, ConnectorResult, DataQuery, InstanceConnector};

/// `get_pipe_rowcount`, where only a missing target counts as 0 without an answer.
pub(super) async fn checked<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    query: &DataQuery,
) -> ConnectorResult<i64> {
    match conn.get_pipe_rowcount(pipe, query).await? {
        Some(rows) if rows >= 0 => Ok(rows),
        Some(rows) => Err(ConnectorError::Invalid(format!(
            "Invalid row count for {pipe}: {rows}."
        ))),
        None if !conn.pipe_exists_checked(pipe).await? => Ok(0),
        None => Err(ConnectorError::Invalid(format!(
            "The number of rows of {pipe} cannot be determined."
        ))),
    }
}
