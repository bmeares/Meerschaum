//! The defaults of [`InstanceConnector::get_pipe_rowcount_checked`] and
//! [`InstanceConnector::pipe_has_rows_checked`].

use meerschaum_core::{Map, Pipe};

use super::{ConnectorError, ConnectorResult, DataQuery, InstanceConnector};

fn undetermined(pipe: &Pipe) -> ConnectorError {
    ConnectorError::Invalid(format!(
        "The number of rows of {pipe} cannot be determined."
    ))
}

/// `get_pipe_rowcount` without negative counts.
async fn measured<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    query: &DataQuery,
) -> ConnectorResult<Option<i64>> {
    match conn.get_pipe_rowcount(pipe, query).await? {
        Some(rows) if rows < 0 => Err(ConnectorError::Invalid(format!(
            "Invalid row count for {pipe}: {rows}."
        ))),
        rows => Ok(rows),
    }
}

/// The measured count, where only a missing target counts as 0 without an answer.
pub(super) async fn checked<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    query: &DataQuery,
) -> ConnectorResult<i64> {
    match measured(conn, pipe, query).await? {
        Some(rows) => Ok(rows),
        None if !conn.pipe_exists_checked(pipe).await? => Ok(0),
        None => Err(undetermined(pipe)),
    }
}

/// Whether the measured count is above 0. No answer is an error even for a target reported
/// missing, because an incremental copy would then read everything.
pub(super) async fn has_rows<C: InstanceConnector + ?Sized>(
    conn: &C,
    pipe: &Pipe,
    params: Option<&Map>,
) -> ConnectorResult<bool> {
    let query = DataQuery {
        params: params.cloned(),
        ..Default::default()
    };
    let rows = measured(conn, pipe, &query).await?;
    rows.map(|rows| rows > 0).ok_or_else(|| undetermined(pipe))
}
