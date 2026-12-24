//! `GET /pipes/{keys}/rowcount`: v4's count (0 on failure), the checked count that reports a
//! failure, and the server's estimate.

use meerschaum_core::{Map, Pipe, Value};

use super::*;

impl APIConnector {
    /// `GET /pipes/{keys}/rowcount` with the params as a JSON body.
    async fn rowcount_response(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<ApiResponse> {
        let r_url = Self::pipe_r_url(pipe) + "/rowcount";
        let opts = RequestOptions {
            query: vec![
                ("begin".into(), bound_query(&query.begin)),
                ("end".into(), bound_query(&query.end)),
                ("remote".into(), QueryValue::bool(query.remote)),
                self.instance_query(pipe, "instance"),
            ],
            body: match &query.params {
                Some(p) => Body::Json(py_json(&Value::Map(p.clone()))),
                None => Body::None,
            },
            ..Default::default()
        };
        self.get(&r_url, opts).await
    }

    /// `get_pipe_rowcount(pipe, begin, end, params, remote)` (0 on failure).
    pub async fn get_pipe_rowcount(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<i64> {
        let response = self.rowcount_response(pipe, query).await?;
        if !response.ok() {
            if let Some(e) = server_failed(pipe, "the rowcount", &response) {
                return Err(e);
            }
            crate::client::warnings::warn_pipe_fmt!(
                pipe,
                "Failed to get the rowcount for {pipe}:\n{}",
                response.text()
            );
            return Ok(0);
        }
        Ok(match response.json() {
            Ok(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(0),
            Ok(serde_json::Value::String(s)) => s.trim().parse().unwrap_or(0),
            _ => 0,
        })
    }

    /// `InstanceConnector::get_pipe_rowcount_checked`: only a successful, non-negative integer
    /// answer counts as a measurement. Unlike [`Self::get_pipe_rowcount`] (0 on a refused or
    /// malformed answer, as in v4), any other answer is an error.
    pub async fn get_pipe_rowcount_checked(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<i64> {
        let response = self.rowcount_response(pipe, query).await?;
        if !response.ok() {
            return Err(server_failed(pipe, "the rowcount", &response).unwrap_or(
                ConnectorError::Http {
                    status: response.status,
                    body: response.text(),
                },
            ));
        }
        // A non-negative integer only (`2.5`, `-1`, `"many"`, `null` and `detail` bodies are not
        // counts).
        let rows = match response.json() {
            Ok(serde_json::Value::Number(n)) => n.as_i64(),
            Ok(serde_json::Value::String(s)) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
        .filter(|rows| *rows >= 0);
        rows.ok_or_else(|| {
            ConnectorError::Invalid(format!(
                "The API server did not count the rows of {pipe}: {}",
                response.text()
            ))
        })
    }

    /// `InstanceConnector::pipe_has_rows_checked` over [`Self::get_pipe_rowcount_checked`].
    pub async fn pipe_has_rows_checked(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
    ) -> ConnectorResult<bool> {
        let query = DataQuery {
            params: params.cloned(),
            ..Default::default()
        };
        Ok(self.get_pipe_rowcount_checked(pipe, &query).await? > 0)
    }

    /// `get_pipe_rowcount(pipe, estimate=True)`: `GET /pipes/{keys}/rowcount?estimate=true`
    /// (the server's catalog estimate). Bounds, `params` and `remote` make the
    /// count exact; a server that refuses the parameter (a `4xx`) is asked for the exact count.
    pub async fn get_pipe_rowcount_estimate(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<i64> {
        let filtered = query.remote
            || query.begin.is_some()
            || query.end.is_some()
            || query.params.as_ref().is_some_and(|p| !p.is_empty());
        if filtered {
            return self.get_pipe_rowcount(pipe, query).await;
        }
        let r_url = Self::pipe_r_url(pipe) + "/rowcount";
        let opts = RequestOptions {
            query: vec![
                ("begin".into(), bound_query(&None)),
                ("end".into(), bound_query(&None)),
                ("remote".into(), QueryValue::bool(false)),
                ("estimate".into(), QueryValue::bool(true)),
                self.instance_query(pipe, "instance"),
            ],
            ..Default::default()
        };
        let response = self.get(&r_url, opts).await?;
        if (400..500).contains(&response.status) {
            return self.get_pipe_rowcount(pipe, query).await;
        }
        if !response.ok() {
            if let Some(e) = server_failed(pipe, "the rowcount", &response) {
                return Err(e);
            }
            crate::client::warnings::warn_pipe_fmt!(
                pipe,
                "Failed to get the rowcount for {pipe}:\n{}",
                response.text()
            );
            return Ok(0);
        }
        Ok(match response.json() {
            Ok(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(0),
            Ok(serde_json::Value::String(s)) => s.trim().parse().unwrap_or(0),
            _ => 0,
        })
    }
}
