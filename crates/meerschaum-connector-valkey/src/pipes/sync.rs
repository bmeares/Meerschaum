//! Diff and upsert Valkey documents and persist the inferred dtype names.

use super::{
    index_columns, null_marker_columns, pipe_target, scoped_mutation_refusal, valkey_dtypes,
};
use crate::connector::ValkeyConnector;
use crate::keys::{get_document_key, quote_table};
use crate::pyjson::{loads_doc, serialize_document};
use indexmap::IndexMap;
use meerschaum_connector::pipe_ops::{self, Doc};
use meerschaum_connector::traits::{
    ConnectorError, ConnectorResult, DataQuery, DateBound, SyncOptions,
};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::diff::{BacktrackRequest, FilterExistingParams, filter_existing};
use meerschaum_kernel::enforce::{PipeInput, pandas_astype};
use meerschaum_kernel::value::Value as KValue;

/// The dtype names pandas reports for a frame after `Pipe.enforce_dtypes()` (what v4 stores
/// under `parameters['valkey']['dtypes']`).
///
/// PARITY: the kernel names Polars types after NumPy (`int64`, `float64`,
/// `datetime64[us, UTC]`), but v4 sees Arrow-backed or nullable pandas dtypes after
/// enforcement: explicitly typed columns become `[pyarrow]` types and inferred ones nullable
/// extension types. This maps the kernel names onto the names v4 writes.
pub fn python_dtype_name(kernel_dtype: &str, configured: Option<&str>) -> String {
    let configured_int =
        configured.is_some_and(|c| meerschaum_core::dtypes::are_dtypes_equal(c, "int"));
    if let Some(rest) = kernel_dtype.strip_prefix("datetime64[") {
        let inner = rest.trim_end_matches(']');
        let mut parts = inner.splitn(2, ',');
        let unit = parts.next().unwrap_or("us").trim();
        return match parts.next() {
            Some(tz) => format!("timestamp[{unit}, tz={}][pyarrow]", tz.trim()),
            None => format!("timestamp[{unit}][pyarrow]"),
        };
    }
    match kernel_dtype {
        "int64" if configured_int => "int64[pyarrow]".into(),
        "int64" => "Int64".into(),
        "int32" => "Int32".into(),
        "int16" => "Int16".into(),
        "int8" => "Int8".into(),
        "float64" => "Float64".into(),
        "float32" => "Float32".into(),
        "bool" => "boolean".into(),
        other => other.to_string(),
    }
}

/// The parameters `Pipe.get_parameters(refresh=True)` returns: the persisted parameters of a
/// registered, non-temporary pipe, else the in-memory ones.
async fn refreshed_parameters(conn: &ValkeyConnector, pipe: &Pipe) -> ConnectorResult<Map> {
    if pipe.temporary {
        return Ok(pipe.raw_parameters().clone());
    }
    Ok(conn
        .get_pipe_parameters(pipe)
        .await?
        .unwrap_or_else(|| pipe.raw_parameters().clone()))
}

/// The `DataQuery` for a `filter_existing` backtrack request.
fn backtrack_query(req: &BacktrackRequest) -> DataQuery {
    let params: Map = req
        .params
        .iter()
        .map(|(k, vals)| {
            (
                k.clone(),
                Value::List(vals.iter().map(pipe_ops::kernel_to_core).collect()),
            )
        })
        .collect();
    DataQuery {
        begin: DateBound::from_value(&req.begin),
        end: DateBound::from_value(&req.end),
        params: Some(params),
        ..Default::default()
    }
}

impl ValkeyConnector {
    /// Upsert new documents into the pipe's "table".
    ///
    /// With `check_existing` (and without `upsert`), existing rows are diffed with
    /// `filter_existing`; new rows are inserted and changed rows merged into their stored
    /// documents. Returns `Inserted {n}, updated {m} rows.` (`Upserted {m} rows.` for upserts).
    pub async fn sync_pipe(&self, pipe: &Pipe, df: Frame, opts: &SyncOptions) -> SuccessTuple {
        if let Some(refused) = scoped_mutation_refusal() {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::protected_refusal(self, pipe, "sync") {
            return refused;
        }
        if let Some(refused) = meerschaum_connector::lock_refusal(
            self,
            pipe,
            meerschaum_connector::locks::sync_op(opts.replace),
        )
        .await
        {
            return refused;
        }
        match self.sync_pipe_inner(pipe, df, opts).await {
            Ok(t) => t,
            Err(e) => SuccessTuple::fail(e.to_string()),
        }
    }

    async fn sync_pipe_inner(
        &self,
        pipe: &Pipe,
        mut df: Frame,
        opts: &SyncOptions,
    ) -> ConnectorResult<SuccessTuple> {
        let mut pipe = pipe.clone();
        let dt_col = pipe.column("datetime");
        let indices = index_columns(&pipe);
        let target = pipe_target(&pipe);
        let table_name = quote_table(&target);
        let upsert = pipe.parameters().get("upsert").is_some_and(|v| v.truthy());
        let static_ = pipe.parameters().get("static").is_some_and(|v| v.truthy());

        let refreshed = refreshed_parameters(self, &pipe).await?;
        pipe.set_parameters(refreshed);
        let configured = pipe_ops::configured_dtypes(pipe.parameters());
        let mut vk_dtypes = valkey_dtypes(pipe.parameters());
        let mut new_dtypes: IndexMap<String, String> = df
            .columns()
            .iter()
            .filter(|c| !vk_dtypes.contains_key(&c.name))
            .map(|c| {
                (
                    c.name.clone(),
                    python_dtype_name(
                        &c.data.dtype_str(),
                        configured.get(&c.name).map(|s| s.as_str()),
                    ),
                )
            })
            .collect();
        for (col, typ) in vk_dtypes.clone() {
            let Ok(data) = df.data(&col) else { continue };
            match pandas_astype(&col, data, &typ) {
                Ok(casted) => {
                    let _ = df.set(&col, casted);
                }
                Err(_) => {
                    vk_dtypes.insert(col.clone(), "string".into());
                    new_dtypes.insert(col.clone(), "string".into());
                    if let Ok(casted) = pandas_astype(
                        &col,
                        df.data(&col)
                            .map_err(|e| ConnectorError::Backend(e.to_string()))?,
                        "string",
                    ) {
                        let _ = df.set(&col, casted);
                    }
                }
            }
        }
        if !new_dtypes.is_empty() && (!static_ || vk_dtypes.is_empty()) {
            vk_dtypes.extend(new_dtypes);
            let mut patch = Map::new();
            let mut vk = Map::new();
            vk.insert(
                "dtypes".into(),
                Value::Map(
                    vk_dtypes
                        .iter()
                        .map(|(k, v)| (k.clone(), Value::Str(v.clone())))
                        .collect(),
                ),
            );
            patch.insert("valkey".into(), Value::Map(vk));
            pipe.update_parameters(patch);
            if !pipe.temporary {
                let res = self.edit_pipe(&pipe).await;
                if !res.success {
                    return Ok(res);
                }
            }
        }

        if opts.replace {
            // Replace the window: clear its rows, then write the frame's rows of the window.
            // Valkey has no transactions: a failure after the clear leaves the window short of
            // the rows not yet written (the next replacing sync writes them again).
            if dt_col.is_none() && (opts.begin.is_some() || opts.end.is_some()) {
                return Ok(SuccessTuple::fail(
                    meerschaum_connector::replace::no_datetime_window(&pipe),
                ));
            }
            let literal = null_marker_columns(&pipe, pipe.parameters());
            let (inside, skipped) = meerschaum_connector::replace::rows_in_window(
                dt_col.as_deref(),
                &df,
                opts,
                &literal,
            )
            .map_err(ConnectorError::Backend)?;
            let cleared = self
                .clear_pipe(
                    &pipe,
                    &DataQuery {
                        begin: opts.begin.clone(),
                        end: opts.end.clone(),
                        params: opts.params.clone(),
                        ..Default::default()
                    },
                )
                .await;
            if !cleared.success {
                return Ok(cleared);
            }
            let deleted: u64 = cleared
                .message
                .trim_start_matches("Deleted ")
                .split(' ')
                .next()
                .and_then(|n| n.replace(',', "").parse().ok())
                .unwrap_or(0);
            let inserted = inside.height() as u64;
            if inserted > 0 {
                let write = SyncOptions {
                    check_existing: false,
                    replace: false,
                    ..opts.clone()
                };
                let res = Box::pin(self.sync_pipe_inner(&pipe, inside, &write)).await?;
                if !res.success {
                    return Ok(res);
                }
            }
            return Ok(meerschaum_connector::replace::replace_result(
                deleted, inserted, skipped, true,
            )
            .as_success_tuple());
        }

        let (unseen_df, update_df, delta_df) = if opts.check_existing && !upsert {
            let ctx = pipe_ops::dtypes_context(self, &pipe, pipe.parameters()).await?;
            let fe_params = FilterExistingParams {
                columns: pipe_ops::columns_map(&pipe),
                configured_dtypes: configured.clone(),
                dtypes_ctx: ctx,
                autoincrement: pipe_ops::bool_param(pipe.parameters(), "autoincrement", false),
                autotime: pipe_ops::bool_param(pipe.parameters(), "autotime", false),
                static_,
                include_unchanged_columns: true,
                date_bound_only: false,
                enforce_dtypes: false,
                filter_params_index_limit: 250,
                literal_null_markers: null_marker_columns(&pipe, pipe.parameters()),
            };
            // The kernel's callback is synchronous: capture the backtrack request first, fetch
            // it, then run the diff with the fetched frame.
            let mut request: Option<BacktrackRequest> = None;
            let _ = filter_existing(PipeInput::Frame(df.clone()), &fe_params, |req| {
                request = Some(req.clone());
                None
            });
            let backtrack = match &request {
                Some(req) => {
                    let q = backtrack_query(req);
                    self.get_pipe_data(&pipe, &q)
                        .await?
                        .map(|f| pipe_ops::pipe_postprocess(&pipe, f, &q))
                }
                None => None,
            };
            let (u, up, d) = filter_existing(PipeInput::Frame(df), &fe_params, move |_| backtrack)
                .map_err(|e| ConnectorError::Backend(e.to_string()))?;
            (Some(u), Some(up), d)
        } else {
            (None, Some(df.clone()), df)
        };

        let num_insert = unseen_df.as_ref().map_or(0, |d| d.height());
        let num_update = update_df.as_ref().map_or(0, |d| d.height());
        let msg = if !upsert {
            format!("Inserted {num_insert}, updated {num_update} rows.")
        } else {
            format!("Upserted {num_update} rows.")
        };
        if delta_df.height() == 0 {
            return Ok(SuccessTuple::ok(msg));
        }

        let serialize_indices_docs = |docs: &[Doc]| -> Vec<Doc> {
            docs.iter()
                .map(|doc| {
                    let mut ix = Doc::new();
                    ix.insert(
                        "ix".into(),
                        KValue::Str(get_document_key(doc, &indices, None)),
                    );
                    if let Some(dt) = &dt_col {
                        ix.insert(dt.clone(), doc.get(dt).cloned().unwrap_or(KValue::Int(0)));
                    }
                    ix
                })
                .collect()
        };

        let unseen_docs = unseen_df
            .as_ref()
            .map(pipe_ops::frame_to_docs)
            .unwrap_or_default();
        let unseen_indices_docs = serialize_indices_docs(&unseen_docs);
        let mut unseen_ix_vals: IndexMap<String, String> = IndexMap::new();
        for doc in &unseen_docs {
            unseen_ix_vals.insert(
                get_document_key(doc, &indices, Some(&table_name)),
                serialize_document(doc),
            );
        }
        for (key, val) in &unseen_ix_vals {
            if let Err(e) = self.set(key, val).await {
                return Ok(SuccessTuple::fail(format!(
                    "Failed to set keys for {pipe}:\n{e}"
                )));
            }
        }
        if let Err(e) = self
            .push_docs(&unseen_indices_docs, &target, dt_col.as_deref())
            .await
        {
            return Ok(SuccessTuple::fail(format!(
                "Failed to push docs to '{target}':\n{e}"
            )));
        }

        let update_docs = update_df
            .as_ref()
            .map(pipe_ops::frame_to_docs)
            .unwrap_or_default();
        let mut update_ix_docs: IndexMap<String, Doc> = IndexMap::new();
        for doc in update_docs {
            update_ix_docs.insert(get_document_key(&doc, &indices, Some(&table_name)), doc);
        }
        let mut existing_docs: IndexMap<String, Doc> = IndexMap::new();
        if self.pipe_exists(&pipe).await? {
            for key in update_ix_docs.keys() {
                if let Some(data) = self.get(key).await?.filter(|d| !d.is_empty()) {
                    existing_docs.insert(key.clone(), loads_doc(&data)?);
                }
            }
        }
        let new_update_docs: Vec<Doc> = update_ix_docs
            .iter()
            .filter(|(k, _)| !existing_docs.contains_key(*k))
            .map(|(_, d)| d.clone())
            .collect();
        let mut new_ix_vals: IndexMap<String, String> = IndexMap::new();
        for doc in &new_update_docs {
            new_ix_vals.insert(
                get_document_key(doc, &indices, Some(&table_name)),
                serialize_document(doc),
            );
        }
        for (key, val) in &new_ix_vals {
            if let Err(e) = self.set(key, val).await {
                return Ok(SuccessTuple::fail(format!(
                    "Failed to set keys for {pipe}:\n{e}"
                )));
            }
        }
        let old_update_docs: Vec<(String, Doc)> = update_ix_docs
            .iter()
            .filter_map(|(key, doc)| {
                existing_docs.get(key).map(|existing| {
                    let mut merged = existing.clone();
                    for (k, v) in doc {
                        merged.insert(k.clone(), v.clone());
                    }
                    (key.clone(), merged)
                })
            })
            .collect();
        let new_indices_docs = serialize_indices_docs(&new_update_docs);
        if !new_indices_docs.is_empty()
            && let Err(e) = self
                .push_docs(&new_indices_docs, &target, dt_col.as_deref())
                .await
        {
            return Ok(SuccessTuple::fail(format!(
                "Failed to upsert '{target}':\n{e}"
            )));
        }
        for (key, doc) in &old_update_docs {
            if let Err(e) = self.set(key, &serialize_document(doc)).await {
                return Ok(SuccessTuple::fail(format!(
                    "Failed to set keys for {pipe}:\n{e}"
                )));
            }
        }
        Ok(SuccessTuple::ok(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn python_dtype_names() {
        assert_eq!(
            python_dtype_name("datetime64[us, UTC]", Some("datetime")),
            "timestamp[us, tz=UTC][pyarrow]"
        );
        assert_eq!(python_dtype_name("int64", Some("int")), "int64[pyarrow]");
        assert_eq!(python_dtype_name("int64", None), "Int64");
        assert_eq!(python_dtype_name("float64", None), "Float64");
        assert_eq!(python_dtype_name("string", None), "string");
    }
}
