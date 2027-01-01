//! Pipe views, query arguments and calls on the host instance.

use super::{
    Bound, Frame, HOST, Request, Result, SuccessTuple, UNAVAILABLE, bound, error, host_call,
    host_rows, host_tuple, sdk,
};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::{marker::PhantomData, rc::Rc};

include!("../shared/query.rs");

/// A Pipe: its keys and parameters, and the operations its host runs on its instance. The
/// request's Pipe is a function's `pipe: &Pipe`; any other comes from [`super::host::pipe`]. A view
/// works only during the plugin call it was made in, on that thread.
pub struct Pipe<'a> {
    pub(super) metadata: Cow<'a, Value>,
    /// The request's own Pipe, unchanged (host calls address it as `null`).
    pub(super) own: bool,
    pub(super) generation: Option<u64>,
    pub(super) _thread: PhantomData<Rc<()>>,
}

impl Clone for Pipe<'_> {
    fn clone(&self) -> Self {
        Pipe {
            metadata: self.metadata.clone(),
            own: self.own,
            generation: self.generation,
            _thread: PhantomData,
        }
    }
}

include!("../shared/pipe_metadata.rs");

impl<'a> Pipe<'a> {
    pub(super) fn from_request(request: &'a Request) -> Result<Self> {
        // Sync hooks receive the Pipe in `context.pipe` (older hosts sent it among kwargs).
        let metadata = request
            .context
            .get("pipe")
            .or_else(|| request.kwargs.get("pipe"))
            .filter(|v| v.is_object())
            .ok_or_else(|| error("request has no Pipe metadata"))?;
        Ok(Self {
            metadata: Cow::Borrowed(metadata),
            own: true,
            generation: HOST.with(|h| h.get().map(|h| h.generation)),
            _thread: PhantomData,
        })
    }
    fn call(&self, method: &str, args: Value, data: Option<Frame>) -> Result<Value> {
        let generation = self.generation.ok_or_else(|| error(UNAVAILABLE))?;
        let pipe = (!self.own).then_some(self.metadata.as_ref());
        host_call(
            Some(generation),
            method,
            pipe,
            args,
            data,
            &format!("pipe.{method}()"),
        )
    }
    /// The newest value of this Pipe's datetime (or integer) axis on its instance (`None`: no
    /// rows yet).
    pub fn get_sync_time(&self) -> Result<Option<Bound>> {
        bound(&self.call("get_sync_time", json!({}), None)?)
    }
    /// [`get_sync_time`](Pipe::get_sync_time) for the rows matching `params`, newest or oldest.
    pub fn get_sync_time_with(
        &self,
        params: Option<&Value>,
        newest: bool,
    ) -> Result<Option<Bound>> {
        bound(&self.call(
            "get_sync_time",
            json!({"params": params, "newest": newest}),
            None,
        )?)
    }
    /// Sync rows through the host's engine, like a Python plugin's `pipe.sync(docs)`: an empty
    /// `Vec` syncs zero rows, `None` (an `Option` input) syncs nothing. An unregistered Pipe is
    /// registered first.
    pub fn sync(&self, data: impl sdk::FetchOutput) -> Result<SuccessTuple> {
        host_tuple(self.call("sync", json!({}), data.into_frame()?)?)
    }
    /// Replace this Pipe's rows in `[begin, end)` with `data`, in one transaction (Python's
    /// `pipe.sync(df, begin=..., end=..., replace=True)`): rows of the window that are not in
    /// `data` are deleted, and readers never see the window half rewritten. A `None` bound comes
    /// from the rows (`begin` is their earliest datetime, `end` just after their latest), so rows
    /// outside the data's range stay; pass both bounds to empty a window with no rows. A Pipe
    /// without a datetime column has one window, the whole table (both bounds `None`).
    pub fn replace(
        &self,
        data: impl sdk::FetchOutput,
        begin: Option<Bound>,
        end: Option<Bound>,
    ) -> Result<SuccessTuple> {
        let args = json!({"replace": true, "begin": Bound::json(begin.as_ref()),
            "end": Bound::json(end.as_ref())});
        host_tuple(self.call("sync", args, data.into_frame()?)?)
    }
    /// The rows in `[begin, end)` matching `params` (Python's `pipe.get_data(begin=, end=,
    /// params=)`), as JSON objects (datetimes are ISO strings). A Pipe without a table has no
    /// rows (see [`exists`](Pipe::exists)).
    pub fn get_data(
        &self,
        begin: Option<Bound>,
        end: Option<Bound>,
        params: Option<&Value>,
    ) -> Result<Vec<Value>> {
        self.get_data_with(&Query {
            begin,
            end,
            params: params.cloned(),
            ..Query::default()
        })
    }
    /// [`get_data`](Pipe::get_data) with every option of [`Query`] (columns, limit, order).
    pub fn get_data_with(&self, query: &Query) -> Result<Vec<Value>> {
        host_rows(self.call("get_data", query.args(), None)?)
    }
    /// The number of rows in `[begin, end)` matching `params` (0 without a table).
    pub fn get_rowcount(
        &self,
        begin: Option<Bound>,
        end: Option<Bound>,
        params: Option<&Value>,
    ) -> Result<i64> {
        Ok(self
            .call("get_rowcount", window(begin, end, params), None)?
            .as_i64()
            .unwrap_or(0))
    }
    /// Delete the rows in `[begin, end)` matching `params` (Python's `pipe.clear()`); the Pipe
    /// stays registered. To rewrite a window, [`replace`](Pipe::replace) it in one transaction.
    pub fn clear(
        &self,
        begin: Option<Bound>,
        end: Option<Bound>,
        params: Option<&Value>,
    ) -> Result<SuccessTuple> {
        host_tuple(self.call("clear", window(begin, end, params), None)?)
    }
    /// The table's columns and their database types (empty without a table).
    pub fn get_columns_types(&self) -> Result<serde_json::Map<String, Value>> {
        match self.call("get_columns_types", json!({}), None)? {
            Value::Object(types) => Ok(types),
            _ => Ok(serde_json::Map::new()),
        }
    }
    /// Whether the Pipe's table exists on its instance.
    pub fn exists(&self) -> Result<bool> {
        Ok(self
            .call("exists", json!({}), None)?
            .as_bool()
            .unwrap_or(false))
    }
    /// The Pipe's registered id on its instance (`None` when unregistered), matching Python's
    /// `pipe.get_id()` / `pipe.id`.
    pub fn id(&self) -> Result<Option<i64>> {
        parse_pipe_id(self.call("get_pipe_id", json!({}), None)?)
    }
    /// Whether the Pipe is registered on its instance.
    pub fn is_registered(&self) -> Result<bool> {
        Ok(self
            .call("is_registered", json!({}), None)?
            .as_bool()
            .unwrap_or(false))
    }
    /// Register the Pipe on its instance with this view's parameters.
    pub fn register(&self) -> Result<SuccessTuple> {
        host_tuple(self.call("register", json!({}), None)?)
    }
}
