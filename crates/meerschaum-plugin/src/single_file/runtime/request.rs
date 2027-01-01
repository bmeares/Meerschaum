//! Plugin calls, connector views and replies.

use super::{Bound, Frame, Pipe, Result, SuccessTuple, bound, error};
use serde_json::Value;

pub struct Request {
    pub method: String,
    pub connector_type: String,
    pub label: String,
    pub config: Value,
    pub context: Value,
    pub(crate) kwargs: Value,
}

impl Request {
    pub fn connector(&self) -> Connector<'_> {
        Connector { request: self }
    }
    pub fn kwargs(&self) -> &Value {
        &self.kwargs
    }
    pub fn action(&self) -> Result<Vec<String>> {
        let value = &self.kwargs()["action"];
        if value.is_null() {
            return Ok(Vec::new());
        }
        serde_json::from_value(value.clone()).map_err(error)
    }
    /// A `begin` / `end` bound, wherever the host put it: top-level (a plugin's `sync`),
    /// `context.query` (`fetch`, `get_pipe_data`, `clear_pipe`, ...) or `context.options`
    /// (`sync_pipe`). See [`Request::field`].
    pub fn bound(&self, name: &str) -> Result<Option<Bound>> {
        bound(self.field(name))
    }
    /// A field of an instance call's context: `context[name]`, else `context.query[name]`, else
    /// `context.options[name]` (`null` when none has it).
    pub fn field(&self, name: &str) -> &Value {
        [
            &self.context[name],
            &self.context["query"][name],
            &self.context["options"][name],
        ]
        .into_iter()
        .find(|v| !v.is_null())
        .unwrap_or(&Value::Null)
    }
    pub fn pipe(&self) -> Result<Pipe<'_>> {
        Pipe::from_request(self)
    }
    /// The sync result a post-sync hook receives.
    pub fn success_tuple(&self) -> Result<SuccessTuple> {
        serde_json::from_value(self.kwargs()["success_tuple"].clone()).map_err(error)
    }
    /// The seconds a sync took, for post-sync hooks.
    pub fn sync_duration(&self) -> f64 {
        self.kwargs()["sync_duration"].as_f64().unwrap_or_default()
    }
}

/// The resolved connector for this call; no constructor or owned state is needed.
pub struct Connector<'a> {
    request: &'a Request,
}

impl Connector<'_> {
    pub fn connector_type(&self) -> &str {
        &self.request.connector_type
    }
    pub fn label(&self) -> &str {
        &self.request.label
    }
    pub fn config(&self) -> &Value {
        &self.request.config
    }
}

include!("../shared/reply.rs");
