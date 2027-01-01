//! The fetch prelude and conversions from author return types to rows and results.

use super::{Frame, Result, SuccessTuple, error};
use serde_json::{Value, json};

pub mod fetch_prelude {
    pub use super::super::api::{Principal, RouteRequest, RouteResponse};
    pub use super::super::executor::{ExecutorInfo, LogEvent, LogStream};
    pub use super::super::mcp::{PromptGet, ResourceContents, ResourceRead, ToolCall};
    pub use super::super::page::PageRequest;
    pub use super::super::subscribe::{Batch, ChannelSubscription, Subscription};
    pub use super::super::{
        Bound, Connector, Error, Frame, Pipe, Query, Result, SuccessTuple, host,
    };
    pub use serde_json::{Value, json};
    pub use std::time::Duration;
}

pub trait FetchOutput {
    fn into_frame(self) -> Result<Option<Frame>>;
}

/// Rows, possibly none: an empty `Vec` is zero rows (v4's empty `fetch()` list, "No new
/// rows were returned"), not "no data". Return `Option<Vec<Value>>` (`None`) for no data.
impl FetchOutput for Vec<Value> {
    fn into_frame(self) -> Result<Option<Frame>> {
        Frame::from_rows(self).map(Some)
    }
}

/// `None` is no data (v4's `fetch()` returning `None`: "No data were fetched").
impl FetchOutput for Option<Vec<Value>> {
    fn into_frame(self) -> Result<Option<Frame>> {
        self.map(Frame::from_rows).transpose()
    }
}

include!("../shared/outputs.rs");

pub trait SyncOutput {
    fn into_success(self) -> Result<Value>;
}

impl SyncOutput for SuccessTuple {
    fn into_success(self) -> Result<Value> {
        Ok(json!([self.success, self.message]))
    }
}

impl<S: Into<String>> SyncOutput for (bool, S) {
    fn into_success(self) -> Result<Value> {
        SuccessTuple {
            success: self.0,
            message: self.1.into(),
        }
        .into_success()
    }
}

pub trait ActionOutput {
    fn into_action(self) -> Result<Value>;
}

impl ActionOutput for () {
    fn into_action(self) -> Result<Value> {
        Ok(json!([true, "Success"]))
    }
}

impl ActionOutput for SuccessTuple {
    fn into_action(self) -> Result<Value> {
        SyncOutput::into_success(self)
    }
}

impl<S: Into<String>> ActionOutput for (bool, S) {
    fn into_action(self) -> Result<Value> {
        SyncOutput::into_success(self)
    }
}

impl<T: ActionOutput> ActionOutput for Result<T> {
    fn into_action(self) -> Result<Value> {
        self?.into_action()
    }
}

/// `setup` answers like Python's `Plugin.setup`: a bool or a success tuple.
pub trait SetupOutput {
    fn into_setup(self) -> Result<Value>;
}

impl SetupOutput for bool {
    fn into_setup(self) -> Result<Value> {
        Ok(json!(self))
    }
}

impl SetupOutput for SuccessTuple {
    fn into_setup(self) -> Result<Value> {
        SyncOutput::into_success(self)
    }
}

impl<S: Into<String>> SetupOutput for (bool, S) {
    fn into_setup(self) -> Result<Value> {
        SyncOutput::into_success(self)
    }
}

impl<T: SetupOutput> SetupOutput for Result<T> {
    fn into_setup(self) -> Result<Value> {
        self?.into_setup()
    }
}

pub trait RegisterOutput {
    fn into_parameters(self) -> Result<Value>;
}

impl RegisterOutput for Value {
    fn into_parameters(self) -> Result<Value> {
        if self.is_null() || self.is_object() {
            Ok(self)
        } else {
            Err(error("register must return a JSON object or null"))
        }
    }
}

impl RegisterOutput for Option<Value> {
    fn into_parameters(self) -> Result<Value> {
        self.unwrap_or(Value::Null).into_parameters()
    }
}

impl<T: RegisterOutput> RegisterOutput for Result<T> {
    fn into_parameters(self) -> Result<Value> {
        self?.into_parameters()
    }
}
