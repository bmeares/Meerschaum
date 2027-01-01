//! MCP tools, resources and prompts (`#[mcp_tool]`, `#[mcp_resource]`, `#[mcp_prompt]`).

use super::api::{Principal, principal_of};
use super::{Result, base64, error, strings};
use serde_json::{Value, json};

type Map = serde_json::Map<String, Value>;
fn object(value: &Value) -> Map {
    value.as_object().cloned().unwrap_or_default()
}

/// An `#[mcp_tool]` call; the arguments are already validated against the input schema.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ToolCall {
    pub name: String,
    pub arguments: Map,
    pub principal: Option<Principal>,
    pub scopes: Vec<String>,
}

impl ToolCall {
    pub fn from_context(context: &Value) -> Self {
        Self {
            name: context["name"].as_str().unwrap_or_default().to_owned(),
            arguments: object(&context["arguments"]),
            principal: principal_of(context),
            scopes: strings(&context["scopes"]),
        }
    }
    /// Deserialize the arguments into a typed value.
    pub fn arguments<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(Value::Object(self.arguments.clone())).map_err(error)
    }
    pub fn argument(&self, name: &str) -> Option<&Value> {
        self.arguments.get(name)
    }
}

/// An `#[mcp_resource]` read.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResourceRead {
    pub name: String,
    pub uri: String,
    /// The URI template's variables (`{}` for a static URI).
    pub variables: Map,
    pub principal: Option<Principal>,
    pub scopes: Vec<String>,
}

impl ResourceRead {
    pub fn from_context(context: &Value) -> Self {
        Self {
            name: context["name"].as_str().unwrap_or_default().to_owned(),
            uri: context["uri"].as_str().unwrap_or_default().to_owned(),
            variables: object(&context["variables"]),
            principal: principal_of(context),
            scopes: strings(&context["scopes"]),
        }
    }
    pub fn variable(&self, name: &str) -> Option<&str> {
        self.variables.get(name).and_then(Value::as_str)
    }
}

/// What a resource read returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResourceContents {
    Text {
        text: String,
        mime_type: Option<String>,
    },
    Blob {
        bytes: Vec<u8>,
        mime_type: Option<String>,
    },
}

impl ResourceContents {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text {
            text: text.into(),
            mime_type: None,
        }
    }
    /// Pretty JSON text (`application/json`).
    pub fn json(value: &impl serde::Serialize) -> Self {
        Self::Text {
            text: serde_json::to_string_pretty(value).unwrap_or_default(),
            mime_type: Some("application/json".into()),
        }
    }
    pub fn blob(bytes: impl Into<Vec<u8>>, mime_type: impl Into<String>) -> Self {
        Self::Blob {
            bytes: bytes.into(),
            mime_type: Some(mime_type.into()),
        }
    }
    pub fn to_json(&self) -> Value {
        match self {
            Self::Text { text, mime_type } => json!({"text": text, "mime_type": mime_type}),
            Self::Blob { bytes, mime_type } => {
                json!({"blob_base64": base64::encode(bytes), "mime_type": mime_type})
            }
        }
    }
}

/// An `#[mcp_prompt]` request (MCP prompt arguments are strings).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PromptGet {
    pub name: String,
    pub arguments: Map,
    pub principal: Option<Principal>,
    pub scopes: Vec<String>,
}

impl PromptGet {
    pub fn from_context(context: &Value) -> Self {
        Self {
            name: context["name"].as_str().unwrap_or_default().to_owned(),
            arguments: object(&context["arguments"]),
            principal: principal_of(context),
            scopes: strings(&context["scopes"]),
        }
    }
    pub fn argument(&self, name: &str) -> Option<&str> {
        self.arguments.get(name).and_then(Value::as_str)
    }
}

/// A tool returns any serializable value in a `Result`, a JSON `Value` or a `String`.
pub trait IntoToolResult {
    fn into_tool_result(self) -> Result<Value>;
}

impl<T: serde::Serialize> IntoToolResult for Result<T> {
    fn into_tool_result(self) -> Result<Value> {
        self.and_then(|v| serde_json::to_value(v).map_err(error))
    }
}

impl IntoToolResult for Value {
    fn into_tool_result(self) -> Result<Value> {
        Ok(self)
    }
}

impl IntoToolResult for String {
    fn into_tool_result(self) -> Result<Value> {
        Ok(Value::String(self))
    }
}

/// A resource returns [`ResourceContents`], a `String` (text) or a JSON `Value`.
pub trait IntoResourceContents {
    fn into_resource_contents(self) -> Result<Value>;
}

impl IntoResourceContents for ResourceContents {
    fn into_resource_contents(self) -> Result<Value> {
        Ok(self.to_json())
    }
}

impl IntoResourceContents for String {
    fn into_resource_contents(self) -> Result<Value> {
        Ok(ResourceContents::text(self).to_json())
    }
}

impl IntoResourceContents for Value {
    fn into_resource_contents(self) -> Result<Value> {
        Ok(self)
    }
}

impl<T: IntoResourceContents> IntoResourceContents for Result<T> {
    fn into_resource_contents(self) -> Result<Value> {
        self?.into_resource_contents()
    }
}

/// A prompt message with a role (`"user"` or `"assistant"`), as the packaged SDK's
/// `mcp::message`.
pub fn message(role: &str, text: impl Into<String>) -> Value {
    json!({"role": role, "content": {"type": "text", "text": text.into()}})
}

/// A prompt returns a `String` (one user message), messages (`Vec<Value>`; strings are user
/// messages) or `{"description"?, "messages"}` as a JSON `Value`.
pub trait IntoPromptReply {
    fn into_prompt_reply(self) -> Result<Value>;
}

impl IntoPromptReply for String {
    fn into_prompt_reply(self) -> Result<Value> {
        Ok(Value::String(self))
    }
}

impl IntoPromptReply for Value {
    fn into_prompt_reply(self) -> Result<Value> {
        Ok(self)
    }
}

impl IntoPromptReply for Vec<Value> {
    fn into_prompt_reply(self) -> Result<Value> {
        Ok(Value::Array(self))
    }
}

impl<T: IntoPromptReply> IntoPromptReply for Result<T> {
    fn into_prompt_reply(self) -> Result<Value> {
        self?.into_prompt_reply()
    }
}
