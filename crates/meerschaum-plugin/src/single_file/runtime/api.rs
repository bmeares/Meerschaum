//! API routes (`#[api_route]`): the same request and response as the packaged SDK's `api` module.

use super::{Error, Result, base64, error, strings};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Who called a route or an MCP entry (`None`: no credentials, `--no-auth` or stdio).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Principal {
    /// `user` or `token`.
    pub kind: String,
    pub username: Option<String>,
    pub user_id: Value,
    pub user_type: Option<String>,
    pub token_id: Option<String>,
    pub label: Option<String>,
    /// When a token principal expires (ISO 8601, UTC); `None` never expires.
    pub expiration: Option<String>,
}

impl Principal {
    pub(crate) fn from_json(value: &Value) -> Option<Self> {
        let text = |key: &str| value[key].as_str().map(str::to_owned);
        Some(Self {
            kind: value.get("kind")?.as_str()?.to_owned(),
            username: text("username"),
            user_id: value["user_id"].clone(),
            user_type: text("user_type"),
            token_id: text("token_id"),
            label: text("label"),
            expiration: text("expiration"),
        })
    }
    /// The principal as the host sent it.
    pub fn to_json(&self) -> Value {
        let mut value = json!({"kind": self.kind});
        for (key, item) in [
            ("username", &self.username),
            ("user_type", &self.user_type),
            ("token_id", &self.token_id),
            ("label", &self.label),
            ("expiration", &self.expiration),
        ] {
            if let Some(item) = item {
                value[key] = json!(item);
            }
        }
        if !self.user_id.is_null() {
            value["user_id"] = self.user_id.clone();
        }
        value
    }
}

impl serde::Serialize for Principal {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

pub(crate) fn principal_of(context: &Value) -> Option<Principal> {
    Principal::from_json(&context["principal"])
}

/// The whole HTTP request of an `#[api_route]` call.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RouteRequest {
    /// The route's name (the function's name unless `name = "..."`).
    pub name: String,
    /// The request method (uppercase).
    pub method: String,
    pub path: String,
    /// The declared path (`/my/items/{id}`).
    pub route_path: String,
    /// Percent-decoded path parameters.
    pub path_params: BTreeMap<String, String>,
    /// The raw query string (without `?`).
    pub query: String,
    pub query_params: BTreeMap<String, Vec<String>>,
    /// Lowercase names; `authorization` and the console's session cookie are removed.
    pub headers: BTreeMap<String, Vec<String>>,
    pub body: Vec<u8>,
    pub principal: Option<Principal>,
    /// The caller's scopes (`["*"]` under `--no-auth`).
    pub scopes: Vec<String>,
}

impl RouteRequest {
    pub fn from_context(context: &Value) -> Result<Self> {
        let text = |key: &str| context[key].as_str().unwrap_or_default().to_owned();
        Ok(Self {
            name: text("name"),
            method: text("method"),
            path: text("path"),
            route_path: text("route_path"),
            path_params: string_map(&context["path_params"]),
            query: text("query"),
            query_params: list_map(&context["query_params"]),
            headers: list_map(&context["headers"]),
            body: base64::decode(context["body_base64"].as_str().unwrap_or_default())?,
            principal: principal_of(context),
            scopes: strings(&context["scopes"]),
        })
    }
}

/// The reply of an `#[api_route]` function.
#[derive(Debug, Clone, PartialEq)]
pub struct RouteResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

include!("../shared/routes.rs");

impl RouteResponse {
    /// The wire reply: `{"status", "headers": {name: [values]}, "body_base64"}`.
    pub fn to_json(&self) -> Value {
        let mut headers = serde_json::Map::new();
        for (name, value) in &self.headers {
            let entry = headers.entry(name.clone()).or_insert_with(|| json!([]));
            if let Some(values) = entry.as_array_mut() {
                values.push(json!(value));
            }
        }
        json!({"status": self.status, "headers": headers,
            "body_base64": base64::encode(&self.body)})
    }
}

fn string_map(value: &Value) -> std::collections::BTreeMap<String, String> {
    value
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
        .collect()
}

fn list_map(value: &Value) -> std::collections::BTreeMap<String, Vec<String>> {
    value
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| {
            let items = match v {
                Value::Array(items) => items
                    .iter()
                    .filter_map(|i| i.as_str().map(str::to_owned))
                    .collect(),
                Value::String(s) => vec![s.clone()],
                _ => Vec::new(),
            };
            (k.clone(), items)
        })
        .collect()
}
