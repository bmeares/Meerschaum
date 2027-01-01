//! Console pages (`#[web_page]`): an HTML fragment for the web console, as a packaged plugin's
//! `page` call answers it.

use super::Result;
use serde_json::{Value, json};

/// A page request: the page path, the raw query string and the console session's user
/// (`None` when nobody is logged in and the page does not require login).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PageRequest {
    pub path: String,
    pub query: String,
    pub username: Option<String>,
}

impl PageRequest {
    pub fn from_context(context: &Value) -> Self {
        Self {
            path: context["path"].as_str().unwrap_or_default().to_owned(),
            query: context["query"]
                .as_str()
                .unwrap_or_default()
                .trim_start_matches('?')
                .to_owned(),
            username: context["username"]
                .as_str()
                .filter(|u| !u.is_empty())
                .map(str::to_owned),
        }
    }
    /// The first value of a query parameter, decoded (`+` is a space).
    pub fn query_param(&self, name: &str) -> Option<String> {
        self.query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (decode(key) == name).then(|| decode(value))
        })
    }
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let hex = |b: u8| (b as char).to_digit(16);
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%')
            .then(|| {
                let hi = hex(*bytes.get(i + 1)?)?;
                let lo = hex(*bytes.get(i + 2)?)?;
                Some((hi * 16 + lo) as u8)
            })
            .flatten();
        match (bytes[i], escaped) {
            (_, Some(byte)) => {
                out.push(byte);
                i += 2;
            }
            (b'+', None) => out.push(b' '),
            (b, None) => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A page returns its HTML (`String` / `&str`), `(status, html)`, or a `Result` of those.
pub trait IntoPage {
    fn into_page(self) -> Result<Value>;
}

impl IntoPage for String {
    fn into_page(self) -> Result<Value> {
        Ok(json!({"html": self}))
    }
}

impl IntoPage for &str {
    fn into_page(self) -> Result<Value> {
        Ok(json!({"html": self}))
    }
}

impl<T: IntoPage> IntoPage for (u16, T) {
    fn into_page(self) -> Result<Value> {
        let mut page = self.1.into_page()?;
        page["status"] = json!(self.0);
        Ok(page)
    }
}

impl<T: IntoPage> IntoPage for Result<T> {
    fn into_page(self) -> Result<Value> {
        self.and_then(IntoPage::into_page)
    }
}
