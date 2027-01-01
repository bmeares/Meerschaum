//! The JSON row frame and success tuple carried by the rows ABI.

use super::{Result, error};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub struct SuccessTuple {
    pub success: bool,
    pub message: String,
}

impl serde::Serialize for SuccessTuple {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        (&self.success, &self.message).serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for SuccessTuple {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let (success, message) = <(bool, String)>::deserialize(deserializer)?;
        Ok(Self { success, message })
    }
}

impl SuccessTuple {
    pub fn success() -> Self {
        Self {
            success: true,
            message: "Success".into(),
        }
    }
    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            success: true,
            message: message.into(),
        }
    }
    pub fn as_tuple(&self) -> (bool, &str) {
        (self.success, &self.message)
    }
    pub fn fail(message: impl Into<String>) -> Self {
        Self {
            success: false,
            message: message.into(),
        }
    }
}

/// Rows of JSON objects. Typed Arrow frames belong to the full Cargo SDK.
#[derive(Debug, Clone)]
pub struct Frame {
    rows: Vec<Value>,
}

impl Frame {
    pub fn from_rows(rows: Vec<Value>) -> Result<Self> {
        if rows.iter().any(|v| !v.is_object()) {
            return Err(error("rows must be JSON objects"));
        }
        Ok(Self { rows })
    }
    pub fn height(&self) -> usize {
        self.rows.len()
    }
    pub fn rows(&self) -> &[Value] {
        &self.rows
    }
    pub fn into_rows(self) -> Vec<Value> {
        self.rows
    }
}
