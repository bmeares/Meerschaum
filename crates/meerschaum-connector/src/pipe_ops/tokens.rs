//! Define the tokens pipe and implement token reads, writes and scope decoding.

use super::read::{get_doc, get_docs, get_value, literal_param_safe};
use super::registry::{build_internal_pipe, str_map};
use super::sync::sync_docs;
use super::values::{Doc, kernel_to_core, map_of, user_id_value, utc_value};
use crate::models::TokenModel;
use crate::traits::{ConnectorResult, DataQuery, InstanceConnector};
use chrono::{DateTime, Utc};
use meerschaum_core::users::{Token, User};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::value::Value as KValue;
use uuid::Uuid;

/// `InstanceConnector.get_tokens_pipe()` (`user_id_dtype` from the users pipe).
pub fn tokens_pipe(instance_keys: &str, user_id_dtype: &str) -> Pipe {
    build_internal_pipe(
        instance_keys,
        "tokens",
        map_of(&[
            ("target", Value::Str("mrsm_tokens".into())),
            ("temporary", Value::Bool(true)),
            ("cache", Value::Bool(true)),
            ("static", Value::Bool(true)),
            ("autotime", Value::Bool(true)),
            ("null_indices", Value::Bool(false)),
            (
                "columns",
                str_map(&[("datetime", "creation"), ("primary", "id")]),
            ),
            (
                "indices",
                str_map(&[("unique", "label"), ("user_id", "user_id")]),
            ),
            (
                "dtypes",
                str_map(&[
                    ("id", "uuid"),
                    ("creation", "datetime"),
                    ("expiration", "datetime"),
                    ("is_valid", "bool"),
                    ("label", "string"),
                    ("user_id", user_id_dtype),
                    ("scopes", "json"),
                    ("secret_hash", "string"),
                ]),
            ),
        ]),
    )
}

/// `tokens_pipe.get_value(field, params={'id': token_id})`.
pub async fn token_field<C: InstanceConnector + ?Sized>(
    conn: &C,
    token_id: &Uuid,
    field: &str,
) -> ConnectorResult<Option<Value>> {
    let pipe = conn.get_tokens_pipe();
    let mut params = Map::new();
    params.insert("id".into(), Value::Str(token_id.to_string()));
    get_value(conn, &pipe, field, &params).await
}

/// `InstanceConnector.register_token()`.
pub async fn default_register_token<C: InstanceConnector + ?Sized>(
    conn: &C,
    token: &mut Token,
) -> SuccessTuple {
    let (token_id, secret) = match token.generate_credentials() {
        Ok(c) => c,
        Err(e) => return SuccessTuple::fail(e.to_string()),
    };
    let user_id = match &token.user {
        Some(user) => match conn.get_user_id(user).await {
            Ok(id) => id,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        },
        None => None,
    };
    let Some(user_id) = user_id else {
        return SuccessTuple::fail("Cannot register a token without a user.");
    };
    let secret_hash = match crate::passwords::hash_token_secret(&secret).await {
        Ok(h) => h,
        Err(e) => return SuccessTuple::fail(e.to_string()),
    };
    let now = Utc::now();
    token.creation = Some(now);
    let doc: Doc = [
        ("id".to_string(), KValue::Uuid(token_id)),
        ("user_id".to_string(), user_id_value(&user_id)),
        ("creation".to_string(), utc_value(now)),
        (
            "expiration".to_string(),
            token.expiration.map(utc_value).unwrap_or(KValue::Null),
        ),
        (
            "label".to_string(),
            token.label.clone().map(KValue::Str).unwrap_or(KValue::Null),
        ),
        ("is_valid".to_string(), KValue::Bool(token.is_valid)),
        (
            "scopes".to_string(),
            KValue::json(serde_json::Value::Array(
                token
                    .scopes
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            )),
        ),
        ("secret_hash".to_string(), KValue::Str(secret_hash)),
    ]
    .into_iter()
    .collect();
    let pipe = conn.get_tokens_pipe();
    let res = sync_docs(conn, &pipe, vec![doc], false).await;
    if !res.success {
        return SuccessTuple::fail(format!("Failed to register token:\n{}", res.message));
    }
    SuccessTuple::success()
}

/// `InstanceConnector.edit_token()` / `invalidate_token()`.
pub async fn default_edit_token<C: InstanceConnector + ?Sized>(
    conn: &C,
    token: &Token,
    invalidate: bool,
) -> SuccessTuple {
    let Some(token_id) = token.id else {
        return SuccessTuple::fail("Token ID is not set.");
    };
    match conn.token_exists(&token_id).await {
        Ok(true) => {}
        Ok(false) => return SuccessTuple::fail(format!("Token {token_id} does not exist.")),
        Err(e) => return SuccessTuple::fail(e.to_string()),
    }
    let creation = match token.creation {
        Some(c) => Some(c),
        None => conn
            .get_token_model(&token_id)
            .await
            .ok()
            .flatten()
            .and_then(|m| m.creation),
    };
    let mut doc: Doc = Doc::new();
    doc.insert("id".into(), KValue::Uuid(token_id));
    doc.insert(
        "creation".into(),
        creation.map(utc_value).unwrap_or(KValue::Null),
    );
    if invalidate {
        doc.insert("is_valid".into(), KValue::Bool(false));
    } else {
        doc.insert(
            "expiration".into(),
            token.expiration.map(utc_value).unwrap_or(KValue::Null),
        );
        doc.insert(
            "label".into(),
            token.label.clone().map(KValue::Str).unwrap_or(KValue::Null),
        );
        doc.insert("is_valid".into(), KValue::Bool(token.is_valid));
        doc.insert(
            "scopes".into(),
            KValue::json(serde_json::Value::Array(
                token
                    .scopes
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            )),
        );
    }
    let pipe = conn.get_tokens_pipe();
    let res = sync_docs(conn, &pipe, vec![doc], true).await;
    if !res.success {
        let verb = if invalidate { "invalidate" } else { "edit" };
        return SuccessTuple::fail(format!(
            "Failed to {verb} token '{token_id}':\n{}",
            res.message
        ));
    }
    SuccessTuple::success()
}

/// Delete every token owned by the user with `user_id` (an exact match). A deleted user's
/// tokens must not outlive them. `delete_user` calls it before deleting the user and fails when
/// it fails, so a user is never deleted with tokens left behind.
pub async fn delete_tokens_of_user<C: InstanceConnector + ?Sized>(
    conn: &C,
    user_id: &Value,
) -> SuccessTuple {
    let id_text = meerschaum_core::pyfmt::py_str(user_id);
    if user_id.is_null() || !literal_param_safe(&id_text) {
        return SuccessTuple::fail(format!(
            "Cannot delete the tokens of user ID {id_text}: it cannot be matched exactly."
        ));
    }
    let pipe = conn.get_tokens_pipe();
    match conn.pipe_exists(&pipe).await {
        Ok(false) => return SuccessTuple::success(),
        Ok(true) => {}
        Err(e) => {
            return SuccessTuple::fail(format!(
                "Failed to delete the tokens of user ID {id_text}:\n{e}"
            ));
        }
    }
    let mut params = Map::new();
    params.insert("user_id".into(), user_id.clone());
    let cleared = conn
        .clear_pipe(
            &pipe,
            &DataQuery {
                params: Some(params),
                ..Default::default()
            },
        )
        .await;
    if cleared.success {
        SuccessTuple::success()
    } else {
        SuccessTuple::fail(format!(
            "Failed to delete the tokens of user ID {id_text}:\n{}",
            cleared.message
        ))
    }
}

/// `InstanceConnector.delete_token()`.
pub async fn default_delete_token<C: InstanceConnector + ?Sized>(
    conn: &C,
    token: &Token,
) -> SuccessTuple {
    let Some(token_id) = token.id else {
        return SuccessTuple::fail("Token ID is not set.");
    };
    match conn.token_exists(&token_id).await {
        Ok(true) => {}
        Ok(false) => return SuccessTuple::fail(format!("Token {token_id} does not exist.")),
        Err(e) => return SuccessTuple::fail(e.to_string()),
    }
    let pipe = conn.get_tokens_pipe();
    let mut params = Map::new();
    params.insert("id".into(), Value::Str(token_id.to_string()));
    let res = conn
        .clear_pipe(
            &pipe,
            &DataQuery {
                params: Some(params),
                ..Default::default()
            },
        )
        .await;
    if !res.success {
        return SuccessTuple::fail(format!(
            "Failed to delete token '{token_id}':\n{}",
            res.message
        ));
    }
    SuccessTuple::success()
}

/// A token's stored `scopes` value as a list. Missing, null or malformed scopes, including a
/// list with any non-string element, grant nothing (fail closed); every reader of stored scopes
/// goes through here.
pub fn stored_token_scopes(value: Option<Value>) -> Vec<String> {
    let items = match value {
        Some(Value::List(items)) => items,
        // FIX (intentional v4 change): an instance that returns the `json` column as text
        // (SQLite) used to give the raw string, which v4 compared by substring.
        Some(Value::Str(text)) => match Value::from_json_str(&text) {
            Ok(Value::List(items)) => items,
            _ => return Vec::new(),
        },
        _ => return Vec::new(),
    };
    items
        .into_iter()
        .map(|item| match item {
            Value::Str(scope) => Some(scope),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

/// A token document as a [`TokenModel`].
pub fn token_model_from_doc(doc: &Doc) -> TokenModel {
    let get = |k: &str| doc.get(k).filter(|v| !v.is_na());
    let dt = |k: &str| match get(k) {
        Some(KValue::Datetime(d)) => Some(DateTime::<Utc>::from_naive_utc_and_offset(d.utc, Utc)),
        Some(KValue::Str(s)) => meerschaum_kernel::value::parse_datetime_value(s)
            .map(|d| DateTime::<Utc>::from_naive_utc_and_offset(d.utc, Utc)),
        _ => None,
    };
    TokenModel {
        id: match get("id") {
            Some(KValue::Uuid(u)) => Some(*u),
            Some(KValue::Str(s)) => Uuid::parse_str(s).ok(),
            _ => None,
        },
        creation: dt("creation"),
        expiration: dt("expiration"),
        label: get("label").map(|v| v.py_str()),
        user_id: get("user_id").map(kernel_to_core),
        secret_hash: get("secret_hash").map(|v| v.py_str()),
        scopes: stored_token_scopes(get("scopes").map(kernel_to_core)),
        is_valid: match get("is_valid") {
            Some(KValue::Bool(b)) => *b,
            Some(v) => v.py_str() == "True",
            None => true,
        },
    }
}

/// `InstanceConnector.get_tokens()`.
pub async fn default_get_tokens<C: InstanceConnector + ?Sized>(
    conn: &C,
    user: Option<&User>,
    labels: Option<&[String]>,
    ids: Option<&[Uuid]>,
) -> ConnectorResult<Vec<TokenModel>> {
    let pipe = conn.get_tokens_pipe();
    let user_id = match user {
        Some(u) => conn.get_user_id(u).await?,
        None => None,
    };
    let user_type = match user {
        Some(u) => conn.get_user_type(u).await?,
        None => None,
    };
    let mut params = Map::new();
    if let Some(uid) = user_id {
        if user_type.as_deref() == Some("admin") {
            params.insert("user_id".into(), Value::List(vec![uid, Value::Null]));
        } else {
            params.insert("user_id".into(), uid);
        }
    }
    if let Some(labels) = labels.filter(|l| !l.is_empty()) {
        params.insert(
            "label".into(),
            Value::List(labels.iter().map(|l| Value::Str(l.clone())).collect()),
        );
    }
    if let Some(ids) = ids.filter(|i| !i.is_empty()) {
        params.insert(
            "id".into(),
            Value::List(ids.iter().map(|i| Value::Str(i.to_string())).collect()),
        );
    }
    let docs = get_docs(
        conn,
        &pipe,
        &DataQuery {
            params: Some(params),
            ..Default::default()
        },
    )
    .await?;
    Ok(docs.iter().rev().map(token_model_from_doc).collect())
}

/// `InstanceConnector.get_token_model()`.
pub async fn default_get_token_model<C: InstanceConnector + ?Sized>(
    conn: &C,
    token_id: &Uuid,
) -> ConnectorResult<Option<TokenModel>> {
    let pipe = conn.get_tokens_pipe();
    let mut params = Map::new();
    params.insert("id".into(), Value::Str(token_id.to_string()));
    Ok(get_doc(conn, &pipe, &params)
        .await?
        .map(|d| token_model_from_doc(&d)))
}

#[cfg(test)]
mod token_scope_tests {
    use super::*;

    #[test]
    fn stored_token_scopes_fail_closed() {
        let mut doc = Doc::new();
        doc.insert("id".into(), KValue::Str(Uuid::nil().to_string()));
        assert!(token_model_from_doc(&doc).scopes.is_empty());
        doc.insert("scopes".into(), KValue::Null);
        assert!(token_model_from_doc(&doc).scopes.is_empty());
        doc.insert("scopes".into(), KValue::Str("not json".into()));
        assert!(token_model_from_doc(&doc).scopes.is_empty());
        doc.insert("scopes".into(), KValue::Str(r#"["pipes:read"]"#.into()));
        assert_eq!(token_model_from_doc(&doc).scopes, vec!["pipes:read"]);
        // One non-string element rejects the whole list, native or JSON-encoded.
        doc.insert("scopes".into(), KValue::Str(r#"["*", null]"#.into()));
        assert!(token_model_from_doc(&doc).scopes.is_empty());
        doc.insert("scopes".into(), KValue::Str(r#"["pipes:read", 1]"#.into()));
        assert!(token_model_from_doc(&doc).scopes.is_empty());
        assert!(
            stored_token_scopes(Some(Value::List(vec![Value::Str("*".into()), Value::Null])))
                .is_empty()
        );
        assert!(stored_token_scopes(None).is_empty());
        assert_eq!(
            stored_token_scopes(Some(Value::List(vec![Value::Str("jobs:read".into())]))),
            vec!["jobs:read"]
        );
    }
}
