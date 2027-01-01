//! Define the users pipe and implement user lookup, registration and edits.

use super::read::exact_row;
use super::registry::{build_internal_pipe, str_map};
use super::sync::sync_docs;
use super::values::{Doc, core_to_kernel, kernel_to_core, map_of, user_id_value};
use crate::traits::{ConnectorResult, InstanceConnector};
use meerschaum_core::users::User;
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::value::Value as KValue;
use uuid::Uuid;

/// `InstanceConnector.get_users_pipe()`.
pub fn users_pipe(instance_keys: &str) -> Pipe {
    build_internal_pipe(
        instance_keys,
        "users",
        map_of(&[
            ("target", Value::Str("mrsm_users".into())),
            ("temporary", Value::Bool(true)),
            ("cache", Value::Bool(true)),
            ("static", Value::Bool(true)),
            ("null_indices", Value::Bool(false)),
            ("columns", str_map(&[("primary", "user_id")])),
            (
                "dtypes",
                str_map(&[
                    ("user_id", "uuid"),
                    ("username", "string"),
                    ("password_hash", "string"),
                    ("email", "string"),
                    ("user_type", "string"),
                    ("attributes", "json"),
                ]),
            ),
            ("indices", str_map(&[("unique", "username")])),
        ]),
    )
}

/// `user.user_id if user.user_id is not None else self.get_user_id(user)`.
pub async fn resolve_user_id<C: InstanceConnector + ?Sized>(
    conn: &C,
    user: &User,
) -> ConnectorResult<Option<Value>> {
    match &user.user_id {
        Some(id) if !id.is_null() => Ok(Some(id.clone())),
        _ => conn.get_user_id(user).await,
    }
}

/// The users pipe's `user_id` for an exact `username` (never the `params` grammar).
pub async fn user_id_of_username<C: InstanceConnector + ?Sized>(
    conn: &C,
    username: &str,
) -> ConnectorResult<Option<Value>> {
    let pipe = conn.get_users_pipe();
    Ok(exact_row(conn, &pipe, "username", username, &["user_id"])
        .await?
        .and_then(|d| d.get("user_id").filter(|v| !v.is_na()).map(kernel_to_core)))
}

/// The users pipe's `username` for an exact `user_id`.
pub async fn username_of_user_id<C: InstanceConnector + ?Sized>(
    conn: &C,
    user_id: &Value,
) -> ConnectorResult<Option<Value>> {
    if user_id.is_null() {
        return Ok(None);
    }
    let pipe = conn.get_users_pipe();
    let id = meerschaum_core::pyfmt::py_str(user_id);
    Ok(exact_row(conn, &pipe, "user_id", &id, &["username"])
        .await?
        .and_then(|d| d.get("username").filter(|v| !v.is_na()).map(kernel_to_core)))
}

/// `get_data([field], params={'user_id': user_id})[field][0]`.
///
/// An unknown user has no fields (`None`), never the row of `user_id IS NULL`, and the
/// row is matched on its exact `user_id`.
pub async fn user_field<C: InstanceConnector + ?Sized>(
    conn: &C,
    user: &User,
    field: &str,
) -> ConnectorResult<Option<Value>> {
    let Some(user_id) = resolve_user_id(conn, user).await? else {
        return Ok(None);
    };
    if user_id.is_null() {
        return Ok(None);
    }
    let pipe = conn.get_users_pipe();
    let id = meerschaum_core::pyfmt::py_str(&user_id);
    Ok(exact_row(conn, &pipe, "user_id", &id, &[field])
        .await?
        .and_then(|d| d.get(field).filter(|v| !v.is_na()).map(kernel_to_core)))
}

/// A user's type and attributes (`get_user_type`, `get_user_attributes`), using the ones the
/// `User` already carries.
pub async fn user_type_and_attributes<C: InstanceConnector + ?Sized>(
    conn: &C,
    user: &User,
) -> ConnectorResult<(Option<String>, Option<Map>)> {
    let user_type = match user.user_type.as_ref().filter(|t| !t.is_empty()) {
        Some(t) => Some(t.clone()),
        None => conn.get_user_type(user).await?,
    };
    let attributes = match user.attributes.as_ref().filter(|a| !a.is_empty()) {
        Some(a) => Some(a.clone()),
        None => conn.get_user_attributes(user).await?,
    };
    Ok((user_type, attributes))
}

/// `InstanceConnector.register_user()`.
pub async fn default_register_user<C: InstanceConnector + ?Sized>(
    conn: &C,
    user: &mut User,
) -> SuccessTuple {
    let pipe = conn.get_users_pipe();
    let user_id = Uuid::new_v4();
    user.user_id = Some(Value::Str(user_id.to_string()));
    let password_hash = match crate::passwords::user_password_hash(user).await {
        Ok(h) => h,
        Err(e) => return SuccessTuple::fail(e.to_string()),
    };
    let attributes = Value::Map(user.attributes.clone().unwrap_or_default());
    let doc: Doc = [
        ("user_id".to_string(), KValue::Uuid(user_id)),
        ("username".to_string(), KValue::Str(user.username.clone())),
        (
            "email".to_string(),
            user.email.clone().map(KValue::Str).unwrap_or(KValue::Null),
        ),
        ("password_hash".to_string(), KValue::Str(password_hash)),
        (
            "user_type".to_string(),
            user.user_type
                .clone()
                .map(KValue::Str)
                .unwrap_or(KValue::Null),
        ),
        ("attributes".to_string(), core_to_kernel(&attributes)),
    ]
    .into_iter()
    .collect();
    let res = sync_docs(conn, &pipe, vec![doc], false).await;
    if !res.success {
        return SuccessTuple::fail(format!(
            "Failed to register user '{}':\n{}",
            user.username, res.message
        ));
    }
    SuccessTuple::success()
}

/// `InstanceConnector.edit_user()`.
pub async fn default_edit_user<C: InstanceConnector + ?Sized>(
    conn: &C,
    user: &User,
) -> SuccessTuple {
    let pipe = conn.get_users_pipe();
    let user_id = match resolve_user_id(conn, user).await {
        Ok(Some(id)) if !id.is_null() => id,
        // An unknown user is not edited (a row with a null `user_id` is nobody's).
        Ok(_) => {
            return SuccessTuple::fail(format!(
                "User '{0}' does not exist. Register user '{0}' before editing.",
                user.username
            ));
        }
        Err(e) => return SuccessTuple::fail(e.to_string()),
    };
    let mut doc: Doc = Doc::new();
    doc.insert("user_id".into(), user_id_value(&user_id));
    if let Some(email) = user.email.as_ref().filter(|e| !e.is_empty()) {
        doc.insert("email".into(), KValue::Str(email.clone()));
    }
    if let Some(h) = user.password_hash.as_ref().filter(|h| !h.is_empty()) {
        doc.insert("password_hash".into(), KValue::Str(h.clone()));
    } else if !user.password.is_empty() {
        let mut u = user.clone();
        match crate::passwords::user_password_hash(&mut u).await {
            Ok(h) => {
                doc.insert("password_hash".into(), KValue::Str(h));
            }
            Err(e) => return SuccessTuple::fail(e.to_string()),
        }
    }
    if let Some(t) = user.user_type.as_ref().filter(|t| !t.is_empty()) {
        doc.insert("user_type".into(), KValue::Str(t.clone()));
    }
    if let Some(attrs) = user.attributes.as_ref().filter(|a| !a.is_empty()) {
        doc.insert(
            "attributes".into(),
            core_to_kernel(&Value::Map(attrs.clone())),
        );
    }
    let res = sync_docs(conn, &pipe, vec![doc], true).await;
    if !res.success {
        return SuccessTuple::fail(format!(
            "Failed to edit user '{}':\n{}",
            user.username, res.message
        ));
    }
    SuccessTuple::success()
}
