//! `login()`, the token property and `test_connection()` (`_login.py`, `_APIConnector.py`).

use chrono::{Duration, NaiveDateTime, Utc};
use meerschaum_core::SuccessTuple;

use crate::routes;
use crate::traits::ConnectorResult;

use super::{APIConnector, Body, RequestOptions};

/// Parse the `/login` response's naive `expires` timestamp.
///
/// PARITY: v4 parses with `'%Y-%m-%dT%H:%M:%S.%f'`, which raises when the server omits the
/// fraction (a whole-second expiration); this accepts both forms.
pub fn parse_expires(s: &str) -> Option<NaiveDateTime> {
    NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f").ok()
}

impl APIConnector {
    /// `login()`: request a JWT (password or client-credentials grant), or validate the API key.
    pub async fn login(&self) -> SuccessTuple {
        self.login_with(true).await
    }

    /// `login(warn=...)`: with `warn` false a failed login does not warn and leaves the
    /// connector's one-warning flag alone (v4 sets `_emitted_warning` only when it warns).
    pub async fn login_with(&self, warn: bool) -> SuccessTuple {
        let scheme = self.login_scheme();
        if scheme == "api_key" {
            let api_key = self.attr("api_key").unwrap_or_default();
            let res = super::request::authentication_handshake(
                self,
                "/tokens/validate",
                self.post(
                    &format!("{}/validate", routes::TOKENS),
                    RequestOptions {
                        headers: vec![("Authorization".into(), format!("Bearer {api_key}"))],
                        use_token: false,
                        ..Default::default()
                    },
                ),
            )
            .await;
            return match res {
                Ok(r) if r.ok() => SuccessTuple::ok("API key is valid."),
                _ => SuccessTuple::fail("API key is not valid."),
            };
        }
        let login_data: Vec<(String, String)> = match scheme {
            "password" => match (self.attr("username"), self.attr("password")) {
                (Some(u), Some(p)) => vec![("username".into(), u), ("password".into(), p)],
                _ => Vec::new(),
            },
            _ => match (self.attr("client_id"), self.attr("client_secret")) {
                (Some(i), Some(s)) => vec![("client_id".into(), i), ("client_secret".into(), s)],
                _ => Vec::new(),
            },
        };
        if login_data.is_empty() {
            return SuccessTuple::fail(format!("Please login with the command `login {self}`."));
        }
        // PARITY: the scheme is compared with `'username'`, never true, so the message never
        // names the user (`_login.py:55`). v4's stray closing quote is dropped (PARITY.md
        // `V5-LOGIN-QUOTE`).
        let login_scheme_msg = "";
        let response = super::request::authentication_handshake(
            self,
            routes::LOGIN,
            self.post(
                routes::LOGIN,
                RequestOptions {
                    body: Body::Form(login_data),
                    use_token: false,
                    ..Default::default()
                },
            ),
        )
        .await;
        let failure = format!(
            "Failed to log into '{self}'{login_scheme_msg}.\n    Please verify login details for connector '{self}'."
        );
        let response = match response {
            Ok(r) => {
                self.auth.lock().await.login_unreachable = false;
                r
            }
            Err(e) => {
                self.auth.lock().await.login_unreachable = true;
                return SuccessTuple::fail(format!("{failure}\n{e}"));
            }
        };
        if !response.ok() {
            let mut auth = self.auth.lock().await;
            if warn && !auth.emitted_warning {
                super::warnings::warn(&failure);
                auth.emitted_warning = true;
            }
            return SuccessTuple::fail(failure);
        }
        let parsed = response.json().ok().and_then(|j| {
            let token = j.get("access_token")?.as_str()?.to_string();
            let expires = j
                .get("expires")
                .and_then(|e| e.as_str())
                .and_then(parse_expires);
            Some((token, expires))
        });
        let Some((token, expires)) = parsed else {
            return SuccessTuple::fail(failure);
        };
        let mut auth = self.auth.lock().await;
        auth.token = Some(token);
        auth.expires = expires;
        SuccessTuple::ok(format!(
            "Successfully logged into '{self}'{login_scheme_msg}."
        ))
    }

    /// The `token` property: the API key, or a valid JWT (logging in when missing or expiring
    /// within a minute). `None` if login fails (warned once).
    ///
    /// Logins are single-flight: concurrent callers wait for one login (the gate is separate from
    /// the token's lock, which `login()` takes) and use its JWT. After a failed implicit login,
    /// none is tried again within `RELOGIN_INTERVAL`.
    pub async fn token(&self) -> Option<String> {
        if self.login_scheme() == "api_key" {
            return self.attr("api_key");
        }
        if let Some(token) = self.current_token().await {
            return Some(token);
        }
        let _gate = self.login_gate.lock().await;
        // Another caller may have logged in while this one waited.
        if let Some(token) = self.current_token().await {
            return Some(token);
        }
        if self
            .auth
            .lock()
            .await
            .login_failed_at
            .is_some_and(|at| at.elapsed() < super::RELOGIN_INTERVAL)
        {
            return None;
        }
        let res = self.login().await;
        let mut auth = self.auth.lock().await;
        auth.login_failed_at = (!res.success).then(std::time::Instant::now);
        // PARITY: v4's `login()` raised when the server could not be reached (the request which
        // needed the token then failed with the cause): only a login the server refused warns.
        if !res.success && !auth.emitted_warning && !auth.login_unreachable {
            super::warnings::warn(&res.message);
            auth.emitted_warning = true;
        }
        auth.token.clone()
    }

    /// The stored JWT while it is valid for more than a minute.
    async fn current_token(&self) -> Option<String> {
        let auth = self.auth.lock().await;
        let expired = match auth.expires {
            None => true,
            Some(exp) => exp < Utc::now().naive_utc() + Duration::minutes(1),
        };
        if auth.token.is_some() && !expired {
            auth.token.clone()
        } else {
            None
        }
    }

    /// The stored session token and its expiration, without logging in (v4's `_token` and
    /// `_expires` attributes: `None` before a login).
    pub async fn stored_token(&self) -> (Option<String>, Option<NaiveDateTime>) {
        let auth = self.auth.lock().await;
        (auth.token.clone(), auth.expires)
    }

    /// Replace only the stored token (v4 assigns `self._token = None` to force a new login).
    pub async fn set_stored_token(&self, token: Option<String>) {
        self.auth.lock().await.token = token;
    }

    /// Replace only the stored expiration (v4's `self._expires`).
    pub async fn set_stored_expires(&self, expires: Option<NaiveDateTime>) {
        self.auth.lock().await.expires = expires;
    }

    /// Set the session token directly (e.g. a token obtained elsewhere).
    pub async fn set_token(&self, token: Option<String>, expires: Option<NaiveDateTime>) {
        let mut auth = self.auth.lock().await;
        auth.token = token;
        auth.expires = expires;
    }

    /// `test_connection()`: whether the API answers `/healthcheck` (v4 uses `retry_connect` with
    /// one attempt, which checks the version and login).
    pub async fn test_connection_inner(&self) -> ConnectorResult<bool> {
        Ok(self
            .get(
                routes::HEALTHCHECK,
                RequestOptions::default().without_token(),
            )
            .await
            .map(|r| r.ok())
            .unwrap_or(false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stored_token_is_v4_private_state_and_never_logs_in() {
        let mut attrs = meerschaum_core::Map::new();
        attrs.insert(
            "host".into(),
            meerschaum_core::Value::Str("127.0.0.1".into()),
        );
        attrs.insert("port".into(), meerschaum_core::Value::Int(1));
        let conn = APIConnector::new(Some("stored"), attrs).unwrap();
        assert_eq!(conn.stored_token().await, (None, None));

        let expires = parse_expires("2099-01-01T00:00:00.500000");
        conn.set_stored_token(Some("jwt".into())).await;
        conn.set_stored_expires(expires).await;
        assert_eq!(conn.stored_token().await, (Some("jwt".into()), expires));
        // A valid stored token is returned without a request (nothing listens on port 1).
        assert_eq!(conn.token().await.as_deref(), Some("jwt"));

        conn.set_stored_token(None).await;
        assert_eq!(conn.stored_token().await, (None, expires));
    }

    #[test]
    fn expires_formats() {
        assert!(parse_expires("2026-10-12T17:09:44.933360").is_some());
        assert!(parse_expires("2026-10-12T17:09:44").is_some());
        assert!(parse_expires("garbage").is_none());
    }
}
