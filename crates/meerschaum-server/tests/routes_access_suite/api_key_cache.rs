//! API keys verified moments ago skip PBKDF2 but still follow the stored token.

use crate::common::{login, req, send};
use crate::routes::default_app;
use axum::http::StatusCode;
use serde_json::json;

/// A repeated API key skips the secret's hashing, never the token's checks: a wrong secret for
/// the same ID is refused, and narrowed scopes apply to the next request.
#[tokio::test]
async fn api_keys_verified_recently_still_follow_the_stored_token() {
    let (app, _dir) = default_app();
    let admin = login(&app, "admin", "pass", None).await;
    let r = send(
        &app,
        req(
            "POST",
            "/tokens/register",
            Some(&admin),
            Some((
                "application/json",
                br#"{"label": "cached", "scopes": ["pipes:read", "pipes:register"]}"#.to_vec(),
            )),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    let id = j["id"].as_str().unwrap().to_string();
    let key = |secret: &str| {
        format!(
            "Bearer mrsm-key:{}",
            base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                format!("{id}:{secret}")
            )
        )
    };
    let good = key(j["secret"].as_str().unwrap());
    for _ in 0..3 {
        let r = send(&app, req("GET", "/pipes/keys", Some(&good), None)).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    }
    let r = send(
        &app,
        req("GET", "/pipes/keys", Some(&key("wrong-secret")), None),
    )
    .await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{}", r.text());
    assert_eq!(r.json()["detail"], "Invalid secret.");

    let r = send(
        &app,
        req("POST", "/pipes/cached/b/c/register", Some(&good), None),
    )
    .await;
    assert_ne!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    let edited = json!({
        "creation": "2024-01-01T00:00:00+00:00",
        "expiration": null,
        "label": "cached",
        "scopes": ["pipes:read"],
    });
    let r = send(
        &app,
        req(
            "POST",
            &format!("/tokens/{id}/edit"),
            Some(&admin),
            Some(("application/json", edited.to_string().into_bytes())),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let r = send(
        &app,
        req("POST", "/pipes/cached/b/d/register", Some(&good), None),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
}
