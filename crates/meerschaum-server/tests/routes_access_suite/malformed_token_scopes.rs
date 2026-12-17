//! A token whose stored `scopes` list holds any non-string element grants nothing, through an
//! API key and through the JWTs minted from it (SQLite returns the `json` column as text).

use std::sync::Arc;

use axum::http::StatusCode;
use meerschaum_connector::InstanceConnector;
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::users::User;
use meerschaum_server::{AppState, ServerConfig};

use crate::common::{SECRET, login, req, send};

#[tokio::test]
async fn a_stored_scope_list_with_a_non_string_element_grants_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("sqlite:///{}", dir.path().join("scopes.db").display());
    let conn = Arc::new(SqlConnector::from_uri("scopes", &uri).await.unwrap());
    let mut admin = User::new("admin", Some("pass"));
    admin.user_type = Some("admin".into());
    assert!(conn.register_user(&mut admin).await.success);
    let mut cfg = ServerConfig::for_root(&conn.keys(), dir.path());
    cfg.no_auth = false;
    cfg.no_webterm = true;
    cfg.no_dash = true;
    let instance: Arc<dyn InstanceConnector> = conn.clone();
    let state = AppState::builder(cfg, instance)
        .secret(SECRET.to_vec())
        .build()
        .unwrap();
    let app = meerschaum_server::app(state);

    let admin_jwt = login(&app, "admin", "pass", None).await;
    let r = send(
        &app,
        req(
            "POST",
            "/tokens/register",
            Some(&admin_jwt),
            Some((
                "application/json",
                br#"{"label": "mixed", "scopes": ["pipes:read"]}"#.to_vec(),
            )),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    let credentials = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        format!(
            "{}:{}",
            j["id"].as_str().unwrap(),
            j["secret"].as_str().unwrap()
        ),
    );
    let key = format!("Bearer mrsm-key:{credentials}");
    let r = send(&app, req("GET", "/pipes/keys", Some(&key), None)).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let r = send(
        &app,
        req(
            "POST",
            "/login",
            Some(&format!("Basic mrsm-key:{credentials}")),
            None,
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let jwt = format!("Bearer {}", r.json()["access_token"].as_str().unwrap());
    let r = send(&app, req("GET", "/pipes/keys", Some(&jwt), None)).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());

    let tokens = InstanceConnector::get_tokens_pipe(conn.as_ref());
    let table = conn.pipe_table_name(&conn.sql_pipe(&tokens).unwrap());
    for stored in [r#"["*", null]"#, r#"["pipes:read", 1]"#] {
        conn.driver()
            .exec(&format!("UPDATE {table} SET scopes = '{stored}'"))
            .await
            .unwrap();
        for auth in [&key, &jwt] {
            let r = send(&app, req("GET", "/pipes/keys", Some(auth), None)).await;
            assert!(
                matches!(r.status, StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED),
                "{stored}: {} {}",
                r.status,
                r.text()
            );
        }
    }
}
