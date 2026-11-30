//! HTTP API tests for `GET /engine/leases`, `POST /engine/runs/{run_id}/finalize`, and
//! `APIConnector` round-trip: admin authorization, message bounds, server-side live-run
//! protection, and detached-run finalization.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::http::StatusCode;
use chrono::{TimeDelta, Utc};
use meerschaum_connector::InstanceConnector;
use meerschaum_connector_api::APIConnector;
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::Pipe;
use meerschaum_core::users::User;
use meerschaum_server::{AppState, ServerConfig};
use serde_json::{Value as Json, json};

use crate::common::{SECRET, login, req, send};

fn body(j: Json) -> Option<(&'static str, Vec<u8>)> {
    Some(("application/json", j.to_string().into_bytes()))
}

struct SqlApp {
    app: axum::Router,
    conn: Arc<SqlConnector>,
    _dir: tempfile::TempDir,
}

async fn sql_app() -> SqlApp {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!(
        "sqlite:///{}",
        dir.path().join("engine_reconcile_api.db").display()
    );
    let conn = Arc::new(SqlConnector::from_uri("rec_srv", &uri).await.unwrap());
    let mut cfg = ServerConfig::for_root(&conn.keys(), dir.path());
    cfg.no_auth = false;
    cfg.no_webterm = true;
    cfg.no_dash = true;
    let instance: Arc<dyn InstanceConnector> = conn.clone();
    let engine = Arc::new(meerschaum_server::engine_store::InstanceEngine::new(
        instance.clone(),
        &conn.keys(),
    ));
    let state = AppState::builder(cfg, instance)
        .engine(engine)
        .secret(SECRET.to_vec())
        .build()
        .unwrap();
    let app = meerschaum_server::app(state);
    SqlApp {
        app,
        conn,
        _dir: dir,
    }
}

async fn seed_user(conn: &SqlConnector, username: &str, password: &str, user_type: &str) {
    let mut u = User::new(username, Some(password));
    u.user_type = Some(user_type.to_string());
    let res = conn.register_user(&mut u).await;
    assert!(res.success, "register {username}: {}", res.message);
}

async fn post_open_run(
    app: &axum::Router,
    token: &str,
    run_id: &str,
    pipe_ref: &str,
    holder: &str,
    started: chrono::DateTime<Utc>,
) {
    let payload = json!([
        {
            "run_id": run_id,
            "started": started.to_rfc3339(),
            "finished": null,
            "status": "running",
            "targets": [pipe_ref],
            "workers": 1,
            "num_nodes": 1,
            "holder": holder,
        },
        {
            "run_id": run_id,
            "pipe_ref": pipe_ref,
            "started": started.to_rfc3339(),
            "finished": null,
            "action": "root",
            "status": "pending",
            "reason": "root",
        }
    ]);
    let r = send(app, req("POST", "/engine/runs", Some(token), body(payload))).await;
    assert_eq!(r.status, StatusCode::OK, "post_open_run: {}", r.text());
}

#[tokio::test]
async fn engine_leases_and_finalize_enforce_auth_bounds_and_liveness() {
    let srv = sql_app().await;
    seed_user(&srv.conn, "admin", "admin-pw-1234", "admin").await;
    seed_user(&srv.conn, "alice", "alice-pw-1234", "user").await;

    let admin_tok = login(&srv.app, "admin", "admin-pw-1234", None).await;
    let alice_tok = login(&srv.app, "alice", "alice-pw-1234", None).await;

    let pipe_ref = "sql:rec_srv|sql:src|readings|None";

    // 1. Non-admin gets 403 on both GET /engine/leases and POST /engine/runs/{id}/finalize.
    let r = send(
        &srv.app,
        req(
            "GET",
            &format!("/engine/leases?pipe_ref={pipe_ref}"),
            Some(&alice_tok),
            None,
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);

    let r = send(
        &srv.app,
        req(
            "POST",
            "/engine/runs/some-run/finalize",
            Some(&alice_tok),
            body(json!({"finished": Utc::now().to_rfc3339(), "message": "Abandoned: test"})),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);

    // 2. GET /engine/leases reflects acquire/release accurately and respects holder filtering.
    let r = send(
        &srv.app,
        req(
            "GET",
            &format!("/engine/leases?pipe_ref={pipe_ref}"),
            Some(&admin_tok),
            None,
        ),
    )
    .await;
    let j = r.json();
    assert_eq!(r.status, StatusCode::OK, "{j}");
    assert_eq!(j["live"], Json::Bool(false));

    let r = send(
        &srv.app,
        req(
            "POST",
            "/engine/leases",
            Some(&admin_tok),
            body(json!({"pipe_ref": pipe_ref, "holder": "mrsm:other:42", "ttl_ms": 60000})),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);

    let r = send(
        &srv.app,
        req(
            "GET",
            &format!("/engine/leases?pipe_ref={pipe_ref}&holder=mrsm:other:42"),
            Some(&admin_tok),
            None,
        ),
    )
    .await;
    let j = r.json();
    assert_eq!(r.status, StatusCode::OK, "{j}");
    assert_eq!(j["live"], Json::Bool(true));

    let r = send(
        &srv.app,
        req(
            "GET",
            &format!("/engine/leases?pipe_ref={pipe_ref}&holder=mrsm:other:99"),
            Some(&admin_tok),
            None,
        ),
    )
    .await;
    let j = r.json();
    assert_eq!(r.status, StatusCode::OK, "{j}");
    assert_eq!(j["live"], Json::Bool(false));

    // 3. Message bounds: empty or > 4096 bytes rejected with 400.
    let r = send(
        &srv.app,
        req(
            "POST",
            "/engine/runs/run-bounds/finalize",
            Some(&admin_tok),
            body(json!({"finished": Utc::now().to_rfc3339(), "message": "   "})),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);

    let r = send(
        &srv.app,
        req(
            "POST",
            "/engine/runs/run-bounds/finalize",
            Some(&admin_tok),
            body(json!({"finished": Utc::now().to_rfc3339(), "message": "x".repeat(5000)})),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);

    // 4. Server-side liveness guard refuses live local PID run (409) and leased remote run (409).
    let live_run = "live-local-2026-11-30T00-00-00.000000Z-11111111";
    let live_holder = meerschaum_core::holder::process_holder();
    post_open_run(
        &srv.app,
        &admin_tok,
        live_run,
        pipe_ref,
        &live_holder,
        Utc::now() - TimeDelta::days(2),
    )
    .await;
    let r = send(
        &srv.app,
        req(
            "POST",
            &format!("/engine/runs/{live_run}/finalize"),
            Some(&admin_tok),
            body(json!({"finished": Utc::now().to_rfc3339(), "message": "Abandoned: forced"})),
        ),
    )
    .await;
    assert_eq!(
        r.status,
        StatusCode::CONFLICT,
        "live run must be refused: {}",
        r.text()
    );

    let leased_run = "live-leased-2026-11-25T00-00-00.000000Z-22222222";
    post_open_run(
        &srv.app,
        &admin_tok,
        leased_run,
        pipe_ref,
        "mrsm:other:42",
        Utc::now() - TimeDelta::days(3),
    )
    .await;
    let r = send(
        &srv.app,
        req(
            "POST",
            &format!("/engine/runs/{leased_run}/finalize"),
            Some(&admin_tok),
            body(json!({"finished": Utc::now().to_rfc3339(), "message": "Abandoned: forced"})),
        ),
    )
    .await;
    assert_eq!(
        r.status,
        StatusCode::CONFLICT,
        "leased run must be refused: {}",
        r.text()
    );

    // 5. Stale detached run (different pipe with no lease) finalizes cleanly via APIConnector!
    let stale_pipe_ref = "sql:rec_srv|sql:src|detached_metric|None";
    let stale_run = "stale-detached-2026-11-25T00-45-36.509816Z-33b3aa83";
    post_open_run(
        &srv.app,
        &admin_tok,
        stale_run,
        stale_pipe_ref,
        "mrsm:old-host:7777",
        Utc::now() - TimeDelta::days(4),
    )
    .await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let router = srv.app.clone();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let api = APIConnector::from_uri(
        &format!("http://admin:admin-pw-1234@{addr}"),
        Some("test_api"),
    )
    .unwrap();
    let leased_pipe = Pipe::builder("sql:src", "readings")
        .instance("api:test_api")
        .build()
        .unwrap();
    assert!(
        api.has_live_pipe_lease(&leased_pipe, Some("mrsm:other:42"))
            .await
            .unwrap()
    );
    assert!(
        !api.has_live_pipe_lease(&leased_pipe, Some("mrsm:other:99"))
            .await
            .unwrap()
    );

    let finalized = api
        .finalize_detached_engine_run(
            "api:test_api",
            stale_run,
            Utc::now(),
            "Abandoned: no live leases and stale activity.",
        )
        .await
        .unwrap();
    assert_eq!(finalized, Some((true, 1)));

    // Second call is an idempotent no-op (`updated = false`).
    let again = api
        .finalize_detached_engine_run("api:test_api", stale_run, Utc::now(), "Abandoned: repeat.")
        .await
        .unwrap();
    assert_eq!(again, Some((false, 0)));

    server_task.abort();
}
