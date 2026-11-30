//! HTTP API `POST /pipes/.../rename` and `APIConnector::rename_pipe` end-to-end tests:
//! authentication, write+delete ACLs, hidden-reference filtering, 2-segment and 3-segment
//! routes, dry-run previews, server `AppState::pipes` cache invalidation, and `APIConnector`
//! client cache invalidation and round-trip.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::http::StatusCode;
use meerschaum_connector::{
    DataQuery, InstanceConnector, RenamePipeReport, RenamePipeRequest, SyncOptions,
};
use meerschaum_connector_api::APIConnector;
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::access::{PipeAccess, Team, TeamRole, Visibility};
use meerschaum_core::users::User;
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};
use meerschaum_server::{AppState, ServerConfig};
use serde_json::{Value as Json, json};

use crate::common::{SECRET, login, req, send};

fn body(j: Json) -> Option<(&'static str, Vec<u8>)> {
    Some(("application/json", j.to_string().into_bytes()))
}

fn day(d: u32) -> KValue {
    KValue::Datetime(DateTimeValue::naive(
        chrono::NaiveDate::from_ymd_opt(2025, 3, d)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap(),
    ))
}

fn sample_frame() -> meerschaum_kernel::Frame {
    let docs = vec![
        indexmap::indexmap! {
            "ts".to_string() => day(1),
            "id".to_string() => KValue::Int(1),
            "val".to_string() => KValue::Float(10.5),
        },
        indexmap::indexmap! {
            "ts".to_string() => day(2),
            "id".to_string() => KValue::Int(2),
            "val".to_string() => KValue::Float(20.5),
        },
    ];
    meerschaum_kernel::docs::frame_from_docs(&docs).unwrap()
}

struct SqlApp {
    app: axum::Router,
    state: AppState,
    conn: Arc<SqlConnector>,
    _dir: tempfile::TempDir,
}

async fn sql_app(no_auth: bool) -> SqlApp {
    sql_app_with(no_auth, |_| {}).await
}

async fn sql_app_with(no_auth: bool, configure: impl FnOnce(&mut ServerConfig)) -> SqlApp {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!(
        "sqlite:///{}",
        dir.path().join("pipe_rename_api.db").display()
    );
    let conn = Arc::new(SqlConnector::from_uri("rename_srv", &uri).await.unwrap());
    let mut cfg = ServerConfig::for_root(&conn.keys(), dir.path());
    cfg.no_auth = no_auth;
    cfg.no_webterm = true;
    cfg.no_dash = true;
    configure(&mut cfg);
    let instance: Arc<dyn InstanceConnector> = conn.clone();
    let state = AppState::builder(cfg, instance)
        .secret(SECRET.to_vec())
        .build()
        .unwrap();
    let app = meerschaum_server::app(state.clone());
    SqlApp {
        app,
        state,
        conn,
        _dir: dir,
    }
}

async fn seed_user(
    conn: &SqlConnector,
    username: &str,
    password: &str,
    user_type: Option<&str>,
    scopes: &[&str],
) {
    let mut attrs = Map::new();
    if !scopes.is_empty() {
        attrs.insert(
            "scopes".into(),
            Value::List(scopes.iter().map(|s| Value::Str((*s).into())).collect()),
        );
    }
    let mut user = User::new(username, Some(password));
    user.user_type = user_type.map(str::to_string);
    user.attributes = Some(attrs);
    let res = conn.register_user(&mut user).await;
    assert!(res.success, "register_user {username}: {}", res.message);
}

#[tokio::test]
async fn http_rename_enforces_auth_acls_and_filters_hidden_references() {
    let s = sql_app(false).await;
    seed_user(&s.conn, "admin", "pass", Some("admin"), &[]).await;
    seed_user(
        &s.conn,
        "reader",
        "pass",
        None,
        &["pipes:read", "pipes:write"],
    )
    .await;
    seed_user(
        &s.conn,
        "alice",
        "pass",
        None,
        &[
            "pipes:read",
            "pipes:write",
            "pipes:register",
            "pipes:delete",
        ],
    )
    .await;
    seed_user(
        &s.conn,
        "bob",
        "pass",
        None,
        &["pipes:read", "pipes:write", "pipes:delete"],
    )
    .await;

    let mut team_a = Team::new("Alpha");
    team_a.members.insert("alice".into(), TeamRole::Manager);
    assert!(s.conn.register_team(&mut team_a).await.success);
    let mut team_b = Team::new("Beta");
    team_b.members.insert("bob".into(), TeamRole::Manager);
    assert!(s.conn.register_team(&mut team_b).await.success);

    // Alice owns `plugin:src / alpha_m / loc1` in team Alpha.
    let mut alice_params = Value::from_json_str(r#"{"columns": {"datetime": "ts", "id": "id"}}"#)
        .unwrap()
        .to_map();
    let alice_access = PipeAccess {
        owner: Some("alice".into()),
        team: Some("Alpha".into()),
        visibility: Visibility::Team,
        ..Default::default()
    };
    alice_params =
        meerschaum_core::access::parameters_with_access(&alice_params, Some(&alice_access));
    let alice_pipe = Pipe::builder("plugin:src", "alpha_m")
        .location(Some("loc1"))
        .instance(&s.conn.keys())
        .parameters(alice_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&alice_pipe).await.success);
    assert!(
        s.conn
            .sync_pipe(&alice_pipe, sample_frame(), &SyncOptions::default())
            .await
            .success
    );

    // Bob has a private pipe in team Beta that references Alice's pipe by text.
    let mut bob_params =
        Value::from_json_str(r#"{"parents": ["sql:rename_srv|plugin:src|alpha_m|loc1"]}"#)
            .unwrap()
            .to_map();
    let bob_access = PipeAccess {
        owner: Some("bob".into()),
        team: Some("Beta".into()),
        visibility: Visibility::Private,
        ..Default::default()
    };
    bob_params = meerschaum_core::access::parameters_with_access(&bob_params, Some(&bob_access));
    let bob_pipe = Pipe::builder("plugin:src", "secret_child")
        .instance(&s.conn.keys())
        .parameters(bob_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&bob_pipe).await.success);

    let admin_tok = login(&s.app, "admin", "pass", None).await;
    let reader_tok = login(&s.app, "reader", "pass", None).await;
    let alice_tok = login(&s.app, "alice", "pass", None).await;
    let bob_tok = login(&s.app, "bob", "pass", None).await;

    let url = "/pipes/plugin:src/alpha_m/loc1/rename";
    let payload = json!({
        "metric_key": "alpha_renamed",
        "dry_run": true
    });

    // 1. Unauthenticated -> 401.
    let r = send(&s.app, req("POST", url, None, body(payload.clone()))).await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{}", r.text());

    // 2. Missing `pipes:delete` -> 403.
    let r = send(
        &s.app,
        req("POST", url, Some(&reader_tok), body(payload.clone())),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());

    // 3. Bob cannot see Alice's team-scoped pipe -> 404.
    let r = send(
        &s.app,
        req("POST", url, Some(&bob_tok), body(payload.clone())),
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "{}", r.text());

    // 4. Alice dry-run succeeds and does NOT leak Bob's hidden pipe in `references`.
    let r = send(
        &s.app,
        req("POST", url, Some(&alice_tok), body(payload.clone())),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let report: RenamePipeReport = serde_json::from_value(r.json()).unwrap();
    assert!(report.success, "{report:?}");
    assert!(report.dry_run);
    assert!(
        report
            .references
            .iter()
            .all(|rf| !rf.reference.contains("secret_child")),
        "hidden pipe leaked to non-admin: {:?}",
        report.references
    );

    // 5. Admin dry-run sees Bob's reference.
    let r = send(&s.app, req("POST", url, Some(&admin_tok), body(payload))).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let admin_report: RenamePipeReport = serde_json::from_value(r.json()).unwrap();
    assert!(admin_report.success);
    assert!(
        admin_report
            .references
            .iter()
            .any(|rf| rf.reference.contains("secret_child")),
        "admin should see referencing pipe: {:?}",
        admin_report.references
    );
}

#[tokio::test]
async fn http_rename_invalidates_server_caches_and_supports_two_segment_route() {
    let s = sql_app(true).await;
    let params = Value::from_json_str(r#"{"columns": {"datetime": "ts", "id": "id"}}"#)
        .unwrap()
        .to_map();
    let orig = Pipe::builder("plugin:src", "metric_a")
        .instance(&s.conn.keys())
        .parameters(params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&orig).await.success);
    assert!(
        s.conn
            .sync_pipe(&orig, sample_frame(), &SyncOptions::default())
            .await
            .success
    );

    // Warm server `AppState::pipes` cache and columns_types on the old handle.
    let old_handle = s
        .state
        .get_pipe("plugin:src", "metric_a", None, None, false)
        .await
        .unwrap();
    old_handle.cache_columns_types([("ts".into(), "DATETIME".into())].into_iter().collect());
    assert!(old_handle.cached_columns_types(60.0).is_some());

    // Use the 2-segment route `/pipes/{ck}/{mk}/rename` (for None location).
    let r = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/metric_a/rename",
            None,
            body(json!({
                "metric_key": "metric_b",
                "target": "renamed_metric_b_tbl",
                "dry_run": false
            })),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let report: RenamePipeReport = serde_json::from_value(r.json()).unwrap();
    assert!(report.success, "{report:?}");
    assert!(!report.dry_run);
    assert_eq!(report.new_target, "renamed_metric_b_tbl");
    assert!(!report.ddl.is_empty());

    // Old cached handle was invalidated.
    assert!(
        old_handle.cached_columns_types(60.0).is_none(),
        "old PipeHandle cache must be invalidated"
    );

    // Server cache reflects new keys and no longer contains old keys.
    let cached_dict = s.state.pipes(None, false).await.unwrap();
    let old_in_dict = cached_dict
        .get("plugin:src")
        .and_then(|m| m.get("metric_a"))
        .and_then(|l| l.get(&None));
    assert!(old_in_dict.is_none(), "old key still in AppState::pipes");
    let new_in_dict = cached_dict
        .get("plugin:src")
        .and_then(|m| m.get("metric_b"))
        .and_then(|l| l.get(&None))
        .expect("new key must be present in AppState::pipes");
    assert_eq!(
        new_in_dict
            .pipe
            .raw_parameters()
            .get("target")
            .and_then(Value::as_str),
        Some("renamed_metric_b_tbl")
    );

    // HTTP rowcount on new key works immediately.
    let rc = send(
        &s.app,
        req(
            "GET",
            "/pipes/plugin:src/metric_b/[None]/rowcount",
            None,
            None,
        ),
    )
    .await;
    assert_eq!(rc.status, StatusCode::OK, "{}", rc.text());
    assert_eq!(rc.text().trim(), "2");
}

#[tokio::test]
async fn api_connector_rename_pipe_round_trip_and_cache_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!(
        "sqlite:///{}",
        dir.path().join("api_client_rename.db").display()
    );
    let conn = Arc::new(SqlConnector::from_uri("apiren", &uri).await.unwrap());
    let mut cfg = ServerConfig::for_root(&conn.keys(), dir.path());
    cfg.no_auth = true;
    cfg.no_webterm = true;
    cfg.no_dash = true;
    let instance: Arc<dyn InstanceConnector> = conn.clone();
    let state = AppState::builder(cfg, instance)
        .secret(SECRET.to_vec())
        .build()
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = meerschaum_server::app(state);
    let task = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let mut attrs = Map::new();
    attrs.insert("host".into(), Value::Str("127.0.0.1".into()));
    attrs.insert("port".into(), Value::Int(port as i64));
    let client = APIConnector::new(Some("apiren"), attrs).unwrap();

    let params = Value::from_json_str(r#"{"columns": {"datetime": "ts", "id": "id"}}"#)
        .unwrap()
        .to_map();
    let old_pipe = Pipe::builder("plugin:src", "orig_m")
        .location(Some("east"))
        .instance("api:apiren")
        .parameters(params)
        .build()
        .unwrap();
    assert!(client.register_pipe(&old_pipe).await.success);
    assert!(
        client
            .sync_pipe(&old_pipe, sample_frame(), &SyncOptions::default())
            .await
            .success
    );

    // Warm client-side caches on old pipe.
    assert!(client.pipe_exists_cached(&old_pipe).await.unwrap());
    let _ = client.pipe_parameters(&old_pipe).await;

    // Dry run via InstanceConnector::rename_pipe trait method.
    let dry = InstanceConnector::rename_pipe(
        &client,
        &old_pipe,
        &RenamePipeRequest {
            metric_key: Some("moved_m".into()),
            location_key: Some(None),
            target: Some("moved_m_table".into()),
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(dry.success);
    assert!(dry.dry_run);
    assert_eq!(dry.new_target, "moved_m_table");

    // Real rename via APIConnector::rename_pipe.
    let res = client
        .rename_pipe(
            &old_pipe,
            &RenamePipeRequest {
                metric_key: Some("moved_m".into()),
                location_key: Some(None),
                target: Some("moved_m_table".into()),
                dry_run: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(res.success, "{res:?}");
    assert!(!res.dry_run);

    // Client cache for old pipe was invalidated -> exists_cached now reports false!
    assert!(
        !client.pipe_exists_cached(&old_pipe).await.unwrap(),
        "APIConnector client cache for old pipe must be invalidated"
    );

    // New pipe is registered, exists, and has the preserved 2 rows.
    let new_pipe = Pipe::builder("plugin:src", "moved_m")
        .instance("api:apiren")
        .build()
        .unwrap();
    assert!(client.pipe_exists_cached(&new_pipe).await.unwrap());
    let new_rc = client
        .get_pipe_rowcount(&new_pipe, &DataQuery::default())
        .await
        .unwrap();
    assert_eq!(new_rc, 2);

    task.abort();
}

#[tokio::test]
async fn http_rename_implicit_target_pinning_not_falsely_rejected_by_hidden_target() {
    let s = sql_app(false).await;
    seed_user(
        &s.conn,
        "alice",
        "pass",
        None,
        &[
            "pipes:read",
            "pipes:write",
            "pipes:register",
            "pipes:delete",
        ],
    )
    .await;
    seed_user(
        &s.conn,
        "bob",
        "pass",
        None,
        &["pipes:read", "pipes:write", "pipes:delete"],
    )
    .await;

    let mut team_a = Team::new("Alpha");
    team_a.members.insert("alice".into(), TeamRole::Manager);
    assert!(s.conn.register_team(&mut team_a).await.success);
    let mut team_b = Team::new("Beta");
    team_b.members.insert("bob".into(), TeamRole::Manager);
    assert!(s.conn.register_team(&mut team_b).await.success);

    // Alice owns `plugin:src / alpha_m` with NO explicit target (implicit table: `plugin_src_alpha_m`).
    let mut alice_params = Value::from_json_str(r#"{"columns": {"datetime": "ts", "id": "id"}}"#)
        .unwrap()
        .to_map();
    let alice_access = PipeAccess {
        owner: Some("alice".into()),
        team: Some("Alpha".into()),
        visibility: Visibility::Team,
        ..Default::default()
    };
    alice_params =
        meerschaum_core::access::parameters_with_access(&alice_params, Some(&alice_access));
    let alice_pipe = Pipe::builder("plugin:src", "alpha_m")
        .instance(&s.conn.keys())
        .parameters(alice_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&alice_pipe).await.success);
    assert!(
        s.conn
            .sync_pipe(&alice_pipe, sample_frame(), &SyncOptions::default())
            .await
            .success
    );

    // Bob has a private pipe in team Beta claiming explicit target `plugin_src_beta_m` (the
    // default target name that `plugin:src / beta_m` WOULD compute if not pinned!).
    let mut bob_params = Value::from_json_str(r#"{"target": "plugin_src_beta_m"}"#)
        .unwrap()
        .to_map();
    let bob_access = PipeAccess {
        owner: Some("bob".into()),
        team: Some("Beta".into()),
        visibility: Visibility::Private,
        ..Default::default()
    };
    bob_params = meerschaum_core::access::parameters_with_access(&bob_params, Some(&bob_access));
    let bob_pipe = Pipe::builder("plugin:other", "secret_m")
        .instance(&s.conn.keys())
        .parameters(bob_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&bob_pipe).await.success);

    let alice_tok = login(&s.app, "alice", "pass", None).await;

    // 1. Metadata-only rename omitting `target` pins `plugin_src_alpha_m` before `check_pipe_target`
    //    and MUST succeed rather than colliding with Bob's hidden `plugin_src_beta_m`.
    let r = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/alpha_m/rename",
            Some(&alice_tok),
            body(json!({
                "metric_key": "beta_m",
                "dry_run": false
            })),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let report: RenamePipeReport = serde_json::from_value(r.json()).unwrap();
    assert!(report.success, "{report:?}");
    assert_eq!(report.old_target, "plugin_src_alpha_m");
    assert_eq!(report.new_target, "plugin_src_alpha_m");

    // 2. Explicitly targeting Bob's hidden table MUST still be refused with 403.
    let r_hidden = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/beta_m/rename",
            Some(&alice_tok),
            body(json!({
                "target": "plugin_src_beta_m",
                "dry_run": true
            })),
        ),
    )
    .await;
    assert_eq!(
        r_hidden.status,
        StatusCode::FORBIDDEN,
        "{}",
        r_hidden.text()
    );
}

#[tokio::test]
async fn http_rename_enforces_team_connector_reservation_and_sql_guard_on_connector_change() {
    let s = sql_app_with(false, |cfg| {
        cfg.connectors = Value::from_json_str(
            r#"{
                "sql": {
                    "secure": {
                        "flavor": "sqlite",
                        "database": "/tmp/never-opened-rename-secure.db",
                        "teams": ["Alpha"]
                    }
                }
            }"#,
        )
        .unwrap()
        .to_map();
    })
    .await;

    seed_user(
        &s.conn,
        "alice",
        "pass",
        None,
        &[
            "pipes:read",
            "pipes:write",
            "pipes:register",
            "pipes:delete",
        ],
    )
    .await;
    seed_user(
        &s.conn,
        "alice_sql",
        "pass",
        None,
        &[
            "pipes:read",
            "pipes:write",
            "pipes:delete",
            "pipes:define_sql",
        ],
    )
    .await;
    seed_user(
        &s.conn,
        "bob",
        "pass",
        None,
        &["pipes:read", "pipes:write", "pipes:delete"],
    )
    .await;

    let mut team_a = Team::new("Alpha");
    team_a.members.insert("alice".into(), TeamRole::Manager);
    team_a.members.insert("alice_sql".into(), TeamRole::Manager);
    assert!(s.conn.register_team(&mut team_a).await.success);
    let mut team_b = Team::new("Beta");
    team_b.members.insert("bob".into(), TeamRole::Manager);
    assert!(s.conn.register_team(&mut team_b).await.success);

    // Bob owns a private pipe whose target is `bob_secret_tbl`.
    let mut bob_params = Value::from_json_str(r#"{"target": "bob_secret_tbl"}"#)
        .unwrap()
        .to_map();
    let bob_access = PipeAccess {
        owner: Some("bob".into()),
        team: Some("Beta".into()),
        visibility: Visibility::Private,
        ..Default::default()
    };
    bob_params = meerschaum_core::access::parameters_with_access(&bob_params, Some(&bob_access));
    let bob_pipe = Pipe::builder("plugin:src", "bob_secret")
        .instance(&s.conn.keys())
        .parameters(bob_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&bob_pipe).await.success);

    // Everyone pipe owned by alice (`team: None`), carrying a SQL fetch definition.
    let mut everyone_params =
        Value::from_json_str(r#"{"fetch": {"definition": "SELECT * FROM bob_secret_tbl"}}"#)
            .unwrap()
            .to_map();
    let everyone_access = PipeAccess {
        owner: Some("alice".into()),
        team: None,
        visibility: Visibility::Everyone,
        ..Default::default()
    };
    everyone_params =
        meerschaum_core::access::parameters_with_access(&everyone_params, Some(&everyone_access));
    let everyone_pipe = Pipe::builder("plugin:src", "everyone_m")
        .instance(&s.conn.keys())
        .parameters(everyone_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&everyone_pipe).await.success);

    // Team-Alpha pipe owned by alice_sql, carrying a SQL definition targeting Bob's hidden table.
    let mut alpha_sql_params =
        Value::from_json_str(r#"{"fetch": {"definition": "SELECT * FROM bob_secret_tbl"}}"#)
            .unwrap()
            .to_map();
    let alpha_sql_access = PipeAccess {
        owner: Some("alice_sql".into()),
        team: Some("Alpha".into()),
        visibility: Visibility::Team,
        ..Default::default()
    };
    alpha_sql_params =
        meerschaum_core::access::parameters_with_access(&alpha_sql_params, Some(&alpha_sql_access));
    let alpha_sql_pipe = Pipe::builder("plugin:src", "alpha_sql_m")
        .instance(&s.conn.keys())
        .parameters(alpha_sql_params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&alpha_sql_pipe).await.success);

    let alice_tok = login(&s.app, "alice", "pass", None).await;
    let alice_sql_tok = login(&s.app, "alice_sql", "pass", None).await;

    // 1. Renaming an Everyone pipe onto team-reserved `sql:secure` -> 403.
    let r_team = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/everyone_m/rename",
            Some(&alice_tok),
            body(json!({
                "connector_keys": "sql:secure",
                "dry_run": false
            })),
        ),
    )
    .await;
    assert_eq!(r_team.status, StatusCode::FORBIDDEN, "{}", r_team.text());

    // 2. Renaming a pipe with `fetch.definition` onto `sql:rename_srv` without `pipes:define_sql` -> 403.
    let r_scope = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/everyone_m/rename",
            Some(&alice_tok),
            body(json!({
                "connector_keys": s.conn.keys(),
                "dry_run": false
            })),
        ),
    )
    .await;
    assert_eq!(r_scope.status, StatusCode::FORBIDDEN, "{}", r_scope.text());
    assert!(
        r_scope.text().contains("pipes:define_sql"),
        "expected pipes:define_sql refusal: {}",
        r_scope.text()
    );

    // 3. Even WITH `pipes:define_sql`, renaming onto `sql:rename_srv` when definition reads Bob's
    //    hidden table -> 403 from sql_guard.
    let r_guard = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/alpha_sql_m/rename",
            Some(&alice_sql_tok),
            body(json!({
                "connector_keys": s.conn.keys(),
                "dry_run": false
            })),
        ),
    )
    .await;
    assert_eq!(r_guard.status, StatusCode::FORBIDDEN, "{}", r_guard.text());

    // Confirm neither pipe was moved.
    assert!(s.conn.get_pipe_id(&everyone_pipe).await.unwrap().is_some());
    assert!(s.conn.get_pipe_id(&alpha_sql_pipe).await.unwrap().is_some());
}

#[tokio::test]
async fn http_rename_rejects_hostile_target_identifier_with_400() {
    let s = sql_app(true).await;
    let params = Value::from_json_str(r#"{"columns": {"datetime": "ts", "id": "id"}}"#)
        .unwrap()
        .to_map();
    let pipe = Pipe::builder("plugin:src", "safe_m")
        .instance(&s.conn.keys())
        .parameters(params)
        .build()
        .unwrap();
    assert!(s.conn.register_pipe(&pipe).await.success);
    assert!(
        s.conn
            .sync_pipe(&pipe, sample_frame(), &SyncOptions::default())
            .await
            .success
    );

    let r = send(
        &s.app,
        req(
            "POST",
            "/pipes/plugin:src/safe_m/rename",
            None,
            body(json!({
                "target": "evil\"; DROP TABLE mrsm_pipes; --",
                "dry_run": false
            })),
        ),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());

    // Confirm nothing was modified and mrsm_pipes is intact.
    assert!(s.conn.get_pipe_id(&pipe).await.unwrap().is_some());
    assert_eq!(
        s.conn
            .get_pipe_rowcount(&pipe, &DataQuery::default())
            .await
            .unwrap(),
        Some(2)
    );
}
