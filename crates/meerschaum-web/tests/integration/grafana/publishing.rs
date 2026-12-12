//! The public organization has one PostgreSQL source and a service account.
//! The private organization is accessible only to the manager's publish action.
use super::*;

#[derive(Default)]
struct Published {
    copy: Option<Json>,
    wrong_org: bool,
    missing_policy: bool,
    wrong_database: bool,
    fail_grant: bool,
    revision: usize,
    editor: bool,
    extra_source: bool,
    granted: bool,
    queries: usize,
}

type Store = Arc<Mutex<Published>>;

async fn handle_public(State(store): State<Store>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let body: Json =
        serde_json::from_slice(&to_bytes(body, 1 << 20).await.unwrap()).unwrap_or_default();
    let headers = parts.headers;
    assert!(!headers.contains_key("x-webauth-user") && !headers.contains_key("cookie"));
    let mut s = store.lock().unwrap();
    let method = parts.method.as_str();
    let path = parts.uri.path();
    if headers
        .get("authorization")
        .is_some_and(|v| v == "Bearer visitor")
    {
        assert!(!headers.contains_key("x-grafana-org-id"));
        return match (method, path) {
            ("GET", "/api/user") => reply(
                200,
                json!({
                    "uid": "service-account:7",
                    "orgId": if s.wrong_org { 2 } else { 3 },
                    "isGrafanaAdmin": false
                }),
            ),
            ("GET", "/api/datasources") => {
                let database = if s.wrong_database { "another" } else { "demo" };
                let mut sources = vec![json!({
                    "uid": "published", "orgId": 3, "type": "grafana-postgresql-datasource",
                    "user": "reader", "url": "db:5432", "jsonData": {"database":database},
                    "access": "proxy"
                })];
                if s.extra_source {
                    sources.push(json!({"uid":"private"}));
                }
                reply(200, json!(sources))
            }
            ("GET", "/api/dashboards/uid/rivers") if s.granted => reply(
                200,
                json!({"dashboard":s.copy,"meta":{"url":"/grafana/d/rivers/rivers"}}),
            ),
            ("GET", "/grafana/d/rivers/view") => axum::response::Html(
                r#"<base href="/grafana/" />
window.grafanaBootData = {
  user: {"permissions":{"provisioning.settings:read":true}},
  settings: {"appSubUrl":"/grafana","apps":{"secret":true}},
};"#,
            )
            .into_response(),
            ("POST", "/api/ds/query") => {
                assert_eq!(body["queries"][0]["datasource"]["uid"], "published");
                assert!(body["queries"][0]["datasourceId"].is_null());
                s.queries += 1;
                reply(200, body)
            }
            _ => reply(404, Json::Null),
        };
    }
    assert_eq!(basic(&headers).unwrap().0, "root");
    let org = headers
        .get("x-grafana-org-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    match (method, path, org) {
        ("GET", "/api/org", "2") => reply(200, json!({"id":2})),
        ("GET", "/api/org", "3") => reply(200, json!({"id":3})),
        ("GET", "/api/user", "") => reply(200, json!({"isGrafanaAdmin":true})),
        ("GET", "/api/admin/settings", "") if s.missing_policy => reply(200, json!({})),
        ("GET", "/api/admin/settings", "") => {
            reply(200, json!({"auth.anonymous":{"enabled":"false"}}))
        }
        ("GET", "/api/serviceaccounts/7", "3") => reply(
            200,
            json!({"id":7,"orgId":3,"role":if s.editor{"Editor"}else{"Viewer"},"isDisabled":false}),
        ),
        ("GET", "/api/dashboards/uid/rivers", "2") => reply(
            200,
            json!({"dashboard":{
                "id":42,"version":21,"title":format!("Revision {}",s.revision),"uid":"rivers","panels":[{"datasource":{"uid":"private"},"targets":[{"rawSql":"SELECT $station"}]}],
                "templating":{"list":[{"name":"station","datasource":{"uid":"private"}}]}
            }}),
        ),
        ("GET", "/api/dashboards/uid/rivers", "3") if s.copy.is_some() => {
            reply(200, json!({"dashboard":s.copy}))
        }
        ("POST", "/api/dashboards/db", "3") => {
            assert_ne!(body["dashboard"]["id"], 42);
            assert!(body["dashboard"]["tags"][0].as_str().unwrap().len() <= 50);
            assert_eq!(body["overwrite"], false);
            let mut saved = body["dashboard"].clone();
            saved["id"] = json!(9);
            saved["version"] = json!(saved["version"].as_u64().unwrap_or_default() + 1);
            s.copy = Some(saved);
            reply(200, json!({"uid":"rivers"}))
        }
        ("POST", "/api/dashboards/uid/rivers/permissions", "3") => {
            assert_eq!(body, json!({"items":[{"userId":7,"permission":1}]}));
            if s.fail_grant {
                return reply(500, json!({}));
            }
            s.granted = true;
            reply(200, json!({}))
        }
        ("DELETE", "/api/dashboards/uid/rivers", "3") => {
            s.copy = None;
            s.granted = false;
            reply(200, json!({}))
        }
        _ => reply(404, Json::Null),
    }
}

async fn fixture() -> (Proxy, Store, String) {
    let store = Store::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let upstream = Router::new()
        .fallback(handle_public)
        .with_state(store.clone());
    tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let root = tempfile::tempdir().unwrap();
    let token = root.path().join("viewer");
    std::fs::write(&token, "visitor").unwrap();
    let mut cfg = common::config(root.path());
    let instance = Arc::new(common::MemoryInstance::new("publishing"));
    for name in ["manager", "member", "other"] {
        instance.seed_user(name, "pass", None);
    }
    let mut team = team_with_org(
        "Lab",
        Some(2),
        &[("manager", TeamRole::Manager), ("member", TeamRole::Member)],
    );
    assert!(instance.register_team(&mut team).await.success);
    let mut other = team_with_org("Other", Some(4), &[("other", TeamRole::Manager)]);
    assert!(instance.register_team(&mut other).await.success);
    let id = team.id.unwrap();
    let settings = json!({
        "enabled":true,"url":url,"admin_user":"root","admin_password":"fixture",
        "public_dashboards":{id.clone():{"org_id":3,"viewer_token_file":token,"source_uid":"private","public_uid":"published","database_user":"reader","database_url":"db:5432","database":"demo"}}
    });
    cfg.grafana = Value::from_json_str(&settings.to_string())
        .unwrap()
        .to_map();
    let state = meerschaum_server::AppState::builder(cfg, instance)
        .secret(common::SECRET.to_vec())
        .build()
        .unwrap();
    let web = meerschaum_web::WebConfig::for_state(&state);
    let app = meerschaum_web::app(state.clone(), web.clone()).unwrap();
    (
        Proxy {
            app,
            web,
            state,
            fake: Shared::default(),
            _root: root,
        },
        store,
        id,
    )
}

async fn post(p: &Proxy, path: &str, session: &str, site: &str, body: Json) -> common::Resp {
    let req = axum::http::Request::post(path)
        .header("cookie", format!("mrsm-session-id={session}"))
        .header("x-webauth-user", "root")
        .header("x-grafana-org-id", "2")
        .header("sec-fetch-site", site)
        .body(Body::from(body.to_string()))
        .unwrap();
    common::send(&p.app, req).await
}

#[tokio::test]
async fn manager_publishes_a_copy_and_withdraws_its_page_and_live_queries() {
    let (p, store, id) = fixture().await;
    let manager = p.sign_in("manager").await;
    let action = format!("/grafana/publish/{id}/rivers");
    let save = format!("{action}/save");
    let prefix = format!("/grafana/published/{id}/rivers");
    let page = format!("{prefix}/d/rivers/view?kiosk");
    let query = format!("{prefix}/api/ds/query");
    assert_eq!(p.get(&page, None).await.status, 404);
    for user in ["member", "other"] {
        assert_eq!(
            post(&p, &save, &p.sign_in(user).await, "same-origin", Json::Null)
                .await
                .status,
            403
        );
    }
    assert_eq!(
        post(&p, &save, &manager, "cross-site", Json::Null)
            .await
            .status,
        403
    );
    assert!(store.lock().unwrap().copy.is_none());
    for _ in 0..2 {
        let saved = post(&p, &save, &manager, "same-origin", Json::Null).await;
        assert_eq!(saved.status, 200);
        assert!(saved.text().contains(&page));
    }
    let html = p.get(&page, None).await.text().to_string();
    assert!(html.contains(&prefix) && !html.contains("visitor") && !html.contains("secret"));
    let doc = p
        .get(&format!("{prefix}/api/dashboards/uid/rivers"), None)
        .await
        .json();
    assert_eq!(
        doc["dashboard"]["panels"][0]["datasource"]["uid"],
        "published"
    );
    assert_eq!(
        doc["dashboard"]["templating"]["list"][0]["datasource"]["uid"],
        "published"
    );
    assert_eq!(
        doc["dashboard"]["panels"][0]["targets"][0]["rawSql"],
        "SELECT $station"
    );
    assert_eq!(doc["meta"]["url"], format!("{prefix}/d/rivers/rivers"));
    for path in [
        "api/admin/settings",
        "api/dashboards/uid/another",
        "d/other/view",
        "api/datasources",
        "api/search",
    ] {
        assert_eq!(p.get(&format!("{prefix}/{path}"), None).await.status, 404);
    }
    let payload = |uid: &str| json!({"queries":[{"datasource":{"type":"grafana-postgresql-datasource","uid":uid},"datasourceId":42,"rawSql":"SELECT 3"}]});
    assert_eq!(
        post(&p, &query, "", "same-origin", payload("private"))
            .await
            .status,
        404
    );
    assert_eq!(
        post(&p, &query, "", "same-origin", payload("published"))
            .await
            .status,
        200
    );
    store.lock().unwrap().wrong_org = true;
    assert_eq!(p.get(&page, None).await.status, 404);
    store.lock().unwrap().wrong_org = false;
    store.lock().unwrap().editor = true;
    assert_eq!(p.get(&page, None).await.status, 404);
    store.lock().unwrap().editor = false;
    store.lock().unwrap().extra_source = true;
    assert_eq!(
        post(&p, &query, "", "same-origin", payload("published"))
            .await
            .status,
        404
    );
    // Withdrawal must work even if the Viewer is no longer usable.
    store.lock().unwrap().editor = true;
    assert_eq!(
        post(
            &p,
            &format!("{action}/withdraw"),
            &manager,
            "same-origin",
            Json::Null
        )
        .await
        .status,
        200
    );
    assert_eq!(p.get(&page, None).await.status, 404);
    assert_eq!(
        post(&p, &query, "", "same-origin", payload("published"))
            .await
            .status,
        404
    );
    assert_eq!(store.lock().unwrap().queries, 1);
}

#[tokio::test]
async fn failure_to_grant_access_never_commits_new_content() {
    let (p, store, id) = fixture().await;
    let manager = p.sign_in("manager").await;
    let save = format!("/grafana/publish/{id}/rivers/save");
    let page = format!("/grafana/published/{id}/rivers/d/rivers/view");
    let cookie = |sid: &str| Some(format!("mrsm-session-id={sid}"));
    assert_eq!(
        p.get("/grafana/publish", cookie(&p.sign_in("member").await))
            .await
            .status,
        403
    );
    let options = p.get("/grafana/publish", cookie(&manager)).await;
    assert!(options.text().contains(&id));
    let publish = || post(&p, &save, &manager, "same-origin", Json::Null);
    store.lock().unwrap().fail_grant = true;
    assert_eq!(publish().await.status, 502);
    let draft = store.lock().unwrap().copy.clone().unwrap();
    assert_eq!(draft["panels"], json!([]));
    store.lock().unwrap().granted = true;
    assert_eq!(p.get(&page, None).await.status, 404);
    store.lock().unwrap().fail_grant = false;
    assert_eq!(publish().await.status, 200);
    let original = store.lock().unwrap().copy.clone().unwrap();
    assert_eq!(original["title"], "Revision 0");
    store.lock().unwrap().revision = 1;
    store.lock().unwrap().fail_grant = true;
    assert_eq!(publish().await.status, 502);
    assert_eq!(store.lock().unwrap().copy.as_ref(), Some(&original));
    assert_eq!(p.get(&page, None).await.status, 200);
    store.lock().unwrap().missing_policy = true;
    assert_eq!(p.get(&page, None).await.status, 404);
    store.lock().unwrap().missing_policy = false;
    store.lock().unwrap().wrong_database = true;
    assert_eq!(p.get(&page, None).await.status, 404);
}
/// Run with Docker, Python requests and Playwright Chromium installed:
/// cargo test -p meerschaum-web --test integration -- grafana_browser --ignored
#[tokio::test]
#[ignore = "requires Docker and Playwright Chromium"]
async fn grafana_browser() {
    let root = tempfile::tempdir().unwrap();
    let mut cfg = common::config(root.path());
    let instance = Arc::new(common::MemoryInstance::new("grafana-browser"));
    instance.seed_user("manager", "pass", None);
    let mut team = team_with_org("Lab", Some(2), &[("manager", TeamRole::Manager)]);
    assert!(instance.register_team(&mut team).await.success);
    let team_id = team.id.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let token = root.path().join("viewer");
    let password = uuid::Uuid::new_v4().to_string();
    let settings = json!({
        "enabled":true,"url":format!("http://127.0.0.1:{port}"),"admin_password":password,
        "public_dashboards":{team_id.clone():{
            "org_id":3, "viewer_token_file":token, "source_uid":"samples", "public_uid":"published",
            "database_user":"visitor", "database_url":"db:5432", "database":"demo"
        }}
    });
    cfg.grafana = Value::from_json_str(&settings.to_string())
        .unwrap()
        .to_map();
    let state = meerschaum_server::AppState::builder(cfg, instance)
        .secret(common::SECRET.to_vec())
        .build()
        .unwrap();
    let web = meerschaum_web::WebConfig::for_state(&state);
    let session = uuid::Uuid::new_v4().to_string();
    web.sessions
        .set(&session, console_session(&state, "manager").await, 3600)
        .await
        .unwrap();
    let app = meerschaum_web::app(state, web).unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/integration/grafana/browser.py");
    let result = tokio::process::Command::new("python3")
        .arg(script)
        .arg(proxy)
        .arg(port.to_string())
        .arg(team_id)
        .arg(token)
        .env("TEST_GRAFANA_PASSWORD", password)
        .env("TEST_MANAGER_SESSION", session)
        .env_remove("TMUX")
        .env_remove("TMUX_PANE")
        .status()
        .await
        .unwrap();
    assert!(result.success());
}
