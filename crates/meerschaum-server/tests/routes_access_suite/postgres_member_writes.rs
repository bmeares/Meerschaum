//! Non-administrators write pipes through the API on a PostgreSQL instance: a member of an
//! isolated team and a member of an open team register, sync, edit, rename, clear, drop and
//! delete pipes on their instance, and a write refused after a lock wait says why.
//!
//! Runs only when `MRSM_TEST_PG_URI` names a PostgreSQL server whose user may create schemas
//! (e.g. a throwaway container). Each test works in a schema of its own and drops it afterwards.

use crate::common;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use futures_util::FutureExt;
use meerschaum_connector::{DataQuery, InstanceConnector};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_connector_sql::driver::SqlDriver;
use meerschaum_connector_sql::uri::ConnectionSpec;
use meerschaum_core::access::{Team, TeamRole};
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_server::AppState;
use meerschaum_server::backends::InstanceResolver;
use serde_json::{Value as Json, json};

const ALLOWED: [&str; 5] = [
    "pipes:read",
    "pipes:write",
    "pipes:register",
    "pipes:delete",
    "pipes:drop",
];

fn map(value: Json) -> Map {
    Value::from_json_str(&value.to_string()).unwrap().to_map()
}

fn pg_uri() -> Option<String> {
    match std::env::var("MRSM_TEST_PG_URI") {
        Ok(uri) if !uri.is_empty() => Some(uri),
        _ => {
            eprintln!("Skipping: set MRSM_TEST_PG_URI.");
            None
        }
    }
}

struct Data(Arc<SqlConnector>);
impl InstanceResolver for Data {
    fn resolve(&self, keys: &str) -> Option<Arc<dyn InstanceConnector>> {
        (keys == "sql:data").then(|| self.0.clone() as Arc<dyn InstanceConnector>)
    }
}

struct Fixture {
    _root: tempfile::TempDir,
    app: Router,
    auth: Arc<common::MemoryInstance>,
    data: Arc<SqlConnector>,
    spec: ConnectionSpec,
}

fn rights(team: &str, permissions: &[&str]) -> Map {
    meerschaum_core::access::attributes_with_permissions(
        &map(json!({ "primary_team": team })),
        permissions,
    )
}

/// `ivan` belongs to the isolated team `Iso` (instance `sql:data`), `bob` to the open team
/// `Open`; neither is an administrator.
async fn fixture(uri: &str, schema: &str) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let auth = Arc::new(common::MemoryInstance::new("fixture"));
    for (user, team) in [("ivan", "Iso"), ("bob", "Open")] {
        auth.seed_user(user, "pass", None);
        auth.seed_user_attributes(user, rights(team, &ALLOWED));
    }
    let mut iso = Team::new("Iso");
    iso.attributes = map(json!({
        "isolated": true, "instance": "sql:data", "connectors": ["sql:data"]
    }));
    iso.add_member("ivan", TeamRole::Member);
    assert!(auth.register_team(&mut iso).await.success);
    let mut open = Team::new("Open");
    open.add_member("bob", TeamRole::Member);
    assert!(auth.register_team(&mut open).await.success);

    let mut spec = ConnectionSpec::from_uri(uri, Some("data"), None).unwrap();
    spec.schema = Some(schema.to_string());
    let data = Arc::new(SqlConnector::connect("data", spec.clone()).await.unwrap());

    let mut config = common::config(root.path());
    config.allow_multiple_instances = true;
    config.allowed_instance_keys = vec!["sql:*".into()];
    config.connectors = map(json!({"sql": {"data": {"flavor": "postgresql"}}}));
    let state = AppState::builder(config, auth.clone())
        .resolver(Arc::new(Data(data.clone())))
        .secret(common::SECRET.to_vec())
        .build()
        .unwrap();
    Fixture {
        _root: root,
        app: meerschaum_server::app(state),
        auth,
        data,
        spec,
    }
}

/// Run `body` in a fresh schema and drop the schema afterwards, also when `body` panics.
async fn in_schema<F, Fut>(name: &str, body: F)
where
    F: FnOnce(String, String) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let Some(uri) = pg_uri() else {
        eprintln!("Skipping postgres_member_writes: MRSM_TEST_PG_URI is not set");
        return;
    };
    let tag = &uuid::Uuid::new_v4().simple().to_string()[..8];
    let schema = format!("mrsm307_{name}_{tag}");
    let admin = SqlDriver::connect(&ConnectionSpec::from_uri(&uri, None, None).unwrap())
        .await
        .unwrap();
    admin
        .exec(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap();
    let result = std::panic::AssertUnwindSafe(body(uri, schema.clone()))
        .catch_unwind()
        .await;
    admin
        .exec(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    admin.close().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

fn pipe(metric: &str) -> Pipe {
    Pipe::builder("sql:data", metric)
        .instance("sql:data")
        .build()
        .unwrap()
}

fn request(
    method: &str,
    metric: &str,
    action: &str,
    token: &str,
    body: Option<Json>,
) -> axum::http::Request<axum::body::Body> {
    common::req(
        method,
        &format!("/pipes/sql:data/{metric}/None/{action}?instance_keys=sql:data&patch=true"),
        Some(token),
        body.map(|body| ("application/json", body.to_string().into_bytes())),
    )
}

async fn succeeds(app: &Router, what: &str, req: axum::http::Request<axum::body::Body>) {
    let response = tokio::time::timeout(Duration::from_secs(30), common::send(app, req))
        .await
        .unwrap_or_else(|_| panic!("{what} timed out"));
    assert_eq!(
        response.status,
        StatusCode::OK,
        "{what}: {}",
        response.text()
    );
    // A success tuple, or the rename route's report.
    let json = response.json();
    let success = json.get(0).unwrap_or(&json["success"]);
    assert_eq!(success, &Json::Bool(true), "{what}: {}", response.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn members_write_pipes_through_the_api_on_postgresql() {
    in_schema("lifecycle", |uri, schema| async move {
        let f = fixture(&uri, &schema).await;
        for user in ["ivan", "bob"] {
            let token = common::login(&f.app, user, "pass", None).await;
            let metric = format!("{user}_m");
            let p = pipe(&metric);
            let what = |action: &str| format!("{user} {action}");

            succeeds(
                &f.app,
                &what("register"),
                request(
                    "POST",
                    &metric,
                    "register",
                    &token,
                    Some(json!({"columns": {"id": "id"}})),
                ),
            )
            .await;
            let attributes = f.data.get_pipe_attributes(&p).await.unwrap();
            let parameters = serde_json::to_value(&attributes).unwrap();
            assert_eq!(
                parameters["parameters"]["access"]["owner"], user,
                "{parameters}"
            );

            succeeds(
                &f.app,
                &what("sync"),
                request(
                    "POST",
                    &metric,
                    "data",
                    &token,
                    Some(json!([{"id": 1, "v": 1}, {"id": 2, "v": 2}])),
                ),
            )
            .await;
            assert_eq!(
                f.data
                    .get_pipe_rowcount(&p, &DataQuery::default())
                    .await
                    .unwrap(),
                Some(2),
                "{user}"
            );

            succeeds(
                &f.app,
                &what("edit"),
                request(
                    "PATCH",
                    &metric,
                    "edit",
                    &token,
                    Some(json!({"tags": ["edited"]})),
                ),
            )
            .await;
            let attributes = f.data.get_pipe_attributes(&p).await.unwrap();
            let parameters = serde_json::to_value(&attributes).unwrap();
            assert_eq!(
                parameters["parameters"]["tags"],
                json!(["edited"]),
                "{parameters}"
            );

            let renamed = format!("{user}_renamed");
            succeeds(
                &f.app,
                &what("rename"),
                request(
                    "POST",
                    &metric,
                    "rename",
                    &token,
                    Some(json!({"metric_key": renamed})),
                ),
            )
            .await;
            // A rename keeps the target table: read it from the registration.
            let mut p = pipe(&renamed);
            p.set_parameters(f.data.get_pipe_parameters(&p).await.unwrap().unwrap());
            assert!(f.data.get_pipe_id(&p).await.unwrap().is_some(), "{user}");
            assert!(
                f.data.get_pipe_id(&pipe(&metric)).await.unwrap().is_none(),
                "{user}"
            );

            succeeds(
                &f.app,
                &what("clear"),
                request("DELETE", &renamed, "clear", &token, None),
            )
            .await;
            assert_eq!(
                f.data
                    .get_pipe_rowcount(&p, &DataQuery::default())
                    .await
                    .unwrap(),
                Some(0),
                "{user}"
            );
            succeeds(
                &f.app,
                &what("drop"),
                request("DELETE", &renamed, "drop", &token, None),
            )
            .await;
            assert!(!f.data.pipe_exists(&p).await.unwrap(), "{user}");
            succeeds(
                &f.app,
                &what("delete"),
                request("DELETE", &renamed, "delete", &token, None),
            )
            .await;
            assert!(f.data.get_pipe_id(&p).await.unwrap().is_none(), "{user}");
        }
        f.data.driver().close().await;
    })
    .await;
}

/// A member's edit waits on a row lock; their permission is revoked meanwhile. The write is
/// refused after the wait, nothing changes, and the response names the missing scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_postgresql_write_reports_its_cause() {
    in_schema("refused", |uri, schema| async move {
        let f = fixture(&uri, &schema).await;
        let mut p = pipe("locked");
        p.set_parameters(map(json!({"columns": {"id": "id"}, "access": {
            "owner": "bob", "team": "Open", "visibility": "private"
        }})));
        assert!(f.data.register_pipe(&p).await.success);
        let before = f.data.get_pipe_attributes(&p).await.unwrap();
        let id = f.data.get_pipe_id(&p).await.unwrap().unwrap();
        let token = common::login(&f.app, "bob", "pass", None).await;

        let holder = SqlDriver::connect(&f.spec).await.unwrap();
        let mut held = holder.begin().await.unwrap();
        held.exec(&format!(
            "SELECT pipe_id FROM \"{schema}\".mrsm_pipes WHERE pipe_id = {id} FOR UPDATE"
        ))
        .await
        .unwrap();
        let app = f.app.clone();
        let edit = request(
            "PATCH",
            "locked",
            "edit",
            &token,
            Some(json!({"tags": ["late"]})),
        );
        let mut pending = tokio::spawn(async move { common::send(&app, edit).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut pending)
                .await
                .is_err(),
            "the edit did not wait for the row lock"
        );
        f.auth
            .seed_user_attributes("bob", rights("Open", &["pipes:read"]));
        held.rollback().await.unwrap();
        let response = tokio::time::timeout(Duration::from_secs(30), pending)
            .await
            .unwrap()
            .unwrap();
        assert!(
            response.status.is_client_error() || response.json()[0] == false,
            "{}",
            response.text()
        );
        assert!(
            response.text().contains("pipes:write"),
            "{}",
            response.text()
        );
        assert_eq!(f.data.get_pipe_attributes(&p).await.unwrap(), before);
        holder.close().await;
        f.data.driver().close().await;
    })
    .await;
}
