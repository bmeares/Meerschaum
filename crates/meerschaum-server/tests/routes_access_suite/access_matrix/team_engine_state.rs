//! A member of an isolated team syncing through the API (`mrsm sync pipes -i api:repo`) into the
//! team's default instance: the pipe's registration, its data and the engine state the member's
//! engine writes back after each run. On PostgreSQL (a team database is always PostgreSQL) these
//! writes run in a scoped transaction that rechecks the caller's authority.

use super::*;
use meerschaum_connector_sql::SqlConnector;

const TEAM_INSTANCE: &str = "sql:lab";
const SOURCE: (&str, &str) = ("plugin:shared", "readings");

/// The access fixture, plus an isolated team `Lab` (member `iris`) whose default instance is
/// `lab`, which the API serves as `sql:lab`.
async fn lab_fixture(lab: Arc<dyn InstanceConnector>) -> Fixture {
    let mut f = fixture().await;
    f.instance.seed_user("iris", "pw", None);
    let mut team = Team::new("Lab");
    team.add_member("iris", TeamRole::Member);
    team.attributes = map(json!({
        "isolated": true,
        "instance": TEAM_INSTANCE,
        "connectors": [TEAM_INSTANCE, "plugin:shared"],
        "plugins": ["shared"],
    }));
    let res = f.instance.register_team(&mut team).await;
    assert!(res.success, "{res}");

    let mut config = (*f.state.config).clone();
    config.allow_multiple_instances = true;
    config.allowed_instance_keys = vec![INSTANCE.into(), TEAM_INSTANCE.into()];
    f.state = AppState::builder(config, f.instance.clone())
        .secret(SECRET.to_vec())
        .resolver(Arc::new(Instances(vec![(TEAM_INSTANCE.into(), lab)])))
        .actions(Arc::new(Actions))
        .jobs(Arc::new(RecordingJobs::default()))
        .engine(Arc::new(MemoryEngine::default()))
        .build()
        .unwrap();
    f.app = meerschaum_server::app(f.state.clone());
    f
}

/// `POST /engine/pipes/{metric}/write` as the member's `APIConnector` sends it.
async fn write(f: &Fixture, auth: &str, metric: &str, rows: Json) -> Resp {
    let mut request = req(
        "POST",
        &format!("/engine/pipes/{metric}/write"),
        Some(auth),
        Some(("application/json", rows.to_string().into_bytes())),
    );
    if matches!(metric, "engine_nodes" | "engine_runs") {
        request.headers_mut().insert(
            meerschaum_connector_api::engine_pipes::CLIENT_INSTANCE_HEADER,
            "api:repo".parse().unwrap(),
        );
    }
    send(&f.app, request).await
}

/// Register `SOURCE`, sync a row and write every engine state pipe as the member, without
/// naming an instance (the team's default applies); then read the run back.
async fn member_syncs_through_the_api(lab: Arc<dyn InstanceConnector>) {
    let f = lab_fixture(lab.clone()).await;
    let iris = token(&f, "iris").await;
    let path = format!("/pipes/{}/{}/None", SOURCE.0, SOURCE.1);
    let r = call(
        &f,
        "POST",
        &iris,
        &format!("{path}/register"),
        Some(json!({"columns": {"id": "id"}})),
    )
    .await;
    assert!(tuple_of(&r).0, "register: {}", r.text());
    let r = call(
        &f,
        "POST",
        &iris,
        &format!("{path}/data"),
        Some(json!([{"id": 1, "value": 2.5}])),
    )
    .await;
    assert!(tuple_of(&r).0, "data: {}", r.text());

    let readings = Pipe::builder(SOURCE.0, SOURCE.1)
        .instance(TEAM_INSTANCE)
        .build()
        .unwrap();
    let attributes = lab.get_pipe_attributes(&readings).await.unwrap();
    let registration =
        meerschaum_connector::sync_status::registration_from_attributes(&attributes).unwrap();
    let started = "2026-12-01T00:00:00+00:00";
    let reference = format!("api:repo|{}|{}|None", SOURCE.0, SOURCE.1);
    let run_id = format!("lab-{}", uuid::Uuid::new_v4().simple());
    // The order of `InstanceState::record_run` (nodes before their header), then the rest.
    let writes = [
        (
            "engine_nodes",
            json!([{"run_id": run_id, "pipe_ref": reference, "registration_ref": reference,
                    "registration_id": registration, "started": started,
                    "status": "running", "action": "incremental", "attempts": 1}]),
        ),
        (
            "engine_runs",
            json!([{"run_id": run_id, "started": started, "num_nodes": 1,
                    "targets": [reference], "holder": "iris-laptop"}]),
        ),
        (
            "engine_events",
            json!([{"run_id": run_id, "ts": started, "seq": 1, "event": "run_started",
                    "payload": {"targets": [reference]}},
                   {"run_id": run_id, "ts": started, "seq": 2, "pipe_ref": reference,
                    "event": "node_started", "payload": {}}]),
        ),
        (
            "engine_state",
            json!([{"pipe_ref": reference, "definition_hash": "abc", "updated": started}]),
        ),
        (
            "engine_ledger",
            json!([{"created": started, "pipe_ref": reference, "seq": 1,
                    "begin": {"datetime": started}, "end": null}]),
        ),
        (
            "engine_cursors",
            json!([{"parent_ref": reference, "child_ref": reference, "seq": 1,
                    "parent_watermark_at_cursor": null, "role": "source"}]),
        ),
    ];
    for (metric, rows) in writes {
        let r = write(&f, &iris, metric, rows).await;
        assert_eq!(r.status, StatusCode::OK, "{metric}: {}", r.text());
        assert_eq!(r.json()["success"], json!(true), "{metric}: {}", r.text());
    }

    // The member's engine leases the pipe around its sync: one holder at a time, and a release
    // frees it for the next run at once.
    let lease = |holder: &str| json!({"pipe_ref": reference, "holder": holder, "ttl_ms": 60_000});
    let r = call(&f, "POST", &iris, "/engine/leases", Some(lease("run-1"))).await;
    assert_eq!(r.status, StatusCode::OK, "acquire: {}", r.text());
    let r = call(&f, "POST", &iris, "/engine/leases", Some(lease("run-1"))).await;
    assert_eq!(r.status, StatusCode::OK, "renew: {}", r.text());
    let r = call(&f, "POST", &iris, "/engine/leases", Some(lease("run-2"))).await;
    assert_eq!(r.status, StatusCode::CONFLICT, "contended: {}", r.text());
    let r = call(&f, "DELETE", &iris, "/engine/leases", Some(lease("run-1"))).await;
    assert_eq!(r.status, StatusCode::OK, "release: {}", r.text());
    let r = call(&f, "POST", &iris, "/engine/leases", Some(lease("run-2"))).await;
    assert_eq!(r.status, StatusCode::OK, "next run: {}", r.text());
    let r = call(&f, "DELETE", &iris, "/engine/leases", Some(lease("run-2"))).await;
    assert_eq!(r.status, StatusCode::OK, "release: {}", r.text());

    // The rows are on the team's instance.
    let state_pipe = lab
        .engine_state_pipe(TEAM_INSTANCE, "engine_state")
        .await
        .unwrap()
        .unwrap();
    assert!(lab.pipe_exists(&state_pipe).await.unwrap());
    let r = call(
        &f,
        "POST",
        &iris,
        "/engine/pipes/engine_nodes/read",
        Some(json!({"params": {"run_id": run_id}, "select_columns": ["pipe_ref", "status"]})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(
        r.json()["rows"],
        json!([{"pipe_ref": reference, "status": "running"}]),
        "{}",
        r.text()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_member_syncs_to_a_sqlite_team_instance() {
    let dir = tempfile::tempdir().unwrap();
    let lab = SqlConnector::from_uri(
        "lab",
        &format!("sqlite:///{}", dir.path().join("lab.db").display()),
    )
    .await
    .unwrap();
    member_syncs_through_the_api(Arc::new(lab)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_member_syncs_to_a_postgres_team_instance() {
    let Ok(uri) = std::env::var("MRSM_TEST_PG_URI") else {
        assert!(std::env::var_os("MRSM_TEST_ISOLATED").is_none());
        eprintln!("Skipping postgresql: set MRSM_TEST_PG_URI.");
        return;
    };
    let schema = format!(
        "_mrsm_rs_test_lab_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    let mut spec =
        meerschaum_connector_sql::uri::ConnectionSpec::from_uri(&uri, None, None).unwrap();
    spec.schema = Some(schema.clone());
    let lab = Arc::new(SqlConnector::connect("lab", spec).await.unwrap());
    lab.driver()
        .exec(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap();
    let outcome = tokio::spawn(member_syncs_through_the_api(lab.clone())).await;
    for metric in [
        "engine_nodes",
        "engine_runs",
        "engine_events",
        "engine_state",
        "engine_ledger",
        "engine_cursors",
        "engine_metrics",
        "engine_sync_status",
    ] {
        if let Ok(Some(pipe)) =
            InstanceConnector::engine_state_pipe(lab.as_ref(), TEAM_INSTANCE, metric).await
        {
            let _ = InstanceConnector::drop_pipe(lab.as_ref(), &pipe).await;
        }
    }
    let _ = lab
        .driver()
        .exec(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await;
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}
