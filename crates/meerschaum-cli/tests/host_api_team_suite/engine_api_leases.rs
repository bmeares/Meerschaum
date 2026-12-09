//! The pipe lease of a sync through an API instance (`mrsm sync pipes -i api:...`): the client's
//! engine acquires the node's lease once through `POST /engine/leases` and releases it through
//! `DELETE /engine/leases` whether the sync succeeds or fails, so the next run never waits on it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::Next;
use meerschaum_connector::InstanceConnector;
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::Pipe;
use meerschaum_engine::{Depth, NodeStatus, PipeRef, RunOptions, RunResult, Selection};

use super::engine_api_state::{API, SRC, client, engine, params, serve_with};

/// The lease requests the server received: `(method, pipe_ref, holder)`.
type Requests = Arc<Mutex<Vec<(String, String, String)>>>;

fn observe(requests: Requests) -> impl FnOnce(axum::Router) -> axum::Router {
    move |app| {
        app.layer(axum::middleware::from_fn(
            move |req: Request, next: Next| {
                let requests = requests.clone();
                async move {
                    if req.uri().path() != "/engine/leases" {
                        return next.run(req).await;
                    }
                    let (parts, body) = req.into_parts();
                    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                    let lease: serde_json::Value =
                        serde_json::from_slice(&bytes).unwrap_or_default();
                    requests.lock().unwrap().push((
                        parts.method.to_string(),
                        lease["pipe_ref"].as_str().unwrap_or_default().to_string(),
                        lease["holder"].as_str().unwrap_or_default().to_string(),
                    ));
                    next.run(Request::from_parts(parts, axum::body::Body::from(bytes)))
                        .await
                }
            },
        ))
    }
}

/// The lease requests on `metric`'s pipe since the last call.
fn take(requests: &Requests, metric: &str) -> Vec<(String, String)> {
    let needle = format!("|{metric}|");
    requests
        .lock()
        .unwrap()
        .drain(..)
        .filter(|(_, pipe_ref, _)| pipe_ref.contains(&needle))
        .map(|(method, _, holder)| (method, holder))
        .collect()
}

async fn run(engine: &meerschaum_engine::Engine, node: &PipeRef) -> RunResult {
    engine
        .run(RunOptions {
            selection: Some(Selection::refs([node.clone()]).with_parents(Some(Depth::All))),
            ..Default::default()
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_api_instance_sync_leases_its_pipe_once_and_releases_it() {
    let dir = tempfile::tempdir().unwrap();
    let src = Arc::new(
        SqlConnector::from_uri(
            "w17bg1src",
            &format!("sqlite:///{}", dir.path().join("src.db").display()),
        )
        .await
        .unwrap(),
    );
    assert!(
        src.exec("CREATE TABLE src (ts TIMESTAMP, id INTEGER, v DOUBLE PRECISION)")
            .await
            .is_some()
    );
    assert!(
        src.exec("INSERT INTO src (ts, id, v) VALUES ('2026-01-01 00:00:00', 1, 1.5)")
            .await
            .is_some()
    );
    let requests = Requests::default();
    let server = serve_with(
        &dir.path().join("server.db"),
        dir.path(),
        &src,
        observe(requests.clone()),
    )
    .await;
    let api = client(server.port);
    let engine = engine(&api, &src, dir.path());
    let holder = format!("w17bg1:{}", std::process::id());

    for (metric, sql) in [
        ("w17bg1_leased", "SELECT ts, id, v FROM src"),
        ("w17bg1_broken", "SELECT ts, id, v FROM no_such_table"),
    ] {
        let pipe = Pipe::builder(SRC, metric)
            .instance(API)
            .parameters(params(sql, None))
            .build()
            .unwrap();
        let res = api.register_pipe(&pipe).await;
        assert!(res.success, "{}", res.message);
        let node = PipeRef::new(API, SRC, metric, None);
        take(&requests, metric);

        let result = run(&engine, &node).await;
        let succeeded = metric == "w17bg1_leased";
        assert_eq!(result.success, succeeded, "{metric}: {}", result.message);
        let status = &result.record.as_ref().unwrap().nodes[0].status;
        let expected = if succeeded {
            NodeStatus::Succeeded
        } else {
            NodeStatus::Failed
        };
        assert_eq!(*status, expected, "{metric}: {}", result.message);

        // One acquisition and one release, both by this run's holder.
        assert_eq!(
            take(&requests, metric),
            [
                ("POST".to_string(), holder.clone()),
                ("DELETE".to_string(), holder.clone()),
            ],
            "{metric}"
        );
        // The next run (another process) takes the lease at once.
        let ttl = Duration::from_secs(10);
        assert!(
            api.acquire_pipe_lease(&pipe, "next-run", ttl)
                .await
                .unwrap()
        );
        assert!(api.release_pipe_lease(&pipe, "next-run").await.unwrap());
    }

    server.task.abort();
}
