//! Observe real APIConnector requests on the way to the SQLite-backed API. Simulate a
//! reverse proxy so the remote and local paths both run on a private loopback listener.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::Request;
use axum::http::{HeaderValue, Method, header};
use axum::middleware::{Next, from_fn};
use meerschaum_connector_api::SyncOptions;
use meerschaum_connector_api::routes::PIPE_UPLOAD_ENCODING;
use meerschaum_kernel::value::Value;

use super::{frame, pipe_for, sqlite_with, unique};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Peer {
    Local,
    Legacy,
    Remote,
}

async fn upload(peer: Peer, rows: i64, chunk: i64) -> (usize, Duration) {
    let uploads = Arc::new(Mutex::new(Vec::new()));
    let record = uploads.clone();
    let (served, _dir) = sqlite_with(move |app| {
        app.layer(from_fn(move |mut req: Request, next: Next| {
            let record = record.clone();
            async move {
                if peer != Peer::Local {
                    req.headers_mut()
                        .insert("x-forwarded-for", HeaderValue::from_static("192.0.2.1"));
                }
                if req.method() == Method::POST && req.uri().path().ends_with("/data") {
                    let size = req.headers()[header::CONTENT_LENGTH]
                        .to_str()
                        .unwrap()
                        .parse::<usize>()
                        .unwrap();
                    let encoding = req.headers().get(header::CONTENT_ENCODING).cloned();
                    record.lock().unwrap().push((size, encoding));
                }
                let mut response = next.run(req).await;
                if peer == Peer::Legacy {
                    // This server can compress responses but never invites compressed POSTs.
                    response.headers_mut().remove(PIPE_UPLOAD_ENCODING);
                }
                response
            }
        }))
    })
    .await;
    let pipe = pipe_for(
        &served.conn,
        &unique("upload"),
        serde_json::json!({"columns": {"id": "id"}}),
    );
    let registered = served.client.register_pipe(&pipe).await;
    assert!(registered.success, "{}", registered.message);
    let docs = (0..rows)
        .map(|i| {
            vec![
                ("id", Value::Int(i)),
                ("sensor", Value::Str(format!("sensor-{:03}", i % 100))),
                ("reading", Value::Float((i % 997) as f64 / 10.0)),
                ("status", Value::Str("in service".into())),
                ("time", Value::Int(1_700_000_000 + i)),
            ]
        })
        .collect();
    let df = frame(&served.conn, &pipe, docs).await;
    let opts = SyncOptions {
        chunksize: Some(chunk),
        ..Default::default()
    };
    let start = Instant::now();
    let result = served.client.sync_pipe(&pipe, df, &opts).await;
    let elapsed = start.elapsed();
    assert!(result.success, "{}", result.message);
    assert_eq!(
        served
            .client
            .get_pipe_rowcount(&pipe, &Default::default())
            .await
            .unwrap(),
        rows
    );
    let uploads = uploads.lock().unwrap();
    assert_eq!(uploads.len() as i64, (rows + chunk - 1) / chunk);
    for (i, (_, encoding)) in uploads.iter().enumerate() {
        // Each full chunk is large. The interoperability test ends with one small row.
        let compressed = peer == Peer::Remote && (i as i64 + 1) * chunk <= rows;
        assert_eq!(
            encoding.as_ref().map(HeaderValue::as_bytes),
            compressed.then_some(&b"zstd"[..]),
            "{peer:?} chunk {i}"
        );
    }
    (uploads.iter().map(|(size, _)| size).sum(), elapsed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_large_chunks_to_an_advertising_remote_server_are_compressed() {
    let (legacy, _) = upload(Peer::Legacy, 513, 256).await;
    let (local, _) = upload(Peer::Local, 513, 256).await;
    let (remote, _) = upload(Peer::Remote, 513, 256).await;
    assert_eq!(legacy, local);
    assert!(remote < legacy);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measure 100,000-row syncs over local HTTP to fresh SQLite databases"]
async fn measure_pipe_upload_100k() {
    for order in [[Peer::Legacy, Peer::Remote], [Peer::Remote, Peer::Legacy]] {
        for peer in order {
            let (bytes, elapsed) = upload(peer, 100_000, 100_000).await;
            eprintln!("{peer:?} 100000 rows, {bytes} body bytes, {elapsed:.3?} sync");
        }
    }
}
