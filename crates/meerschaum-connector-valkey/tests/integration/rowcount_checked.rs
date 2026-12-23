//! `get_pipe_rowcount_checked`: a document that cannot be read is an error, not 0 rows.

use std::sync::Arc;

use meerschaum_connector::{DataQuery, InstanceConnector, SyncOptions};
use meerschaum_connector_valkey::keys::{get_document_key, quote_table};
use meerschaum_connector_valkey::{MemoryBackend, ValkeyBackend, ValkeyConnector};
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::docs::frame_from_docs;
use meerschaum_kernel::value::Value as Cell;

#[tokio::test]
async fn an_unreadable_document_fails_the_checked_count() {
    let backend: Arc<dyn ValkeyBackend> = Arc::new(MemoryBackend::default());
    let conn = ValkeyConnector::with_backend("count", Map::new(), backend.clone());
    let mut pipe = Pipe::builder("manual:posted", "count")
        .instance("valkey:count")
        .build()
        .unwrap();
    pipe.set_parameters(
        Value::from_json_str(r#"{"columns":{"id":"id"}}"#)
            .unwrap()
            .to_map(),
    );
    assert!(conn.register_pipe(&pipe).await.success);
    let docs = [1, 2].map(|id| {
        [
            ("id".to_string(), Cell::Int(id)),
            ("v".into(), Cell::Int(7)),
        ]
        .into_iter()
        .collect()
    });
    let synced = conn
        .sync_pipe(
            &pipe,
            frame_from_docs(&docs).unwrap(),
            &SyncOptions::default(),
        )
        .await;
    assert!(synced.success, "{}", synced.message);
    let query = DataQuery {
        params: Some(Map::from_iter([("v".into(), Value::Int(7))])),
        ..Default::default()
    };
    let checked = || InstanceConnector::get_pipe_rowcount_checked(&conn, &pipe, &query);
    assert_eq!(checked().await.unwrap(), 2);

    // One document's key now holds a set, so `GET` answers `WRONGTYPE`.
    let document = get_document_key(
        &[("id".to_string(), Cell::Int(1))].into_iter().collect(),
        &["id".to_string()],
        Some(&quote_table("manual_posted_count")),
    );
    assert!(backend.get(&document).await.unwrap().is_some());
    backend.del(std::slice::from_ref(&document)).await.unwrap();
    backend.sadd(&document, "not a document").await.unwrap();
    assert!(checked().await.is_err());
    assert_eq!(
        conn.get_pipe_rowcount(&pipe, &query).await.unwrap(),
        Some(0)
    );
}
