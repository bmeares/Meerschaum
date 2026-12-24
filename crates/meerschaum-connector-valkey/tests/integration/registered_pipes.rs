//! `registered_pipes`: the listed pipes with the IDs and parameters Valkey keeps beside the list.

use crate::live;

use std::sync::Arc;

use meerschaum_connector::{InstanceConnector, PipeId, PipesKeys, PipesKeysQuery};
use meerschaum_connector_valkey::keys::{get_pipe_key, get_pipe_parameters_key};
use meerschaum_connector_valkey::{FredBackend, MemoryBackend, ValkeyBackend, ValkeyConnector};
use meerschaum_core::{Map, Pipe, Value};

fn parameters(target: &str) -> Map {
    Value::from_json_str(&format!(r#"{{"target":"{target}"}}"#))
        .unwrap()
        .to_map()
}

async fn scenario(backend: Arc<dyn ValkeyBackend>) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let connector = format!("manual:{suffix}");
    let conn = ValkeyConnector::with_backend("listed", Map::new(), backend.clone());
    let pipes = [("a", None), ("b", Some("x")), ("gone", None)].map(|(metric, location)| {
        let mut pipe = Pipe::builder(&connector, metric)
            .location(location)
            .instance("valkey:listed")
            .build()
            .unwrap();
        pipe.set_parameters(parameters(&format!("table_{metric}")));
        pipe
    });
    for pipe in &pipes {
        let registered = conn.register_pipe(pipe).await;
        assert!(registered.success, "{}", registered.message);
    }
    let query = PipesKeysQuery {
        connector_keys: vec![connector.clone()],
        ..Default::default()
    };

    // PARITY: the list itself has no parameters.
    let listed = InstanceConnector::fetch_pipes_keys(&conn, &query)
        .await
        .unwrap();
    let PipesKeys::List(listed) = listed else {
        panic!("Valkey lists its pipes");
    };
    assert_eq!(listed.len(), 3);
    assert!(
        listed
            .iter()
            .all(|entry| entry.extra == Some(Value::Map(Map::new())))
    );

    // A registration whose ID went away after the list was read is not a pipe.
    let gone = get_pipe_key(&connector, "gone", None);
    backend.del(&[gone]).await.unwrap();
    let registered = InstanceConnector::registered_pipes(&conn, &query)
        .await
        .unwrap();
    assert_eq!(registered.len(), 2);
    for pipe in &pipes[..2] {
        let (id, entry) = registered
            .iter()
            .find(|(_, entry)| entry.metric_key == pipe.metric_key())
            .unwrap();
        assert_eq!(entry.location_key.as_deref(), pipe.location_key());
        assert_eq!(
            entry.extra,
            Some(Value::Map(parameters(&format!(
                "table_{}",
                pipe.metric_key()
            ))))
        );
        assert_eq!(
            *id,
            InstanceConnector::get_pipe_id(&conn, pipe).await.unwrap()
        );
        assert!(matches!(id, Some(PipeId::Int(_))));
    }

    // Parameters that cannot be read are an error, never the default ones.
    let unreadable = get_pipe_parameters_key(&connector, "a", None);
    backend
        .del(std::slice::from_ref(&unreadable))
        .await
        .unwrap();
    backend.sadd(&unreadable, "not a document").await.unwrap();
    assert!(
        InstanceConnector::registered_pipes(&conn, &query)
            .await
            .is_err()
    );
    backend.del(&[unreadable]).await.unwrap();
}

#[tokio::test]
async fn registered_pipes_carry_their_ids_and_parameters() {
    scenario(Arc::new(MemoryBackend::default())).await;
}

#[tokio::test]
async fn registered_pipes_carry_their_ids_and_parameters_live() {
    let Some(database) = live::database().await else {
        return;
    };
    let backend = FredBackend::connect(&database.url, None).await.unwrap();
    scenario(Arc::new(backend)).await;
}
