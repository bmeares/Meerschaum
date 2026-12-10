//! Engine retention through the API: only an administrator clears history by time, so the client
//! claims retention only when the signed-in user is one and never asks the server otherwise.

use crate::common::{Canned, MockServer};
use meerschaum_connector::InstanceConnector;
use meerschaum_connector_api::APIConnector;
use meerschaum_core::{Map, Value};

fn me(user_type: &str) -> Canned {
    Canned {
        status: 200,
        content_type: "application/json".into(),
        body: format!(
            r#"{{"username": "max", "user_id": 3, "user_type": "{user_type}", "attributes": {{}}}}"#
        )
        .into_bytes(),
    }
}

fn connector(port: u16) -> APIConnector {
    let mut attrs = Map::new();
    attrs.insert("host".into(), Value::Str("127.0.0.1".into()));
    attrs.insert("port".into(), Value::Int(port as i64));
    attrs.insert("api_key".into(), Value::Str("k".into()));
    APIConnector::new(Some("retention"), attrs).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_an_administrator_claims_history_retention() {
    let server = MockServer::start().await;
    let conn = connector(server.port);

    server.push_response(me("operator"));
    assert!(!conn.claim_history_retention("runs").await.unwrap());
    server.push_response(me("admin"));
    assert!(conn.claim_history_retention("metrics").await.unwrap());

    let (requests, pending, _) = server.take();
    assert_eq!(pending, 0);
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|r| r.target.ends_with("/users/me")));
}
