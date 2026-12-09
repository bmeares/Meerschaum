//! `get_user_id` and `get_user_attributes` on the API client (a scripted server): a `404` (a user
//! who does not exist, or one the server hides from the caller) reads as no user, so `register`,
//! `edit` and `delete users` never take the refusal for an ID. Other answers keep v4's reading.

use crate::common::{Canned, MockServer};
use meerschaum_connector_api::APIConnector;
use meerschaum_core::users::User;
use meerschaum_core::{Map, Value};

fn json(status: u16, body: &str) -> Canned {
    Canned {
        status,
        content_type: "application/json".into(),
        body: body.as_bytes().to_vec(),
    }
}

fn connector(port: u16) -> APIConnector {
    let mut attrs = Map::new();
    attrs.insert("host".into(), Value::Str("127.0.0.1".into()));
    attrs.insert("port".into(), Value::Int(port as i64));
    attrs.insert("api_key".into(), Value::Str("k".into()));
    APIConnector::new(Some("users"), attrs).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_404_reads_as_no_user() {
    let server = MockServer::start().await;
    let conn = connector(server.port);
    let user = User::new("outsider", None);
    let missing = r#"{"detail":"User 'outsider' does not exist."}"#;

    server.push_response(json(404, missing));
    assert_eq!(conn.get_user_id(&user).await.unwrap(), None);
    server.push_response(json(404, missing));
    assert_eq!(conn.get_user_attributes(&user).await.unwrap(), None);

    // v4's answers are unchanged: an ID, the attributes.
    server.push_response(json(200, "7"));
    assert_eq!(conn.get_user_id(&user).await.unwrap(), Some(Value::Int(7)));
    server.push_response(json(200, r#"{"color": "blue"}"#));
    let attributes = conn.get_user_attributes(&user).await.unwrap().unwrap();
    assert_eq!(
        attributes.as_map().and_then(|m| m.get("color")),
        Some(&Value::Str("blue".into()))
    );
    let (requests, pending, _) = server.take();
    assert_eq!(pending, 0);
    assert!(
        requests
            .iter()
            .all(|r| r.target.contains("/users/outsider/"))
    );
}
