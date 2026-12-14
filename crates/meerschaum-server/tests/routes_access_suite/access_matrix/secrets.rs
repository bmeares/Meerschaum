//! The credential manager is always a current manager, bounded by the presented token.
use super::*;

#[tokio::test]
async fn team_credential_management_rechecks_roles_and_scope() {
    let f = fixture().await;
    let mut data = f.instance.get_team("Data").await.unwrap().unwrap();
    data.attributes = map(json!({"isolated": true, "plugins_write": true}));
    assert!(f.instance.edit_team(&data).await.success);
    let parent = f.state.config.root_dir.join("api/team-secrets");
    std::fs::create_dir_all(&parent).unwrap();
    meerschaum_core::team_scope::write_private(&parent.join("master.key"), &"x".repeat(32))
        .unwrap();
    let uri = "/teams/Data/secrets";
    let mgr = token(&f, "mia").await;
    let reader = key_for(&f, "mia", &["users:read"]).await;
    let r = get(&f, &reader, uri).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["names"], json!([]));
    assert_eq!(
        call(&f, "DELETE", &reader, "/teams/Data/secrets/file", None)
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    for name in ["admin", "opal", "otto"] {
        let r = get(&f, &token(&f, name).await, uri).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{name}: {}", r.text());
    }
    data.attributes
        .insert("plugins_write".into(), Value::Bool(false));
    assert!(f.instance.edit_team(&data).await.success);
    assert_eq!(get(&f, &mgr, uri).await.status, StatusCode::OK);
    assert_eq!(
        call(&f, "DELETE", &mgr, "/teams/Data/secrets/file", None)
            .await
            .status,
        StatusCode::OK
    );
    data.attributes
        .insert("plugins_write".into(), Value::Bool(true));
    data.remove_member("mia");
    assert!(f.instance.edit_team(&data).await.success);
    assert_eq!(get(&f, &mgr, uri).await.status, StatusCode::NOT_FOUND);
    assert_eq!(get(&f, &reader, uri).await.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn no_auth_mode_cannot_manage_team_credentials() {
    let f = fixture_with(|config| config.no_auth = true).await;
    let r = send(&f.app, req("DELETE", "/teams/Data/secrets/key", None, None)).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn team_rename_preserves_credentials_and_name_reuse_starts_empty() {
    let f = fixture().await;
    let mut data = f.instance.get_team("Data").await.unwrap().unwrap();
    data.attributes = map(json!({"isolated": true, "plugins_write": true}));
    assert!(f.instance.edit_team(&data).await.success);
    let data = f.instance.get_team("Data").await.unwrap().unwrap();
    let team_id = uuid::Uuid::parse_str(data.id.as_deref().unwrap()).unwrap();

    let parent = f.state.config.root_dir.join("api/team-secrets");
    std::fs::create_dir_all(&parent).unwrap();
    let key_file = parent.join("master.key");
    meerschaum_core::team_scope::write_private(&key_file, &"x".repeat(32)).unwrap();
    let store = meerschaum_core::team_secrets::Store::new(&parent.join("records"), &key_file);
    assert!(
        meerschaum_connector::team_secret_catalog::verify(f.instance.as_ref(), &store, true)
            .await
            .unwrap()
    );
    store.put(team_id, "api_token", b"top-secret").unwrap();

    let mgr = token(&f, "mia").await;
    let admin = token(&f, "admin").await;

    let listed = get(&f, &mgr, "/teams/Data/secrets").await;
    assert_eq!(listed.status, StatusCode::OK, "{}", listed.text());
    assert_eq!(listed.json()["names"], json!(["api_token"]));

    let renamed = call(
        &f,
        "POST",
        &admin,
        "/teams/Data/rename",
        Some(json!({"name": "DataRenamed"})),
    )
    .await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.text());

    let listed_renamed = get(&f, &mgr, "/teams/DataRenamed/secrets").await;
    assert_eq!(
        listed_renamed.status,
        StatusCode::OK,
        "{}",
        listed_renamed.text()
    );
    assert_eq!(listed_renamed.json()["names"], json!(["api_token"]));
    assert_eq!(
        get(&f, &mgr, "/teams/Data/secrets").await.status,
        StatusCode::NOT_FOUND
    );

    assert!(f.instance.delete_team("DataRenamed").await.success);

    let recreated = call(
        &f,
        "POST",
        &admin,
        "/teams/Data/register",
        Some(json!({
            "members": ["mia"],
            "managers": ["mia"],
            "attributes": {"isolated": true, "plugins_write": true},
            "adopt": true
        })),
    )
    .await;
    assert_eq!(recreated.status, StatusCode::OK, "{}", recreated.text());
    let new_data = f.instance.get_team("Data").await.unwrap().unwrap();
    let new_id = uuid::Uuid::parse_str(new_data.id.as_deref().unwrap()).unwrap();
    assert_ne!(new_id, team_id, "reused team name must get a fresh UUID");

    let listed_reused = get(&f, &mgr, "/teams/Data/secrets").await;
    assert_eq!(
        listed_reused.status,
        StatusCode::OK,
        "{}",
        listed_reused.text()
    );
    assert_eq!(listed_reused.json()["names"], json!([]));
}
