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
