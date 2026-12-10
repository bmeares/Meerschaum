//! Plugins published over `POST /plugins/{name}`: a team member's plugin is recorded for the team
//! that may write plugins (the console's rule), so isolated teammates see it on the next request.
//!
//! | user | teams |
//! |---|---|
//! | `lena`, `liam` | Lab (isolated, `plugins_write`) |
//! | `nora` | Annex (isolated, no `plugins_write`) |
//! | `vic` | Vault (isolated, `plugins_write`) |

use super::*;

async fn isolated_team(f: &Fixture, name: &str, members: &[&str], plugins_write: bool) {
    let mut team = Team::new(name);
    for username in members {
        f.instance.seed_user(username, "pw", None);
        team.add_member(username, TeamRole::Member);
    }
    team.attributes = map(json!({"isolated": true, "plugins_write": plugins_write}));
    let result = f.instance.register_team(&mut team).await;
    assert!(result.success, "{result}");
}

async fn isolated_fixture() -> Fixture {
    let f = fixture().await;
    isolated_team(&f, "Lab", &["lena", "liam"], true).await;
    isolated_team(&f, "Annex", &["nora"], false).await;
    isolated_team(&f, "Vault", &["vic"], true).await;
    f
}

async fn publish(f: &Fixture, auth: &str, name: &str, version: &str, body: &str) -> Resp {
    let multipart = format!(
        "--pluginboundary\r\nContent-Disposition: form-data; name=\"archive\"; \
         filename=\"{name}.tar.gz\"\r\nContent-Type: application/gzip\r\n\r\n{body}\r\n\
         --pluginboundary--\r\n"
    );
    send(
        &f.app,
        req(
            "POST",
            &format!("/plugins/{name}?version={version}"),
            Some(auth),
            Some((
                "multipart/form-data; boundary=pluginboundary",
                multipart.into_bytes(),
            )),
        ),
    )
    .await
}

/// The plugins a team lists (`attributes['plugins']`), read from the instance.
async fn team_plugins(f: &Fixture, team: &str) -> Vec<String> {
    f.instance
        .get_team(team)
        .await
        .unwrap()
        .expect("a team")
        .granted_plugins()
}

/// The plugins `GET /plugins` lists for a caller.
async fn listed_plugins(f: &Fixture, auth: &str) -> Vec<String> {
    let r = get(f, auth, "/plugins").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    serde_json::from_value(r.json()).unwrap()
}

#[tokio::test]
async fn an_isolated_writers_plugin_is_recorded_for_their_team_and_seen_by_teammates() {
    let f = isolated_fixture().await;
    let (lena, liam, vic) = (
        token(&f, "lena").await,
        token(&f, "liam").await,
        token(&f, "vic").await,
    );
    // Both teammates' grants are already cached when the plugin is published.
    assert!(listed_plugins(&f, &lena).await.is_empty());
    assert!(listed_plugins(&f, &liam).await.is_empty());

    let r = publish(&f, &lena, "gauge", "1.0", "gauge archive").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(team_plugins(&f, "Lab").await, ["gauge"]);

    for member in [&lena, &liam] {
        let archive = get(&f, member, "/plugins/gauge").await;
        assert_eq!(archive.status, StatusCode::OK, "{}", archive.text());
        assert_eq!(archive.text(), "gauge archive");
        let attributes = get(&f, member, "/plugins/gauge/attributes").await;
        assert_eq!(attributes.status, StatusCode::OK, "{}", attributes.text());
        assert_eq!(listed_plugins(&f, member).await, ["gauge"]);
    }
    // Another isolated team still cannot see it.
    assert_eq!(
        get(&f, &vic, "/plugins/gauge").await.status,
        StatusCode::NOT_FOUND
    );
    assert!(listed_plugins(&f, &vic).await.is_empty());
    assert!(team_plugins(&f, "Vault").await.is_empty());

    // Publishing a new release records nothing twice.
    let r = publish(&f, &lena, "gauge", "1.1", "gauge archive 1.1").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(team_plugins(&f, "Lab").await, ["gauge"]);
}

fn registered(f: &Fixture, name: &str) -> bool {
    let plugin = meerschaum_connector::PluginRecord {
        name: name.into(),
        ..Default::default()
    };
    futures_block(f.instance.get_plugin_user_id(&plugin))
        .unwrap()
        .is_some()
}

fn archive(f: &Fixture, name: &str) -> Option<String> {
    std::fs::read_to_string(
        f.state
            .config
            .plugins_archives_path
            .join(format!("{name}.tar.gz")),
    )
    .ok()
}

/// Every team's attributes, read from the instance.
async fn every_team(f: &Fixture) -> Vec<(String, Map)> {
    f.instance
        .get_teams()
        .await
        .unwrap()
        .into_iter()
        .map(|team| (team.name, team.attributes))
        .collect()
}

#[tokio::test]
async fn an_isolated_member_whose_teams_may_not_write_plugins_is_refused() {
    let f = isolated_fixture().await;
    let nora = token(&f, "nora").await;
    let r = publish(&f, &nora, "gauge", "1.0", "gauge archive").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(message(&r).contains("plugins_write"), "{}", r.text());
    assert!(!registered(&f, "gauge"));
    assert_eq!(archive(&f, "gauge"), None);
    assert!(team_plugins(&f, "Annex").await.is_empty());
}

#[tokio::test]
async fn a_failed_team_update_rolls_the_registration_back() {
    let f = isolated_fixture().await;
    let lena = token(&f, "lena").await;

    // A new plugin: neither its record nor its archive remain.
    f.instance.fail_team_edits(true);
    let r = publish(&f, &lena, "gauge", "1.0", "gauge archive").await;
    let (success, text) = tuple_of(&r);
    assert!(!success, "{}", r.text());
    assert!(text.contains("Lab"), "{text}");
    assert!(!registered(&f, "gauge"));
    assert_eq!(archive(&f, "gauge"), None);
    assert!(team_plugins(&f, "Lab").await.is_empty());

    // A new release of a plugin no longer listed for the team: the previous release stays.
    f.instance.fail_team_edits(false);
    let r = publish(&f, &lena, "meter", "1.0", "meter 1.0").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    let mut lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    lab.set_names("plugins", &[]);
    assert!(f.instance.edit_team(&lab).await.success);
    f.instance.fail_team_edits(true);
    let r = publish(&f, &lena, "meter", "2.0", "meter 2.0").await;
    assert!(!tuple_of(&r).0, "{}", r.text());
    f.instance.fail_team_edits(false);
    let plugin = meerschaum_connector::PluginRecord {
        name: "meter".into(),
        ..Default::default()
    };
    assert_eq!(
        f.instance.get_plugin_version(&plugin).await.unwrap(),
        Some("1.0".to_string())
    );
    assert_eq!(archive(&f, "meter").as_deref(), Some("meter 1.0"));
    assert!(team_plugins(&f, "Lab").await.is_empty());
}

#[tokio::test]
async fn deleting_a_plugin_takes_it_off_the_members_teams() {
    let f = isolated_fixture().await;
    let (lena, liam) = (token(&f, "lena").await, token(&f, "liam").await);
    let r = publish(&f, &lena, "gauge", "1.0", "gauge archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(listed_plugins(&f, &liam).await, ["gauge"]);

    let r = call(&f, "DELETE", &lena, "/plugins/gauge", None).await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert!(team_plugins(&f, "Lab").await.is_empty());
    assert!(!registered(&f, "gauge"));
    // Someone else's later plugin of that name is not granted to Lab.
    let admin = token(&f, "admin").await;
    let r = publish(&f, &admin, "gauge", "1.0", "another gauge").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(
        get(&f, &liam, "/plugins/gauge").await.status,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn administrators_and_open_teams_change_no_team() {
    let f = isolated_fixture().await;
    let before = every_team(&f).await;

    let admin = token(&f, "admin").await;
    let r = publish(&f, &admin, "gauge", "1.0", "gauge archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    let r = call(&f, "DELETE", &admin, "/plugins/gauge", None).await;
    assert!(tuple_of(&r).0, "{}", r.text());

    // `ed` is in Data, an open team that may not write plugins: publishing works as before.
    let ed = token(&f, "ed").await;
    let r = publish(&f, &ed, "meter", "1.0", "meter archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert!(registered(&f, "meter"));
    let r = call(&f, "DELETE", &ed, "/plugins/meter", None).await;
    assert!(tuple_of(&r).0, "{}", r.text());

    assert_eq!(every_team(&f).await, before);
}

#[tokio::test]
async fn a_plugin_is_recorded_for_the_primary_team_else_the_first_that_may_write() {
    let f = isolated_fixture().await;
    // `pat`: Quiet (isolated, no `plugins_write`) is their primary team, so Workshop records.
    isolated_team(&f, "Quiet", &["pat"], false).await;
    let mut workshop = Team::new("Workshop");
    workshop.add_member("pat", TeamRole::Member);
    workshop.add_member("lena", TeamRole::Member);
    workshop.attributes = map(json!({"isolated": true, "plugins_write": true}));
    assert!(f.instance.register_team(&mut workshop).await.success);
    f.instance
        .seed_user_attributes("pat", map(json!({"primary_team": "Quiet"})));
    // `lena`'s primary team is Workshop, though Lab comes first.
    f.instance
        .seed_user_attributes("lena", map(json!({"primary_team": "Workshop"})));

    let pat = token(&f, "pat").await;
    let r = publish(&f, &pat, "gauge", "1.0", "gauge archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    let lena = token(&f, "lena").await;
    let r = publish(&f, &lena, "meter", "1.0", "meter archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());

    assert!(team_plugins(&f, "Quiet").await.is_empty());
    assert!(team_plugins(&f, "Lab").await.is_empty());
    assert_eq!(team_plugins(&f, "Workshop").await, ["gauge", "meter"]);
}

/// Mint an API key for the caller over `POST /tokens/register` (`body`: the request model).
async fn mint(f: &Fixture, auth: &str, body: Json) -> Resp {
    call(f, "POST", auth, "/tokens/register", Some(body)).await
}

/// The scopes of the token `id`, as its owner reads them.
async fn token_scopes(f: &Fixture, auth: &str, id: &str) -> Vec<String> {
    let r = get(f, auth, &format!("/tokens/{id}")).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    serde_json::from_value(r.json()["scopes"].clone()).unwrap()
}

#[tokio::test]
async fn a_writing_teams_grant_lets_its_members_publish_with_an_api_key() {
    let f = isolated_fixture().await;
    // `lena` holds the default role (no `plugins:write`); her team Lab may write plugins.
    let lena = token(&f, "lena").await;

    // A key minted without `scopes` carries her own permissions, the team's grant included.
    let r = mint(&f, &lena, json!({"label": "ci"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let id = r.json()["id"].as_str().unwrap().to_string();
    let key = format!("Bearer {}", r.json()["api_key"].as_str().unwrap());
    let scopes = token_scopes(&f, &lena, &id).await;
    assert!(scopes.iter().any(|s| s == "plugins:write"), "{scopes:?}");
    assert!(scopes.iter().any(|s| s == "plugins:delete"), "{scopes:?}");

    let r = publish(&f, &key, "gauge", "1.0", "gauge archive").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(team_plugins(&f, "Lab").await, ["gauge"]);

    // She may also ask for the plugin scopes explicitly.
    let r = mint(
        &f,
        &lena,
        json!({"label": "publish", "scopes": ["plugins:read", "plugins:write"]}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());

    // A key without `plugins:write` is refused, naming the permission and who grants it.
    let r = mint(
        &f,
        &lena,
        json!({"label": "ro", "scopes": ["plugins:read"]}),
    )
    .await;
    let ro = format!("Bearer {}", r.json()["api_key"].as_str().unwrap());
    let r = publish(&f, &ro, "meter", "1.0", "meter archive").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert_eq!(
        message(&r),
        "Missing required scope: 'plugins:write'. An administrator can grant it, or turn on \
         `plugins_write` for your isolated team."
    );
}

#[tokio::test]
async fn a_member_of_teams_that_may_not_write_plugins_holds_no_plugin_scopes() {
    let f = isolated_fixture().await;
    let nora = token(&f, "nora").await;
    let r = mint(&f, &nora, json!({"label": "ci"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let id = r.json()["id"].as_str().unwrap().to_string();
    let scopes = token_scopes(&f, &nora, &id).await;
    assert!(!scopes.iter().any(|s| s == "plugins:write"), "{scopes:?}");
    let r = mint(
        &f,
        &nora,
        json!({"label": "x", "scopes": ["plugins:write"]}),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());

    // Publishing with a password session names the team setting and who turns it on.
    let r = publish(&f, &nora, "gauge", "1.0", "gauge archive").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert_eq!(
        message(&r),
        "None of your teams may write plugins (`plugins_write`). An administrator can turn it \
         on for your team."
    );
}

#[tokio::test]
async fn an_open_writing_team_records_nothing_and_grants_no_plugin_scopes() {
    let f = isolated_fixture().await;
    // `otto` holds the default role (no `plugins:write`) in Bench, an open team with
    // `plugins_write` and a `plugins` list.
    f.instance.seed_user("otto", "pw", None);
    let mut bench = Team::new("Bench");
    bench.add_member("otto", TeamRole::Member);
    bench.attributes = map(json!({"plugins_write": true, "plugins": ["meter"]}));
    assert!(f.instance.register_team(&mut bench).await.success);
    let otto = token(&f, "otto").await;

    for name in ["gauge", "meter"] {
        let r = publish(&f, &otto, name, "1.0", "archive").await;
        assert!(tuple_of(&r).0, "{}", r.text());
    }
    assert_eq!(team_plugins(&f, "Bench").await, ["meter"]);
    let r = call(&f, "DELETE", &otto, "/plugins/meter", None).await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(team_plugins(&f, "Bench").await, ["meter"]);

    // The open team's setting adds no permission to their role.
    let r = mint(&f, &otto, json!({"label": "ci"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let id = r.json()["id"].as_str().unwrap().to_string();
    let scopes = token_scopes(&f, &otto, &id).await;
    assert!(!scopes.iter().any(|s| s == "plugins:write"), "{scopes:?}");
    let r = mint(
        &f,
        &otto,
        json!({"label": "x", "scopes": ["plugins:write"]}),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
}

#[tokio::test]
async fn a_users_permissions_include_what_their_isolated_team_grants() {
    let f = isolated_fixture().await;
    f.instance.seed_user("otto", "pw", None);
    let mut bench = Team::new("Bench");
    bench.add_member("otto", TeamRole::Member);
    bench.attributes = map(json!({"plugins_write": true}));
    assert!(f.instance.register_team(&mut bench).await.success);
    let (admin, lena) = (token(&f, "admin").await, token(&f, "lena").await);
    let permissions = |row: &serde_json::Value| -> Vec<String> {
        row["user"]["permissions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p.as_str().unwrap().to_string())
            .collect()
    };

    // Lab (isolated, `plugins_write`) adds the plugin scopes to `lena`'s default role.
    for caller in [&admin, &lena] {
        let r = get(&f, caller, "/users/lena/permissions").await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.text());
        let shown = permissions(&r.json());
        assert!(shown.iter().any(|p| p == "plugins:write"), "{shown:?}");
    }
    let listed = get(&f, &admin, "/users/permissions").await.json();
    let lena_row = listed["users"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["username"] == "lena")
        .cloned()
        .unwrap();
    let shown = permissions(&json!({"user": lena_row}));
    assert!(shown.iter().any(|p| p == "plugins:write"), "{shown:?}");

    // Annex (isolated, no `plugins_write`) and Bench (open) add nothing.
    for username in ["nora", "otto"] {
        let r = get(&f, &admin, &format!("/users/{username}/permissions")).await;
        let shown = permissions(&r.json());
        assert!(
            !shown.iter().any(|p| p == "plugins:write"),
            "{username}: {shown:?}"
        );
    }
}

#[tokio::test]
async fn an_isolated_member_cannot_claim_a_foreign_installed_or_team_plugin() {
    let f = isolated_fixture().await;
    // 1. A plugin installed on the server (never registered in its repository) cannot be claimed.
    let plugins_dir = f.state.config.plugins_dirs[0].clone();
    std::fs::create_dir_all(&plugins_dir).unwrap();
    std::fs::write(plugins_dir.join("server_only.py"), "VALUE = 1\n").unwrap();

    // 2. A plugin granted to another team (Vault) cannot be claimed by Lab.
    let mut vault = f.instance.get_team("Vault").await.unwrap().unwrap();
    vault.set_names(
        "plugins",
        &["vault_only".to_string(), "shared_etl".to_string()],
    );
    assert!(f.instance.edit_team(&vault).await.success);

    // 3. A shared server-installed plugin granted to both Lab and Vault cannot be registered
    //    (and thereby hijacked) by Lab alone.
    std::fs::write(plugins_dir.join("shared_etl.py"), "VALUE = 2\n").unwrap();
    let mut lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    lab.set_names("plugins", &["shared_etl".to_string()]);
    assert!(f.instance.edit_team(&lab).await.success);

    // 4. A caller belonging to both Annex (read-only) and Lab (writing) cannot escalate Annex's
    //    grant into Lab by registering `annex_only`.
    f.instance.seed_user("dual", "pw", None);
    let mut annex = f.instance.get_team("Annex").await.unwrap().unwrap();
    annex.add_member("dual", TeamRole::Member);
    annex.set_names("plugins", &["annex_only".to_string()]);
    assert!(f.instance.edit_team(&annex).await.success);
    let mut lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    lab.add_member("dual", TeamRole::Member);
    assert!(f.instance.edit_team(&lab).await.success);

    let lena = token(&f, "lena").await;
    for name in ["server_only", "vault_only", "shared_etl"] {
        let r = publish(&f, &lena, name, "1.0", "hijack").await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{name}: {}", r.text());
        assert!(!registered(&f, name), "{name} was registered");
    }
    let dual_tok = token(&f, "dual").await;
    let r = publish(&f, &dual_tok, "annex_only", "1.0", "escalate").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "dual: {}", r.text());
    assert!(!registered(&f, "annex_only"));
    assert_eq!(team_plugins(&f, "Lab").await, vec!["shared_etl"]);

    // 5. An existing owner who switches writing teams cannot spread a plugin grant from Lab into
    //    Vault by republishing while Lab still lists the plugin.
    let r = publish(&f, &lena, "owned_lab", "1.0", "v1").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert!(
        team_plugins(&f, "Lab")
            .await
            .iter()
            .any(|p| p == "owned_lab")
    );
    let mut vault = f.instance.get_team("Vault").await.unwrap().unwrap();
    vault.add_member("lena", TeamRole::Member);
    assert!(f.instance.edit_team(&vault).await.success);
    let lena_user = meerschaum_core::users::User::new("lena", None);
    let mut attrs = f
        .instance
        .get_user_attributes(&lena_user)
        .await
        .unwrap()
        .unwrap_or_default();
    attrs.insert(
        "primary_team".into(),
        meerschaum_core::Value::Str("Vault".into()),
    );
    assert!(
        f.instance
            .set_user_attributes(&lena_user, &attrs)
            .await
            .success
    );
    let r = publish(&f, &lena, "owned_lab", "1.1", "v2").await;
    assert_eq!(
        r.status,
        StatusCode::FORBIDDEN,
        "republish across teams: {}",
        r.text()
    );
    assert!(
        !team_plugins(&f, "Vault")
            .await
            .iter()
            .any(|p| p == "owned_lab")
    );
}

#[tokio::test]
async fn a_read_only_user_jwt_cannot_publish_or_delete_a_plugin() {
    let f = isolated_fixture().await;
    let lena = token(&f, "lena").await;
    let r = publish(&f, &lena, "owned", "1.0", "owned archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());

    // Mint a narrow user JWT carrying only `plugins:read` (like an unpack bearer).
    let secret = f.state.secret();
    let user = meerschaum_core::users::User::new("lena", None);
    let credential = meerschaum_server::auth::user_credential(&f.state, &user)
        .await
        .unwrap()
        .unwrap();
    let expires = chrono::Utc::now() + chrono::Duration::minutes(5);
    let mut claims = meerschaum_core::Map::new();
    claims.insert("sub".into(), meerschaum_core::Value::Str("lena".into()));
    claims.insert(
        "scopes".into(),
        meerschaum_core::Value::List(vec![meerschaum_core::Value::Str("plugins:read".into())]),
    );
    claims.insert("type".into(), meerschaum_core::Value::Null);
    claims.insert(
        "exp".into(),
        meerschaum_core::Value::Int(expires.timestamp()),
    );
    claims.insert(
        meerschaum_server::auth::PRINCIPAL_CLAIM.into(),
        meerschaum_core::Value::Str("user".into()),
    );
    claims.insert(
        meerschaum_server::auth::CREDENTIAL_CLAIM.into(),
        meerschaum_core::Value::Str(credential),
    );
    let ro_jwt = format!(
        "Bearer {}",
        meerschaum_server::auth::jwt_encode(&claims, secret)
    );

    // Narrow read-only user JWT can read the plugin, but cannot publish or delete it.
    assert_eq!(
        get(&f, &ro_jwt, "/plugins/owned").await.status,
        StatusCode::OK
    );
    let r = publish(&f, &ro_jwt, "owned", "1.1", "overwrite").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    let r = call(&f, "DELETE", &ro_jwt, "/plugins/owned", None).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(registered(&f, "owned"));

    // A read-only client-credentials token JWT also cannot delete an owned plugin.
    let r = mint(
        &f,
        &lena,
        json!({"label": "ro-del", "scopes": ["plugins:read"]}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let minted = r.json();
    let client_id = minted["id"].as_str().unwrap();
    let client_secret = minted["secret"].as_str().unwrap();
    let form = format!("client_id={client_id}&client_secret={client_secret}");
    let login_r = send(
        &f.app,
        req(
            "POST",
            "/login",
            None,
            Some(("application/x-www-form-urlencoded", form.into_bytes())),
        ),
    )
    .await;
    assert_eq!(login_r.status, StatusCode::OK, "{}", login_r.text());
    let ro_tok_jwt = format!(
        "Bearer {}",
        login_r.json()["access_token"].as_str().unwrap()
    );
    let r = call(&f, "DELETE", &ro_tok_jwt, "/plugins/owned", None).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(registered(&f, "owned"));
}

#[tokio::test]
async fn a_failed_team_release_keeps_the_plugin_and_archive_intact() {
    let f = isolated_fixture().await;
    let lena = token(&f, "lena").await;
    let r = publish(&f, &lena, "keepme", "1.0", "keepme archive").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(team_plugins(&f, "Lab").await, ["keepme"]);

    f.instance.fail_team_edits(true);
    let r = call(&f, "DELETE", &lena, "/plugins/keepme", None).await;
    assert!(!tuple_of(&r).0, "{}", r.text());
    // Plugin registration, archive and grant are all preserved intact so the delete can retry.
    assert!(registered(&f, "keepme"));
    assert_eq!(team_plugins(&f, "Lab").await, ["keepme"]);
    let r = get(&f, &lena, "/plugins/keepme").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.body.as_ref(), b"keepme archive");
}
