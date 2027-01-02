//! `POST /execute/plugins/{name}`: the console's plugin actions, admitted and started by the
//! server for the caller. These tests drive the route over an in-memory instance, with a jobs
//! backend that records the runs it is asked to start.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::StatusCode;
use meerschaum_connector::{InstanceConnector, PluginRecord};
use meerschaum_core::access::{Team, TeamRole};
use meerschaum_core::{Map, SuccessTuple, Value as CoreValue};
use meerschaum_server::backends::{ActionsBackend, UnpackJob};
use meerschaum_server::{AppState, ServerConfig};
use serde_json::json;

use crate::common::fakes::RecordingJobs;
use crate::common::{self, MemoryInstance, SECRET, login, req, send};

/// Records the plugin runs it starts on the host.
#[derive(Default)]
struct Unpacks {
    started: Mutex<Vec<UnpackJob>>,
}

#[async_trait]
impl ActionsBackend for Unpacks {
    fn list(&self) -> Vec<String> {
        Vec::new()
    }

    async fn execute(&self, _: &str, _: Map) -> SuccessTuple {
        panic!("a plugin action never runs an action in the server")
    }

    async fn start_plugin_run(&self, job: UnpackJob) -> SuccessTuple {
        self.started.lock().unwrap().push(job);
        SuccessTuple::ok("Started.")
    }
}

struct Fixture {
    unpacks: Arc<Unpacks>,
    app: axum::Router,
    instance: Arc<MemoryInstance>,
    jobs: Arc<RecordingJobs>,
    _dir: tempfile::TempDir,
}

fn map(value: serde_json::Value) -> Map {
    serde_json::from_value::<CoreValue>(value).unwrap().to_map()
}

/// A server storing plugins `gauge` and `vault_tool`.
async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let instance = Arc::new(MemoryInstance::new("fixture"));
    let admin = instance.seed_user("admin", "pass", Some("admin"));
    let mut cfg: ServerConfig = common::config(dir.path());
    cfg.plugins_dirs = vec![dir.path().join("plugins")];
    cfg.no_webterm = false;
    cfg.registration_plugins = true;
    let jobs = Arc::new(RecordingJobs::default());
    let unpacks = Arc::new(Unpacks::default());
    let state = AppState::builder(cfg, instance.clone())
        .secret(SECRET.to_vec())
        .jobs(jobs.clone())
        .actions(unpacks.clone())
        .build()
        .unwrap();
    for name in ["gauge", "vault_tool"] {
        let record = PluginRecord {
            name: name.into(),
            version: Some("1.0.0".into()),
            user_id: Some(CoreValue::Int(admin)),
            ..Default::default()
        };
        assert!(instance.register_plugin(&record, false).await.success);
    }
    Fixture {
        app: meerschaum_server::app(state),
        instance,
        unpacks,
        jobs,
        _dir: dir,
    }
}

/// A team `name` of `members` that lists `plugins`; returns a bearer of its first member.
async fn team(
    f: &Fixture,
    name: &str,
    members: &[&str],
    isolated: bool,
    plugins_write: bool,
    plugins: &[&str],
) -> String {
    let mut team = Team::new(name);
    for username in members {
        f.instance.seed_user(username, "pw", None);
        team.add_member(username, TeamRole::Member);
    }
    team.attributes = map(json!({
        "isolated": isolated,
        "plugins_write": plugins_write,
        "plugins": plugins,
    }));
    let result = f.instance.register_team(&mut team).await;
    assert!(result.success, "{result}");
    login(&f.app, members[0], "pw", None).await
}

async fn act(f: &Fixture, bearer: &str, plugin: &str, body: serde_json::Value) -> common::Resp {
    send(
        &f.app,
        req(
            "POST",
            &format!("/execute/plugins/{plugin}"),
            Some(bearer),
            Some(("application/json", body.to_string().into_bytes())),
        ),
    )
    .await
}

fn started(f: &Fixture) -> Vec<UnpackJob> {
    f.unpacks.started.lock().unwrap().clone()
}

fn created(f: &Fixture) -> Vec<common::fakes::CreatedJob> {
    f.jobs.created.lock().unwrap().clone()
}

/// The `(name, sysargs, properties)` of the only job created.
fn only(f: &Fixture) -> (String, Vec<String>, Map) {
    let jobs = created(f);
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    let (name, sysargs, properties) = jobs.into_iter().next().unwrap();
    (name, sysargs, properties.unwrap())
}

fn text(properties: &Map, key: &str) -> Option<String> {
    properties
        .get(key)
        .and_then(CoreValue::as_str)
        .map(str::to_string)
}

#[tokio::test]
async fn an_isolated_member_installs_by_unpacking_as_their_own_run() {
    let f = fixture().await;
    let lena = team(&f, "Lab", &["lena"], true, true, &["gauge"]).await;

    let r = act(&f, &lena, "gauge", json!({"action": "install"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert!(created(&f).is_empty());
    let runs = started(&f);
    assert_eq!(runs.len(), 1);
    let UnpackJob {
        name,
        sysargs,
        env,
        properties,
    } = runs[0].clone();
    assert_eq!(r.json()["job"], json!(name));
    assert!(name.starts_with("execute-"), "{name}");
    assert_eq!(
        sysargs,
        ["install", "plugins", "gauge", "-r", "api:this_server"]
    );
    let var = |key: &str| env.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
    assert_eq!(var("MRSM_PLUGIN_UNPACK").as_deref(), Some("gauge"));
    let repository: serde_json::Value =
        serde_json::from_str(&var("MRSM_API_THIS_SERVER").unwrap()).unwrap();
    assert!(repository["api_key"].is_string(), "{repository}");
    // Their run, outside the team's scope (no team).
    assert_eq!(text(&properties, "owner").as_deref(), Some("lena"));
    assert!(
        matches!(properties.get("team"), None | Some(CoreValue::Null)),
        "{properties:?}"
    );
    let execution = properties.get("mrsm_execution").unwrap().to_map();
    assert_eq!(
        text(&execution, "origin").as_deref(),
        Some("console_plugins")
    );
    assert_eq!(text(&execution, "owner").as_deref(), Some("lena"));
    assert_eq!(text(&execution, "plugin").as_deref(), Some("gauge"));
    assert_eq!(text(&execution, "action").as_deref(), Some("install"));
    assert_eq!(execution.get("unpack"), Some(&CoreValue::Bool(true)));

    let r = act(&f, &lena, "gauge", json!({"action": "reinstall"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(
        started(&f)[1].sysargs,
        [
            "install",
            "plugins",
            "gauge",
            "-r",
            "api:this_server",
            "--force"
        ]
    );
}

#[tokio::test]
async fn an_isolated_member_uninstalls_in_their_team() {
    let f = fixture().await;
    let lena = team(&f, "Lab", &["lena"], true, true, &["gauge"]).await;

    let r = act(&f, &lena, "gauge", json!({"action": "uninstall"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let (name, sysargs, properties) = only(&f);
    assert_eq!(r.json()["job"], json!(name));
    assert_eq!(sysargs, ["uninstall", "plugins", "gauge", "--yes"]);
    assert!(properties.get("env").is_none(), "{properties:?}");
    assert_eq!(text(&properties, "owner").as_deref(), Some("lena"));
    assert_eq!(text(&properties, "team").as_deref(), Some("Lab"));
    let execution = properties.get("mrsm_execution").unwrap().to_map();
    assert_eq!(
        text(&execution, "origin").as_deref(),
        Some("console_plugins")
    );
    assert_eq!(text(&execution, "action").as_deref(), Some("uninstall"));
}

#[tokio::test]
async fn an_ungranted_and_an_unknown_plugin_get_the_same_answer() {
    let f = fixture().await;
    let vic = team(&f, "Vault", &["vic"], true, true, &["vault_tool"]).await;

    let ungranted = act(&f, &vic, "gauge", json!({"action": "install"})).await;
    let unknown = act(&f, &vic, "ghost", json!({"action": "install"})).await;
    assert_eq!(ungranted.status, unknown.status);
    assert_ne!(ungranted.status, StatusCode::OK);
    assert_eq!(
        ungranted.json()["message"]
            .as_str()
            .unwrap()
            .replace("'gauge'", "'ghost'"),
        unknown.json()["message"].as_str().unwrap(),
    );
    assert!(created(&f).is_empty() && started(&f).is_empty());
}

#[tokio::test]
async fn a_member_whose_teams_may_not_write_plugins_is_refused() {
    let f = fixture().await;
    let nora = team(&f, "Annex", &["nora"], true, false, &["gauge"]).await;

    let r = act(&f, &nora, "gauge", json!({"action": "install"})).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert_eq!(
        r.json()["message"],
        json!("Only administrators and team plugin managers can manage plugins.")
    );
    assert!(created(&f).is_empty() && started(&f).is_empty());
}

#[tokio::test]
async fn the_request_holds_only_an_action() {
    let f = fixture().await;
    let lena = team(&f, "Lab", &["lena"], true, true, &["gauge"]).await;

    for body in [
        json!({"action": "install", "sysargs": ["install", "plugins", "gauge"]}),
        json!({"action": "install", "repository": "api:main"}),
        json!({"action": "setup"}),
        json!(["install"]),
    ] {
        let r = act(&f, &lena, "gauge", body.clone()).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{body} {}", r.text());
    }
    let r = act(&f, &lena, "..", json!({"action": "install"})).await;
    assert_ne!(r.status, StatusCode::OK, "{}", r.text());
    assert!(created(&f).is_empty() && started(&f).is_empty());
}

#[tokio::test]
async fn execute_still_refuses_plugin_installs_without_team_execution() {
    let f = fixture().await;
    let lena = team(&f, "Lab", &["lena"], true, true, &["gauge"]).await;

    for sysargs in [
        json!(["install", "plugins", "gauge", "-r", "api:this_server"]),
        json!(["uninstall", "plugins", "gauge", "--yes"]),
    ] {
        let r = send(
            &f.app,
            req(
                "POST",
                "/execute",
                Some(&lena),
                Some((
                    "application/json",
                    json!({"sysargs": sysargs}).to_string().into_bytes(),
                )),
            ),
        )
        .await;
        assert_ne!(r.status, StatusCode::OK, "{sysargs} {}", r.text());
    }
    assert!(created(&f).is_empty() && started(&f).is_empty());
}

#[tokio::test]
async fn an_administrator_installs_from_this_server_with_a_read_only_bearer() {
    let f = fixture().await;
    let admin = login(&f.app, "admin", "pass", None).await;

    let r = act(&f, &admin, "gauge", json!({"action": "install"})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert!(created(&f).is_empty());
    let runs = started(&f);
    assert_eq!(runs.len(), 1);
    let job = &runs[0];
    assert_eq!(
        job.sysargs,
        ["install", "plugins", "gauge", "-r", "api:this_server"]
    );
    // A full install: no unpack restriction, only the repository.
    assert_eq!(job.env.len(), 1, "{:?}", job.env);
    assert_eq!(job.env[0].0, "MRSM_API_THIS_SERVER");
    let repository: serde_json::Value = serde_json::from_str(&job.env[0].1).unwrap();
    assert!(repository["uri"].is_string(), "{repository}");
    assert_eq!(text(&job.properties, "owner").as_deref(), Some("admin"));

    let r = act(&f, &admin, "gauge", json!({"action": "update"})).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text());
    assert!(
        r.json()["message"]
            .as_str()
            .unwrap()
            .contains("was not installed from a repository"),
        "{}",
        r.text()
    );
}

#[tokio::test]
async fn build_requires_authoring_rights_and_runs_only_the_named_verification() {
    let f = fixture().await;
    let admin = login(&f.app, "admin", "pass", None).await;
    let member = team(&f, "Lab", &["lena"], true, true, &["gauge"]).await;
    let plugins = f._dir.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    std::fs::write(plugins.join("gauge.rs"), "").unwrap();
    let build = json!({"action":"build"});
    assert_eq!(
        act(&f, &member, "gauge", build.clone()).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        act(&f, &admin, "-h", build.clone()).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(act(&f, &admin, "gauge", build).await.status, StatusCode::OK);
    let (_, args, properties) = only(&f);
    assert_eq!(args, ["verify", "plugins", "gauge"]);
    assert_eq!(
        text(properties["mrsm_execution"].as_map().unwrap(), "action").as_deref(),
        Some("build")
    );
    assert!(started(&f).is_empty());
}

#[tokio::test]
async fn build_is_refused_for_non_administrators_and_isolated_teams() {
    let f = fixture().await;
    let writer = team(&f, "Lab", &["lena"], false, true, &["gauge"]).await;
    let isolated = team(&f, "Vault", &["vic"], true, true, &["vault_tool"]).await;
    let plugins = f._dir.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    std::fs::write(plugins.join("gauge.rs"), "").unwrap();
    let team_plugins = f._dir.path().join("team_plugins");
    std::fs::create_dir_all(&team_plugins).unwrap();
    std::fs::write(team_plugins.join("vault_tool.rs"), "").unwrap();
    let build = json!({"action": "build"});
    assert_eq!(
        act(&f, &writer, "gauge", build.clone()).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        act(&f, &isolated, "vault_tool", build).await.status,
        StatusCode::FORBIDDEN
    );
    assert!(created(&f).is_empty());
    assert!(started(&f).is_empty());
}
