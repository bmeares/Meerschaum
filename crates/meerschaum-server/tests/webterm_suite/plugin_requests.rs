//! Terminal requests (ADR 0015): a team terminal's output asks for a plugin install, and
//! the bridge answers in its input. These tests drive `webterm::plugin_requests::intercept` over
//! a fake terminal, with an in-memory instance and an actions backend that records the unpack
//! installs it is asked to run.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use meerschaum_connector::{InstanceConnector, PluginRecord};
use meerschaum_core::access::{Team, TeamRole};
use meerschaum_core::terminal_request::{Reply, ReplyReader, Status};
use meerschaum_core::{Map, SuccessTuple, Value as CoreValue};
use meerschaum_server::backends::{
    ActionsBackend, DashboardError, DashboardPublisher, PublishOutcome, PublishedDashboard,
    UnpackJob,
};
use meerschaum_server::plugin_jobs::MANAGE_REFUSAL;
use meerschaum_server::webterm::plugin_requests::{Member, intercept, intercept_with_dashboards};
use meerschaum_server::webterm::remote::{Event, Input, Terminal};
use meerschaum_server::{AppState, ServerConfig};
use serde_json::json;
use tokio::sync::{Notify, mpsc};

use crate::common::{self, MemoryInstance, SECRET, req, send};

const REQUEST: &str = "\x1b]7701;mrsm.install;gauge\x07";

/// Records the unpack installs; each ends with `result`, after `hold` is released when set.
#[derive(Default)]
struct Unpacks {
    jobs: Mutex<Vec<UnpackJob>>,
    started: Notify,
    result: Mutex<Option<SuccessTuple>>,
    hold: Mutex<Option<Arc<Notify>>>,
}

#[async_trait]
impl ActionsBackend for Unpacks {
    fn list(&self) -> Vec<String> {
        Vec::new()
    }

    async fn execute(&self, _: &str, _: Map) -> SuccessTuple {
        panic!("a terminal request never runs an action")
    }

    async fn run_plugin_unpack(&self, job: UnpackJob) -> SuccessTuple {
        self.jobs.lock().unwrap().push(job);
        self.started.notify_one();
        let hold = self.hold.lock().unwrap().clone();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        self.result
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| SuccessTuple::ok("Successfully installed plugin 'gauge'."))
    }
}

struct Fixture {
    state: AppState,
    app: axum::Router,
    instance: Arc<MemoryInstance>,
    unpacks: Arc<Unpacks>,
    _dir: tempfile::TempDir,
}

fn map(value: serde_json::Value) -> Map {
    serde_json::from_value::<CoreValue>(value).unwrap().to_map()
}

/// An isolated team `name` of `members` that lists `plugins`.
async fn team(f: &Fixture, name: &str, members: &[&str], plugins_write: bool, plugins: &[&str]) {
    let mut team = Team::new(name);
    for username in members {
        f.instance.seed_user(username, "pw", None);
        team.add_member(username, TeamRole::Member);
    }
    team.attributes = map(json!({
        "isolated": true,
        "plugins_write": plugins_write,
        "plugins": plugins,
    }));
    let result = f.instance.register_team(&mut team).await;
    assert!(result.success, "{result}");
}

/// A server storing plugins `gauge` and `vault_tool` (registered, with archives).
async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let instance = Arc::new(MemoryInstance::new("fixture"));
    let admin = instance.seed_user("admin", "pass", Some("admin"));
    let cfg: ServerConfig = common::config(dir.path());
    let unpacks = Arc::new(Unpacks::default());
    let state = AppState::builder(cfg, instance.clone())
        .secret(SECRET.to_vec())
        .actions(unpacks.clone())
        .build()
        .unwrap();
    std::fs::create_dir_all(&state.config.plugins_archives_path).unwrap();
    for name in ["gauge", "vault_tool"] {
        let record = PluginRecord {
            name: name.into(),
            version: Some("1.0.0".into()),
            user_id: Some(CoreValue::Int(admin)),
            ..Default::default()
        };
        assert!(instance.register_plugin(&record, false).await.success);
        std::fs::write(
            state
                .config
                .plugins_archives_path
                .join(format!("{name}.tar.gz")),
            format!("{name} archive"),
        )
        .unwrap();
    }
    Fixture {
        app: meerschaum_server::app(state.clone()),
        state,
        instance,
        unpacks,
        _dir: dir,
    }
}

/// A member's team terminal: what its programs print, what the member sees, and its input.
struct Term {
    printed: mpsc::Sender<Event>,
    shown: Terminal,
    input: mpsc::Receiver<Input>,
    replies: ReplyReader,
}

impl Term {
    fn open(f: &Fixture, username: &str) -> Term {
        let (input_tx, input) = mpsc::channel(16);
        let (printed, events) = mpsc::channel(16);
        let shown = intercept(
            f.state.clone(),
            Member {
                username: username.into(),
                team: "Lab".into(),
            },
            Terminal {
                input: input_tx,
                events,
            },
        );
        Term {
            printed,
            shown,
            input,
            replies: ReplyReader::default(),
        }
    }

    async fn print(&self, text: &str) {
        self.printed.send(Event::Output(text.into())).await.unwrap();
    }

    /// The next output the member sees.
    async fn shown(&mut self) -> String {
        match tokio::time::timeout(Duration::from_secs(5), self.shown.events.recv()).await {
            Ok(Some(Event::Output(text))) => text,
            other => panic!("expected output, got {other:?}"),
        }
    }

    /// The next reply written into the terminal's input.
    async fn reply(&mut self) -> Reply {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), self.input.recv()).await {
                Ok(Some(Input::Stdin(text))) => {
                    if let Some(reply) = self.replies.push(text.as_bytes()).into_iter().next() {
                        return reply;
                    }
                }
                other => panic!("expected a reply, got {other:?}"),
            }
        }
    }

    /// Whether anything was written into the terminal's input within a moment.
    async fn quiet(&mut self) -> bool {
        tokio::time::timeout(Duration::from_millis(300), self.input.recv())
            .await
            .is_err()
    }
}

fn jobs(f: &Fixture) -> Vec<UnpackJob> {
    f.unpacks.jobs.lock().unwrap().clone()
}

fn env<'a>(job: &'a UnpackJob, key: &str) -> &'a str {
    job.env
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .unwrap_or_else(|| panic!("no {key} in {:?}", job.env))
}

#[tokio::test]
async fn a_member_installs_a_granted_plugin_from_their_team_terminal() {
    let f = fixture().await;
    team(&f, "Lab", &["lena"], true, &["gauge"]).await;
    let mut term = Term::open(&f, "lena");

    term.print(&format!("before{REQUEST}after")).await;
    assert_eq!(term.shown().await, "beforeafter");

    let accepted = term.reply().await;
    assert_eq!(accepted.status, Status::Accepted, "{accepted:?}");
    let done = term.reply().await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    assert!(done.message.contains("Reopen the terminal"), "{done:?}");
    assert!(!done.message.contains("`exit`"), "{done:?}");

    let jobs = jobs(&f);
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0];
    assert_eq!(
        job.sysargs,
        ["install", "plugins", "gauge", "-r", "api:this_server"]
    );
    assert_eq!(env(job, "MRSM_PLUGIN_UNPACK"), "gauge");
    // The member's job, private to them: no team, so it runs outside the team's scope.
    assert_eq!(
        job.properties.get("owner"),
        Some(&CoreValue::Str("lena".into()))
    );
    assert!(
        matches!(job.properties.get("team"), None | Some(CoreValue::Null)),
        "{:?}",
        job.properties
    );
    let execution = job.properties.get("mrsm_execution").unwrap().to_map();
    assert_eq!(
        execution.get("origin"),
        Some(&CoreValue::Str("console_plugins".into()))
    );
    assert_eq!(
        execution.get("plugin"),
        Some(&CoreValue::Str("gauge".into()))
    );
    assert_eq!(
        execution.get("action"),
        Some(&CoreValue::Str("install".into()))
    );

    // Its bearer reads the granted plugin, and nothing else.
    let repository: serde_json::Value =
        serde_json::from_str(env(job, "MRSM_API_THIS_SERVER")).unwrap();
    assert!(repository["uri"].as_str().unwrap().starts_with("http"));
    let bearer = format!("Bearer {}", repository["api_key"].as_str().unwrap());
    let archive = send(&f.app, req("GET", "/plugins/gauge", Some(&bearer), None)).await;
    assert_eq!(archive.status, StatusCode::OK, "{}", archive.text());
    assert_eq!(archive.text(), "gauge archive");
    let other = send(
        &f.app,
        req("GET", "/plugins/vault_tool", Some(&bearer), None),
    )
    .await;
    assert_ne!(other.status, StatusCode::OK, "{}", other.text());
    // PARITY: a refused delete is v4's `200` with a failed tuple.
    let delete = send(&f.app, req("DELETE", "/plugins/gauge", Some(&bearer), None)).await;
    assert_ne!(delete.json()[0], json!(true), "{}", delete.text());
    let archive = send(&f.app, req("GET", "/plugins/gauge", Some(&bearer), None)).await;
    assert_eq!(archive.status, StatusCode::OK, "{}", archive.text());
}

#[tokio::test]
async fn the_member_is_the_sessions_never_the_requests() {
    let f = fixture().await;
    team(&f, "Lab", &["liam"], true, &["gauge"]).await;
    let mut term = Term::open(&f, "liam");

    term.print("\x1b]7701;mrsm.install;gauge;user=admin\x07")
        .await;
    let refused = term.reply().await;
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    term.print("\x1b]7701;mrsm.install;gauge -r api:main\x07")
        .await;
    assert_eq!(term.reply().await.status, Status::Refused);
    assert!(jobs(&f).is_empty());

    term.print(REQUEST).await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    assert_eq!(term.reply().await.status, Status::Done);
    let jobs = jobs(&f);
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].properties.get("owner"),
        Some(&CoreValue::Str("liam".into()))
    );
}

#[tokio::test]
async fn an_ungranted_and_an_unknown_plugin_get_the_same_answer() {
    let f = fixture().await;
    team(&f, "Vault", &["vic"], true, &["vault_tool"]).await;
    let mut term = Term::open(&f, "vic");

    term.print(REQUEST).await;
    let ungranted = term.reply().await;
    term.print("\x1b]7701;mrsm.install;ghost\x07").await;
    let unknown = term.reply().await;
    assert_eq!(ungranted.status, Status::Refused);
    assert_eq!(unknown.status, Status::Refused);
    assert_eq!(
        ungranted.message.replace("'gauge'", "'ghost'"),
        unknown.message,
        "{ungranted:?} {unknown:?}"
    );
    assert!(jobs(&f).is_empty());
}

#[tokio::test]
async fn a_member_whose_teams_may_not_write_plugins_is_refused() {
    let f = fixture().await;
    team(&f, "Annex", &["nora"], false, &["gauge"]).await;
    let mut term = Term::open(&f, "nora");

    term.print(REQUEST).await;
    let refused = term.reply().await;
    assert_eq!(refused.status, Status::Refused);
    assert_eq!(refused.message, MANAGE_REFUSAL);
    assert!(jobs(&f).is_empty());
}

#[tokio::test]
async fn a_failed_install_says_why() {
    let f = fixture().await;
    team(&f, "Lab", &["lou"], true, &["gauge"]).await;
    *f.unpacks.result.lock().unwrap() = Some(SuccessTuple::fail(
        "Plugin 'gauge' is a native plugin, which needs a build.",
    ));
    let mut term = Term::open(&f, "lou");

    term.print(REQUEST).await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let failed = term.reply().await;
    assert_eq!(failed.status, Status::Failed);
    assert!(failed.message.contains("native plugin"), "{failed:?}");
}

#[tokio::test]
async fn a_grant_on_another_team_cannot_be_escalated_into_this_terminal_team() {
    let f = fixture().await;
    // `gauge` is granted only to read-only team Ref; Lab (where the terminal runs, with
    // `plugins_write: true`) does not list `gauge`. The bridge must refuse and never grant
    // `gauge` to Lab.
    team(&f, "Ref", &["rae"], false, &["gauge"]).await;
    team(&f, "Lab", &["rae"], true, &[]).await;
    let mut term = Term::open(&f, "rae");

    term.print(REQUEST).await;
    let refused = term.reply().await;
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    assert!(
        refused.message.contains("may not exist") || refused.message.contains("may not be granted"),
        "{refused:?}"
    );
    assert!(jobs(&f).is_empty());
    let lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    assert!(
        !lab.granted_plugins().iter().any(|p| p == "gauge"),
        "Lab gained Ref's plugin grant: {:?}",
        lab.granted_plugins()
    );
}

#[tokio::test]
async fn flooding_requests_with_a_stalled_pty_input_stays_bounded() {
    let f = fixture().await;
    team(&f, "Lab", &["flood"], true, &["gauge"]).await;
    let hold = Arc::new(Notify::new());
    *f.unpacks.hold.lock().unwrap() = Some(hold.clone());
    let mut term = Term::open(&f, "flood");

    // Flood 200 requests without draining stdin: the bridge must not hang or spawn unbounded tasks.
    let burst = REQUEST.repeat(200);
    term.print(&burst).await;
    // Still responsive to ordinary output right away.
    term.print("alive").await;
    assert_eq!(term.shown().await, "alive");
    // The accepted reply can exhaust its send timeout before the unpack starts.
    tokio::time::timeout(Duration::from_secs(10), f.unpacks.started.notified())
        .await
        .expect("the admitted unpack should start even with stalled terminal input");
    assert_eq!(jobs(&f).len(), 1);
    hold.notify_one();
}

#[tokio::test]
async fn requests_are_found_across_writes_and_other_output_is_untouched() {
    let f = fixture().await;
    team(&f, "Lab", &["lars"], true, &["gauge"]).await;
    let mut term = Term::open(&f, "lars");

    // A title and a colour pass through; a split request is still one request.
    let title = "\x1b]0;my title\x07\x1b[31mred\x1b[0m";
    term.print(title).await;
    assert_eq!(term.shown().await, title);
    let (head, tail) = REQUEST.split_at(9);
    term.print(&format!("a{head}")).await;
    assert_eq!(term.shown().await, "a");
    term.print(&format!("{tail}b")).await;
    assert_eq!(term.shown().await, "b");
    assert_eq!(term.reply().await.status, Status::Accepted);
    assert_eq!(term.reply().await.status, Status::Done);

    // An oversized request is shown as it was and asks for nothing.
    let oversized = format!("\x1b]7701;mrsm.install;{}\x07", "g".repeat(200));
    term.print(&oversized).await;
    let mut seen = String::new();
    while seen.len() < oversized.len() {
        seen.push_str(&term.shown().await);
    }
    assert_eq!(seen, oversized);
    assert!(term.quiet().await);
    assert_eq!(jobs(&f).len(), 1);
}

#[tokio::test]
async fn one_install_at_a_time_and_five_requests_a_minute() {
    let f = fixture().await;
    team(&f, "Lab", &["lia"], true, &["gauge"]).await;
    let hold = Arc::new(Notify::new());
    *f.unpacks.hold.lock().unwrap() = Some(hold.clone());
    let mut term = Term::open(&f, "lia");

    term.print(REQUEST).await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    // A second terminal of the same member waits for the first install too.
    let mut other = Term::open(&f, "lia");
    other.print(REQUEST).await;
    let busy = other.reply().await;
    assert_eq!(busy.status, Status::Refused);
    assert!(busy.message.contains("still running"), "{busy:?}");
    hold.notify_one();
    assert_eq!(term.reply().await.status, Status::Done);

    *f.unpacks.hold.lock().unwrap() = None;
    for _ in 0..4 {
        term.print(REQUEST).await;
        assert_eq!(term.reply().await.status, Status::Accepted);
        assert_eq!(term.reply().await.status, Status::Done);
    }
    term.print(REQUEST).await;
    let limited = term.reply().await;
    assert_eq!(limited.status, Status::Refused);
    assert!(limited.message.contains("Too many"), "{limited:?}");
    assert_eq!(jobs(&f).len(), 5);
}

#[tokio::test]
async fn the_terminal_ends_when_its_bridge_lets_go() {
    let f = fixture().await;
    let (input_tx, mut input) = mpsc::channel::<Input>(4);
    let (_printed, events) = mpsc::channel::<Event>(4);
    let shown = intercept(
        f.state.clone(),
        Member {
            username: "anyone".into(),
            team: "Lab".into(),
        },
        Terminal {
            input: input_tx,
            events,
        },
    );
    drop(shown);
    // The bridge held the only strong sender: the backend sees its input close.
    let closed = tokio::time::timeout(Duration::from_secs(5), input.recv()).await;
    assert!(matches!(closed, Ok(None)), "{closed:?}");
}

// ---------------------------------------------------------------------------------------------
// `delete plugins` (the `mrsm.delete` verb)
// ---------------------------------------------------------------------------------------------

fn delete_request(name: &str) -> String {
    format!("\x1b]7701;mrsm.delete;{name}\x07")
}

/// `username` publishes plugin `name` (registered as theirs, with an archive).
async fn publish(f: &Fixture, username: &str, name: &str) {
    let user_id = f
        .instance
        .get_user_id(&meerschaum_core::users::User::new(username, None))
        .await
        .unwrap()
        .unwrap();
    let record = PluginRecord {
        name: name.into(),
        version: Some("1.0.0".into()),
        user_id: Some(user_id),
        ..Default::default()
    };
    assert!(f.instance.register_plugin(&record, false).await.success);
    std::fs::write(
        f.state
            .config
            .plugins_archives_path
            .join(format!("{name}.tar.gz")),
        format!("{name} archive"),
    )
    .unwrap();
}

/// What `DELETE /plugins/{name}` answers `username`: the tuple's message, or the error's detail.
async fn api_delete(f: &Fixture, username: &str, name: &str) -> (bool, String) {
    let bearer = common::login(&f.app, username, "pw", None).await;
    let response = send(
        &f.app,
        req("DELETE", &format!("/plugins/{name}"), Some(&bearer), None),
    )
    .await;
    let body = response.json();
    match body.as_array() {
        Some(tuple) => (
            tuple[0].as_bool().unwrap(),
            tuple[1].as_str().unwrap().to_string(),
        ),
        None => (false, body["detail"].as_str().unwrap().to_string()),
    }
}

async fn registered(f: &Fixture, name: &str) -> bool {
    let record = PluginRecord {
        name: name.into(),
        ..Default::default()
    };
    f.instance.get_plugin_id(&record).await.unwrap().is_some()
}

#[tokio::test]
async fn a_member_deletes_their_own_plugin_from_their_team_terminal() {
    let f = fixture().await;
    team(&f, "Lab", &["dana"], true, &["dana_tool", "gauge"]).await;
    publish(&f, "dana", "dana_tool").await;
    let mut term = Term::open(&f, "dana");

    term.print(&format!("before{}after", delete_request("dana_tool")))
        .await;
    assert_eq!(term.shown().await, "beforeafter");
    assert_eq!(term.reply().await.status, Status::Accepted);
    let done = term.reply().await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    assert!(
        done.message.contains("Deleted plugin 'dana_tool'"),
        "{done:?}"
    );
    assert!(done.message.contains("Reopen the terminal"), "{done:?}");

    assert!(!registered(&f, "dana_tool").await);
    assert!(
        !f.state
            .config
            .plugins_archives_path
            .join("dana_tool.tar.gz")
            .exists()
    );
    // As an API delete: the plugin is released from the member's writing team.
    let lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    assert_eq!(lab.granted_plugins(), ["gauge"]);
    assert!(registered(&f, "gauge").await);
    assert!(jobs(&f).is_empty());

    // A plugin no team of theirs lists changes no grant: nothing to reopen.
    publish(&f, "dana", "dana_draft").await;
    term.print(&delete_request("dana_draft")).await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let done = term.reply().await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    assert!(!done.message.contains("Reopen"), "{done:?}");
    assert!(!registered(&f, "dana_draft").await);
}

/// The final reply to a delete request (after its `Accepted`).
async fn delete_answer(term: &mut Term, name: &str) -> Reply {
    term.print(&delete_request(name)).await;
    let accepted = term.reply().await;
    assert_eq!(accepted.status, Status::Accepted, "{accepted:?}");
    term.reply().await
}

#[tokio::test]
async fn deleting_another_owners_or_an_unknown_plugin_gets_the_apis_answer() {
    let f = fixture().await;
    team(&f, "Lab", &["dax"], true, &["gauge"]).await;
    let mut term = Term::open(&f, "dax");

    for name in ["gauge", "ghost"] {
        let refused = delete_answer(&mut term, name).await;
        assert_eq!(refused.status, Status::Refused, "{refused:?}");
        let (success, message) = api_delete(&f, "dax", name).await;
        assert!(!success);
        assert_eq!(refused.message, message, "{name}");
    }
    assert!(registered(&f, "gauge").await);
    let lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    assert_eq!(lab.granted_plugins(), ["gauge"]);
}

#[tokio::test]
async fn a_member_whose_teams_may_not_write_plugins_cannot_delete_as_by_the_api() {
    let f = fixture().await;
    team(&f, "Annex", &["nell"], false, &[]).await;
    publish(&f, "nell", "nell_tool").await;
    let mut term = Term::open(&f, "nell");

    let refused = delete_answer(&mut term, "nell_tool").await;
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    let (success, message) = api_delete(&f, "nell", "nell_tool").await;
    assert!(!success);
    assert_eq!(refused.message, message);
    assert!(registered(&f, "nell_tool").await);
}

#[tokio::test]
async fn deletes_share_the_install_limits() {
    let f = fixture().await;
    team(&f, "Lab", &["dot"], true, &["gauge"]).await;
    let hold = Arc::new(Notify::new());
    *f.unpacks.hold.lock().unwrap() = Some(hold.clone());
    let mut term = Term::open(&f, "dot");

    term.print(REQUEST).await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    term.print(&delete_request("gauge")).await;
    let busy = term.reply().await;
    assert_eq!(busy.status, Status::Refused);
    assert!(busy.message.contains("still running"), "{busy:?}");
    hold.notify_one();
    assert_eq!(term.reply().await.status, Status::Done);

    // One install and three deletes, then a fifth request: five a minute in all.
    *f.unpacks.hold.lock().unwrap() = None;
    for _ in 0..3 {
        let refused = delete_answer(&mut term, "ghost").await;
        assert_eq!(refused.status, Status::Refused);
    }
    term.print(REQUEST).await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    assert_eq!(term.reply().await.status, Status::Done);
    term.print(&delete_request("gauge")).await;
    let limited = term.reply().await;
    assert_eq!(limited.status, Status::Refused);
    assert!(limited.message.contains("Too many"), "{limited:?}");
    assert!(registered(&f, "gauge").await);
}

// ---------------------------------------------------------------------------------------------
// `register plugins` (the `mrsm.publish` verb)
// ---------------------------------------------------------------------------------------------

fn publish_request(name: &str) -> String {
    format!("\x1b]7701;mrsm.publish;{name}\x07")
}

/// Write `files` of a plugin into the team plugin store (as the console's authoring does).
fn author(f: &Fixture, files: &[(&str, &str)]) {
    let store = f.state.config.root_dir.join("team_plugins");
    for (relative, text) in files {
        let path = store.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
}

/// The final reply to a publish request (after its `Accepted`).
async fn publish_answer(term: &mut Term, name: &str) -> Reply {
    term.print(&publish_request(name)).await;
    let accepted = term.reply().await;
    assert_eq!(accepted.status, Status::Accepted, "{accepted:?}");
    term.reply().await
}

/// The members of the stored archive of plugin `name`.
fn stored_members(f: &Fixture, name: &str) -> Vec<String> {
    let bytes = std::fs::read(
        f.state
            .config
            .plugins_archives_path
            .join(format!("{name}.tar.gz")),
    )
    .unwrap();
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(bytes.as_slice()));
    let mut names: Vec<String> = tar
        .entries()
        .unwrap()
        .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

async fn owner_of(f: &Fixture, name: &str) -> Option<String> {
    let record = PluginRecord {
        name: name.into(),
        ..Default::default()
    };
    f.instance.get_plugin_username(&record).await.unwrap()
}

#[tokio::test]
async fn a_member_publishes_their_team_plugin_from_their_team_terminal() {
    let f = fixture().await;
    team(&f, "Lab", &["penny"], true, &["penny_tool", "gauge"]).await;
    author(
        &f,
        &[
            ("penny_tool/__init__.py", "__version__ = '2.0.1'\n"),
            ("penny_tool/sub/util.py", "x = 1\n"),
            ("penny_tool/__pycache__/junk.pyc", "junk"),
        ],
    );
    let mut term = Term::open(&f, "penny");

    term.print(&format!("before{}after", publish_request("penny_tool")))
        .await;
    assert_eq!(term.shown().await, "beforeafter");
    assert_eq!(term.reply().await.status, Status::Accepted);
    let done = term.reply().await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    assert!(
        done.message.contains("Published plugin 'penny_tool'"),
        "{done:?}"
    );

    // Registered as the member, with the source's version and the packaged files.
    assert_eq!(owner_of(&f, "penny_tool").await.as_deref(), Some("penny"));
    let record = PluginRecord {
        name: "penny_tool".into(),
        ..Default::default()
    };
    assert_eq!(
        f.instance
            .get_plugin_version(&record)
            .await
            .unwrap()
            .as_deref(),
        Some("2.0.1")
    );
    assert_eq!(
        stored_members(&f, "penny_tool"),
        ["penny_tool/__init__.py", "penny_tool/sub/util.py"]
    );
    // Recorded for the member's writing team, as an API publish is.
    let lab = f.instance.get_team("Lab").await.unwrap().unwrap();
    assert!(lab.granted_plugins().iter().any(|p| p == "penny_tool"));

    // Republishing their own plugin keeps its description.
    let mut described = record.clone();
    described.user_id = f
        .instance
        .get_user_id(&meerschaum_core::users::User::new("penny", None))
        .await
        .unwrap();
    described.version = Some("2.0.1".into());
    described.attributes = map(json!({"description": "Counts things."}));
    assert!(f.instance.register_plugin(&described, true).await.success);
    author(&f, &[("penny_tool/__init__.py", "__version__ = '2.0.2'\n")]);
    let done = publish_answer(&mut term, "penny_tool").await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    assert_eq!(
        f.instance
            .get_plugin_version(&record)
            .await
            .unwrap()
            .as_deref(),
        Some("2.0.2")
    );
    let attributes = f.instance.get_plugin_attributes(&record).await.unwrap();
    assert_eq!(
        attributes.get("description").and_then(CoreValue::as_str),
        Some("Counts things.")
    );
    assert!(jobs(&f).is_empty());
}

#[tokio::test]
async fn publishing_another_owners_plugin_gets_the_apis_answer() {
    let f = fixture().await;
    // `gauge` is the administrator's, granted to the team and unpacked into its plugins.
    team(&f, "Lab", &["pia"], true, &["gauge"]).await;
    author(&f, &[("gauge/__init__.py", "__version__ = '9.9'\n")]);
    let mut term = Term::open(&f, "pia");

    let refused = publish_answer(&mut term, "gauge").await;
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    assert_eq!(refused.message, "User 'pia' cannot edit plugin 'gauge'.");
    assert_eq!(owner_of(&f, "gauge").await.as_deref(), Some("admin"));
    let archive = f.state.config.plugins_archives_path.join("gauge.tar.gz");
    assert_eq!(std::fs::read_to_string(archive).unwrap(), "gauge archive");
}

#[tokio::test]
async fn a_terminal_publishes_only_its_teams_plain_plugins() {
    let f = fixture().await;
    team(&f, "Lab", &["pat"], true, &["pat_link", "pat_native"]).await;
    // In the store but not granted to the terminal's team: not in its plugins directory.
    author(&f, &[("pat_other/__init__.py", "")]);
    // A link in the plugin, to a file outside the store.
    author(&f, &[("pat_link/__init__.py", "")]);
    let outside = f.state.config.root_dir.join("secret.txt");
    std::fs::write(&outside, "password").unwrap();
    std::os::unix::fs::symlink(
        &outside,
        f.state
            .config
            .root_dir
            .join("team_plugins/pat_link/data.py"),
    )
    .unwrap();
    // A native plugin needs a build.
    author(&f, &[("pat_native.rs", "//! native\n")]);
    let mut term = Term::open(&f, "pat");

    for (name, expected) in [
        ("pat_other", "is not in your team's plugins"),
        ("pat_link", "holds a link ('pat_link/data.py')"),
        ("pat_native", "native plugin"),
    ] {
        let refused = publish_answer(&mut term, name).await;
        assert_eq!(refused.status, Status::Refused, "{name}: {refused:?}");
        assert!(refused.message.contains(expected), "{name}: {refused:?}");
        assert!(!registered(&f, name).await, "{name}");
    }
}

#[tokio::test]
async fn a_member_whose_teams_may_not_write_plugins_cannot_publish() {
    let f = fixture().await;
    team(&f, "Annex", &["nia"], false, &["nia_tool"]).await;
    author(&f, &[("nia_tool/__init__.py", "")]);
    let mut term = Term::open(&f, "nia");
    let refused = publish_answer(&mut term, "nia_tool").await;
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    assert!(refused.message.contains("may write plugins"), "{refused:?}");
    assert!(!registered(&f, "nia_tool").await);
}

#[tokio::test]
async fn a_publish_whose_published_attributes_cannot_be_read_is_refused() {
    let f = fixture().await;
    team(&f, "Lab", &["pearl"], true, &["pearl_tool"]).await;
    author(&f, &[("pearl_tool/__init__.py", "__version__ = '1.0'\n")]);
    let mut term = Term::open(&f, "pearl");
    let done = publish_answer(&mut term, "pearl_tool").await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    let record = PluginRecord {
        name: "pearl_tool".into(),
        ..Default::default()
    };
    let mut described = record.clone();
    described.user_id = f
        .instance
        .get_user_id(&meerschaum_core::users::User::new("pearl", None))
        .await
        .unwrap();
    described.version = Some("1.0".into());
    described.attributes = map(json!({"description": "Keeps things."}));
    assert!(f.instance.register_plugin(&described, true).await.success);

    // A republish never replaces the description with nothing.
    author(&f, &[("pearl_tool/__init__.py", "__version__ = '1.1'\n")]);
    f.instance.fail_plugin_attribute_reads(true);
    let refused = publish_answer(&mut term, "pearl_tool").await;
    f.instance.fail_plugin_attribute_reads(false);
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    assert!(
        refused
            .message
            .contains("Could not read the published attributes")
            && refused.message.contains("try again later"),
        "{refused:?}"
    );
    assert_eq!(
        f.instance
            .get_plugin_version(&record)
            .await
            .unwrap()
            .as_deref(),
        Some("1.0")
    );
    let attributes = f.instance.get_plugin_attributes(&record).await.unwrap();
    assert_eq!(
        attributes.get("description").and_then(CoreValue::as_str),
        Some("Keeps things.")
    );
}

// ---------------------------------------------------------------------------------------------
// Interactive public Grafana dashboards (`mrsm.dashboard.*` verbs)
// ---------------------------------------------------------------------------------------------

type DashboardCall = (String, String, Option<String>, String);

#[derive(Default)]
struct FakeDashboards {
    managers: Mutex<Vec<(String, String)>>,
    published: Mutex<Vec<PublishedDashboard>>,
    calls: Mutex<Vec<DashboardCall>>,
}

impl FakeDashboards {
    fn allow_manager(&self, username: &str, team: &str) {
        self.managers
            .lock()
            .unwrap()
            .push((username.into(), team.into()));
    }

    fn is_manager(&self, username: &str, team: Option<&str>) -> Result<String, DashboardError> {
        let team = team.ok_or_else(|| DashboardError::new(400, "Specify a team."))?;
        let ok = self
            .managers
            .lock()
            .unwrap()
            .iter()
            .any(|(u, t)| u == username && t.eq_ignore_ascii_case(team));
        if !ok {
            return Err(DashboardError::new(
                403,
                format!("You must be a Manager of team '{team}' to manage its public dashboards."),
            ));
        }
        Ok(team.to_string())
    }
}

#[async_trait]
impl DashboardPublisher for FakeDashboards {
    async fn list(
        &self,
        username: &str,
        team: Option<&str>,
    ) -> Result<Vec<PublishedDashboard>, DashboardError> {
        self.calls.lock().unwrap().push((
            "list".into(),
            username.into(),
            team.map(str::to_string),
            String::new(),
        ));
        let team = self.is_manager(username, team)?;
        Ok(self
            .published
            .lock()
            .unwrap()
            .iter()
            .filter(|d| d.team.eq_ignore_ascii_case(&team))
            .cloned()
            .collect())
    }

    async fn check_existing(
        &self,
        username: &str,
        team: Option<&str>,
        uid: &str,
    ) -> Result<Option<PublishedDashboard>, DashboardError> {
        let team = self.is_manager(username, team)?;
        Ok(self
            .published
            .lock()
            .unwrap()
            .iter()
            .find(|d| d.team.eq_ignore_ascii_case(&team) && d.uid == uid)
            .cloned())
    }

    async fn publish(
        &self,
        username: &str,
        team: Option<&str>,
        uid: &str,
        overwrite: bool,
    ) -> Result<PublishOutcome, DashboardError> {
        self.calls.lock().unwrap().push((
            format!("publish:{overwrite}"),
            username.into(),
            team.map(str::to_string),
            uid.into(),
        ));
        let team = self.is_manager(username, team)?;
        let mut items = self.published.lock().unwrap();
        let existing = items
            .iter()
            .position(|d| d.team.eq_ignore_ascii_case(&team) && d.uid == uid);
        if existing.is_some() && !overwrite {
            return Err(DashboardError::existing(format!(
                "Dashboard '{uid}' is already published for team '{team}'."
            )));
        }
        let team_id = "00000000-0000-4000-8000-000000000001".to_string();
        let url = format!("/grafana/published/{team_id}/{uid}/d/{uid}/view?kiosk");
        let replaced = existing.is_some();
        if let Some(ix) = existing {
            items[ix].title = format!("{uid} updated");
        } else {
            items.push(PublishedDashboard {
                team: team.clone(),
                team_id: team_id.clone(),
                uid: uid.to_string(),
                title: format!("{uid} title"),
                url: url.clone(),
            });
        }
        Ok(PublishOutcome {
            team,
            team_id,
            uid: uid.to_string(),
            url,
            replaced,
        })
    }

    async fn withdraw(
        &self,
        username: &str,
        team: Option<&str>,
        uid: &str,
    ) -> Result<String, DashboardError> {
        self.calls.lock().unwrap().push((
            "withdraw".into(),
            username.into(),
            team.map(str::to_string),
            uid.into(),
        ));
        let team = self.is_manager(username, team)?;
        let mut items = self.published.lock().unwrap();
        let Some(ix) = items
            .iter()
            .position(|d| d.team.eq_ignore_ascii_case(&team) && d.uid == uid)
        else {
            return Err(DashboardError::new(
                404,
                format!("Dashboard '{uid}' is not currently published for team '{team}'."),
            ));
        };
        items.remove(ix);
        Ok(format!(
            "Withdrew public dashboard '{uid}' from team '{team}'."
        ))
    }
}

fn open_with_dashboards(
    f: &Fixture,
    username: &str,
    dashboards: Option<Arc<dyn DashboardPublisher>>,
) -> Term {
    let (input_tx, input) = mpsc::channel(16);
    let (printed, events) = mpsc::channel(16);
    let shown = intercept_with_dashboards(
        f.state.clone(),
        Member {
            username: username.into(),
            team: "Lab".into(),
        },
        Terminal {
            input: input_tx,
            events,
        },
        dashboards,
    );
    Term {
        printed,
        shown,
        input,
        replies: ReplyReader::default(),
    }
}

#[tokio::test]
async fn a_manager_publishes_lists_and_withdraws_dashboards_from_their_team_terminal() {
    let f = fixture().await;
    team(&f, "Lab", &["mara"], true, &[]).await;
    let fake = Arc::new(FakeDashboards::default());
    fake.allow_manager("mara", "Lab");
    let mut term = open_with_dashboards(&f, "mara", Some(fake.clone()));

    // First publish -> Done with PublishOutcome JSON.
    term.print("before\x1b]7701;mrsm.dashboard.publish;rivers\x07after")
        .await;
    assert_eq!(term.shown().await, "beforeafter");
    assert_eq!(term.reply().await.status, Status::Accepted);
    let done = term.reply().await;
    assert_eq!(done.status, Status::Done, "{done:?}");
    let outcome: PublishOutcome = serde_json::from_str(&done.message).unwrap();
    assert_eq!(outcome.team, "Lab");
    assert_eq!(outcome.uid, "rivers");
    assert!(!outcome.replaced);

    // Second publish without `;overwrite` -> Conflict.
    term.print("\x1b]7701;mrsm.dashboard.publish;rivers\x07")
        .await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let conflict = term.reply().await;
    assert_eq!(conflict.status, Status::Conflict, "{conflict:?}");

    // Publish with `;overwrite` -> Done with replaced=true.
    term.print("\x1b]7701;mrsm.dashboard.publish;rivers;overwrite\x07")
        .await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let updated = term.reply().await;
    assert_eq!(updated.status, Status::Done, "{updated:?}");
    let outcome: PublishOutcome = serde_json::from_str(&updated.message).unwrap();
    assert!(outcome.replaced);

    // Show dashboards -> Done with JSON list.
    term.print("\x1b]7701;mrsm.dashboard.show;\x07").await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let listed = term.reply().await;
    assert_eq!(listed.status, Status::Done, "{listed:?}");
    let items: Vec<PublishedDashboard> = serde_json::from_str(&listed.message).unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].uid, "rivers");
    assert_eq!(items[0].title, "rivers updated");

    // Withdraw -> Done.
    term.print("\x1b]7701;mrsm.dashboard.withdraw;rivers\x07")
        .await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let withdrawn = term.reply().await;
    assert_eq!(withdrawn.status, Status::Done, "{withdrawn:?}");
    assert!(withdrawn.message.contains("Withdrew"), "{withdrawn:?}");

    // Every call was scoped strictly to ("mara", Some("Lab")).
    for (_, user, team, _) in fake.calls.lock().unwrap().iter() {
        assert_eq!(user, "mara");
        assert_eq!(team.as_deref(), Some("Lab"));
    }
}

#[tokio::test]
async fn non_manager_and_hostile_dashboard_terminal_requests_are_refused() {
    let f = fixture().await;
    team(&f, "Lab", &["milo"], true, &[]).await;
    let fake = Arc::new(FakeDashboards::default());
    let mut term = open_with_dashboards(&f, "milo", Some(fake.clone()));

    // Hostile team-injection and non-empty show payloads are rejected before calling the backend.
    for wire in [
        "\x1b]7701;mrsm.dashboard.show;Other\x07",
        "\x1b]7701;mrsm.dashboard.publish;rivers;team=Other\x07",
        "\x1b]7701;mrsm.dashboard.withdraw;../rivers\x07",
    ] {
        term.print(wire).await;
        let refused = term.reply().await;
        assert_eq!(refused.status, Status::Refused, "{wire:?}: {refused:?}");
    }
    assert!(fake.calls.lock().unwrap().is_empty());

    // Non-manager gets Refused naming Manager role.
    term.print("\x1b]7701;mrsm.dashboard.publish;rivers\x07")
        .await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let refused = term.reply().await;
    assert_eq!(refused.status, Status::Refused, "{refused:?}");
    assert!(refused.message.contains("Manager"), "{refused:?}");

    // Without a configured publisher (`None`), terminal requests refuse cleanly.
    let mut no_pub = open_with_dashboards(&f, "milo", None);
    no_pub.print("\x1b]7701;mrsm.dashboard.show;\x07").await;
    assert_eq!(no_pub.reply().await.status, Status::Accepted);
    let disabled = no_pub.reply().await;
    assert_eq!(disabled.status, Status::Refused, "{disabled:?}");
    assert!(disabled.message.contains("not enabled"), "{disabled:?}");
}

#[tokio::test]
async fn large_dashboard_list_is_bounded_to_valid_json() {
    let f = fixture().await;
    team(&f, "Lab", &["maya"], true, &[]).await;
    let fake = Arc::new(FakeDashboards::default());
    fake.allow_manager("maya", "Lab");
    {
        let mut items = fake.published.lock().unwrap();
        for i in 0..400 {
            items.push(PublishedDashboard {
                team: "Lab".into(),
                team_id: "00000000-0000-4000-8000-000000000001".into(),
                uid: format!("dash-{i:04}"),
                title: format!("Long Dashboard Title Number {i:04} With Extra Descriptive Text"),
                url: format!(
                    "/grafana/published/00000000-0000-4000-8000-000000000001/dash-{i:04}/d/dash-{i:04}/view?kiosk"
                ),
            });
        }
    }
    let mut term = open_with_dashboards(&f, "maya", Some(fake));
    term.print("\x1b]7701;mrsm.dashboard.show;\x07").await;
    assert_eq!(term.reply().await.status, Status::Accepted);
    let reply = term.reply().await;
    assert_eq!(reply.status, Status::Done);
    assert!(
        reply.message.len() <= 32 * 1024,
        "len={}",
        reply.message.len()
    );
    let parsed: Vec<PublishedDashboard> = serde_json::from_str(&reply.message).unwrap();
    assert!(
        parsed.len() > 20 && parsed.len() < 400,
        "count={}",
        parsed.len()
    );
}
