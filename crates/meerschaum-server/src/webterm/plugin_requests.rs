//! Terminal requests (ADR 0015): a team terminal's member asks the server to act on a plugin by
//! printing a request ([`meerschaum_core::terminal_request`]); this bridge strips it from the
//! output, checks the member's rights, acts, and replies into the terminal's input, where the
//! replies are inert text. Each [`Verb`] has its own answer:
//!
//! - [`Verb::Install`]: the console's install rule; the plugin must be granted to the terminal's
//!   team and stored on this server (an ungranted and an unknown plugin get the same answer).
//!   It runs an unpack install ([`meerschaum_core::plugin_unpack`]) through
//!   [`ActionsBackend::run_plugin_unpack`].
//! - [`Verb::Delete`]: `DELETE /plugins/{name}` as a full login of the member
//!   (`routes::plugins::delete_as`): same rules, same answers.
//! - [`Verb::Publish`]: the server packages the plugin from the terminal team's plugins
//!   (`super::plugin_package`: the team plugin store, no links, the unpack caps, no native
//!   plugins), then `POST /plugins/{name}` as a full login of the member
//!   (`routes::plugins::publish_as`): same rules, same answers, and the plugin is recorded for
//!   the member's writing team.
//! - [`Verb::DashboardShow`], [`Verb::DashboardPublish`], [`Verb::DashboardWithdraw`]: interactive
//!   public Grafana dashboard actions ([`DashboardPublisher`]) scoped strictly to the terminal's
//!   own `member.team` and authorized for `member.username` as a `TeamRole::Manager`.
//!
//! The member and team are always the session's, never the request's. Every verb shares the
//! member's limits: one request at a time, and at most [`PER_MINUTE`] a minute.
//!
//! [`ActionsBackend::run_plugin_unpack`]: crate::backends::ActionsBackend::run_plugin_unpack

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use meerschaum_connector::PluginRecord;
use meerschaum_core::access as rules;
use meerschaum_core::job_access::JobAccess;
use meerschaum_core::plugin_unpack;
use meerschaum_core::terminal_request::{
    Found, Reply, Scanner, Status, Verb, encode_reply, parse_dashboard_publish_payload,
};
use meerschaum_core::{Map, Value};
use tokio::sync::mpsc;

use super::remote::{Event, Input, QUEUE, Terminal};
use crate::AppState;
use crate::access::Access;
use crate::auth::{self, Scopes};
use crate::backends::{
    DashboardError, DashboardPublisher, NoDashboardPublisher, PublishedDashboard, UnpackJob,
};
use crate::error::ApiError;
use crate::plugin_jobs::{MANAGE_REFUSAL, PluginAction, console_run_record, unpack_env};

/// Requests a member may make in a minute.
pub const PER_MINUTE: usize = 5;

/// The longest job or error message a reply carries.
const MAX_MESSAGE_CHARS: usize = 600;

/// Maximum serialized JSON payload returned for `Verb::DashboardShow`.
const MAX_DASHBOARD_LIST_BYTES: usize = 32 * 1024;

/// The member a team terminal belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// The session's username.
    pub username: String,
    /// The team of the terminal.
    pub team: String,
}

/// How long an answer waits to enqueue a reply on a stalled PTY input channel before giving up.
const REPLY_SEND_TIMEOUT: Duration = Duration::from_secs(2);

/// Wrap a team terminal: requests are taken out of its output and answered in its input.
pub fn intercept(state: AppState, member: Member, terminal: Terminal) -> Terminal {
    intercept_with_dashboards(state, member, terminal, None)
}

/// Wrap a team terminal with an optional Grafana [`DashboardPublisher`] for in-band dashboard
/// management.
pub fn intercept_with_dashboards(
    state: AppState,
    member: Member,
    terminal: Terminal,
    dashboards: Option<Arc<dyn DashboardPublisher>>,
) -> Terminal {
    let Terminal { input, mut events } = terminal;
    // The bridge's sender ends the terminal when it drops: hold only a weak one.
    let replies = input.downgrade();
    let (shown_tx, shown) = mpsc::channel::<Event>(QUEUE);
    let dashboards: Arc<dyn DashboardPublisher> =
        dashboards.unwrap_or_else(|| Arc::new(NoDashboardPublisher));
    tokio::spawn(async move {
        let mut scanner = Scanner::default();
        while let Some(event) = events.recv().await {
            let event = match event {
                Event::Output(text) => {
                    let (text, found) = scanner.push(&text);
                    for request in found {
                        // Admit before spawning so hostile terminal output cannot accumulate
                        // unbounded tasks or block on a stalled PTY input queue.
                        let permit = match Limits::admit(&member.username) {
                            Ok(permit) => permit,
                            Err(refusal) => {
                                try_send_reply(&replies, Status::Refused, refusal.into());
                                continue;
                            }
                        };
                        let Found::Request(verb, payload) = request else {
                            drop(permit);
                            try_send_reply(
                                &replies,
                                Status::Refused,
                                "Invalid terminal request payload.".into(),
                            );
                            continue;
                        };
                        let to = Replies(replies.clone());
                        let (state, member, dashboards) =
                            (state.clone(), member.clone(), dashboards.clone());
                        match verb {
                            Verb::Install => {
                                tokio::spawn(install(state, member, to, permit, payload));
                            }
                            Verb::Delete => {
                                tokio::spawn(delete(state, member, to, permit, payload));
                            }
                            Verb::Publish => {
                                tokio::spawn(publish(state, member, to, permit, payload));
                            }
                            Verb::DashboardShow => {
                                tokio::spawn(dashboard_show(state, member, dashboards, to, permit));
                            }
                            Verb::DashboardPublish => {
                                tokio::spawn(dashboard_publish(
                                    state, member, dashboards, to, permit, payload,
                                ));
                            }
                            Verb::DashboardWithdraw => {
                                tokio::spawn(dashboard_withdraw(
                                    state, member, dashboards, to, permit, payload,
                                ));
                            }
                        }
                    }
                    if text.is_empty() {
                        continue;
                    }
                    Event::Output(text)
                }
                Event::Disconnected => {
                    let held = scanner.flush();
                    if !held.is_empty() && shown_tx.send(Event::Output(held)).await.is_err() {
                        return;
                    }
                    Event::Disconnected
                }
                other => other,
            };
            if shown_tx.send(event).await.is_err() {
                return;
            }
        }
        let held = scanner.flush();
        if !held.is_empty() {
            let _ = shown_tx.send(Event::Output(held)).await;
        }
    });
    Terminal {
        input,
        events: shown,
    }
}

/// Best-effort non-blocking reply for immediate refusals so a stalled PTY never parks tasks.
fn try_send_reply(replies: &mpsc::WeakSender<Input>, status: Status, message: String) {
    if let Some(input) = replies.upgrade() {
        let _ = input.try_send(Input::Stdin(encode_reply(&Reply { status, message })));
    }
}

/// Where an admitted request's answers go: the terminal's input.
#[derive(Clone)]
struct Replies(mpsc::WeakSender<Input>);

impl Replies {
    async fn send(&self, status: Status, message: String) {
        if let Some(input) = self.0.upgrade() {
            let _ = tokio::time::timeout(
                REPLY_SEND_TIMEOUT,
                input.send(Input::Stdin(encode_reply(&Reply { status, message }))),
            )
            .await;
        }
    }
}

/// Answer one admitted install request.
async fn install(state: AppState, member: Member, to: Replies, permit: Permit, name: String) {
    if let Err(refusal) = check(&state, &member, &name).await {
        drop(permit);
        return to.send(Status::Refused, refusal).await;
    }
    let job = match unpack_job(&state, &member, &name).await {
        Ok(job) => job,
        Err(error) => {
            drop(permit);
            return to.send(Status::Failed, error).await;
        }
    };
    to.send(
        Status::Accepted,
        format!("Installing plugin '{name}' on the server..."),
    )
    .await;
    let result = state.actions.run_plugin_unpack(job).await;
    drop(permit);
    if !result.success {
        return to.send(Status::Failed, truncate(&result.message)).await;
    }
    // Revalidate the terminal's team after the unpack finishes in case the grant was revoked
    // while the job was running.
    if let Err(refusal) = check(&state, &member, &name).await {
        return to.send(Status::Refused, refusal).await;
    }
    super::team::note_plugin_change(&member.team);
    to.send(
        Status::Done,
        format!(
            "Installed plugin '{name}'. Reopen the terminal to use it (a fresh shell starts), \
             then run `install required {name}` and `setup plugins {name}` there."
        ),
    )
    .await;
}

/// Answer one admitted delete request: `DELETE /plugins/{name}` as a full login of the member,
/// with the route's answer on a refusal.
async fn delete(state: AppState, member: Member, to: Replies, permit: Permit, name: String) {
    to.send(
        Status::Accepted,
        format!("Deleting plugin '{name}' from this server..."),
    )
    .await;
    let principal = match load_member(&state, &member.username).await {
        Ok(principal) => principal,
        Err(refusal) => return to.send(Status::Refused, refusal).await,
    };
    let deleted = crate::routes::plugins::delete_as(&state, &principal, &name, async || {
        member_access(&state, principal.clone()).await
    })
    .await;
    drop(permit);
    let deletion = match deleted {
        Ok(deletion) => deletion,
        Err(error) => return to.send(Status::Refused, refusal_of(error)).await,
    };
    if !deletion.result.success {
        return to
            .send(Status::Refused, truncate(&deletion.result.message))
            .await;
    }
    if deletion.released_teams.is_empty() {
        return to
            .send(
                Status::Done,
                format!("Deleted plugin '{name}' from this server."),
            )
            .await;
    }
    super::team::note_plugin_change(&member.team);
    for team in &deletion.released_teams {
        super::team::note_plugin_change(team);
    }
    to.send(
        Status::Done,
        format!(
            "Deleted plugin '{name}' from this server and released it from your teams. Reopen \
             the terminal for the change to apply (a fresh shell starts)."
        ),
    )
    .await;
}

/// What a member is told when their rights could not be read.
const UNAVAILABLE: &str = "Could not check your rights; try again later.";

/// The answer of a refused route: its `detail`.
fn refusal_of(error: ApiError) -> String {
    error
        .detail
        .as_ref()
        .and_then(|detail| detail.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| UNAVAILABLE.to_string())
}

/// The terminal's member, read now.
async fn load_member(state: &AppState, username: &str) -> Result<auth::Principal, String> {
    match auth::load_user(state, username).await {
        Ok(Some(principal)) => Ok(principal),
        Ok(None) => Err("Your account no longer exists.".into()),
        Err(_) => Err(UNAVAILABLE.into()),
    }
}

/// The member's rights, read fresh, as the terminal's session has them.
///
/// A team terminal belongs to a console session, and a console session is a password login:
/// it is made only after the password is checked and carries the member's current password
/// credential (the console's `SessionLookup` opens no terminal for a session without it, and
/// executor terminals never reach this bridge). So the member acts as a full login (`*`), which
/// the access model caps with the member's own permissions, as `POST /login` would.
async fn member_access(state: &AppState, principal: auth::Principal) -> Result<Access, ApiError> {
    crate::access::access_of_fresh(state, principal, &Scopes::List(vec!["*".into()])).await
}

/// Answer one admitted publish request: package the plugin from the terminal team's plugins,
/// then `POST /plugins/{name}` as a full login of the member, with the route's answer on a
/// refusal.
async fn publish(state: AppState, member: Member, to: Replies, permit: Permit, name: String) {
    to.send(
        Status::Accepted,
        format!("Publishing plugin '{name}' to this server..."),
    )
    .await;
    let answer = publish_answer(&state, &member, &name).await;
    drop(permit);
    let (status, message) = match answer {
        Ok(message) => (Status::Done, message),
        Err(refusal) => (Status::Refused, truncate(&refusal)),
    };
    to.send(status, message).await;
}

async fn publish_answer(state: &AppState, member: &Member, name: &str) -> Result<String, String> {
    let auth::Principal::User(user) = load_member(state, &member.username).await? else {
        return Err("Your account no longer exists.".into());
    };
    let access = member_access(state, auth::Principal::User(user.clone()))
        .await
        .map_err(|_| UNAVAILABLE.to_string())?;
    crate::routes::plugins::check_user_may_publish(state, &user, &access)
        .await
        .map_err(refusal_of)?;
    // The terminal's plugins directory links to the plugins granted to its team.
    let team = access
        .team_records
        .iter()
        .find(|team| rules::same_team(Some(&team.name), Some(&member.team)))
        .ok_or_else(|| MANAGE_REFUSAL.to_string())?;
    if !team.may_write_plugins() {
        return Err(MANAGE_REFUSAL.into());
    }
    if !team.granted_plugins().iter().any(|p| p == name) {
        return Err(super::plugin_package::not_in_team_plugins(name));
    }
    if let Some(refusal) = crate::routes::plugins::registration_refusal(state) {
        return Err(refusal.message);
    }
    let (root, dirs, owned) = (
        state.config.root_dir.clone(),
        state.config.plugins_dirs.clone(),
        name.to_string(),
    );
    let packaged = tokio::task::spawn_blocking(move || {
        super::plugin_package::package(&root, &dirs, &owned, super::plugin_package::Caps::UNPACK)
    })
    .await
    .map_err(|_| format!("Could not package plugin '{name}'."))??;
    let record = PluginRecord {
        name: name.to_string(),
        ..Default::default()
    };
    // As `register plugins` does: keep the published description. Never publish over it with
    // nothing when it cannot be read.
    let attributes = state
        .instance()
        .get_plugin_attributes(&record)
        .await
        .map_err(|e| {
            format!(
                "Could not read the published attributes of plugin '{name}' ({e}), so it was \
                 not published: try again later."
            )
        })?;
    let publication = crate::routes::plugins::publish_as(
        state,
        &user,
        &access,
        crate::routes::plugins::Release {
            name: name.to_string(),
            version: packaged.version,
            attributes,
            target: None,
            archive: packaged.archive.into(),
        },
    )
    .await
    .map_err(refusal_of)?;
    if !publication.result.success {
        return Err(publication.result.message);
    }
    match publication.team {
        Some(team) if !rules::same_team(Some(&team), Some(&member.team)) => {
            super::team::note_plugin_change(&member.team);
            super::team::note_plugin_change(&team);
            Ok(format!(
                "Published plugin '{name}' to this server and granted it to team '{team}'. \
                 Reopen the terminal for the change to apply (a fresh shell starts)."
            ))
        }
        _ => Ok(format!("Published plugin '{name}' to this server.")),
    }
}

/// The member's right to install `name` into `member.team`'s terminal: for non-administrators,
/// authorization is checked strictly against `member.team` so another team's read-only grant can
/// never be escalated into this terminal's team.
async fn check(state: &AppState, member: &Member, name: &str) -> Result<(), String> {
    let principal = load_member(state, &member.username).await?;
    let access = member_access(state, principal)
        .await
        .map_err(|_| UNAVAILABLE.to_string())?;
    let manages_everything = access.manages_every_plugin();
    let hidden = rules::hidden_plugin_message(name, "this server");
    if !manages_everything {
        let team_record = access
            .team_records
            .iter()
            .find(|team| rules::same_team(Some(&team.name), Some(&member.team)));
        let Some(team_record) = team_record else {
            return Err(MANAGE_REFUSAL.into());
        };
        let may_manage = state.config.actions_non_admin
            && access.has("plugins:read")
            && team_record.may_write_plugins();
        if !may_manage {
            return Err(MANAGE_REFUSAL.into());
        }
        if !team_record.granted_plugins().iter().any(|p| p == name) {
            return Err(hidden);
        }
    }
    let record = PluginRecord {
        name: name.to_string(),
        ..Default::default()
    };
    match state.instance().get_plugin_id(&record).await {
        Ok(Some(_)) => {}
        Ok(None) => return Err(hidden),
        Err(error) => return Err(format!("Could not look up plugin '{name}': {error}")),
    }
    Ok(())
}

/// The member's unpack install of `name`: owned by them, with no `team`, and reading this
/// server's repository with a five-minute `plugins:read` bearer of theirs.
async fn unpack_job(state: &AppState, member: &Member, name: &str) -> Result<UnpackJob, String> {
    let mut properties = Map::new();
    JobAccess::stamp(&mut properties, Some(&member.username), None);
    properties.insert(
        "mrsm_execution".into(),
        Value::Map(console_run_record(
            &member.username,
            name,
            PluginAction::Install,
            true,
        )),
    );
    Ok(UnpackJob {
        name: crate::routes::execute::new_execution_name(),
        sysargs: plugin_unpack::sysargs(name),
        env: unpack_env(state, &member.username, name).await?,
        properties,
    })
}

fn truncate(message: &str) -> String {
    let message = message.trim();
    match message.char_indices().nth(MAX_MESSAGE_CHARS) {
        Some((end, _)) => format!("{}...", &message[..end]),
        None => message.to_string(),
    }
}

/// Encode a bounded list of published dashboards as valid JSON within [`MAX_DASHBOARD_LIST_BYTES`].
fn encode_dashboard_list(mut items: Vec<PublishedDashboard>) -> String {
    while let Ok(encoded) = serde_json::to_string(&items) {
        if encoded.len() <= MAX_DASHBOARD_LIST_BYTES || items.is_empty() {
            return encoded;
        }
        items.pop();
    }
    "[]".into()
}

fn dashboard_error_reply(error: DashboardError) -> (Status, String) {
    let status = if error.existing_copy {
        Status::Conflict
    } else if error.status < 500 {
        Status::Refused
    } else {
        Status::Failed
    };
    (status, truncate(&error.message))
}

/// Answer one admitted `show dashboards` request for `member.team`.
async fn dashboard_show(
    state: AppState,
    member: Member,
    dashboards: Arc<dyn DashboardPublisher>,
    to: Replies,
    permit: Permit,
) {
    to.send(
        Status::Accepted,
        format!("Listing published dashboards for team '{}'...", member.team),
    )
    .await;
    if let Err(refusal) = load_member(&state, &member.username).await {
        drop(permit);
        return to.send(Status::Refused, refusal).await;
    }
    let result = dashboards.list(&member.username, Some(&member.team)).await;
    drop(permit);
    match result {
        Ok(items) => to.send(Status::Done, encode_dashboard_list(items)).await,
        Err(error) => {
            let (status, message) = dashboard_error_reply(error);
            to.send(status, message).await;
        }
    }
}

/// Answer one admitted `publish dashboards` request for `member.team`.
async fn dashboard_publish(
    state: AppState,
    member: Member,
    dashboards: Arc<dyn DashboardPublisher>,
    to: Replies,
    permit: Permit,
    payload: String,
) {
    let Some((uid, overwrite)) = parse_dashboard_publish_payload(&payload) else {
        drop(permit);
        return to
            .send(Status::Refused, "Invalid dashboard publish request.".into())
            .await;
    };
    let uid = uid.to_string();
    to.send(
        Status::Accepted,
        format!("Publishing dashboard '{uid}' for team '{}'...", member.team),
    )
    .await;
    if let Err(refusal) = load_member(&state, &member.username).await {
        drop(permit);
        return to.send(Status::Refused, refusal).await;
    }
    let result = dashboards
        .publish(&member.username, Some(&member.team), &uid, overwrite)
        .await;
    drop(permit);
    match result {
        Ok(outcome) => {
            let encoded = serde_json::to_string(&outcome).unwrap_or_else(|_| {
                format!("Published dashboard '{}': {}", outcome.uid, outcome.url)
            });
            to.send(Status::Done, encoded).await;
        }
        Err(error) => {
            let (status, message) = dashboard_error_reply(error);
            to.send(status, message).await;
        }
    }
}

/// Answer one admitted `withdraw dashboards` request for `member.team`.
async fn dashboard_withdraw(
    state: AppState,
    member: Member,
    dashboards: Arc<dyn DashboardPublisher>,
    to: Replies,
    permit: Permit,
    uid: String,
) {
    to.send(
        Status::Accepted,
        format!(
            "Withdrawing dashboard '{uid}' from team '{}'...",
            member.team
        ),
    )
    .await;
    if let Err(refusal) = load_member(&state, &member.username).await {
        drop(permit);
        return to.send(Status::Refused, refusal).await;
    }
    let result = dashboards
        .withdraw(&member.username, Some(&member.team), &uid)
        .await;
    drop(permit);
    match result {
        Ok(detail) => to.send(Status::Done, truncate(&detail)).await,
        Err(error) => {
            let (status, message) = dashboard_error_reply(error);
            to.send(status, message).await;
        }
    }
}

/// Each member's requests: whether one is running, and when the last minute's were made.
#[derive(Default)]
struct Limits {
    busy: bool,
    made: VecDeque<Instant>,
}

static LIMITS: LazyLock<Mutex<HashMap<String, Limits>>> = LazyLock::new(Default::default);

/// A member's running request; the next may start when it drops.
struct Permit(String);

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(limits) = LIMITS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&self.0)
        {
            limits.busy = false;
        }
    }
}

impl Limits {
    fn admit(username: &str) -> Result<Permit, &'static str> {
        let mut all = LIMITS.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        all.retain(|_, limits| {
            limits
                .made
                .retain(|made| now.duration_since(*made) < Duration::from_secs(60));
            limits.busy || !limits.made.is_empty()
        });
        let limits = all.entry(username.to_string()).or_default();
        if limits.busy {
            return Err(
                "Another terminal request of yours is still running: wait for it to finish.",
            );
        }
        if limits.made.len() >= PER_MINUTE {
            return Err("Too many terminal requests: wait a minute and try again.");
        }
        limits.made.push_back(now);
        limits.busy = true;
        Ok(Permit(username.to_string()))
    }
}
