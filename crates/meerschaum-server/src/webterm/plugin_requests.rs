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
//!   ([`super::plugin_package`]: the team plugin store, no links, the unpack caps, no native
//!   plugins), then `POST /plugins/{name}` as a full login of the member
//!   (`routes::plugins::publish_as`): same rules, same answers, and the plugin is recorded for
//!   the member's writing team.
//!
//! The member is the session's, never the request's: a request carries only a plugin name. Every
//! verb shares the member's limits: one request at a time, and at most [`PER_MINUTE`] a minute.
//!
//! [`ActionsBackend::run_plugin_unpack`]: crate::backends::ActionsBackend::run_plugin_unpack

use std::collections::{HashMap, VecDeque};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use meerschaum_connector::PluginRecord;
use meerschaum_core::access as rules;
use meerschaum_core::job_access::JobAccess;
use meerschaum_core::plugin_unpack;
use meerschaum_core::terminal_request::{Found, Reply, Scanner, Status, Verb, encode_reply};
use meerschaum_core::{Map, Value};
use tokio::sync::mpsc;

use super::remote::{Event, Input, QUEUE, Terminal};
use crate::AppState;
use crate::auth::{self, Scopes};
use crate::backends::UnpackJob;

/// Requests a member may make in a minute.
pub const PER_MINUTE: usize = 5;

/// The longest job message a reply carries.
const MAX_MESSAGE_CHARS: usize = 600;

/// Why a member may not install plugins (the console's `MANAGE_REFUSAL`).
pub const MANAGE_REFUSAL: &str = "Only administrators and team plugin managers can manage plugins.";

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
    let Terminal { input, mut events } = terminal;
    // The bridge's sender ends the terminal when it drops: hold only a weak one.
    let replies = input.downgrade();
    let (shown_tx, shown) = mpsc::channel::<Event>(QUEUE);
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
                        let Found::Request(verb, name) = request else {
                            drop(permit);
                            try_send_reply(
                                &replies,
                                Status::Refused,
                                "Plugin names may only hold letters, digits, `_` and `-`.".into(),
                            );
                            continue;
                        };
                        let to = Replies(replies.clone());
                        let (state, member) = (state.clone(), member.clone());
                        match verb {
                            Verb::Install => {
                                tokio::spawn(install(state, member, to, permit, name));
                            }
                            Verb::Delete => {
                                tokio::spawn(delete(state, member, to, permit, name));
                            }
                            Verb::Publish => {
                                tokio::spawn(publish(state, member, to, permit, name));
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
    let unavailable = || "Could not check your rights; try again later.".to_string();
    let principal = match auth::load_user(&state, &member.username).await {
        Ok(Some(principal)) => principal,
        Ok(None) => {
            return to
                .send(Status::Refused, "Your account no longer exists.".into())
                .await;
        }
        Err(_) => return to.send(Status::Refused, unavailable()).await,
    };
    let full_login = Scopes::List(vec!["*".into()]);
    let deleted = crate::routes::plugins::delete_as(&state, &principal, &name, async || {
        crate::access::access_of_fresh(&state, principal.clone(), &full_login).await
    })
    .await;
    drop(permit);
    let deletion = match deleted {
        Ok(deletion) => deletion,
        Err(error) => {
            let message = error
                .detail
                .as_ref()
                .and_then(|detail| detail.as_str())
                .map(str::to_string)
                .unwrap_or_else(unavailable);
            return to.send(Status::Refused, message).await;
        }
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

/// The answer of a refused route: its `detail`.
fn refusal_of(error: crate::error::ApiError) -> String {
    error
        .detail
        .as_ref()
        .and_then(|detail| detail.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| "Could not check your rights; try again later.".to_string())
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
    let unavailable = || "Could not check your rights; try again later.".to_string();
    let user = match auth::load_user(state, &member.username).await {
        Ok(Some(auth::Principal::User(user))) => user,
        Ok(_) => return Err("Your account no longer exists.".into()),
        Err(_) => return Err(unavailable()),
    };
    let full_login = Scopes::List(vec!["*".into()]);
    let access =
        crate::access::access_of_fresh(state, auth::Principal::User(user.clone()), &full_login)
            .await
            .map_err(|_| unavailable())?;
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
        return Err(format!(
            "Plugin '{name}' is not in your team's plugins. Create or upload it from the \
             Plugins page of the web console first."
        ));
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
    // As `register plugins` does: keep the published description.
    let attributes = state
        .instance()
        .get_plugin_attributes(&record)
        .await
        .unwrap_or_default();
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
    let unavailable =
        |_: crate::error::ApiError| "Could not check your rights; try again later.".to_string();
    let principal = auth::load_user(state, &member.username)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| "Your account no longer exists.".to_string())?;
    let access = crate::access::access_of_fresh(state, principal, &Scopes::List(vec!["*".into()]))
        .await
        .map_err(unavailable)?;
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
        Value::Map(console_run_record(&member.username, name, "install", false)),
    );
    Ok(UnpackJob {
        name: crate::routes::execute::new_execution_name(),
        sysargs: plugin_unpack::sysargs(name),
        env: unpack_env(state, &member.username, name).await?,
        properties,
    })
}

/// The environment of `username`'s unpack install of `name`: [`plugin_unpack::ENV_VAR`] and
/// this server's repository ([`repository_env`]) with a [`plugin_unpack::TOKEN_MINUTES`] bearer.
pub(crate) async fn unpack_env(
    state: &AppState,
    username: &str,
    name: &str,
) -> Result<Vec<(String, String)>, String> {
    Ok(vec![
        (plugin_unpack::ENV_VAR.to_string(), name.to_string()),
        repository_env(state, username, plugin_unpack::TOKEN_MINUTES).await?,
    ])
}

/// [`plugin_unpack::REPOSITORY_VAR`]: this server's internal URL and, unless `--no-auth`, a
/// bearer of `username` that may only read plugins, for `minutes`.
pub(crate) async fn repository_env(
    state: &AppState,
    username: &str,
    minutes: i64,
) -> Result<(String, String), String> {
    let url = crate::tls::internal_url(&state.config);
    let repository = if state.config.no_auth {
        serde_json::json!({ "uri": url })
    } else {
        serde_json::json!({ "uri": url, "api_key": bearer(state, username, minutes).await? })
    };
    Ok((
        plugin_unpack::REPOSITORY_VAR.to_string(),
        repository.to_string(),
    ))
}

/// The console's `mrsm_execution` record of a plugin run (`origin: console_plugins`), which the
/// console's runs table and `plugin_run_record` read.
pub(crate) fn console_run_record(owner: &str, plugin: &str, action: &str, unpack: bool) -> Map {
    let mut record: Map = [
        ("kind", Value::Str("temporary_execution".into())),
        ("origin", Value::Str("console_plugins".into())),
        ("owner", Value::Str(owner.into())),
        ("run_id", Value::Str(uuid::Uuid::new_v4().to_string())),
        ("plugin", Value::Str(plugin.into())),
        ("action", Value::Str(action.into())),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect();
    if unpack {
        record.insert("unpack".into(), Value::Bool(true));
    }
    record
}

/// A bearer of `username` that may only read plugins, for `minutes`.
async fn bearer(state: &AppState, username: &str, minutes: i64) -> Result<String, String> {
    let failed = || "Could not authorize the install.".to_string();
    let Some(auth::Principal::User(user)) = auth::load_user(state, username)
        .await
        .map_err(|_| failed())?
    else {
        return Err(failed());
    };
    let credential = auth::user_credential(state, &user)
        .await
        .map_err(|_| failed())?
        .ok_or_else(failed)?;
    let expires = chrono::Utc::now() + chrono::Duration::minutes(minutes);
    let claims: Map = [
        ("sub", Value::Str(username.into())),
        (
            "scopes",
            Value::List(vec![Value::Str("plugins:read".into())]),
        ),
        ("type", Value::Null),
        ("exp", Value::Int(expires.timestamp())),
        (auth::PRINCIPAL_CLAIM, Value::Str("user".into())),
        (auth::CREDENTIAL_CLAIM, Value::Str(credential)),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect();
    Ok(auth::jwt_encode(&claims, state.secret()))
}

fn truncate(message: &str) -> String {
    let message = message.trim();
    match message.char_indices().nth(MAX_MESSAGE_CHARS) {
        Some((end, _)) => format!("{}...", &message[..end]),
        None => message.to_string(),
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
            return Err("Another plugin request of yours is still running: wait for it to finish.");
        }
        if limits.made.len() >= PER_MINUTE {
            return Err("Too many plugin requests: wait a minute and try again.");
        }
        limits.made.push_back(now);
        limits.busy = true;
        Ok(Permit(username.to_string()))
    }
}
