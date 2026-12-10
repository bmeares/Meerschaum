//! Terminal requests (ADR 0015): a team terminal's member asks for a plugin install by
//! printing a request ([`meerschaum_core::terminal_request`]); this bridge strips it from the
//! output, checks the member's rights as the console does, and runs an unpack install
//! ([`meerschaum_core::plugin_unpack`]) through [`ActionsBackend::run_plugin_unpack`]. The
//! replies go into the terminal's input, where they are inert text.
//!
//! - The member is the session's, never the request's: a request carries only a plugin name.
//! - The plugin must be granted to the member's teams and stored on this server; an ungranted
//!   and an unknown plugin get the same answer.
//! - One install at a time per member, and at most [`PER_MINUTE`] requests a minute.
//!
//! [`ActionsBackend::run_plugin_unpack`]: crate::backends::ActionsBackend::run_plugin_unpack

use std::collections::{HashMap, VecDeque};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use meerschaum_connector::PluginRecord;
use meerschaum_core::access as rules;
use meerschaum_core::job_access::JobAccess;
use meerschaum_core::plugin_unpack;
use meerschaum_core::terminal_request::{Found, Reply, Scanner, Status, encode_reply};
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
                        tokio::spawn(answer(
                            state.clone(),
                            member.clone(),
                            replies.clone(),
                            request,
                        ));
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

/// Answer one request in the terminal's input.
async fn answer(state: AppState, member: Member, replies: mpsc::WeakSender<Input>, request: Found) {
    let send = |status: Status, message: String| {
        let replies = replies.clone();
        async move {
            if let Some(input) = replies.upgrade() {
                let _ = input
                    .send(Input::Stdin(encode_reply(&Reply { status, message })))
                    .await;
            }
        }
    };
    let permit = match Limits::admit(&member.username) {
        Ok(permit) => permit,
        Err(refusal) => return send(Status::Refused, refusal.into()).await,
    };
    let Found::Install(name) = request else {
        return send(
            Status::Refused,
            "Plugin names may only hold letters, digits, `_` and `-`.".into(),
        )
        .await;
    };
    let claim_team = match check(&state, &member, &name).await {
        Ok(team) => team,
        Err(refusal) => return send(Status::Refused, refusal).await,
    };
    let job = match unpack_job(&state, &member, &name).await {
        Ok(job) => job,
        Err(error) => return send(Status::Failed, error).await,
    };
    send(
        Status::Accepted,
        format!("Installing plugin '{name}' on the server..."),
    )
    .await;
    let result = state.actions.run_plugin_unpack(job).await;
    drop(permit);
    if !result.success {
        return send(Status::Failed, truncate(&result.message)).await;
    }
    if let Some(team) = claim_team
        && let Err(error) = crate::routes::plugins::teams::claim(&state, &team, &name).await
    {
        // The console's rule: the install stands, and the member learns it was not recorded.
        let message = format!(
            "Installed plugin '{name}', but it could not be recorded for team '{team}': {error}"
        );
        return send(Status::Failed, truncate(&message)).await;
    }
    super::team::note_plugin_install(&member.team);
    send(
        Status::Done,
        format!(
            "Installed plugin '{name}'. Reopen the terminal to use it (a fresh shell starts), \
             then run `install required {name}` and `setup plugins {name}` there."
        ),
    )
    .await;
}

/// The member's right to install `name`, as the console's Plugins page checks it; the team to
/// record the plugin for (`None` for an administrator).
async fn check(state: &AppState, member: &Member, name: &str) -> Result<Option<String>, String> {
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
    if !manages_everything {
        let may_manage = state.config.actions_non_admin
            && access.has("plugins:read")
            && rules::can_write_plugins(&access.principal);
        if !may_manage {
            return Err(MANAGE_REFUSAL.into());
        }
    }
    let hidden = rules::hidden_plugin_message(name, "this server");
    // A team's plugin manager installs only their teams' plugins (the console's `can_manage`).
    if !manages_everything && !access.principal.grants.plugins.contains(name) {
        return Err(hidden);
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
    Ok(crate::routes::plugins::teams::writing_team(&access))
}

/// The member's unpack install of `name`: owned by them, with no `team`, and reading this
/// server's repository with a five-minute `plugins:read` bearer of theirs.
async fn unpack_job(state: &AppState, member: &Member, name: &str) -> Result<UnpackJob, String> {
    let mut env = vec![(plugin_unpack::ENV_VAR.to_string(), name.to_string())];
    let url = crate::tls::internal_url(&state.config);
    let repository = if state.config.no_auth {
        serde_json::json!({ "uri": url })
    } else {
        serde_json::json!({ "uri": url, "api_key": bearer(state, &member.username).await? })
    };
    env.push((
        plugin_unpack::REPOSITORY_VAR.to_string(),
        repository.to_string(),
    ));
    let job_name = format!(
        "execute-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    let mut properties = Map::new();
    JobAccess::stamp(&mut properties, Some(&member.username), None);
    let execution: Map = [
        ("kind", Value::Str("temporary_execution".into())),
        ("origin", Value::Str("console_plugins".into())),
        ("owner", Value::Str(member.username.clone())),
        ("run_id", Value::Str(uuid::Uuid::new_v4().to_string())),
        ("plugin", Value::Str(name.into())),
        ("action", Value::Str("install".into())),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect();
    properties.insert("mrsm_execution".into(), Value::Map(execution));
    Ok(UnpackJob {
        name: job_name,
        sysargs: plugin_unpack::sysargs(name),
        env,
        properties,
    })
}

/// A bearer of `username` that may only read plugins, for [`plugin_unpack::TOKEN_MINUTES`].
async fn bearer(state: &AppState, username: &str) -> Result<String, String> {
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
    let expires = chrono::Utc::now() + chrono::Duration::minutes(plugin_unpack::TOKEN_MINUTES);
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
            return Err("Another plugin install of yours is still running: wait for it to finish.");
        }
        if limits.made.len() >= PER_MINUTE {
            return Err("Too many plugin install requests: wait a minute and try again.");
        }
        limits.made.push_back(now);
        limits.busy = true;
        Ok(Permit(username.to_string()))
    }
}
