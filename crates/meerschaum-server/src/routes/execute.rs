//! Automatic execution workers (`POST /execute`), terminal Exec validation, and retained runs.
//!
//! Pipe management and Pipeline runs create jobs through the shared supervisor and follow SSE
//! logs. Dashboard Exec instead validates policy at `/execute/validate` and types into its
//! existing terminal. It never starts a second worker.
//!
//! Every route answers in the v5 shape (`{"success": bool, "message": str, ...}` with real
//! status codes, [`crate::envelope`]). `POST /execute` names its job's log stream
//! (`/logs/{name}/stream`) only when this server serves it, and otherwise `null` with the
//! log routes that remain (`logs`: `/logs/{name}`, when the `jobs` route group is served).
//!
//! Explicit `mrsm_execution` metadata identifies temporary workers independently of their names.
//! Creator/administrator visibility applies to metadata and every log transport. Legacy
//! `execute-*` records retain that visibility rule. Successful output lasts 24 hours, failed
//! output 7 days, and archived summaries 30 days by default. Startup and periodic cleanup leave
//! active work untouched; a completed worker may be promoted into a persistent Job.

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::routing::{get, post};
use meerschaum_core::{Map, Value};
use serde_json::{Value as Json, json};

use super::jobs::clean_sysargs;
use super::{Ctx, body_bytes};
use crate::auth::{Principal, is_user_allowed_to_execute_console, scoped_auth_if_private};
use crate::backends::CreateJob;
use crate::config::ServerConfig;
use crate::envelope;
use crate::error::{ApiError, ApiResult};
use crate::routes::pipes::parse_json_body;
use crate::state::AppState;

mod capabilities;
mod plugin_runs;

/// Register `POST /execute` (part of the `actions` route group).
pub fn routes(app: Router<AppState>, _cfg: &ServerConfig) -> Router<AppState> {
    app.route("/execute", post(execute))
        .route("/execute/policy", get(policy))
        .route("/execute/capabilities", get(capabilities::get))
        .route("/execute/validate", post(validate_terminal_command))
        .route("/execute/runs", get(run_summaries))
        .route("/execute/runs/{name}/retain", post(retain_run))
        .route("/execute/plugins/{name}", post(plugin_runs::start))
}

/// The job property that records who started an `execute-*` job.
pub const OWNER_KEY: &str = "mrsm_owner";

/// The name prefix of the jobs `POST /execute` starts.
pub const JOB_PREFIX: &str = "execute-";

/// How a caller is recorded as the owner of a job: the user name, `token:<id>` for a token (none
/// for `--no-auth`, where everyone is an administrator).
pub fn owner_label(principal: Option<&Principal>) -> Option<String> {
    match principal? {
        Principal::Execution(identity) => owner_label(identity.current.auth.as_ref()),
        Principal::User(user) => Some(user.username.clone()),
        Principal::Token(token) => Some(format!(
            "token:{}",
            token.id.map(|id| id.to_string()).unwrap_or_default()
        )),
    }
}

/// Whether the caller may see the job `name` (whose metadata is `meta`): an `execute-*` job is its
/// creator's and the administrators'; any other job (one nobody started through the console) is
/// visible as before. A job created before the owner was recorded has no owner and stays with the
/// administrators.
pub fn job_visible_to(admin: bool, caller: Option<&str>, name: &str, meta: Option<&Json>) -> bool {
    let temporary = meta
        .and_then(|m| m.pointer("/daemon/properties/mrsm_execution/kind"))
        .and_then(Json::as_str)
        .map(|k| k == "temporary_execution")
        .unwrap_or_else(|| name.starts_with(JOB_PREFIX));
    if admin || !temporary {
        return true;
    }
    let owner = meta
        .and_then(|m| m.pointer(&format!("/daemon/properties/{OWNER_KEY}")))
        .and_then(Json::as_str);
    owner.is_some() && caller == owner
}

/// `GET /execute/policy`: what the console may offer and what non-administrators may run
/// ([`crate::execute_policy`]). Not secret; behind the bearer only when the server is `--private`.
async fn policy(ctx: Ctx) -> ApiResult {
    scoped_auth_if_private(&ctx.state, &ctx.headers, &[]).await?;
    let policy = crate::execute_policy::policy_json();
    let fields = policy.as_object().cloned().unwrap_or_default();
    Ok(envelope::ok("The console's execute policy.", fields))
}

/// Authorize terminal Exec without starting another execution worker.
async fn validate_terminal_command(ctx: Ctx, body: Body) -> ApiResult {
    let caller = crate::access::require(
        &ctx.state,
        &ctx.headers,
        &["actions:execute", "jobs:execute", "jobs:write"],
    )
    .await?;
    let principal = caller.auth.clone();
    if !caller.no_auth && !caller.full_admin() {
        let allowed = is_user_allowed_to_execute_console(&ctx.state, principal.as_ref()).await;
        if !allowed.success {
            return Err(ApiError::new(403, allowed.message));
        }
    }
    let body = parse_json_body(&body_bytes(body, ctx.state.config.limits.body).await?)?
        .unwrap_or(Json::Null);
    let items = body
        .get("sysargs")
        .and_then(Json::as_array)
        .ok_or_else(|| ApiError::missing(&["body", "sysargs"]))?;
    let args = items
        .iter()
        .map(|value| value.as_str().map(str::to_string))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| ApiError::new(422, "sysargs must contain strings"))?;
    if args.is_empty() {
        return Err(ApiError::new(422, "sysargs is empty"));
    }
    if matches!(caller.auth.as_ref(), Some(Principal::Execution(_))) {
        crate::executor::terminal::api_command(&ctx.state, &caller, &args).await?;
        return Ok(envelope::ok(
            "You may run this API-only command.",
            serde_json::Map::new(),
        ));
    }
    if !caller.no_auth && !caller.full_admin() {
        crate::execute_policy::check_command(
            &ctx.state,
            &caller,
            &args,
            crate::execute_policy::Place::Job,
        )
        .await
        .map_err(|message| ApiError::new(403, message))?;
        // The pipes the command selects (the access model).
        crate::execute_access::check(&ctx.state, &caller, &args).await?;
    }
    // 5.1: a command allowed only as team execution: a job started for it must carry the mark
    // (`mrsm_team_execution`) so that it runs only in the team's sandbox.
    let mut fields = serde_json::Map::new();
    if let crate::execute_policy::SystemCommands::TeamOnly { team } =
        crate::execute_policy::may_run_system_commands(&ctx.state, &caller).await
    {
        fields.insert("team_execution".into(), json!(true));
        fields.insert("team".into(), json!(team));
    }
    Ok(envelope::ok("You may run this command.", fields))
}

/// Retained summaries are owner filtered and redact the same secrets as Job metadata.
async fn run_summaries(ctx: Ctx) -> ApiResult {
    let access = crate::access::require(&ctx.state, &ctx.headers, &["jobs:read"]).await?;
    let runs = ctx.state.config.root_dir.join("runs");
    // Every record is a file to read: off the async workers.
    let mut records = tokio::task::spawn_blocking(move || {
        let mut records = Vec::new();
        let Ok(files) = std::fs::read_dir(runs) else {
            return records;
        };
        for file in files.flatten() {
            if file.path().extension().and_then(|v| v.to_str()) != Some("json") {
                continue;
            }
            let Some(record) = std::fs::read(file.path())
                .ok()
                .and_then(|v| serde_json::from_slice::<Json>(&v).ok())
            else {
                continue;
            };
            let Some(name) = record["name"].as_str() else {
                continue;
            };
            if !super::jobs::can_see(&access, name, record.get("metadata")) {
                continue;
            }
            records.push(record);
        }
        records
    })
    .await
    .map_err(|_| ApiError::unavailable("Could not read the retained executions."))?;
    let teams = if records.iter().any(|record| {
        record
            .get("metadata")
            .is_some_and(super::jobs::registered_team)
    }) {
        ctx.state.instance().get_teams().await.map_err(|_| {
            ApiError::unavailable("Could not resolve retained execution team identities.")
        })?
    } else {
        Vec::new()
    };
    for record in &mut records {
        if let Some(meta) = record.get_mut("metadata") {
            super::jobs::project_team_names(meta, &teams);
            crate::redact::redact_job_meta(meta);
        }
    }
    records.sort_by(|a, b| b["ended"].as_str().cmp(&a["ended"].as_str()));
    let message = format!(
        "Found {} retained execution{}.",
        records.len(),
        if records.len() == 1 { "" } else { "s" }
    );
    Ok(envelope::ok_with(message, "runs", json!(records)))
}

async fn retain_run(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    let _maintenance = ctx.state.execution_maintenance.lock().await;
    let access = crate::access::require(&ctx.state, &ctx.headers, &["jobs:write"]).await?;
    let meta = ctx
        .state
        .jobs
        .get(&name)
        .await
        .ok_or_else(|| ApiError::new(404, format!("Execution '{name}' was not found.")))?;
    if !super::jobs::can_see(&access, &name, Some(&meta)) {
        return Err(ApiError::new(
            404,
            format!("Execution '{name}' was not found."),
        ));
    }
    if meta["status"] != "stopped" {
        return Err(ApiError::new(
            409,
            "Wait until the execution finishes before promoting it.",
        ));
    }
    envelope::tuple(&ctx.state.jobs.promote(&name).await, 500)
}

/// The longest job name accepted from a client.
const MAX_NAME: usize = 64;

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

fn invalid(loc: &[&str], kind: &str, message: &str, input: Json) -> ApiError {
    ApiError::validation(vec![ApiError::field_error(kind, loc, message, input, None)])
}

/// Explicit execution metadata, with compatibility for legacy console workers.
pub fn is_temporary(name: &str, meta: &Json) -> bool {
    meta.pointer("/daemon/properties/mrsm_execution/kind")
        .and_then(Json::as_str)
        .map(|kind| kind == "temporary_execution")
        .unwrap_or_else(|| name.starts_with(JOB_PREFIX))
}

/// Minimum interval between inline execution-archive prune passes on `start_execution`.
const INLINE_PRUNE_INTERVAL_SECONDS: u64 = 60;

/// Archive output before removing a completed worker. Active and paused work never expires.
pub async fn prune_finished(state: &AppState) {
    let _maintenance = state.execution_maintenance.lock().await;
    let now = chrono::Utc::now();
    let archive = state.config.root_dir.join("runs");
    if let Err(error) = meerschaum_core::team_scope::create_private_dir(&archive) {
        tracing::warn!(%error, "Unable to create execution archive");
        return;
    }
    // Every minute: list commands and properties only (a status per job can cost a `systemctl`
    // query each), then read the full metadata of the temporary executions alone.
    for (name, meta) in state.jobs.list_definitions().await {
        if !is_temporary(&name, &meta) || !valid_name(&name) {
            continue;
        }
        // The listing may precede a restart or promotion. Re-read under maintenance lock.
        let Some(meta) = state.jobs.get(&name).await else {
            continue;
        };
        if meta["status"] != "stopped" || !is_temporary(&name, &meta) {
            continue;
        }
        let Some(stopped) = state.jobs.completion_time(&name).await else {
            continue;
        };
        // Keep the worker until its output expires. Summaries outlive worker deletion.
        let success = meta
            .pointer("/result/0")
            .and_then(Json::as_bool)
            .or_else(|| meta.pointer("/result/success").and_then(Json::as_bool))
            .unwrap_or(false);
        let keep = state.config.execution_retention[usize::from(!success)];
        let age = (now - stopped).num_seconds().max(0) as u64;
        if age < keep {
            continue;
        }
        let record = json!({"name": name, "metadata": meta, "ended": stopped,
            "summary_expires": stopped.timestamp().saturating_add(state.config.execution_retention[2] as i64)});
        let path = archive.join(format!("{name}.json"));
        let record = record.to_string();
        // The summary is on disk before its worker is deleted (off the async workers).
        let archived = tokio::task::spawn_blocking(move || {
            meerschaum_core::team_scope::write_private(&path, &record).is_ok()
        })
        .await
        .unwrap_or(false);
        if archived {
            let _ = state.jobs.delete(&name).await;
        }
    }
    // Every retained summary is a file to read: off the async workers, under the maintenance lock.
    let _ = tokio::task::spawn_blocking(move || remove_expired_summaries(&archive, now)).await;
}

/// Remove the archived summaries in `archive` whose `summary_expires` has passed at `now`.
fn remove_expired_summaries(archive: &std::path::Path, now: chrono::DateTime<chrono::Utc>) {
    let Ok(files) = std::fs::read_dir(archive) else {
        return;
    };
    for file in files.flatten() {
        if file.path().extension().and_then(|v| v.to_str()) != Some("json") {
            continue;
        }
        let record = std::fs::read(file.path())
            .ok()
            .and_then(|v| serde_json::from_slice::<Json>(&v).ok());
        if record
            .as_ref()
            .and_then(|v| v["summary_expires"].as_i64())
            .is_some_and(|v| v <= now.timestamp())
        {
            let _ = std::fs::remove_file(file.path());
        }
    }
}

/// Run immediately at server startup and periodically, independently of new executions.
pub fn start_cleanup(state: &AppState) {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        let upgrade = state.weak_upgrade();
        runtime.spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            let mut periodic = false;
            loop {
                interval.tick().await;
                let Some(state) = upgrade() else { break };
                if periodic {
                    let now = chrono::Utc::now().timestamp().max(0) as u64;
                    state
                        .last_execution_prune
                        .store(now, std::sync::atomic::Ordering::Relaxed);
                }
                periodic = true;
                prune_finished(&state).await;
            }
        });
    }
}

/// `POST /execute`. The console's pipe operations (Sync, Verify, Clear, Drop, Delete of pipes
/// and Pipelines) need `jobs:execute`, the operation's permission and edit rights on the pipes
/// they select; any other action also needs `actions:execute` and `jobs:write`
/// ([`crate::execute_access`]).
async fn execute(ctx: Ctx, body: Body) -> ApiResult {
    let body = parse_json_body(&body_bytes(body, ctx.state.config.limits.body).await?)?;
    let caller = crate::access::require(&ctx.state, &ctx.headers, &["jobs:execute"]).await?;
    let principal = caller.auth.clone();
    let object = match body {
        None => return Err(ApiError::missing(&["body"])),
        Some(Json::Object(object)) => object,
        Some(other) => {
            return Err(invalid(
                &["body"],
                "dict_type",
                "Input should be a valid dictionary",
                other,
            ));
        }
    };
    let sysargs: Vec<String> = match object.get("sysargs") {
        Some(Json::Array(items)) if items.iter().all(Json::is_string) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        Some(other) => {
            return Err(invalid(
                &["body", "sysargs"],
                "list_type",
                "Input should be a valid list of strings",
                other.clone(),
            ));
        }
        None => return Err(ApiError::missing(&["body", "sysargs"])),
    };
    let sysargs = clean_sysargs(&sysargs);
    if sysargs.is_empty() {
        return Err(invalid(
            &["body", "sysargs"],
            "too_short",
            "List should have at least 1 item after validation",
            json!([]),
        ));
    }
    let name = match object.get("name") {
        None | Some(Json::Null) => new_execution_name(),
        Some(Json::String(name)) if valid_name(name) => name.clone(),
        Some(other) => {
            return Err(invalid(
                &["body", "name"],
                "string_pattern_mismatch",
                "Job names are 1 to 64 letters, digits, '-', '_' or '.'",
                other.clone(),
            ));
        }
    };
    // The pipes it selects, the permissions it needs, and what a caller who may not run system
    // commands may run (the console's actions, never the shell): the one decision the restricted
    // web terminal also asks for.
    if crate::execute_policy::check_bound_job_command(&ctx.state, &caller, &sysargs).await? {
        caller.require(&["jobs:write"], &[])?;
        let allowed = is_user_allowed_to_execute_console(&ctx.state, principal.as_ref()).await;
        if !allowed.success {
            return Err(ApiError::new(403, allowed.message));
        }
    } else {
        crate::execute_policy::authorize_command(
            &ctx.state,
            &caller,
            &sysargs,
            crate::execute_policy::Place::Job,
        )
        .await?;
    }
    if !caller.no_auth && !caller.full_admin() {
        // A non-administrator runs only in `execute-*` jobs (the family whose visibility is the
        // creator's).
        if !name.starts_with(JOB_PREFIX) {
            return Err(invalid(
                &["body", "name"],
                "string_pattern_mismatch",
                "A job name chosen by a non-administrator starts with 'execute-'",
                json!(name),
            ));
        }
    }
    let execution_id = uuid::Uuid::new_v4().to_string();
    let metadata = json!({
        "origin": "api_execute",
        "pipeline": object.get("pipeline"),
        "run_id": object.get("run_id").cloned().unwrap_or_else(|| json!(execution_id)),
        "parent_job": object.get("parent_job"),
    });
    let result = start_execution(&ctx.state, principal.as_ref(), &name, &sysargs, metadata).await?;
    let mut fields = log_routes(&ctx.state, &name);
    fields.insert("job".into(), json!(name));
    fields.insert("sysargs".into(), json!(sysargs));
    if result.success {
        Ok(envelope::ok(result.message, fields))
    } else {
        Err(ApiError::new(500, result.message))
    }
}

/// Run `prune_finished` at most once every [`INLINE_PRUNE_INTERVAL_SECONDS`] from request
/// handlers so bursts of `POST /execute` do not synchronously scan `runs/*.json` on every request.
async fn prune_finished_throttled(state: &AppState) {
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let prev = state
        .last_execution_prune
        .load(std::sync::atomic::Ordering::Relaxed);
    if now.saturating_sub(prev) < INLINE_PRUNE_INTERVAL_SECONDS {
        return;
    }
    if state
        .last_execution_prune
        .compare_exchange(
            prev,
            now,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Relaxed,
        )
        .is_err()
    {
        return;
    }
    prune_finished(state).await;
}

/// Start `sysargs` as a temporary execution job `name` owned by the caller (the jobs
/// `POST /execute` and `POST /pipelines/{name}/sync` start): retention as configured, `metadata`
/// merged into the job's `mrsm_execution` property. `409` when the job exists.
pub async fn start_execution(
    state: &AppState,
    principal: Option<&Principal>,
    name: &str,
    sysargs: &[String],
    metadata: Json,
) -> Result<meerschaum_core::SuccessTuple, ApiError> {
    prune_finished_throttled(state).await;
    let mut properties = Map::new();
    let owner = crate::executor::gateway::current()
        .map(|verified| verified.claims.actor.owner)
        .or_else(|| owner_label(principal));
    // The run is the caller's (`owner`, `mrsm_owner`), in the caller's primary team (`team`).
    let access = super::jobs::access_of_principal(state, principal).await?;
    super::jobs::stamp_caller(&mut properties, &access);
    // 5.1: a member's command allowed as team execution runs only in the team's sandbox.
    super::jobs::mark_team_execution(state, &mut properties, &access).await;
    if let Some(owner) = owner.as_ref().filter(|_| access.username().is_none()) {
        // A token without an owner keeps its `token:<id>` label.
        properties.insert(OWNER_KEY.into(), Value::Str(owner.clone()));
    }
    let mut execution = json!({
        "kind": "temporary_execution",
        "origin": "api_execute",
        "owner": owner,
        "retention": {"success_seconds": state.config.execution_retention[0],
            "failure_seconds": state.config.execution_retention[1],
            "summary_seconds": state.config.execution_retention[2]}
    });
    if let (Some(out), Json::Object(extra)) = (execution.as_object_mut(), metadata) {
        for (key, value) in extra {
            if key != "kind" && key != "owner" && key != "retention" {
                out.insert(key, value);
            }
        }
    }
    properties.insert(
        "mrsm_execution".into(),
        Value::from_json_str(&execution.to_string()).unwrap_or(Value::Null),
    );
    match state
        .jobs
        .create(name, sysargs.to_vec(), Some(properties))
        .await
    {
        CreateJob::Exists => Err(ApiError::new(
            409,
            format!("{} already exists.", state.jobs.job_str(name)),
        )),
        CreateJob::Started(result) => Ok(result),
        CreateJob::Unavailable(error) => Err(ApiError::unavailable(error)),
    }
}

/// The routes that follow job `name`'s output: `stream` (`/logs/{name}/stream`, Server-Sent
/// Events) when this server serves it, else `null`; `logs` (`/logs/{name}`) when the `jobs` route
/// group is served, else `null`.
pub fn log_routes(state: &AppState, name: &str) -> serde_json::Map<String, Json> {
    let mut fields = serde_json::Map::new();
    let quoted = crate::json::quote_segment(name);
    fields.insert(
        "stream".into(),
        if state.log_stream_served() {
            json!(format!("/logs/{quoted}/stream"))
        } else {
            Json::Null
        },
    );
    fields.insert(
        "logs".into(),
        if state.config.route_group_is_allowed("jobs") {
            json!(format!("/logs/{quoted}"))
        } else {
            Json::Null
        },
    );
    fields
}

/// A new temporary execution job's name (`execute-<8 hex>`).
pub fn new_execution_name() -> String {
    let id = uuid::Uuid::new_v4().simple().to_string();
    format!("{JOB_PREFIX}{}", &id[..8])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_kind_and_owner_do_not_depend_on_name() {
        let temporary = json!({"daemon": {"properties": {
            "mrsm_owner": "alice", "mrsm_execution": {"kind": "temporary_execution"}
        }}});
        assert!(is_temporary("custom-name", &temporary));
        assert!(!job_visible_to(
            false,
            Some("bob"),
            "custom-name",
            Some(&temporary)
        ));
        assert!(job_visible_to(
            false,
            Some("alice"),
            "custom-name",
            Some(&temporary)
        ));
        assert!(job_visible_to(true, None, "custom-name", Some(&temporary)));
        let kept =
            json!({"daemon": {"properties": {"mrsm_execution": {"kind": "persistent_job"}}}});
        assert!(!is_temporary("execute-kept", &kept));
        assert!(is_temporary("execute-legacy", &json!({})));
        assert!(!is_temporary("user-job", &json!({})));
    }

    #[tokio::test]
    async fn inline_prune_is_throttled_within_interval() {
        let root = tempfile::tempdir().unwrap();
        let conn = std::sync::Arc::new(
            meerschaum_connector_sql::SqlConnector::from_uri("main", "sqlite:///:memory:")
                .await
                .unwrap(),
        );
        let state = AppState::builder(crate::ServerConfig::for_root("sql:main", root.path()), conn)
            .build()
            .unwrap();
        let runs = root.path().join("runs");
        std::fs::create_dir_all(&runs).unwrap();
        let expired = chrono::Utc::now().timestamp() - 60;
        let first = runs.join("execute-first001.json");
        std::fs::write(
            &first,
            json!({"name": "execute-first001", "metadata": {}, "summary_expires": expired})
                .to_string(),
        )
        .unwrap();

        // First call prunes immediately and records the timestamp.
        prune_finished_throttled(&state).await;
        assert!(!first.exists());

        // A second call within the throttle window skips rescanning `runs/`.
        let second = runs.join("execute-second02.json");
        std::fs::write(
            &second,
            json!({"name": "execute-second02", "metadata": {}, "summary_expires": expired})
                .to_string(),
        )
        .unwrap();
        prune_finished_throttled(&state).await;
        assert!(
            second.exists(),
            "second call within interval must skip scan"
        );

        // Once the throttle interval elapses, the next call prunes again.
        let past = (chrono::Utc::now().timestamp() as u64)
            .saturating_sub(INLINE_PRUNE_INTERVAL_SECONDS + 1);
        state
            .last_execution_prune
            .store(past, std::sync::atomic::Ordering::Relaxed);
        prune_finished_throttled(&state).await;
        assert!(!second.exists());
    }
}
