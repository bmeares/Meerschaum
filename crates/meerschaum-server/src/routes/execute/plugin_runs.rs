//! `POST /execute/plugins/{name}` with `{"action": "install" | "reinstall" | "update" | "uninstall"}`:
//! the console's plugin lifecycle runs, admitted and started by this server for the caller.
//!
//! The Python API host never starts a job itself: a member's team job needs the native host's
//! pre-start confinement, which Python embedding cannot provide. The request names a plugin and
//! an action and nothing else (no command, repository, flags or user); this route builds the job.
//!
//! - Rights are the console's (`meerschaum/api/dash/_plugins/_policy.py`, `PluginRights`):
//!   administrators manage every plugin; anyone else needs `plugins:read`, a team with
//!   `plugins_write`, and actions allowed for non-administrators (no `--secure`). They may act on
//!   their teams' plugins, and install a plugin they may see that is not installed on the host.
//! - A member of an isolated team installs, reinstalls and updates by unpacking from this server
//!   ([`meerschaum_core::plugin_unpack`], ADR 0015): their run, with no team. An unknown plugin and
//!   an ungranted one get the same answer.
//! - Uninstall, and everyone else's installs, are runs of the caller's in their primary team,
//!   created like `POST /execute`'s (for an isolated member, team execution: the team's sandbox).
//!   An install from this server carries `api:this_server` with a `plugins:read` bearer, so the
//!   host starts it with that environment ([`crate::backends::ActionsBackend::start_plugin_run`]).
//! - `POST /execute` keeps refusing non-administrators' `install` / `uninstall plugins`: this
//!   route runs only the commands above.
//!
//! The run is a console run (`execute-*`, `mrsm_execution.origin: console_plugins`, with its
//! `plugin` and `action`), so the console's runs table and its reconciliation read it as before.

use axum::body::Body;
use axum::extract::Path;
use meerschaum_connector::PluginRecord;
use meerschaum_core::access as rules;
use meerschaum_core::job_access::{self, JobAccess};
use meerschaum_core::plugin_unpack;
use meerschaum_core::{Map, Value};
use serde_json::{Value as Json, json};

use super::{JOB_PREFIX, log_routes, new_execution_name};
use crate::access::Access;
use crate::backends::{CreateJob, UnpackJob};
use crate::envelope;
use crate::error::{ApiError, ApiResult};
use crate::routes::pipes::parse_json_body;
use crate::routes::{Ctx, body_bytes};
use crate::state::AppState;
use crate::webterm::plugin_requests::{
    MANAGE_REFUSAL, console_run_record, repository_env, unpack_env,
};

/// How long the bearer of a plugin manager's full install from this server lasts (the console's
/// `THIS_SERVER_TOKEN_MINUTES`): its dependencies are downloaded too.
const FULL_INSTALL_TOKEN_MINUTES: i64 = 30;

/// A plugin action the console offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Install,
    Reinstall,
    Update,
    Uninstall,
}

impl Action {
    fn parse(text: &str) -> Option<Action> {
        Some(match text {
            "install" => Action::Install,
            "reinstall" => Action::Reinstall,
            "update" => Action::Update,
            "uninstall" => Action::Uninstall,
            _ => return None,
        })
    }

    fn as_str(self) -> &'static str {
        match self {
            Action::Install => "install",
            Action::Reinstall => "reinstall",
            Action::Update => "update",
            Action::Uninstall => "uninstall",
        }
    }
}

pub(super) async fn start(ctx: Ctx, Path(name): Path<String>, body: Body) -> ApiResult {
    let body = parse_json_body(&body_bytes(body, ctx.state.config.limits.body).await?)?;
    let caller = crate::access::require(&ctx.state, &ctx.headers, &["plugins:read"]).await?;
    let action = match &body {
        Some(Json::Object(object))
            if object.len() == 1 && object.get("action").is_some_and(Json::is_string) =>
        {
            let text = object["action"].as_str().unwrap_or_default();
            Action::parse(text).ok_or_else(|| {
                invalid(
                    &["body", "action"],
                    "Input should be 'install', 'reinstall', 'update' or 'uninstall'",
                    json!(text),
                )
            })?
        }
        Some(other) => {
            return Err(invalid(
                &["body"],
                "The body holds only the plugin action: {\"action\": \"install\"}",
                other.clone(),
            ));
        }
        None => return Err(ApiError::missing(&["body", "action"])),
    };
    if !meerschaum_core::terminal_request::is_plugin_name(&name) {
        return Err(ApiError::new(400, format!("Invalid plugin name '{name}'.")));
    }
    let username = caller.username().unwrap_or_default().to_string();
    let isolated = check_rights(&ctx.state, &caller, &name, action).await?;
    let job_name = new_execution_name();
    debug_assert!(job_name.starts_with(JOB_PREFIX));
    let unpack = isolated && action != Action::Uninstall;
    let mut properties = Map::new();
    if unpack {
        // An unpack install from this server (ADR 0015): the member's run, with no team. The
        // registration binding lets its owner see it; it belongs to no team.
        crate::routes::jobs::stamp_registration(&mut properties, &caller);
        properties.insert(job_access::TEAM_ID_KEY.into(), Value::Null);
        JobAccess::stamp(&mut properties, Some(&username), None);
    } else {
        crate::routes::jobs::stamp_caller(&mut properties, &caller);
        crate::routes::jobs::mark_team_execution(&ctx.state, &mut properties, &caller).await;
    }
    properties.insert(
        "mrsm_execution".into(),
        Value::Map(console_run_record(
            &username,
            &name,
            action.as_str(),
            unpack,
        )),
    );
    let repository = match action {
        Action::Uninstall => None,
        Action::Install | Action::Reinstall => Some(plugin_unpack::REPOSITORY.to_string()),
        Action::Update if unpack => Some(plugin_unpack::REPOSITORY.to_string()),
        Action::Update => Some(installed_origin(&ctx.state, &name).ok_or_else(|| {
            ApiError::new(
                400,
                format!("Plugin '{name}' was not installed from a repository."),
            )
        })?),
    };
    let sysargs: Vec<String> = match &repository {
        None => ["uninstall", "plugins", &name, "--yes"]
            .map(String::from)
            .to_vec(),
        Some(repository) => {
            let mut args: Vec<String> = ["install", "plugins", &name, "-r", repository]
                .map(String::from)
                .to_vec();
            if action == Action::Reinstall {
                args.push("--force".into());
            }
            args
        }
    };
    // The run's own environment: this server's repository (with a `plugins:read` bearer of the
    // caller's) and, for an unpack install, `MRSM_PLUGIN_UNPACK`.
    let env = if unpack {
        unpack_env(&ctx.state, &username, &name).await
    } else if repository.as_deref() == Some(plugin_unpack::REPOSITORY) {
        repository_env(&ctx.state, &username, FULL_INSTALL_TOKEN_MINUTES)
            .await
            .map(|pair| vec![pair])
    } else {
        Ok(Vec::new())
    }
    .map_err(|e| ApiError::new(500, e))?;
    let started = if !env.is_empty() {
        // The run reads this server's repository: the host starts it with its own environment.
        ctx.state
            .actions
            .start_plugin_run(UnpackJob {
                name: job_name.clone(),
                sysargs,
                env,
                properties,
            })
            .await
    } else {
        match ctx
            .state
            .jobs
            .create(&job_name, sysargs, Some(properties))
            .await
        {
            CreateJob::Started(result) => result,
            CreateJob::Exists => {
                return Err(ApiError::new(
                    409,
                    format!("{} already exists.", ctx.state.jobs.job_str(&job_name)),
                ));
            }
            CreateJob::Unavailable(error) => return Err(ApiError::unavailable(error)),
        }
    };
    if !started.success {
        return Err(ApiError::new(
            500,
            format!(
                "Could not start the plugin action: {}",
                started.message.trim()
            ),
        ));
    }
    let mut fields = log_routes(&ctx.state, &job_name);
    fields.insert("job".into(), json!(job_name));
    Ok(envelope::ok(started.message, fields))
}

/// Whether `caller` may run `action` on `name` (the console's `PluginRights.action_refusal`), and
/// whether they run as a member of an isolated team (their installs only unpack).
async fn check_rights(
    state: &AppState,
    caller: &Access,
    name: &str,
    action: Action,
) -> Result<bool, ApiError> {
    if caller.no_auth || (caller.full_admin() && caller.manages_every_plugin()) {
        return Ok(false);
    }
    let principal = &caller.principal;
    let may_manage = state.config.actions_non_admin
        && caller.username().is_some()
        && caller.has("plugins:read")
        && rules::can_write_plugins(principal);
    if !may_manage {
        return Err(ApiError::new(403, MANAGE_REFUSAL));
    }
    let primary_isolated = caller.team_records.iter().any(|team| {
        rules::same_team(Some(&team.name), Some(&caller.primary_team)) && team.is_isolated()
    });
    let isolated = principal.is_isolated() || primary_isolated;
    let hidden = rules::hidden_plugin_message(name, "this server");
    if !rules::can_use_plugin(principal, name) {
        return Err(ApiError::new(404, hidden));
    }
    let manages = principal.grants.plugins.contains(name);
    if !manages {
        if installed_on_host(state, name) {
            return Err(ApiError::new(
                403,
                format!("Plugin '{name}' is already installed and does not belong to your team."),
            ));
        }
        if action != Action::Install {
            return Err(ApiError::new(
                403,
                format!("Plugin '{name}' does not belong to your team."),
            ));
        }
    }
    if isolated && action != Action::Uninstall {
        let record = PluginRecord {
            name: name.to_string(),
            ..Default::default()
        };
        match state.instance().get_plugin_id(&record).await {
            Ok(Some(_)) => {}
            Ok(None) => return Err(ApiError::new(404, hidden)),
            Err(error) => {
                return Err(ApiError::unavailable(format!(
                    "Could not look up plugin '{name}': {error}"
                )));
            }
        }
    }
    Ok(isolated)
}

/// Whether the host's plugins directories hold `name` (a module, a package or a native plugin).
fn installed_on_host(state: &AppState, name: &str) -> bool {
    state.config.plugins_dirs.iter().any(|dir| {
        [
            dir.join(name),
            dir.join(format!("{name}.py")),
            dir.join(format!("{name}.rs")),
        ]
        .iter()
        .any(|path| path.exists())
    })
}

/// The repository `name` was installed from (`.mrsm_origins.json` of the host's plugins
/// directories, then of the unpacked team plugins).
fn installed_origin(state: &AppState, name: &str) -> Option<String> {
    let filename = &meerschaum_core::static_config::static_config()
        .plugins
        .origins_filename;
    state
        .config
        .plugins_dirs
        .iter()
        .cloned()
        .chain(std::iter::once(plugin_unpack::unpacked_plugins_dir(
            &state.config.root_dir,
        )))
        .find_map(|dir| {
            let text = std::fs::read_to_string(dir.join(filename)).ok()?;
            let origins: Json = serde_json::from_str(&text).ok()?;
            origins
                .get(name)
                .and_then(Json::as_str)
                .map(str::trim)
                .filter(|keys| !keys.is_empty())
                .map(str::to_string)
        })
}

fn invalid(loc: &[&str], message: &str, input: Json) -> ApiError {
    ApiError::validation(vec![ApiError::field_error(
        "value_error",
        loc,
        message,
        input,
        None,
    )])
}
