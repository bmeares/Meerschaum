//! `/plugins/*` (`api/routes/_plugins.py`), including the archive upload and download.

mod artifacts;
pub(crate) mod teams;

use meerschaum_connector_api::plugin_artifacts::{SOURCE_HEADER, TARGET_HEADER, valid_target};
use std::path::PathBuf;

use axum::Router;
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, Path, Request};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use meerschaum_connector::{PluginRecord, pipe_ops};
use meerschaum_core::users::User;
use meerschaum_core::{Map, SuccessTuple, Value};
use serde_json::json;

use super::Ctx;
use crate::auth::{Principal, load_user_or_token, manager, scoped_auth_if_private};
use crate::config::ServerConfig;
use crate::error::{ApiError, ApiResult};
use crate::json::{from_core, ok_json, tuple, tuple_response};
use crate::state::AppState;

/// The largest plugin archive accepted by `POST /plugins/{name}` (and by the console's upload form,
/// which forwards to it). v4 (Starlette) has no limit; axum's default of 2 MiB would reject real
/// plugin archives, so the limit is raised to a bound that still protects the server's memory.
pub const ARCHIVE_MAX_BYTES: usize = meerschaum_connector_api::plugin_artifacts::MAX_ARCHIVE_BYTES;

/// Register the `plugins` route group.
pub fn routes(app: Router<AppState>, _cfg: &ServerConfig) -> Router<AppState> {
    super::extensions::mount(app)
        .route("/plugins", get(get_plugins))
        .route(
            "/plugins/{name}",
            get(get_plugin)
                .delete(delete_plugin)
                .merge(post(register_plugin).layer(DefaultBodyLimit::max(ARCHIVE_MAX_BYTES))),
        )
        .route(
            "/plugins/{name}/artifacts/{target}",
            post(register_artifact).layer(DefaultBodyLimit::max(ARCHIVE_MAX_BYTES)),
        )
        .route("/plugins/{name}/attributes", get(get_plugin_attributes))
        .route("/plugins/{name}/version", get(get_plugin_version))
}

fn archive_path(state: &AppState, name: &str) -> PathBuf {
    state
        .config
        .plugins_archives_path
        .join(format!("{name}.tar.gz"))
}

fn record(name: &str) -> PluginRecord {
    PluginRecord {
        name: name.to_string(),
        ..Default::default()
    }
}

async fn register_plugin(ctx: Ctx, Path(name): Path<String>, req: Request) -> ApiResult {
    register_archive(ctx, name, None, req).await
}

async fn register_artifact(
    ctx: Ctx,
    Path((name, target)): Path<(String, String)>,
    req: Request,
) -> ApiResult {
    if !valid_target(&target) {
        return Err(ApiError::new(422, "Invalid Rust target."));
    }
    register_archive(ctx, name, Some(target), req).await
}

async fn register_archive(
    ctx: Ctx,
    name: String,
    target: Option<String>,
    req: Request,
) -> ApiResult {
    artifacts::validate_name(&name)?;
    let state = ctx.state.clone();
    let principal = if ctx
        .headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|auth| auth.contains("mrsm-key:"))
    {
        load_user_or_token(&state, &ctx.headers).await?
    } else {
        manager(&state, &ctx.headers).await?
    };
    let (user, caller) = match principal {
        Principal::Execution(_) => {
            return Err(ApiError::new(
                403,
                "Execution credentials cannot publish plugins on main.",
            ));
        }
        Principal::User(user) => {
            let access = crate::access::require_fresh(&state, &ctx.headers, &[]).await?;
            check_user_may_publish(&state, &user, &access).await?;
            (user, access)
        }
        Principal::Token(_) => {
            // Publishing with client credentials or an API key acts as its owner,
            // with the token's scopes capped by that owner's current permissions.
            let access =
                crate::access::require_fresh(&state, &ctx.headers, &["plugins:write"]).await?;
            let owner = User::new(
                access
                    .username()
                    .ok_or_else(|| ApiError::new(403, "This token has no owner."))?,
                None,
            );
            (owner, access)
        }
    };
    teams::check_may_write(&caller)?;
    // `archive: UploadFile = File(...)`.
    let mut archive: Option<bytes::Bytes> = None;
    if let Ok(mut mp) = Multipart::from_request(req, &state).await {
        while let Ok(Some(field)) = mp.next_field().await {
            if field.name() == Some("archive") {
                archive = match field.bytes().await {
                    Ok(bytes) => Some(bytes),
                    // An archive over the limit is a `413`, not a missing archive.
                    Err(e)
                        if e.status() == StatusCode::PAYLOAD_TOO_LARGE
                            || super::exceeded_length_limit(&e) =>
                    {
                        return Err(super::body_too_large(ARCHIVE_MAX_BYTES));
                    }
                    Err(_) => None,
                };
            }
        }
    }
    let Some(archive) = archive else {
        return Err(ApiError::missing(&["body", "archive"]));
    };
    if let Some(refusal) = registration_refusal(&state) {
        return Ok(tuple_response(&refusal));
    }
    let raw_attrs = ctx.query.str_or("attributes", "{}");
    let mut attributes = Value::from_json_str(&raw_attrs)
        .map_err(|e| ApiError::exception("json.loads(attributes)", e))?;
    if let Value::Str(s) = &attributes
        && s.starts_with('{')
        && let Ok(v) = Value::from_json_str(s)
    {
        attributes = v;
    }
    let publication = publish_as(
        &state,
        &user,
        &caller,
        Release {
            name,
            version: ctx.query.opt_str("version"),
            attributes: match attributes {
                Value::Map(m) => m,
                _ => Map::new(),
            },
            target: target.map(|target| (target, ctx.query.opt_str("source_sha256"))),
            archive,
        },
    )
    .await?;
    Ok(tuple_response(&publication.result))
}

/// Why this server takes no plugin registrations (`api:permissions:registration:plugins`).
pub(crate) fn registration_refusal(state: &AppState) -> Option<SuccessTuple> {
    (!state.config.registration_plugins).then(|| {
        SuccessTuple::fail(
            "The administrator for this server has not allowed plugin registration.\n\n\
             Please contact the system administrator, or if you are running this server, \
             open the configuration file with `edit config api` and search for 'permissions'.  \
             Under the keys `api:permissions:registration`, \
             you can toggle various registration types.",
        )
    })
}

/// The checks of `POST /plugins/{name}` on a user's login before the upload: `plugins:write`
/// where the route enforces it, and a team that may write plugins.
pub(crate) async fn check_user_may_publish(
    state: &AppState,
    user: &User,
    caller: &crate::access::Access,
) -> Result<(), ApiError> {
    enforce_plugin_mutation_scope(
        state,
        &Principal::User(user.clone()),
        caller,
        "plugins:write",
    )
    .await?;
    teams::check_may_write(caller)
}

/// A release [`publish_as`] registers: the source archive, or with `target` (and the source
/// archive's SHA-256) a target archive of the registered source release.
pub(crate) struct Release {
    pub name: String,
    pub version: Option<String>,
    pub attributes: Map,
    pub target: Option<(String, Option<String>)>,
    pub archive: bytes::Bytes,
}

/// What [`publish_as`] did.
pub(crate) struct Publication {
    /// The answer of `POST /plugins/{name}`.
    pub result: SuccessTuple,
    /// The team the plugin was recorded for (only when it was registered).
    pub team: Option<String>,
}

/// `POST /plugins/{name}` after its authentication and upload: `user` (whose access `caller`
/// is, already checked for `plugins:write` and a writing team) registers `release` when the name
/// is unowned or theirs, and records it for their writing team. The terminal bridge's
/// `mrsm.publish` requests (ADR 0015) answer with the same rules and messages.
pub(crate) async fn publish_as(
    state: &AppState,
    user: &User,
    caller: &crate::access::Access,
    release: Release,
) -> Result<Publication, ApiError> {
    let answer = |success: bool, message: String| Publication {
        result: SuccessTuple { success, message },
        team: None,
    };
    let Release {
        name,
        version,
        attributes,
        target,
        archive,
    } = release;
    let conn = state.instance();
    let mut plugin = PluginRecord {
        name: name.clone(),
        version,
        user_id: None,
        attributes,
    };
    let _lock = artifacts::lock(&state.config.plugins_archives_path, &name, true).await?;
    let plugin_user_id = conn
        .get_plugin_user_id(&plugin)
        .await
        .map_err(|e| ApiError::exception("get_plugin_user_id", e))?;
    let curr_user_id = conn
        .get_user_id(user)
        .await
        .map_err(|e| ApiError::exception("get_user_id", e))?;
    if let Some(owner) = &plugin_user_id
        && Some(owner) != curr_user_id.as_ref()
    {
        return Ok(answer(
            false,
            format!("User '{}' cannot edit plugin '{name}'.", user.username),
        ));
    }
    teams::check_claim_allowed(state, caller, &name, plugin_user_id.is_none()).await?;
    let path = archive_path(state, &name);
    if let Some((target, digest)) = target {
        let Some(owner) = plugin_user_id.as_ref() else {
            return Err(ApiError::new(
                409,
                "Register the source release before publishing its target archives.",
            ));
        };
        artifacts::register(state, &plugin, owner, target, digest, archive).await?;
        return Ok(answer(
            true,
            format!("Registered the target archive for plugin '{name}'."),
        ));
    }

    let previous = if plugin_user_id.is_some() {
        Some(PluginRecord {
            name: name.clone(),
            user_id: plugin_user_id,
            version: conn
                .get_plugin_version(&plugin)
                .await
                .map_err(|e| ApiError::exception("get_plugin_version", e))?,
            attributes: conn
                .get_plugin_attributes(&plugin)
                .await
                .map_err(|e| ApiError::exception("get_plugin_attributes", e))?,
        })
    } else {
        None
    };
    let targets = artifacts::directory(&path);
    let has_targets = tokio::fs::try_exists(&targets)
        .await
        .map_err(|e| ApiError::exception("Could not inspect published plugin targets", e))?;
    let keep_targets = has_targets
        && previous
            .as_ref()
            .is_some_and(|old| old.version == plugin.version)
        && tokio::fs::read(&path)
            .await
            .is_ok_and(|old_bytes| old_bytes.as_slice() == archive.as_ref());
    // A member's plugin is recorded for their writing team once it is registered; the previous
    // archive is kept until then, to be restored if the team cannot be updated.
    let claim_team = teams::writing_team(caller);
    let backup = match &claim_team {
        Some(_) => artifacts::backup(&path).await?,
        None => None,
    };
    let staged = artifacts::stage(path.clone(), Vec::new(), archive).await?;
    plugin.user_id = curr_user_id;
    // The check above is not atomic with the write: `register_plugin_as_owner` refuses a row
    // another user registered after it (v4's `register_plugin` would move it to this user).
    let res = conn.register_plugin_as_owner(&plugin, false).await;
    if !res.success && res.message == pipe_ops::plugin_owner_conflict(&plugin).message {
        return Ok(answer(
            false,
            format!("User '{}' cannot edit plugin '{name}'.", user.username),
        ));
    }
    if res.success
        && let Err(error) = artifacts::commit(staged, &path)
    {
        restore_registration(conn.as_ref(), previous, &plugin).await?;
        return Err(error);
    }
    let is_new = previous.is_none();
    if res.success
        && let Some(team) = &claim_team
        && let Err(e) =
            teams::claim_checked(state, &caller.principal.username, team, &name, is_new).await
    {
        let archive_res = artifacts::restore(&path, backup);
        restore_registration(conn.as_ref(), previous, &plugin).await?;
        archive_res?;
        return Ok(answer(
            false,
            format!("Plugin '{name}' could not be recorded for team '{team}': {e}"),
        ));
    }
    if res.success
        && has_targets
        && !keep_targets
        && let Err(e) = tokio::fs::remove_dir_all(targets).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        // Old artifacts have different release keys, so they cannot be served.
        tracing::warn!("Could not prune superseded plugin artifacts: {e}");
    }
    Ok(Publication {
        team: claim_team.filter(|_| res.success),
        result: res,
    })
}

/// Enforce `scope` (`plugins:write` or `plugins:delete`) on any token credential and on any user
/// bearer whose scopes were narrowed below the user's own effective permissions (such as a
/// `plugins:read`-only unpack bearer), while preserving v4 full-login behavior for open-team
/// operators whose role omits `plugins:write`.
async fn enforce_plugin_mutation_scope(
    state: &AppState,
    principal: &Principal,
    caller: &crate::access::Access,
    scope: &str,
) -> Result<(), ApiError> {
    if caller.no_auth {
        return Ok(());
    }
    match principal {
        Principal::Token(_) => caller.require(&[scope], &[]),
        Principal::User(_) => {
            let unrestricted = crate::access::access_of_fresh(
                state,
                principal.clone(),
                &crate::auth::Scopes::List(vec!["*".into()]),
            )
            .await?;
            let narrowed = !unrestricted
                .principal
                .permissions
                .is_subset(&caller.principal.permissions);
            if narrowed || unrestricted.has(scope) {
                caller.require(&[scope], &[])?;
            }
            Ok(())
        }
        Principal::Execution(_) => Ok(()),
    }
}

/// Put the registry back as it was before `plugin` was registered: the `previous` release, or
/// no record at all.
async fn restore_registration(
    conn: &dyn meerschaum_connector::InstanceConnector,
    previous: Option<PluginRecord>,
    plugin: &PluginRecord,
) -> Result<(), ApiError> {
    let restored = match previous {
        Some(old) => conn.register_plugin_as_owner(&old, true).await,
        None => conn.delete_plugin(plugin).await,
    };
    if !restored.success {
        return Err(ApiError::exception(
            "Could not restore previous plugin registration",
            restored.message,
        ));
    }
    Ok(())
}

async fn get_plugin(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    if crate::executor::plugin_delivery::recognizes(&ctx.headers) {
        return crate::executor::plugin_delivery::archive(&ctx.state, &ctx.headers, &name).await;
    }
    scoped_auth_if_private(&ctx.state, &ctx.headers, &["plugins:read"]).await?;
    artifacts::validate_name(&name)?;
    let caller = hidden_from(&ctx).await?;
    if let Some(caller) = &caller
        && !meerschaum_core::access::can_use_plugin(&caller.principal, &name)
    {
        return Err(ApiError::not_found());
    }
    let target = ctx
        .headers
        .get(TARGET_HEADER)
        .map(|v| {
            v.to_str()
                .ok()
                .filter(|s| valid_target(s))
                .ok_or_else(|| ApiError::new(422, "Invalid Rust target."))
        })
        .transpose()?;
    let _lock = artifacts::lock(&ctx.state.config.plugins_archives_path, &name, false).await?;
    let path = archive_path(&ctx.state, &name);
    match tokio::fs::read(&path).await {
        Ok(mut bytes) => {
            let mut digest = None;
            if let Some(target) = target.filter(|_| caller.is_none())
                && let Some((binary, hash)) =
                    artifacts::select(&ctx.state, &name, target, &bytes).await?
            {
                bytes = binary;
                digest = Some(hash);
            }
            let mut resp = (StatusCode::OK, bytes).into_response();
            if let Some(hash) = digest {
                resp.headers_mut().insert(
                    SOURCE_HEADER,
                    HeaderValue::from_str(&hash).expect("hex digest"),
                );
            }
            resp.headers_mut().insert(
                header::VARY,
                HeaderValue::from_static("authorization, x-mrsm-plugin-target"),
            );
            // `FileResponse(path, filename=f'{name}.tar.gz')`: the type guessed from the name.
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-tar"),
            );
            if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{name}.tar.gz\""))
            {
                resp.headers_mut().insert(header::CONTENT_DISPOSITION, v);
            }
            Ok(resp)
        }
        Err(_) => Ok(tuple(
            false,
            format!("Archive for plugin '{name}' could not be found."),
        )),
    }
}

async fn get_plugin_attributes(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    scoped_auth_if_private(&ctx.state, &ctx.headers, &["plugins:read"]).await?;
    check_visible(&ctx, &name).await?;
    let attrs = ctx
        .state
        .instance()
        .get_plugin_attributes(&record(&name))
        .await
        .map_err(|e| ApiError::exception("get_plugin_attributes", e))?;
    Ok(ok_json(&from_core(&Value::Map(attrs))))
}

async fn get_plugin_version(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    scoped_auth_if_private(&ctx.state, &ctx.headers, &["plugins:read"]).await?;
    check_visible(&ctx, &name).await?;
    let version = ctx
        .state
        .instance()
        .get_plugin_version(&record(&name))
        .await
        .map_err(|e| ApiError::exception("get_plugin_version", e))?
        .filter(|v| !v.is_empty());
    Ok(ok_json(&json!(version)))
}

/// The caller when they are walled off (every team of theirs is isolated), else `None`: the
/// repository then serves only the plugins their teams were granted.
async fn hidden_from(ctx: &Ctx) -> Result<Option<crate::access::Access>, ApiError> {
    Ok(crate::access::resolve_optional(&ctx.state, &ctx.headers)
        .await?
        .filter(|caller| caller.principal.is_isolated()))
}

/// `404` for a plugin a walled-off caller may not see.
async fn check_visible(ctx: &Ctx, name: &str) -> Result<(), ApiError> {
    match hidden_from(ctx).await? {
        Some(caller) if !meerschaum_core::access::can_use_plugin(&caller.principal, name) => {
            Err(ApiError::not_found())
        }
        _ => Ok(()),
    }
}

async fn get_plugins(ctx: Ctx) -> ApiResult {
    scoped_auth_if_private(&ctx.state, &ctx.headers, &["plugins:read"]).await?;
    let user_id = ctx.query.opt_int("user_id")?.map(Value::Int);
    let search_term = ctx.query.opt_str("search_term");
    let plugins = ctx
        .state
        .instance()
        .get_plugins(user_id.as_ref(), search_term.as_deref())
        .await
        .map_err(|e| ApiError::exception("get_plugins", e))?;
    // A walled-off caller (when the request names one) sees the plugins of their teams.
    let plugins: Vec<String> = match hidden_from(&ctx).await? {
        Some(caller) => plugins
            .into_iter()
            .filter(|name| meerschaum_core::access::can_use_plugin(&caller.principal, name))
            .collect(),
        None => plugins,
    };
    Ok(ok_json(&json!(plugins)))
}

async fn delete_plugin(ctx: Ctx, Path(name): Path<String>) -> ApiResult {
    let principal = manager(&ctx.state, &ctx.headers).await?;
    let headers = &ctx.headers;
    let state = &ctx.state;
    let deletion = delete_as(state, &principal, &name, async || {
        crate::access::require_fresh(state, headers, &[]).await
    })
    .await?;
    Ok(tuple_response(&deletion.result))
}

/// What [`delete_as`] did.
pub(crate) struct Deletion {
    /// The answer of `DELETE /plugins/{name}`.
    pub result: SuccessTuple,
    /// The teams the plugin was released from (only when it was deleted).
    pub released_teams: Vec<String>,
}

/// `DELETE /plugins/{name}` as `principal`, whose access `caller` resolves (after the plugin's
/// owner is looked up, so an unregistered name is answered first): the plugin's owner deletes
/// it, its archive, and its grants on their isolated teams that write plugins. The terminal
/// bridge's `mrsm.delete` requests (ADR 0015) answer with the same rules and messages.
pub(crate) async fn delete_as(
    state: &AppState,
    principal: &Principal,
    name: &str,
    caller: impl AsyncFnOnce() -> Result<crate::access::Access, ApiError>,
) -> Result<Deletion, ApiError> {
    let answer = |success: bool, message: String| Deletion {
        result: SuccessTuple { success, message },
        released_teams: Vec::new(),
    };
    artifacts::validate_name(name)?;
    let _lock = artifacts::lock(&state.config.plugins_archives_path, name, true).await?;
    let conn = state.instance();
    let plugin = record(name);
    let plugin_user_id = conn
        .get_plugin_user_id(&plugin)
        .await
        .map_err(|e| ApiError::exception("get_plugin_user_id", e))?;
    let Some(owner) = plugin_user_id else {
        return Ok(answer(false, format!("Plugin '{name}' is not registered.")));
    };
    let curr_user_id = match principal {
        Principal::Execution(_) => {
            return Err(ApiError::new(
                403,
                "Execution credentials cannot change main's plugin registry.",
            ));
        }
        Principal::User(u) => conn.get_user_id(u).await,
        Principal::Token(t) => match t.id {
            Some(id) => conn.get_token_user_id(&id).await,
            None => Ok(None),
        },
    }
    .map_err(|e| ApiError::exception("get_user_id", e))?;
    let caller = caller().await?;
    enforce_plugin_mutation_scope(state, principal, &caller, "plugins:delete").await?;
    teams::check_may_write(&caller)?;
    if Some(&owner) != curr_user_id.as_ref() {
        let Some(username) = principal.username() else {
            // PARITY: `curr_user.username` on a token raises `AttributeError` (a 500).
            return Err(ApiError::internal());
        };
        return Ok(answer(
            false,
            format!("User '{username}' cannot delete plugin '{name}'."),
        ));
    }
    let path = archive_path(state, name);
    let staged = match artifacts::Removal::stage(&path) {
        Ok(staged) => staged,
        Err(e) => {
            return Ok(answer(
                false,
                format!("Failed to remove archive for plugin '{name}':\n{e}"),
            ));
        }
    };
    // Release team grants while holding the team-plugin edit lock across registry deletion so
    // concurrent edits cannot interleave and a failed delete can undo only this deletion's grant
    // removal.
    let release_guard = match teams::release_locked(state, &caller, name).await {
        Ok(guard) => guard,
        Err(e) => {
            return Ok(answer(
                false,
                format!("Failed to delete plugin '{name}': could not release grant for {e}"),
            ));
        }
    };
    let res = conn.delete_plugin(&plugin).await;
    if !res.success {
        if let Err(rollback_err) = release_guard.restore(state, name).await {
            return Ok(answer(
                false,
                format!(
                    "{} (and failed to restore team grants: {rollback_err})",
                    res.message
                ),
            ));
        }
        return Ok(answer(res.success, res.message));
    }
    staged.commit();
    let released_teams = release_guard.released_teams().to_vec();
    drop(release_guard);
    Ok(Deletion {
        result: SuccessTuple::ok(format!("Successfully deleted plugin '{name}'.")),
        released_teams,
    })
}
