//! Who may see and do what through the API (the access model).
//!
//! Every request resolves an [`Access`]: the authenticated principal ([`crate::auth::Principal`],
//! a user or a token) and the rules' [`rules::Principal`] (username, administrator flag,
//! effective permissions, teams). Routes, MCP tools, the engine and Pipelines routes apply
//! [`InstanceAccess`] to a pipe's parameters with its instance's current reservation. The rules are
//! [`meerschaum_core::access`]'s ([`rules`]).
//!
//! - **Effective permissions**: an administrator holds every permission; otherwise the
//!   user's explicit permissions (`attributes.scopes`), else its stored role
//!   (`attributes.role`), else the server's default role (`api:permissions:default_role`).
//!   A credential's own scopes (a JWT's `scopes` claim, an API key's scopes) are intersected with
//!   them at use time ([`rules::token_permissions`]), so a narrowed role or a removed permission
//!   applies to existing tokens at once. Scope lists written before 5.0 keep what they allowed
//!   (`pipes:write` also registers pipes and sets SQL definitions; `actions:execute` also opens
//!   the web terminal).
//! - **API keys** act as their owner (they see what the owner sees), within their scopes; a key
//!   whose owner was deleted is refused; an unowned key (made locally) holds its own scopes in
//!   Everyone.
//! - **Caching:** the identity behind a credential (user type, attributes, teams) is kept for
//!   [`IDENTITY_TTL`] and dropped when this server changes a user or a team; a login, a new
//!   API key and running actions read it fresh ([`access_of_fresh`]), and a read that fails is
//!   a `503`, never a guess. The pipes' access is read in one bulk read per instance and kept
//!   for [`INDEX_TTL`].
//! - **`--no-auth`:** everyone is an administrator.
//!
//! The local CLI and Python API are not filtered (an instance's credentials are the trust
//! boundary); locks apply everywhere and are enforced by the core.

pub mod guard;
mod history;
pub mod rules;
pub mod runs;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use meerschaum_connector::InstanceConnector;
use meerschaum_core::users::User;
use meerschaum_core::{Map, Pipe, Value};

use crate::auth::{self, Principal as AuthPrincipal, Scopes};
use crate::error::ApiError;
use crate::state::{AppState, PipesDict};

pub use rules::{EVERYONE, Lock, Locks, PipeAccess, Role, TeamRole};

/// How long the identity behind a credential (type, attributes, teams) is reused.
pub const IDENTITY_TTL: Duration = Duration::from_secs(5);

/// How long an instance's pipes' access (one bulk read) is reused.
pub const INDEX_TTL: Duration = Duration::from_secs(3);

/// The user attributes that hold access rights: only administrators set them through the API
/// (self-registration and a user's own edits keep the stored values).
pub const RESERVED_USER_ATTRIBUTES: &[&str] = &[
    rules::SCOPES_ATTRIBUTE,
    rules::ROLE_ATTRIBUTE,
    "permissions",
    "teams",
];

/// Who a credential belongs to, as read from the instance.
#[derive(Debug, Clone)]
struct Identity {
    username: String,
    user_type: Option<String>,
    attributes: Option<Map>,
    teams: Vec<(String, TeamRole)>,
    /// The records of the teams the user is in (their attributes carry the team's grants).
    records: Vec<rules::Team>,
}

/// The most API key verifications [`AccessCache`] remembers.
const VERIFIED_SECRETS_CAP: usize = 4096;

/// The caches behind [`resolve`] and [`pipe_index`] (one per server state).
#[derive(Debug, Default)]
pub struct AccessCache {
    identities: Mutex<HashMap<String, (Instant, Identity)>>,
    indexes: Mutex<HashMap<String, (Instant, Arc<PipeIndex>)>>,
    /// The access last resolved for a credential, by the SHA-256 of its `Authorization` header:
    /// what a request's instance is scoped with before its handler authorizes it
    /// ([`instance_scope`]). Never an authorization by itself.
    scopes: Mutex<HashMap<[u8; 32], (Instant, Access)>>,
    /// API key secrets verified at most [`IDENTITY_TTL`] ago, by a digest of the token's ID, the
    /// presented secret and the stored hash ([`crate::auth::token_from_authorization`]): a
    /// repeated request skips the PBKDF2 verification, never the token's validity checks.
    verified_secrets: Mutex<HashMap<[u8; 32], Instant>>,
}

impl AccessCache {
    /// Whether this secret digest was verified at most [`IDENTITY_TTL`] ago.
    pub(crate) fn secret_verified(&self, key: &[u8; 32]) -> bool {
        self.verified_secrets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .is_some_and(|at| at.elapsed() < IDENTITY_TTL)
    }

    /// Record a verified secret digest; at most [`VERIFIED_SECRETS_CAP`] are kept (expired, then
    /// the oldest, go first).
    pub(crate) fn remember_secret(&self, key: [u8; 32]) {
        let mut verified = self
            .verified_secrets
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if verified.len() >= VERIFIED_SECRETS_CAP && !verified.contains_key(&key) {
            verified.retain(|_, at| at.elapsed() < IDENTITY_TTL);
            if verified.len() >= VERIFIED_SECRETS_CAP
                && let Some(oldest) = verified.iter().min_by_key(|(_, at)| **at).map(|(k, _)| *k)
            {
                verified.remove(&oldest);
            }
        }
        verified.insert(key, Instant::now());
    }

    /// Forget every cached identity (a user, role or team changed).
    pub fn forget_identities(&self) {
        self.identities
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.scopes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Forget the cached pipes' access of every instance (a pipe's access changed).
    pub fn forget_pipes(&self) {
        self.indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

/// The access of one request.
#[derive(Debug, Clone)]
pub struct Access {
    /// The authenticated principal (`None` under `--no-auth`).
    pub auth: Option<AuthPrincipal>,
    /// Original password-login binding, retained across a long prepare or spawned launch.
    /// It is a fingerprint, never the password, bearer or server signing key.
    pub credential: Option<String>,
    /// The rules' principal. Its `permissions` are the request's: an administrator's API key
    /// holds only its scopes (its `is_admin` is the owner's, for what it may see).
    pub principal: rules::Principal,
    /// The caller's primary team (the default team of the pipes it creates).
    pub primary_team: String,
    /// The caller's stored attributes (`None` for an unowned token, or `--no-auth`).
    pub attributes: Option<Map>,
    /// Under `--no-auth` (everyone is an administrator).
    pub no_auth: bool,
    /// The records of the caller's teams other than Everyone (their settings decide the team the
    /// caller acts for: [`Access::acting_team`]).
    pub team_records: Vec<rules::Team>,
    /// Ephemeral trusted backend capability. Never read from user attributes, JWTs or JSON.
    pub api_execution: crate::backends::ApiExecution,
}

impl Access {
    /// The access of everyone under `--no-auth` (and of the server itself).
    pub fn everything() -> Access {
        Access {
            auth: None,
            credential: None,
            principal: rules::Principal::admin(""),
            primary_team: EVERYONE.to_string(),
            attributes: None,
            no_auth: true,
            team_records: Vec::new(),
            api_execution: crate::backends::ApiExecution::Unavailable,
        }
    }

    /// Apply the normal Core wall, retaining declared execution scopes only when Main has
    /// its tracked API bridge. The input ceiling has already intersected role/token/parent
    /// authority; nothing here creates a scope or grants code/instance chaining.
    pub(crate) fn apply_grants(&mut self, grants: rules::TeamGrants) {
        let ceiling = self.principal.permissions.clone();
        self.principal = self.principal.clone().with_grants(grants);
        let crate::backends::ApiExecution::Tracked { terminals } = self.api_execution else {
            return;
        };
        if self.no_auth
            || self.principal.is_admin
            || !self.principal.grants.isolated
            || self.principal.grants.runs_code
        {
            return;
        }
        let registered = self.team_records.iter().any(|team| {
            rules::same_team(Some(&team.name), Some(&self.primary_team))
                && self.principal.is_member(Some(&team.name))
                && team
                    .id
                    .as_deref()
                    .and_then(|id| uuid::Uuid::parse_str(id).ok())
                    .is_some_and(|id| !id.is_nil())
                && team.execution().is_ok()
        });
        if !registered {
            return;
        }
        for permission in [
            rules::Permission::ACTIONS_EXECUTE,
            rules::Permission::WEBTERM_USE,
        ] {
            if (permission != rules::Permission::WEBTERM_USE || terminals)
                && (ceiling.contains(permission) || ceiling.contains(rules::ALL_SCOPE))
            {
                self.principal.permissions.insert(permission.into());
            }
        }
    }

    /// The isolated team the caller acts for when Python code runs on their behalf (5.1,
    /// [`meerschaum_core::team_scope::acting_team`]): `None` for administrators, `--no-auth` and
    /// the open side. `object_team` is the team of the object acted on (a pipe's, a job's).
    pub fn acting_team(&self, object_team: Option<&str>) -> Option<rules::Team> {
        if self.no_auth || !self.principal.is_isolated() {
            return None;
        }
        meerschaum_core::team_scope::acting_team(
            self.principal.is_admin,
            &self.principal.teams,
            &self.team_records,
            Some(&self.primary_team),
            object_team,
        )
        // Walled off, yet no record names the team: a team without connectors.
        .or_else(|| Some(rules::Team::new(&self.primary_team)))
    }

    /// Whether the caller is an administrator (everyone is under `--no-auth`).
    pub fn is_admin(&self) -> bool {
        self.principal.is_admin
    }

    /// Whether the caller manages every plugin: administrators outside a team boundary, and
    /// everyone under `--no-auth`. They install and publish plugins without recording them for a
    /// team.
    pub fn manages_every_plugin(&self) -> bool {
        self.no_auth || (self.principal.is_admin && self.principal.team_boundary.is_none())
    }

    /// The caller's username (a token's owner for an API key; `None` when anonymous).
    pub fn username(&self) -> Option<&str> {
        Some(self.principal.username.as_str()).filter(|u| !u.is_empty())
    }

    /// Whether the caller holds `permission` (an administrator's API key: only its scopes).
    pub fn has(&self, permission: &str) -> bool {
        self.principal.permissions.contains(permission)
            || self.principal.permissions.contains(rules::ALL_SCOPE)
            || (self.full_admin() && !rules::ALL_PERMISSIONS.contains(&permission))
    }

    /// An administrator with every permission (a password login, a `*` key, `--no-auth`).
    pub fn full_admin(&self) -> bool {
        self.principal.is_admin
            && rules::ALL_PERMISSIONS
                .iter()
                .all(|p| self.principal.permissions.contains(*p))
    }

    /// Require every permission of `scopes`, each also satisfied by its legacy spelling in
    /// `aliases` (`(permission, legacy)`): `403 Missing required scope: '...'` otherwise.
    pub fn require(&self, scopes: &[&str], aliases: &[(&str, &str)]) -> Result<(), ApiError> {
        for scope in scopes {
            let legacy = aliases
                .iter()
                .find(|(current, _)| current == scope)
                .map(|(_, legacy)| *legacy);
            if !self.has(scope) && !legacy.is_some_and(|l| self.has(l)) {
                return Err(ApiError::new(403, rules::missing_permission_message(scope)));
            }
        }
        Ok(())
    }

    /// Whether the caller is in `team` (everyone is in Everyone).
    pub fn in_team(&self, team: Option<&str>) -> bool {
        self.principal.is_admin || self.principal.is_member(team)
    }

    /// Whether the caller manages `team` (administrators manage every team).
    pub fn manages(&self, team: Option<&str>) -> bool {
        rules::can_manage_team(&self.principal, team.unwrap_or(EVERYONE))
    }

    /// Pipe access with the reservation from the live configuration of this instance.
    pub fn for_instance(&self, state: &AppState, instance_keys: &str) -> InstanceAccess<'_> {
        InstanceAccess {
            access: self,
            reservation: rules::connector_reservation(&state.connectors(), instance_keys)
                .unwrap_or_default(),
            shared: Vec::new(),
        }
    }

    /// [`Access::for_instance`] to list pipes: without those that have a hidden pipe's table.
    pub async fn for_listing(
        &self,
        state: &AppState,
        instance_keys: Option<&str>,
    ) -> Result<InstanceAccess<'_>, ApiError> {
        let keys = state.get_api_connector(instance_keys)?.connector_keys();
        let access = self.for_instance(state, &keys);
        if self.is_admin() {
            return Ok(access);
        }
        let index = pipe_index(state, instance_keys).await?;
        Ok(access.without_shared(&index))
    }

    /// Whether a pipe may be exposed through the generic pipe routes. Internal state has
    /// dedicated routes which filter its rows; its raw tables must not bypass those checks.
    /// Saved Pipelines use their dedicated routes, which also hide inaccessible members.
    pub fn can_see_pipe(&self, state: &AppState, pipe: &Pipe) -> bool {
        self.for_instance(state, pipe.instance_keys())
            .can_see_pipe(pipe)
    }

    /// Whether the caller may change this pipe within its permissions.
    pub fn can_edit_pipe(&self, state: &AppState, pipe: &Pipe) -> bool {
        self.for_instance(state, pipe.instance_keys())
            .can_edit(pipe.raw_parameters())
    }

    /// Whether the caller may see the email of `username`, a user in `teams`.
    pub fn can_see_email(&self, username: &str, teams: &[(String, TeamRole)]) -> bool {
        self.no_auth || rules::can_see_email_of(&self.principal, username, teams)
    }

    /// The caller's permissions as a scopes list (`['*']` for an administrator with every
    /// permission).
    pub fn scopes(&self) -> Scopes {
        if self.full_admin() {
            Scopes::List(vec![rules::ALL_SCOPE.into()])
        } else {
            Scopes::List(rules::ordered_permissions(&self.principal.permissions))
        }
    }
}

/// The request's pipe access on one instance, with its reservation read for this decision.
pub struct InstanceAccess<'a> {
    access: &'a Access,
    reservation: Vec<String>,
    /// [`IndexedPipe::keys_ref`] of the pipes that have a hidden pipe's table.
    shared: Vec<String>,
}

impl InstanceAccess<'_> {
    pub(crate) fn no_auth(&self) -> bool {
        self.access.no_auth
    }

    pub(crate) fn needs_authoritative_registration(&self) -> bool {
        !self.access.is_admin() && rules::extends_everyone(&self.reservation)
    }

    fn pipe_access(&self, parameters: &Map) -> Option<PipeAccess> {
        PipeAccess::for_authorization(parameters, &self.reservation, &self.access.principal)
    }

    /// Whether the caller may see a pipe with these parameters.
    pub fn can_see(&self, parameters: &Map) -> bool {
        self.pipe_access(parameters).is_some_and(|access| {
            rules::can_see(&self.access.principal, &access, &self.reservation)
        })
    }

    /// This access without the pipes of `index` that have a hidden pipe's table.
    pub(crate) fn without_shared(mut self, index: &PipeIndex) -> Self {
        self.shared = index.pipes_with(index.hidden_targets_for(&self));
        self
    }

    /// [`Access::can_see_pipe`] with this instance's reservation. A pipe whose target takes text
    /// from another pipe's parameters is hidden: these checks read its target before
    /// `{{ Pipe() }}` templates are resolved, and that text may name any table.
    pub fn can_see_pipe(&self, pipe: &Pipe) -> bool {
        self.can_see(pipe.raw_parameters())
            && (self.shared.is_empty() || !self.shared.contains(&keys_ref(pipe)))
            && (self.access.is_admin()
                || rules::target_sources(pipe.raw_parameters())
                    .refusal
                    .is_none()
                    && guard::shows_schema(pipe.raw_parameters())
                    && pipe.target(None).is_ok_and(|target| {
                        crate::sql_guard::check_target(
                            &target,
                            &crate::sql_guard::HiddenTables::default(),
                        )
                        .is_ok()
                    }))
    }

    /// [`Access::can_see_pipe`] for an entry of this instance's bulk pipe index.
    pub fn can_see_indexed(&self, pipe: &IndexedPipe) -> bool {
        self.can_see(&pipe.parameters)
            && (self.shared.is_empty() || !self.shared.contains(&pipe.keys_ref()))
            && (self.access.is_admin()
                || (pipe.connector_keys == "mrsm" && pipe.metric_key == "pipeline")
                || rules::target_sources(&pipe.parameters).refusal.is_none()
                    && guard::shows_schema(&pipe.parameters)
                    && pipe.targets.iter().all(|target| {
                        crate::sql_guard::check_target(
                            target,
                            &crate::sql_guard::HiddenTables::default(),
                        )
                        .is_ok()
                    }))
    }

    /// Whether the caller may change a pipe with these parameters (within its permissions).
    pub fn can_edit(&self, parameters: &Map) -> bool {
        self.pipe_access(parameters).is_some_and(|access| {
            rules::can_edit(&self.access.principal, &access, &self.reservation)
        })
    }

    /// Whether the caller may change a pipe's `access`.
    pub fn can_manage_access(&self, parameters: &Map) -> bool {
        self.pipe_access(parameters).is_some_and(|access| {
            rules::can_manage_access(&self.access.principal, &access, &self.reservation)
        })
    }

    /// Whether the caller may lock and unlock a pipe.
    pub fn can_lock(&self, parameters: &Map) -> bool {
        self.pipe_access(parameters).is_some_and(|access| {
            rules::can_lock(&self.access.principal, &access, &self.reservation)
        })
    }

    /// Whether the caller may change this pipe's access from `old` to `new`.
    pub fn check_access_change(&self, old: &PipeAccess, new: &PipeAccess) -> Result<(), String> {
        rules::check_access_change(&self.access.principal, old, new, &self.reservation)
    }
}

/// The server's default role (`api:permissions:default_role`, as [`crate::config`] resolved it).
pub fn default_role(state: &AppState) -> Role {
    Role::parse(&state.config.default_role).unwrap_or(rules::DEFAULT_ROLE)
}

pub use rules::LEGACY_SPELLINGS;

/// The scopes a credential grants, as a list: a JWT's `scopes` string claim (an instance quirk)
/// holds the permissions it contains; a legacy spelling ([`LEGACY_SPELLINGS`]) also grants the
/// current one.
pub(crate) fn granted_list(granted: &Scopes) -> Vec<String> {
    let out = match granted {
        Scopes::List(l) => l.clone(),
        Scopes::Str(s) => {
            let mut out: Vec<String> = rules::ALL_PERMISSIONS
                .iter()
                .filter(|p| s.contains(**p))
                .map(|p| p.to_string())
                .collect();
            if s.contains('*') {
                out.push(rules::ALL_SCOPE.into());
            }
            out
        }
    };
    rules::credential_scopes(&out)
}

/// `effective ∩ granted`: what a credential may do for its owner ([`rules::token_permissions`]:
/// lists written before 5.0 keep what they allowed). `*` on either side keeps the other side
/// whole: a `*` credential holds its owner's permissions (a plugin's own scopes included), and
/// an owner with `*` among their permissions lends a credential every scope it lists.
pub fn intersect(effective: &rules::Permissions, granted: &Scopes) -> rules::Permissions {
    rules::credential_permissions(effective, &granted_list(granted))
}

/// A user's effective permissions ([`rules::user_permissions`]), with `*` added for an
/// administrator and kept when a user's own permissions list it: they pass the checks of
/// plugins' own scopes too (as in v4), and their credentials keep every scope they list.
pub fn user_permissions(
    user_type: Option<&str>,
    attributes: Option<&Map>,
    default_role: Role,
) -> rules::Permissions {
    rules::credential_owner_permissions(user_type, attributes, default_role)
}

/// The teams of `username` on `conn` with their roles (Everyone included).
pub async fn user_teams(
    conn: &Arc<dyn InstanceConnector>,
    username: &str,
) -> Result<Vec<(String, TeamRole)>, meerschaum_connector::ConnectorError> {
    let mut teams = conn.get_user_teams(username).await?;
    if !teams.iter().any(|(t, _)| rules::is_everyone(Some(t))) {
        teams.insert(0, (EVERYONE.to_string(), TeamRole::Member));
    }
    Ok(teams)
}

fn identity_unavailable(e: impl std::fmt::Display) -> ApiError {
    auth::scopes_unavailable(e)
}

/// Read the identity of a user (type, attributes, teams), with the cache (`fresh`: read it from
/// the instance, and keep it for the next requests).
async fn user_identity(
    state: &AppState,
    username: &str,
    fresh: bool,
) -> Result<Identity, ApiError> {
    let key = format!("user:{username}");
    if !fresh && let Some(identity) = cached_identity(state, &key) {
        return Ok(identity);
    }
    let conn = state.instance();
    let mut user = User::new(username, None);
    user.instance_keys = Some(conn.connector_keys());
    let user_type = conn
        .get_user_type(&user)
        .await
        .map_err(identity_unavailable)?;
    let attributes = conn
        .get_user_attributes(&user)
        .await
        .map_err(identity_unavailable)?;
    // One read of the teams: the user's roles in them, and the records of their own teams.
    let all_teams = conn.get_teams().await.map_err(identity_unavailable)?;
    let mut teams: Vec<(String, TeamRole)> = all_teams
        .iter()
        .filter_map(|t| t.role_of(username).map(|role| (t.name.clone(), role)))
        .collect();
    if !teams.iter().any(|(t, _)| rules::is_everyone(Some(t))) {
        teams.insert(0, (EVERYONE.to_string(), TeamRole::Member));
    }
    let records = all_teams
        .into_iter()
        .filter(|t| !t.is_everyone() && t.role_of(username).is_some())
        .collect();
    let identity = Identity {
        username: username.to_string(),
        user_type,
        attributes,
        teams,
        records,
    };
    store_identity(state, key, identity.clone());
    Ok(identity)
}

fn cached_identity(state: &AppState, key: &str) -> Option<Identity> {
    let cache = state
        .access_cache()
        .identities
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache
        .get(key)
        .filter(|(at, _)| at.elapsed() < IDENTITY_TTL)
        .map(|(_, identity)| identity.clone())
}

fn store_identity(state: &AppState, key: String, identity: Identity) {
    let mut cache = state
        .access_cache()
        .identities
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if cache.len() > 4096 {
        cache.retain(|_, (at, _)| at.elapsed() < IDENTITY_TTL);
    }
    cache.insert(key, (Instant::now(), identity));
}

/// The identity a token acts as: its owner's (`None` for an unowned token). A token whose owner
/// no longer exists is refused.
async fn token_identity(
    state: &AppState,
    token: &meerschaum_connector::TokenModel,
    fresh: bool,
) -> Result<Option<Identity>, ApiError> {
    let Some(user_id) = token.user_id.clone().filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let username = state
        .instance()
        .get_username(&user_id)
        .await
        .map_err(identity_unavailable)?
        .map(|v| v.py_str());
    let Some(username) = username else {
        return Err(ApiError::unauthorized(
            "Invalid or revoked token.",
            Some("Bearer"),
        ));
    };
    user_identity(state, &username, fresh).await.map(Some)
}

/// The access of a principal whose credential grants `granted`, from an identity read at most
/// [`IDENTITY_TTL`] ago.
pub async fn access_of(
    state: &AppState,
    principal: AuthPrincipal,
    granted: &Scopes,
) -> Result<Access, ApiError> {
    access_of_with(state, principal, granted, false).await
}

/// [`access_of`] from an identity read now (`503` when it cannot be read): what a login, a new
/// credential and running actions are decided on.
pub async fn access_of_fresh(
    state: &AppState,
    principal: AuthPrincipal,
    granted: &Scopes,
) -> Result<Access, ApiError> {
    access_of_with(state, principal, granted, true).await
}

async fn access_of_with(
    state: &AppState,
    principal: AuthPrincipal,
    granted: &Scopes,
    fresh: bool,
) -> Result<Access, ApiError> {
    if let AuthPrincipal::Execution(identity) = &principal {
        let identity = if fresh {
            Box::pin(crate::executor::callbacks::load_identity(
                state,
                identity.grant.id,
                identity.grant.launch_id,
            ))
            .await?
        } else {
            (**identity).clone()
        };
        return Ok(crate::executor::callbacks::access(&identity, granted));
    }
    let identity = match &principal {
        AuthPrincipal::User(user) => Some(user_identity(state, &user.username, fresh).await?),
        AuthPrincipal::Token(token) => token_identity(state, token, fresh).await?,
        AuthPrincipal::Execution(_) => unreachable!("Execution principals resolved above"),
    };
    let (username, is_admin, permissions, teams, attributes, records) = match identity {
        Some(identity) => {
            let mut effective = user_permissions(
                identity.user_type.as_deref(),
                identity.attributes.as_ref(),
                default_role(state),
            );
            // What their teams add to their role (a team's `plugins_write`: the plugin
            // scopes), before the credential's own scopes narrow it.
            let primary = rules::primary_team(identity.attributes.as_ref(), &identity.teams);
            let team_grants =
                rules::TeamGrants::of(&identity.teams, &identity.records, Some(&primary));
            effective.extend(
                rules::team_granted_permissions(&team_grants)
                    .iter()
                    .map(|p| p.to_string()),
            );
            (
                identity.username,
                rules::is_admin_type(identity.user_type.as_deref()),
                intersect(&effective, granted),
                identity.teams,
                identity.attributes,
                identity.records,
            )
        }
        // An unowned token (made locally): its own scopes (`*` kept: every scope, a plugin's
        // too), in Everyone only.
        None => {
            let list = granted_list(granted);
            let mut permissions = rules::scopes_to_permissions(&list);
            if list.iter().any(|s| s.trim() == rules::ALL_SCOPE) {
                permissions.insert(rules::ALL_SCOPE.to_string());
            }
            (
                String::new(),
                false,
                permissions,
                vec![(EVERYONE.to_string(), TeamRole::Member)],
                None,
                Vec::new(),
            )
        }
    };
    let primary_team = rules::primary_team(attributes.as_ref(), &teams);
    let grants = rules::TeamGrants::of(&teams, &records, Some(&primary_team));
    let mut access = Access {
        auth: Some(principal),
        credential: None,
        principal: rules::Principal {
            username,
            is_admin,
            permissions,
            teams,
            grants: rules::TeamGrants::default(),
            team_boundary: None,
        },
        primary_team,
        attributes,
        no_auth: false,
        team_records: records,
        api_execution: state.actions.api_execution(),
    };
    access.apply_grants(grants);
    Ok(access)
}

/// Resolve the access of a request (`401` without valid credentials, `503` when they cannot be
/// read). Under `--no-auth`: [`Access::everything`].
pub async fn resolve(state: &AppState, headers: &HeaderMap) -> Result<Access, ApiError> {
    if let Some(access) = crate::executor::callbacks::current(headers) {
        return Ok(access);
    }
    if state.config.no_auth {
        return Ok(Access::everything());
    }
    let principal = auth::load_user_or_token(state, headers).await?;
    let granted = auth::granted_scopes(state, headers, &principal).await?;
    let mut access = access_of(state, principal, &granted).await?;
    if matches!(access.auth, Some(AuthPrincipal::User(_))) {
        access.credential = auth::bound_credential(state, headers);
    }
    if !matches!(access.auth, Some(AuthPrincipal::Execution(_)))
        && let Some(key) = scope_key(headers)
    {
        let mut scopes = state
            .access_cache()
            .scopes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if scopes.len() > 4096 {
            scopes.retain(|_, (at, _)| at.elapsed() < IDENTITY_TTL);
        }
        scopes.insert(key, (Instant::now(), access.clone()));
    }
    Ok(access)
}

fn scope_key(headers: &HeaderMap) -> Option<[u8; 32]> {
    use sha2::Digest;
    let value = headers.get(axum::http::header::AUTHORIZATION)?;
    Some(sha2::Sha256::digest(value.as_bytes()).into())
}

/// Whose teams decide the instance of a request, before its handler authorizes it: the access
/// resolved for the request's credential at most [`IDENTITY_TTL`] ago, else resolved now (once
/// per credential and window, so a handler's own check is not doubled on every request). `None`
/// without credentials, with invalid ones (the handler answers that) and under `--no-auth`.
///
/// This only chooses and refuses instances ([`crate::routes::Ctx::instance_keys`]); every
/// handler still authorizes the request itself.
pub async fn instance_scope(state: &AppState, headers: &HeaderMap) -> Option<Access> {
    if let Some(access) = crate::executor::callbacks::current(headers) {
        return Some(access);
    }
    if state.config.no_auth {
        return None;
    }
    let key = scope_key(headers)?;
    let cached = state
        .access_cache()
        .scopes
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .filter(|(at, _)| at.elapsed() < IDENTITY_TTL)
        .map(|(_, access)| access.clone());
    match cached {
        Some(access) => Some(access),
        None => resolve(state, headers).await.ok(),
    }
}

/// The isolated team `access` acts for when Python code runs on its behalf (5.1), for an object
/// of `object_team` (a pipe's or a job's team; `None`: no object): see [`Access::acting_team`].
pub fn acting_for(
    state: &AppState,
    access: &Access,
    object_team: Option<&str>,
) -> Option<Arc<meerschaum_connector::acting_team::ActingTeam>> {
    let team = access.acting_team(object_team)?;
    Some(Arc::new(meerschaum_connector::acting_team::ActingTeam::of(
        &team,
        &state.connectors(),
    )))
}

/// Run every request of a caller who acts for an isolated team inside that team's scope
/// ([`meerschaum_connector::acting_team`]), so the Python code it starts runs in the team's own
/// workers (5.1). Other requests run as before.
pub async fn acting_team_layer(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let caller = instance_scope(&state, req.headers()).await.map(Arc::new);
    let acting = caller
        .as_ref()
        .and_then(|access| acting_for(&state, access, None));
    crate::executor::context::scope(
        caller,
        meerschaum_connector::acting_team::scope(acting, next.run(req)),
    )
    .await
}

/// Why a request may not reach the Python API host (5.1): the host's `meerschaum` package
/// predates the lookup check for isolated teams ([`crate::proxy::HostProxy::guards_teams`]), an
/// isolated team is recorded, and the request may act for one: a bearer credential of a caller
/// who acts for an isolated team, or a console session (the server cannot tell whose it is
/// without the host). Such a host would serve those requests without the check, so they are
/// refused (`503`) with the cause and the fix. `None`: forward as before (an up-to-date host, no
/// isolated team, an anonymous request, or a caller who does not act for an isolated team).
pub async fn outdated_host_refusal(
    state: &AppState,
    headers: &HeaderMap,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse;
    let host = state.host.as_ref()?;
    if !meerschaum_core::team_scope::isolated_teams_recorded(&state.config.root_dir) {
        return None;
    }
    // A host that does not answer is refused too: whether it would check is unknown.
    if host.guards_teams(state.secret()).await == Some(true) {
        return None;
    }
    let bearer = headers.contains_key(axum::http::header::AUTHORIZATION);
    let session = headers
        .get_all(axum::http::header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|cookie| {
            cookie
                .split(';')
                .any(|pair| pair.split('=').next().map(str::trim) == Some("mrsm-session-id"))
        });
    let acts_for_team = if bearer {
        match instance_scope(state, headers).await {
            Some(access) => acting_for(state, &access, None).is_some(),
            // Invalid credentials: the host answers them as it always did (no team).
            None => false,
        }
    } else {
        false
    };
    if !(acts_for_team || session) {
        return None;
    }
    Some(
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "The API host's Python package `meerschaum` predates the lookup check for isolated \
                 teams, so plugin routes and pages are not served to requests that may act for \
                 one. Install `meerschaum>={}` in the API server's Python environment (or set \
                 MRSM_PYTHON to an interpreter that has it) and restart the server.",
                meerschaum_core::python_guard::expected_version()
            ),
        )
            .into_response(),
    )
}

/// Resolve the access of a request and require `scopes` (see [`Access::require`]).
pub async fn require(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
) -> Result<Access, ApiError> {
    require_with_aliases(state, headers, scopes, &[]).await
}

/// Resolve a request's current identity without the identity cache, then require its scopes.
pub async fn require_fresh(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
) -> Result<Access, ApiError> {
    let mut caller = if state.config.no_auth {
        Access::everything()
    } else {
        let principal = auth::load_user_or_token_fresh(state, headers).await?;
        match principal {
            AuthPrincipal::Execution(identity) => {
                // The fresh loader just completed live grant/origin/team validation. Its
                // remaining projection must not await or reuse request-local cached access.
                // Re-decode here so a bearer expiring during that load is still refused.
                let granted = auth::bearer_scopes(state, headers)?;
                crate::executor::callbacks::access(&identity, &granted)
            }
            principal => {
                let granted = auth::granted_scopes(state, headers, &principal).await?;
                access_of_fresh(state, principal, &granted).await?
            }
        }
    };
    if matches!(caller.auth, Some(AuthPrincipal::User(_))) {
        caller.credential = auth::bound_credential(state, headers);
    }
    caller.require(scopes, &[])?;
    Ok(caller)
}

/// [`require`] with legacy spellings.
pub async fn require_with_aliases(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
    aliases: &[(&str, &str)],
) -> Result<Access, ApiError> {
    let access = resolve(state, headers).await?;
    access.require(scopes, aliases)?;
    Ok(access)
}

/// Resolve supplied credentials; the legacy SDK's `Bearer None` means anonymous.
/// All other invalid credentials are refused, including on public routes.
pub async fn resolve_optional(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<Access>, ApiError> {
    if state.config.no_auth {
        return Ok(Some(Access::everything()));
    }
    if headers
        .get(axum::http::header::AUTHORIZATION)
        .is_none_or(|value| value.as_bytes() == b"Bearer None")
    {
        return Ok(None);
    }
    resolve(state, headers).await.map(Some)
}

// ------------------------------------------------------------------------------------------------
// Pipes
// ------------------------------------------------------------------------------------------------

/// One registered pipe of an instance, as far as access is concerned.
#[derive(Debug, Clone)]
pub struct IndexedPipe {
    /// The connector keys.
    pub connector_keys: String,
    /// The metric key.
    pub metric_key: String,
    /// The location key.
    pub location_key: Option<String>,
    /// The parameters.
    pub parameters: Map,
    /// The target table names (as configured and as the default).
    pub targets: Vec<String>,
    /// The other pipes of the instance whose table it has, as [`Self::keys_ref`], and whether only
    /// if they set a target.
    pub shares: Vec<(String, bool)>,
}

impl IndexedPipe {
    /// A pipe registered on `conn`.
    pub fn new(conn: &dyn InstanceConnector, pipe: &Pipe) -> Self {
        Self {
            connector_keys: pipe.connector_keys().into(),
            metric_key: pipe.metric_key().into(),
            location_key: pipe.location_key().map(Into::into),
            parameters: pipe.raw_parameters().clone(),
            targets: pipe_targets_on(conn, pipe),
            shares: rules::target_sources(pipe.raw_parameters())
                .neighbors(pipe.instance_keys())
                .map(|(pipe, inherited)| (keys_ref(pipe), inherited))
                .collect(),
        }
    }

    /// `connector|metric|location` (`None` for no location).
    pub fn keys_ref(&self) -> String {
        format!(
            "{}|{}|{}",
            self.connector_keys,
            self.metric_key,
            self.location_key.as_deref().unwrap_or("None")
        )
    }
}

/// [`IndexedPipe::keys_ref`] of any pipe.
pub(crate) fn keys_ref(pipe: &Pipe) -> String {
    let location = pipe.location_key().unwrap_or("None");
    format!("{}|{}|{location}", pipe.connector_keys(), pipe.metric_key())
}

/// The registered pipes of an instance (one bulk read).
#[derive(Debug, Clone, Default)]
pub struct PipeIndex {
    /// The instance keys.
    pub instance_keys: String,
    /// The pipes.
    pub pipes: Vec<IndexedPipe>,
    /// The instance's database identifier clipping rule, also used for SQL definitions.
    pub identifier_byte_limit: Option<usize>,
    /// The instance's SQL flavor.
    pub flavor: Option<String>,
}

impl PipeIndex {
    /// The pipe with these keys.
    pub fn get(&self, ck: &str, mk: &str, lk: Option<&str>) -> Option<&IndexedPipe> {
        self.pipes.iter().find(|p| {
            p.connector_keys == ck && p.metric_key == mk && p.location_key.as_deref() == lk
        })
    }

    /// The pipe a `pipe_ref` names (`instance|connector|metric|location` or without the
    /// instance; only the last three parts are compared).
    pub fn by_ref(&self, pipe_ref: &str) -> Option<&IndexedPipe> {
        let (ck, mk, lk) = split_ref(pipe_ref)?;
        self.get(ck, mk, lk)
    }

    /// The target names of the pipes `access` cannot see.
    pub fn hidden_targets(
        &self,
        state: &AppState,
        access: &Access,
    ) -> crate::sql_guard::HiddenTables {
        self.hidden_targets_for(&access.for_instance(state, &self.instance_keys))
    }

    pub(crate) fn hidden_targets_for(
        &self,
        access: &InstanceAccess<'_>,
    ) -> crate::sql_guard::HiddenTables {
        if access.access.is_admin() {
            return crate::sql_guard::HiddenTables::default();
        }
        self.hidden_targets_where(|pipe| !access.can_see(&pipe.parameters))
    }

    /// The target names of the pipes for which `is_hidden`, and the other pipes that have them.
    pub fn hidden_targets_where(
        &self,
        is_hidden: impl Fn(&IndexedPipe) -> bool,
    ) -> crate::sql_guard::HiddenTables {
        let hidden = || self.pipes.iter().filter(|p| is_hidden(p));
        let tables =
            crate::sql_guard::HiddenTables::new(hidden().flat_map(|p| p.targets.iter().cloned()))
                .with_identifier_byte_limit(self.identifier_byte_limit)
                .with_flavor(self.flavor.as_deref());
        // A pipe that names a hidden table itself is refused by that name, but not the pipes that
        // take the table from it.
        let named = self.pipes.iter().filter(|p| tables.names_any(&p.targets));
        let sharing = self.sharing(hidden().chain(named));
        tables.with_pipes(sharing)
    }

    /// [`IndexedPipe::keys_ref`] of the pipes that have one of `tables`, by its name or through
    /// others.
    pub fn pipes_with(&self, tables: crate::sql_guard::HiddenTables) -> Vec<String> {
        let named = self.pipes.iter().filter(|p| tables.names_any(&p.targets));
        let mut pipes: Vec<String> = named.map(IndexedPipe::keys_ref).collect();
        pipes.extend(tables.into_pipes());
        pipes
    }

    /// The pipes that have the table of one of `hidden`, directly or through others.
    fn sharing<'a>(&'a self, hidden: impl Iterator<Item = &'a IndexedPipe>) -> Vec<String> {
        let sharing: Vec<&IndexedPipe> =
            self.pipes.iter().filter(|p| !p.shares.is_empty()).collect();
        if sharing.is_empty() {
            return Vec::new();
        }
        let sets_target = |p: &IndexedPipe| {
            let set = |key: &&str| p.parameters.get(*key).is_some_and(Value::truthy);
            !p.shares.is_empty() || rules::TARGET_KEYS.iter().any(set)
        };
        // Every table that is out of reach, and whether a `reference` to its pipe inherits it.
        let mut tables: HashMap<String, bool> =
            hidden.map(|p| (p.keys_ref(), sets_target(p))).collect();
        let mut out = Vec::new();
        loop {
            let reached = |(other, inherited): &(String, bool)| {
                tables.get(other).is_some_and(|sets| *sets || !inherited)
            };
            let more: Vec<String> = sharing
                .iter()
                .filter(|p| p.shares.iter().any(reached))
                .map(|p| p.keys_ref())
                .filter(|keys| !tables.contains_key(keys))
                .collect();
            if more.is_empty() {
                return out;
            }
            tables.extend(more.iter().map(|keys| (keys.clone(), true)));
            out.extend(more);
        }
    }

    /// How many pipes `access` cannot see.
    pub fn hidden_count(&self, state: &AppState, access: &Access) -> usize {
        if access.is_admin() {
            return 0;
        }
        let access = access.for_instance(state, &self.instance_keys);
        self.pipes
            .iter()
            .filter(|p| !access.can_see(&p.parameters))
            .count()
    }
}

/// `(connector, metric, location)` of a `pipe_ref` with or without its instance.
pub fn split_ref(pipe_ref: &str) -> Option<(&str, &str, Option<&str>)> {
    let parts: Vec<&str> = pipe_ref.split('|').collect();
    let (ck, mk, lk) = match parts.as_slice() {
        [_, ck, mk, lk] => (*ck, *mk, *lk),
        [ck, mk, lk] => (*ck, *mk, *lk),
        [ck, mk] => (*ck, *mk, "None"),
        _ => return None,
    };
    let lk = (!matches!(lk, "None" | "" | "null" | "[None]")).then_some(lk);
    Some((ck, mk, lk))
}

/// The target table names of a pipe (configured and default).
pub fn pipe_targets(pipe: &Pipe) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(t) = pipe.target(None) {
        out.push(t);
    }
    let legacy = pipe.target_legacy();
    if !out.contains(&legacy) {
        out.push(legacy);
    }
    out
}

/// The configured/default targets and the physical names an instance actually uses.
pub fn pipe_targets_on(conn: &dyn InstanceConnector, pipe: &Pipe) -> Vec<String> {
    let mut targets = pipe_targets(pipe);
    for target in conn.pipe_target_aliases(pipe) {
        if !targets.contains(&target) {
            targets.push(target);
        }
    }
    targets
}

pub(crate) fn index_from_dict(
    instance_keys: &str,
    dict: &PipesDict,
    conn: &dyn InstanceConnector,
) -> PipeIndex {
    let mut pipes = Vec::new();
    for metrics in dict.values() {
        for locations in metrics.values() {
            for handle in locations.values() {
                pipes.push(IndexedPipe::new(conn, &handle.pipe));
            }
        }
    }
    PipeIndex {
        instance_keys: instance_keys.to_string(),
        pipes,
        identifier_byte_limit: conn.sql_identifier_byte_limit(),
        flavor: conn.sql_flavor().map(Into::into),
    }
}

/// The registered pipes of `instance_keys` (the server's instance by default) and their access:
/// one bulk read, reused for [`INDEX_TTL`].
pub async fn pipe_index(
    state: &AppState,
    instance_keys: Option<&str>,
) -> Result<Arc<PipeIndex>, ApiError> {
    let conn = state.get_api_connector(instance_keys)?;
    let keys = conn.connector_keys();
    {
        let cache = state
            .access_cache()
            .indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((at, index)) = cache.get(&keys)
            && at.elapsed() < INDEX_TTL
        {
            return Ok(index.clone());
        }
    }
    let dict = state.pipes(instance_keys, true).await?;
    let index = Arc::new(index_from_dict(&keys, &dict, conn.as_ref()));
    state
        .access_cache()
        .indexes
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(keys, (Instant::now(), index.clone()));
    Ok(index)
}

/// Whether `access` may see the pipe a `pipe_ref` names on `index` (a pipe that is not
/// registered there has the default access: visible).
pub fn can_see_ref(state: &AppState, access: &Access, index: &PipeIndex, pipe_ref: &str) -> bool {
    if access.is_admin() {
        return true;
    }
    match index.by_ref(pipe_ref) {
        Some(p) => access
            .for_instance(state, &index.instance_keys)
            .can_see_indexed(p),
        None => true,
    }
}

type InstanceRegistrations = (
    HashMap<String, String>,
    HashMap<String, meerschaum_connector::pipe_ops::RenameAlias>,
);

/// Who may see and change the pipes `pipe_ref`s name, across instances, within one request
/// (each instance's pipes are read once). A pipe on an instance this server does not serve to
/// the caller is hidden; a pipe that is not registered has the default access.
pub struct RefFilter {
    state: AppState,
    access: Access,
    default_instance: String,
    indexes: HashMap<String, Option<Arc<PipeIndex>>>,
    pipelines: Option<HashMap<String, String>>,
    registrations: HashMap<String, Option<InstanceRegistrations>>,
    run_generations: HashMap<String, bool>,
    strict_generations: bool,
    hidden_seen: bool,
    client_refs: bool,
    selected_engine: Arc<dyn crate::backends::EngineBackend>,
    native_registry: Option<NativeFilter>,
    fresh_metadata: bool,
}

struct NativeFilter {
    logical: String,
    connector: Arc<dyn InstanceConnector>,
    service: Option<Access>,
    loaded: Option<Option<Arc<crate::routes::engine::registry::NativeRegistry>>>,
}

impl RefFilter {
    /// A filter for `access`; refs without an instance are on `default_instance`.
    pub fn new(state: &AppState, access: &Access, default_instance: &str) -> RefFilter {
        RefFilter {
            state: state.clone(),
            access: access.clone(),
            default_instance: default_instance.to_string(),
            indexes: HashMap::new(),
            pipelines: None,
            registrations: HashMap::new(),
            run_generations: HashMap::new(),
            strict_generations: false,
            hidden_seen: false,
            client_refs: false,
            selected_engine: state.engine.clone(),
            native_registry: None,
            fresh_metadata: false,
        }
    }

    /// The caller's access.
    pub fn access(&self) -> &Access {
        &self.access
    }

    /// Administrator projection shortcuts are valid only within both independent principals.
    pub fn unrestricted(&self) -> bool {
        self.access.is_admin() && self.native_registry.is_none()
    }

    pub(crate) fn fresh_metadata(mut self) -> Self {
        self.fresh_metadata = true;
        self
    }

    pub(crate) fn with_selected_engine(
        mut self,
        backend: Arc<dyn crate::backends::EngineBackend>,
    ) -> Self {
        self.selected_engine = backend;
        self
    }

    pub(crate) fn with_native_registry(
        mut self,
        logical: &str,
        connector: Arc<dyn InstanceConnector>,
        service: Option<Access>,
    ) -> Self {
        self.native_registry = Some(NativeFilter {
            logical: logical.into(),
            connector,
            service,
            loaded: None,
        });
        self
    }

    fn registry_connector(&self, instance: &str) -> Result<Arc<dyn InstanceConnector>, ApiError> {
        if let Some(native) = &self.native_registry {
            if instance != native.logical && instance != native.connector.connector_keys() {
                return Err(ApiError::not_found());
            }
            guard::check_connector_teams(&self.state, &self.access, &native.logical)?;
            let service = native.service.as_ref().ok_or_else(ApiError::not_found)?;
            guard::check_connector_teams(&self.state, service, &native.connector.connector_keys())?;
            return Ok(native.connector.clone());
        }
        let conn = self.state.get_api_connector(Some(instance))?;
        guard::check_connector_teams(&self.state, &self.access, &conn.connector_keys())?;
        Ok(conn)
    }

    async fn native_objects(
        &mut self,
    ) -> Option<Arc<crate::routes::engine::registry::NativeRegistry>> {
        let native = self.native_registry.as_mut()?;
        if native.loaded.is_none() {
            native.loaded = Some(
                crate::routes::engine::registry::NativeRegistry::load(
                    &self.state,
                    &native.logical,
                    native.connector.clone(),
                )
                .await
                .ok()
                .map(Arc::new),
            );
        }
        native.loaded.as_ref()?.clone()
    }

    /// The exact selected registry used to interpret local metadata references.
    pub fn default_instance(&self) -> &str {
        &self.default_instance
    }

    /// Engine clients record refs with their own `api:<label>` for this server. Interpret
    /// those refs on the selected registry instead of requiring the server to know that label.
    pub fn for_engine(mut self) -> Self {
        self.client_refs = true;
        self
    }

    /// Whether this request has encountered an inaccessible member of its run or plan.
    pub fn has_hidden(&self) -> bool {
        self.hidden_seen
    }

    /// Whole-run metadata may name saved Pipelines whose member Pipes are public.
    /// Match every snapshot to a fresh, visible registration on this exact registry.
    /// Missing snapshots retain the legacy per-Pipe history policy.
    pub async fn pipeline_snapshots_visible(&mut self, selection: &serde_json::Value) -> bool {
        if self.unrestricted() && !self.strict_generations {
            return true;
        }
        let snapshots = match selection.get("pipeline_definitions") {
            None | Some(serde_json::Value::Null) => return true,
            Some(serde_json::Value::Array(snapshots)) if snapshots.is_empty() => return true,
            Some(serde_json::Value::Array(snapshots)) => snapshots,
            _ => return false,
        };
        let Ok(conn) = self.registry_connector(&self.default_instance) else {
            return false;
        };
        if self.pipelines.is_none() {
            let mut identities: HashMap<String, Option<String>> = HashMap::new();
            let listing = conn
                .registered_pipes(&meerschaum_connector::PipesKeysQuery {
                    connector_keys: vec!["mrsm".into()],
                    metric_keys: vec!["pipeline".into()],
                    ..Default::default()
                })
                .await;
            if let Ok(listing) = listing {
                let physical = conn.connector_keys();
                let caller = self.access.for_instance(
                    &self.state,
                    self.native_registry
                        .as_ref()
                        .map_or(physical.as_str(), |native| native.logical.as_str()),
                );
                let service = self
                    .native_registry
                    .as_ref()
                    .and_then(|native| native.service.as_ref())
                    .map(|access| access.for_instance(&self.state, &physical));
                for (_, entry) in listing {
                    let parameters = match entry.extra {
                        Some(Value::Map(parameters)) => parameters,
                        Some(Value::Str(text)) => match Value::from_json_str(&text) {
                            Ok(Value::Map(parameters)) => parameters,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    let (Some(name), Some(Value::Map(definition))) =
                        (entry.location_key, parameters.get("pipeline"))
                    else {
                        continue;
                    };
                    let identity = match definition.get("id") {
                        // A name-only legacy identity cannot prove continuity after recreation.
                        None => continue,
                        Some(Value::Str(identity))
                            if !identity.is_empty() && !identity.starts_with("legacy:") =>
                        {
                            identity.clone()
                        }
                        _ => continue,
                    };
                    let visible_name = (caller.can_see(&parameters)
                        && (self.native_registry.is_none()
                            || service
                                .as_ref()
                                .is_some_and(|service| service.can_see(&parameters))))
                    .then_some(name);
                    // A duplicate UUID is ambiguous even when its other registration is hidden.
                    identities
                        .entry(identity)
                        .and_modify(|name| *name = None)
                        .or_insert(visible_name);
                }
            }
            // A failed metadata read withholds the run, never assumes public access.
            self.pipelines = Some(
                identities
                    .into_iter()
                    .filter_map(|(identity, name)| name.map(|name| (identity, name)))
                    .collect(),
            );
        }
        let visible = self.pipelines.as_ref().expect("initialized");
        snapshots.iter().all(|snapshot| {
            if snapshot
                .get("id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|identity| identity.starts_with("legacy:"))
            {
                return false;
            }
            let Some(_) = snapshot.get("name").and_then(serde_json::Value::as_str) else {
                return false;
            };
            let Some(identity) = snapshot.get("id").and_then(serde_json::Value::as_str) else {
                return false;
            };
            visible.contains_key(identity)
                && meerschaum_connector::sync_metrics::snapshot_registry(snapshot)
                    == Some(conn.connector_keys().as_str())
        })
    }

    /// Whether any member of a stored engine run is visible. Raw event-table reads use this
    /// as well as checking each event's pipe, since run-level events have no `pipe_ref`.
    pub async fn run_visible(&mut self, run_id: &str) -> bool {
        let records = self
            .selected_engine
            .get_runs(&crate::backends::RunsFilter {
                run_id: Some(run_id.to_string()),
                ..Default::default()
            })
            .await;
        match records {
            Ok(records) => !runs::visible_runs(self, records).await.is_empty(),
            Err(_) => false,
        }
    }

    async fn entry(&mut self, pipe_ref: &str) -> Option<Option<(String, IndexedPipe)>> {
        if self.native_registry.is_some() {
            let registry = self.native_objects().await?;
            let object = registry.object(pipe_ref).ok()?;
            let pipe = &object.logical;
            return Some(Some((
                pipe.instance_keys().into(),
                IndexedPipe {
                    connector_keys: pipe.connector_keys().into(),
                    metric_key: pipe.metric_key().into(),
                    location_key: pipe.location_key().map(str::to_string),
                    parameters: pipe.raw_parameters().clone(),
                    targets: pipe_targets(pipe),
                    shares: Vec::new(),
                },
            )));
        }
        let parts: Vec<&str> = pipe_ref.split('|').collect();
        let instance = if parts.len() == 4 && !(self.client_refs && parts[0].starts_with("api:")) {
            parts[0].to_string()
        } else {
            self.default_instance.clone()
        };
        if !self.indexes.contains_key(&instance) {
            let index = match self.registry_connector(&instance) {
                Ok(conn) if self.fresh_metadata => self
                    .state
                    .pipes(Some(&instance), true)
                    .await
                    .ok()
                    .map(|dict| Arc::new(index_from_dict(&instance, &dict, conn.as_ref()))),
                Ok(_) => pipe_index(&self.state, Some(&instance)).await.ok(),
                Err(_) => None,
            };
            self.indexes.insert(instance.clone(), index);
        }
        let index = self.indexes.get(&instance)?.as_ref()?;
        Some(
            index
                .by_ref(pipe_ref)
                .cloned()
                .map(|pipe| (index.instance_keys.clone(), pipe)),
        )
    }

    /// Whether the caller may see the pipe `pipe_ref` names.
    pub async fn visible(&mut self, pipe_ref: &str) -> bool {
        if self.unrestricted() {
            return true;
        }
        if self.native_registry.is_some() {
            let visible = match self.native_objects().await {
                Some(registry) => self
                    .native_registry
                    .as_ref()
                    .and_then(|native| native.service.as_ref())
                    .is_some_and(|service| {
                        registry
                            .check(&self.state, &self.access, service, pipe_ref, false)
                            .is_ok()
                    }),
                None => false,
            };
            self.hidden_seen |= !visible;
            return visible;
        }
        let visible = match self.entry(pipe_ref).await {
            None => false,
            Some(None) => true,
            Some(Some((instance, p))) => self
                .access
                .for_instance(&self.state, &instance)
                .can_see_indexed(&p),
        };
        self.hidden_seen |= !visible;
        visible
    }

    /// Whether the caller may change the pipe `pipe_ref` names (`locked_sync`: whether its
    /// `sync` lock skips it anyway).
    pub async fn editable(&mut self, pipe_ref: &str) -> (bool, bool) {
        let entry = self.entry(pipe_ref).await;
        let locked = matches!(&entry, Some(Some((_, p))) if rules::Locks::from_parameters(&p.parameters).contains(rules::Lock::Sync));
        if self.unrestricted() {
            return (true, locked);
        }
        if self.native_registry.is_some() {
            let editable = match self.native_objects().await {
                Some(registry) => self
                    .native_registry
                    .as_ref()
                    .and_then(|native| native.service.as_ref())
                    .is_some_and(|service| {
                        registry
                            .check(&self.state, &self.access, service, pipe_ref, true)
                            .is_ok()
                    }),
                None => false,
            };
            return (editable, locked);
        }
        let editable = match entry {
            None => false,
            Some(None) => true,
            Some(Some((instance, p))) => {
                let access = self.access.for_instance(&self.state, &instance);
                access.can_see_indexed(&p) && access.can_edit(&p.parameters)
            }
        };
        (editable, locked)
    }
}

/// The `404` of a pipe the caller cannot see (the same as a pipe that does not exist).
pub fn hidden_pipe(pipe: &Pipe) -> ApiError {
    ApiError::new(404, format!("{pipe} was not found."))
}

/// The `403` of a pipe the caller may see but not change.
pub fn not_editable(pipe: &Pipe) -> ApiError {
    ApiError::new(
        403,
        format!(
            "You cannot change {pipe}: only its owner, its team's managers and administrators may."
        ),
    )
}

/// The value a stored parameter key had (for comparing an edit with what is stored).
pub fn stored(parameters: Option<&Map>, key: &str) -> Option<Value> {
    parameters.and_then(|p| p.get(key)).cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembered_secrets_never_exceed_the_cap() {
        let cache = AccessCache::default();
        let key = |n: usize| {
            let mut key = [0u8; 32];
            key[..8].copy_from_slice(&(n as u64).to_le_bytes());
            key
        };
        for n in 0..VERIFIED_SECRETS_CAP + 1000 {
            cache.remember_secret(key(n));
        }
        let len = || cache.verified_secrets.lock().unwrap().len();
        assert_eq!(len(), VERIFIED_SECRETS_CAP);
        assert!(cache.secret_verified(&key(VERIFIED_SECRETS_CAP + 999)));
        assert!(!cache.secret_verified(&key(0)), "the oldest goes first");
        cache.remember_secret(key(VERIFIED_SECRETS_CAP + 999));
        assert_eq!(len(), VERIFIED_SECRETS_CAP);
    }

    #[test]
    fn credentials_are_capped_by_their_owners_permissions() {
        let editor = Role::Editor.permissions();
        let all = Scopes::List(vec!["*".into()]);
        assert_eq!(intersect(&editor, &all), editor);
        let narrow = Scopes::List(vec!["pipes:read".into(), "actions:execute".into()]);
        assert_eq!(
            intersect(&editor, &narrow).into_iter().collect::<Vec<_>>(),
            vec!["pipes:read".to_string()]
        );
        // `pipes:write` in a list written before 5.0 still registers pipes.
        let legacy = Scopes::List(vec!["pipes:write".into()]);
        assert!(intersect(&editor, &legacy).contains("pipes:register"));
        let text = Scopes::Str("[\"pipes:read\"]".into());
        assert_eq!(
            intersect(&editor, &text).into_iter().collect::<Vec<_>>(),
            vec!["pipes:read".to_string()]
        );
    }

    #[test]
    fn pipe_refs_split_with_or_without_instance() {
        assert_eq!(
            split_ref("sql:main|sql:a|w|None"),
            Some(("sql:a", "w", None))
        );
        assert_eq!(
            split_ref("sql:a|w|home"),
            Some(("sql:a", "w", Some("home")))
        );
        assert_eq!(split_ref("x"), None);
    }

    #[test]
    fn an_administrators_narrow_key_sees_everything_but_holds_its_scopes() {
        let mut access = Access::everything();
        access.no_auth = false;
        access.principal.permissions = ["pipes:read".to_string()].into_iter().collect();
        assert!(access.is_admin() && !access.full_admin());
        assert!(access.has("pipes:read") && !access.has("pipes:write"));
        assert!(access.require(&["pipes:write"], &[]).is_err());
        let private = Value::from_json_str(
            r#"{"access": {"owner": "x", "team": "t", "visibility": "private"}}"#,
        )
        .unwrap()
        .to_map();
        assert!(
            InstanceAccess {
                access: &access,
                reservation: Vec::new(),
                shared: Vec::new(),
            }
            .can_see(&private)
        );
        assert!(Access::everything().has("my_plugin:custom"));
    }
}
