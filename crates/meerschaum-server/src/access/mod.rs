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
mod identity;
mod index;
mod references;
pub mod rules;
pub mod runs;

pub(crate) use identity::granted_list;
pub use identity::{
    IDENTITY_TTL, access_of, access_of_fresh, acting_for, acting_team_layer, default_role,
    instance_scope, intersect, outdated_host_refusal, require, require_fresh, require_with_aliases,
    resolve, resolve_optional, user_permissions, user_teams,
};
pub use index::{
    INDEX_TTL, IndexedPipe, PipeIndex, can_see_ref, pipe_index, pipe_targets, pipe_targets_on,
    split_ref,
};
pub(crate) use index::{index_from_dict, keys_ref};
pub use references::RefFilter;

pub use rules::{EVERYONE, LEGACY_SPELLINGS, Lock, Locks, PipeAccess, Role, TeamRole};

use identity::Identity;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use meerschaum_core::{Map, Pipe, Value};

use crate::auth::{Principal as AuthPrincipal, Scopes};
use crate::error::ApiError;
use crate::state::AppState;

/// The user attributes that hold access rights: only administrators set them through the API
/// (self-registration and a user's own edits keep the stored values).
pub const RESERVED_USER_ATTRIBUTES: &[&str] = &[
    rules::SCOPES_ATTRIBUTE,
    rules::ROLE_ATTRIBUTE,
    "permissions",
    "teams",
];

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
