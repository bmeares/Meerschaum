//! Authentication and authorization: the secret key file, HS256 JWTs, the `fastapi_login`
//! manager, long-lived API keys (`mrsm-key:`), `ScopedAuth` and `CurrentScopes`
//! (`meerschaum/api/_oauth2.py`, `_tokens.py`, `routes/_login.py`).
//!
//! JWTs are byte-identical to PyJWT's for the same claims (sorted compact header, compact
//! payload in insertion order) and are signed with the root directory's secret file, so tokens
//! issued by 4.1 (and by the Python API host) validate here and the other way around.

use std::path::Path;
use std::sync::Arc;

use axum::http::HeaderMap;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use meerschaum_connector::{InstanceConnector, TokenModel};
use meerschaum_core::users::User;
use meerschaum_core::{SuccessTuple, Value};
use serde_json::{Map as JsonMap, Value as Json};
use sha2::Sha256;
use uuid::Uuid;

use crate::error::ApiError;
use crate::state::AppState;

type HmacSha256 = Hmac<Sha256>;

/// The scopes `is_user_allowed_to_execute()` requires of non-admins (`NECESSARY_SCOPES`).
pub const NECESSARY_SCOPES: &[&str] = &["actions:execute", "jobs:execute"];

// ------------------------------------------------------------------------------------------------
// Secret key
// ------------------------------------------------------------------------------------------------

/// `generate_secret_key()`: read the secret key file, or create it with 24 random bytes as hex.
/// The key is the file's UTF-8 bytes (the hex text itself, not the decoded bytes).
pub fn generate_secret_key(path: &Path) -> std::io::Result<Vec<u8>> {
    if path.exists() {
        return Ok(std::fs::read_to_string(path)?.into_bytes());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let bytes =
        meerschaum_core::users::urandom(24).map_err(|e| std::io::Error::other(e.to_string()))?;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    std::fs::write(path, &hex)?;
    Ok(hex.into_bytes())
}

// ------------------------------------------------------------------------------------------------
// JWT (HS256)
// ------------------------------------------------------------------------------------------------

/// Why a JWT was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JwtError {
    /// Not three base64url segments, bad JSON, or a non-object payload.
    #[error("Not enough segments")]
    Malformed,
    /// The header's `alg` is not `HS256`.
    #[error("The specified alg value is not allowed")]
    Algorithm,
    /// The signature does not match.
    #[error("Signature verification failed")]
    Signature,
    /// `exp` is in the past.
    #[error("Signature has expired")]
    Expired,
    /// `nbf` is in the future.
    #[error("The token is not yet valid (nbf)")]
    Immature,
    /// A registered claim has the wrong type (`exp`, `nbf`, `iat` not integers, `sub` not a
    /// string).
    #[error("Invalid claim: {0}")]
    Claim(&'static str),
}

/// `jwt.encode(claims, secret, 'HS256')` (PyJWT): the header is `{"alg":"HS256","typ":"JWT"}`
/// (sorted keys), the payload is compact JSON in the claims' insertion order with
/// `ensure_ascii=True`.
pub fn jwt_encode(claims: &meerschaum_core::Map, secret: &[u8]) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = meerschaum_core::pyfmt::json_dumps(
        &Value::Map(claims.clone()),
        meerschaum_core::pyfmt::JsonStyle::Compact,
        true,
    );
    let payload = URL_SAFE_NO_PAD.encode(payload.as_bytes());
    let signing_input = format!("{header}.{payload}");
    let sig = sign(signing_input.as_bytes(), secret);
    format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig))
}

fn sign(input: &[u8], secret: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(input);
    mac.finalize().into_bytes().to_vec()
}

fn b64url_decode(s: &str) -> Result<Vec<u8>, JwtError> {
    URL_SAFE_NO_PAD
        .decode(s.trim_end_matches('='))
        .map_err(|_| JwtError::Malformed)
}

fn int_claim(payload: &JsonMap<String, Json>, key: &'static str) -> Result<Option<i64>, JwtError> {
    match payload.get(key) {
        None => Ok(None),
        Some(Json::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .map(Some)
            .ok_or(JwtError::Claim(key)),
        Some(_) => Err(JwtError::Claim(key)),
    }
}

/// `jwt.decode(token, secret, algorithms=['HS256'])` (PyJWT / python-jose): verify the signature
/// and the registered claims, and return the payload.
pub fn jwt_decode(
    token: &str,
    secret: &[u8],
    now: DateTime<Utc>,
) -> Result<JsonMap<String, Json>, JwtError> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(JwtError::Malformed);
    }
    let header: Json =
        serde_json::from_slice(&b64url_decode(parts[0])?).map_err(|_| JwtError::Malformed)?;
    if header.get("alg").and_then(Json::as_str) != Some("HS256") {
        return Err(JwtError::Algorithm);
    }
    let sig = b64url_decode(parts[2])?;
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(format!("{}.{}", parts[0], parts[1]).as_bytes());
    mac.verify_slice(&sig).map_err(|_| JwtError::Signature)?;
    let payload: Json =
        serde_json::from_slice(&b64url_decode(parts[1])?).map_err(|_| JwtError::Malformed)?;
    let Json::Object(payload) = payload else {
        return Err(JwtError::Malformed);
    };
    let now = now.timestamp();
    if let Some(exp) = int_claim(&payload, "exp")?
        && exp <= now
    {
        return Err(JwtError::Expired);
    }
    if let Some(nbf) = int_claim(&payload, "nbf")?
        && nbf > now
    {
        return Err(JwtError::Immature);
    }
    int_claim(&payload, "iat")?;
    if payload.get("sub").is_some_and(|s| !s.is_string()) {
        return Err(JwtError::Claim("sub"));
    }
    Ok(payload)
}

// ------------------------------------------------------------------------------------------------
// Principals and scopes
// ------------------------------------------------------------------------------------------------

/// The authenticated principal (`Union[User, Token]`).
#[derive(Debug, Clone, PartialEq)]
pub enum Principal {
    /// A user (password login).
    User(User),
    /// A token (client-credentials login or an API key).
    Token(TokenModel),
    /// One main-owned execution capability; never treated as an ordinary user or admin token.
    Execution(Box<crate::executor::callbacks::Identity>),
}

impl Principal {
    /// The username for users (`curr_user.username`); tokens have none (Python raises
    /// `AttributeError`, a 500).
    pub fn username(&self) -> Option<&str> {
        match self {
            Principal::User(u) => Some(&u.username),
            Principal::Token(_) => None,
            Principal::Execution(identity) => identity.current.username(),
        }
    }

    /// The principal as a `User` (tokens map to a user with no name, as their methods would
    /// fail in Python).
    pub fn as_user(&self) -> Option<&User> {
        match self {
            Principal::User(u) => Some(u),
            Principal::Token(_) => None,
            Principal::Execution(_) => None,
        }
    }
}

/// Granted scopes: a list, or (for JWTs whose `scopes` claim is a string) Python's substring
/// membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scopes {
    /// A list of scope names.
    List(Vec<String>),
    /// A string claim.
    ///
    /// PARITY: `'*' in current_scopes` is a substring test when an instance returned the scopes
    /// as a JSON string (`api/_oauth2.py:239`).
    Str(String),
}

impl Scopes {
    /// `scope in current_scopes`.
    pub fn has(&self, scope: &str) -> bool {
        match self {
            Scopes::List(l) => l.iter().any(|s| s == scope),
            Scopes::Str(s) => s.contains(scope),
        }
    }

    /// From a JWT `scopes` claim (`payload.get('scopes', [])`).
    pub fn from_claim(v: Option<&Json>) -> Scopes {
        match v {
            Some(Json::String(s)) => Scopes::Str(s.clone()),
            Some(Json::Array(items)) => Scopes::List(
                items
                    .iter()
                    .map(|i| match i {
                        Json::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect(),
            ),
            _ => Scopes::List(Vec::new()),
        }
    }

    /// The scopes as a list (`['*']` when granted everything).
    pub fn to_list(&self) -> Vec<String> {
        match self {
            Scopes::List(l) => l.clone(),
            Scopes::Str(s) => vec![s.clone()],
        }
    }
}

/// Python's `is_uuid(s)`.
pub fn is_uuid(s: &str) -> bool {
    Uuid::parse_str(s.trim()).is_ok()
}

fn authorization(headers: &HeaderMap) -> Option<String> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(String::from)
}

/// The `503` of a credential read that failed: the request is refused, never authenticated
/// (or turned away as a bad credential) on a guess.
fn credentials_unavailable(error: impl std::fmt::Display) -> ApiError {
    tracing::warn!("Could not read a principal from the instance: {error}");
    ApiError::unavailable("Could not read your credentials from the instance; try again.")
}

/// The instance's token as a principal (`conn.get_token(id)`); a failed read is a `503`.
async fn get_token(
    conn: &Arc<dyn InstanceConnector>,
    id: &Uuid,
) -> Result<Option<TokenModel>, ApiError> {
    conn.get_token_model(id)
        .await
        .map_err(credentials_unavailable)
}

/// `load_user_or_token_from_manager(sub)`: a current token when `sub` is a UUID, else a user
/// that still exists on the instance (`Ok(None)` otherwise). Deleted users cannot retain access
/// through an old JWT. A read that fails is an error (`503`).
pub async fn load_from_subject(state: &AppState, sub: &str) -> Result<Option<Principal>, ApiError> {
    if is_uuid(sub) {
        return load_token(state, sub).await;
    }
    load_user(state, sub).await
}

/// A current, valid and unexpired token from its ID (`Ok(None)` otherwise). A read that fails
/// is an error (`503`).
pub async fn load_token(state: &AppState, id: &str) -> Result<Option<Principal>, ApiError> {
    let conn = state.instance();
    let Ok(id) = Uuid::parse_str(id.trim()) else {
        return Ok(None);
    };
    // A JWT is an access credential for its backing token, not a way to outlive the token's
    // revocation or expiry. API keys enforce these checks on every request too.
    Ok(get_token(&conn, &id)
        .await?
        .filter(|token| {
            token.is_valid
                && token
                    .expiration
                    .is_none_or(|expiration| expiration > Utc::now())
        })
        .map(Principal::Token))
}

/// A user that still exists, by their exact username (one that looks like a token's ID too).
/// A read that fails is an error (`503`).
pub async fn load_user(state: &AppState, username: &str) -> Result<Option<Principal>, ApiError> {
    let conn = state.instance();
    let sub = username;
    let mut user = User::new(sub, None);
    user.instance_keys = Some(conn.connector_keys());
    // An indefinitely cached ID would let a deleted user keep the scopes in an existing JWT.
    // Resolve existence on each request, including when another process deleted the account.
    let Some(id) = conn
        .get_user_id(&user)
        .await
        .map_err(credentials_unavailable)?
    else {
        return Ok(None);
    };
    user.user_id = Some(id);
    Ok(Some(Principal::User(user)))
}

/// The claim that binds a user's JWT (and a console session's `credential`) to the user's
/// current password: a deleted and re-registered username, or a changed password, ends every
/// credential issued before. Token JWTs (a UUID `sub`) are bound by their token instead.
pub const CREDENTIAL_CLAIM: &str = "mrsm_credential";

/// The credential fingerprint of a password hash: `HMAC-SHA256(secret, "mrsm-credential\0" +
/// hash)`, its first 16 bytes in unpadded base64url (22 characters). The Python API host
/// computes the same (`meerschaum.api._oauth2.credential_fingerprint`).
pub fn credential_fingerprint(secret: &[u8], password_hash: &str) -> String {
    let mut input = b"mrsm-credential\0".to_vec();
    input.extend_from_slice(password_hash.as_bytes());
    let digest = sign(&input, secret);
    URL_SAFE_NO_PAD.encode(&digest[..16])
}

/// The current credential fingerprint of `user` (`None` without a stored password). A read that
/// fails is an error (`503`).
pub async fn user_credential(state: &AppState, user: &User) -> Result<Option<String>, ApiError> {
    let hash = state
        .instance()
        .get_user_password_hash(user)
        .await
        .map_err(credentials_unavailable)?;
    Ok(hash
        .filter(|hash| !hash.is_empty())
        .map(|hash| credential_fingerprint(state.secret(), &hash)))
}

/// The claim naming the kind of principal a JWT's `sub` is, set by its issuer: `user` (a
/// username, whatever it looks like) or `token` (an API token's ID). A JWT without it names no
/// principal, so a username that looks like a token's ID never selects that token.
pub const PRINCIPAL_CLAIM: &str = "mrsm_principal";

/// The principal a credential a client presents names (a JWT, a console session), by the kind
/// its issuer set ([`PRINCIPAL_CLAIM`]), never guessed from `sub`: a `user` by exact username,
/// who must also present `credential` equal to their current one ([`user_credential`]); a
/// `token` by ID. No kind, another kind, or a missing or different credential (one issued
/// before the user was deleted and re-registered, before a password change, or before 5.0 bound
/// credentials to their user) is no principal (`401`).
pub async fn load_from_bound_subject(
    state: &AppState,
    sub: &str,
    kind: Option<&str>,
    credential: Option<&str>,
) -> Result<Option<Principal>, ApiError> {
    match kind {
        Some("token") => load_token(state, sub).await,
        Some("user") => {
            let Some(credential) = credential else {
                return Ok(None);
            };
            let principal = load_user(state, sub).await?;
            let Some(Principal::User(user)) = &principal else {
                return Ok(None);
            };
            Ok(match user_credential(state, user).await? {
                Some(current) if constant_time_eq(current.as_bytes(), credential.as_bytes()) => {
                    principal
                }
                _ => None,
            })
        }
        _ => Ok(None),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// `manager(request)` (`fastapi_login.LoginManager` with `OAuth2PasswordBearer`): a `Bearer`
/// JWT, decoded and loaded; a bad credential is `401 Invalid credentials`, an instance that
/// cannot be read `503`.
pub async fn manager(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
    if let Some(access) = crate::executor::callbacks::current(headers) {
        return access.auth.ok_or_else(ApiError::invalid_credentials);
    }
    manager_fresh(state, headers).await
}

/// Revalidate the presented bearer itself after a wait, including its expiration. The
/// per-request execution cache is appropriate for route dispatch, not a later native write.
pub(crate) async fn manager_fresh(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let auth = authorization(headers).unwrap_or_default();
    let (scheme, _, token) = partition(&auth, ' ');
    if auth.is_empty() || !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(ApiError::invalid_credentials());
    }
    let payload = jwt_decode(token, state.secret(), Utc::now())
        .map_err(|_| ApiError::invalid_credentials())?;
    let Some(sub) = payload.get("sub").and_then(Json::as_str) else {
        return Err(ApiError::invalid_credentials());
    };
    let kind = payload.get(PRINCIPAL_CLAIM).and_then(Json::as_str);
    if kind == Some("execution") {
        return crate::executor::callbacks::principal(state, &payload).await;
    }
    let credential = payload.get(CREDENTIAL_CLAIM).and_then(Json::as_str);
    load_from_bound_subject(state, sub, kind, credential)
        .await?
        .ok_or_else(ApiError::invalid_credentials)
}

/// The already verified request's password binding, for preserving identity through a launch.
pub(crate) fn bound_credential(state: &AppState, headers: &HeaderMap) -> Option<String> {
    let authorization = authorization(headers)?;
    let (scheme, _, token) = partition(&authorization, ' ');
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let payload = jwt_decode(token, state.secret(), Utc::now()).ok()?;
    (payload.get(PRINCIPAL_CLAIM).and_then(Json::as_str) == Some("user"))
        .then(|| {
            payload
                .get(CREDENTIAL_CLAIM)
                .and_then(Json::as_str)
                .map(str::to_string)
        })
        .flatten()
}

/// Python's `str.partition(sep)`.
pub fn partition(s: &str, sep: char) -> (&str, &str, &str) {
    match s.split_once(sep) {
        Some((a, b)) => (a, " ", b),
        None => (s, "", ""),
    }
}

/// `get_token_from_authorization(authorization)`: decode and verify an API key
/// (`[mrsm-key:]base64(id:secret)`). The token is read from the instance on every call (validity,
/// expiry, scopes); a secret verified against the same stored hash within
/// [`crate::access::IDENTITY_TTL`] is not hashed again.
pub async fn token_from_authorization(
    state: &AppState,
    authorization: &str,
) -> Result<TokenModel, ApiError> {
    token_from_authorization_with(state, authorization, false).await
}

/// The digest an API key's verification is remembered by.
fn verified_secret_key(id: &Uuid, secret: &str, hash: &str) -> [u8; 32] {
    use sha2::Digest;
    let mut digest = sha2::Sha256::new();
    digest.update(id.as_bytes());
    digest.update(sha2::Sha256::digest(secret.as_bytes()));
    digest.update(hash.as_bytes());
    digest.finalize().into()
}

/// [`token_from_authorization`]; `fresh` always runs the secret's PBKDF2 verification.
async fn token_from_authorization_with(
    state: &AppState,
    authorization: &str,
    fresh: bool,
) -> Result<TokenModel, ApiError> {
    let raw = authorization
        .strip_prefix("mrsm-key:")
        .unwrap_or(authorization);
    let bad_format = || {
        ApiError::unauthorized(
            "Invalid token format. Expected Base64-encoded 'token_id:secret'.",
            Some("Bearer"),
        )
    };
    // PARITY: `base64.b64decode` (non-strict) discards characters outside the alphabet.
    let decoded = meerschaum_core::users::a2b_base64(raw.as_bytes()).map_err(|_| bad_format())?;
    let text = String::from_utf8(decoded).map_err(|_| bad_format())?;
    let (id, secret) = text.split_once(':').ok_or_else(bad_format)?;
    let id = Uuid::parse_str(id).map_err(|_| bad_format())?;
    let conn = state.instance();
    let invalid = || ApiError::unauthorized("Invalid or revoked token.", Some("Bearer"));
    let token = get_token(&conn, &id).await?.ok_or_else(invalid)?;
    if !token.is_valid {
        return Err(invalid());
    }
    if token.expiration.is_some_and(|exp| exp <= Utc::now()) {
        // `get_expiration_status()` invalidates an expired token on the instance.
        let mut t = core_token(&token);
        t.is_valid = false;
        let res = conn.invalidate_token(&t).await;
        if !res.success {
            tracing::warn!("Failed to invalidate {}:\n{}", t, res.message);
        }
        return Err(ApiError::unauthorized("Token has expired.", Some("Bearer")));
    }
    let hash = token.secret_hash.clone().unwrap_or_default();
    let key = verified_secret_key(&id, secret, &hash);
    if !hash.is_empty() && !fresh && state.access_cache().secret_verified(&key) {
        return Ok(token);
    }
    if !meerschaum_connector::passwords::verify(secret, &hash)
        .await
        .unwrap_or(false)
    {
        return Err(ApiError::unauthorized("Invalid secret.", Some("Bearer")));
    }
    if !hash.is_empty() {
        state.access_cache().remember_secret(key);
    }
    Ok(token)
}

/// A core `Token` from a token model.
pub fn core_token(m: &TokenModel) -> meerschaum_core::users::Token {
    meerschaum_core::users::Token {
        label: m.label.clone(),
        creation: m.creation,
        expiration: m.expiration,
        instance_keys: None,
        user: None,
        user_id: m.user_id.clone(),
        scopes: m.scopes.clone(),
        default_scopes: false,
        is_valid: m.is_valid,
        id: m.id,
        secret: None,
        secret_hash: m.secret_hash.clone(),
    }
}

/// `load_user_or_token(request)`.
pub async fn load_user_or_token(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    load_user_or_token_with(state, headers, false).await
}

pub(crate) async fn load_user_or_token_fresh(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    load_user_or_token_with(state, headers, true).await
}

async fn load_user_or_token_with(
    state: &AppState,
    headers: &HeaderMap,
    fresh: bool,
) -> Result<Principal, ApiError> {
    let auth = authorization(headers).unwrap_or_default();
    if auth.is_empty() {
        return Err(ApiError::unauthorized("Not authenticated.", None));
    }
    // PARITY: every occurrence of the scheme names is removed (`str.replace`).
    let stripped = auth.replace("Basic ", "").replace("Bearer ", "");
    if !stripped.starts_with("mrsm-key:") {
        return if fresh {
            manager_fresh(state, headers).await
        } else {
            manager(state, headers).await
        };
    }
    token_from_authorization_with(state, &stripped, fresh)
        .await
        .map(Principal::Token)
}

/// The `503` of a scope read that failed: authorization fails closed (it never falls back to
/// "every scope", which is what a user without a `scopes` attribute holds).
pub fn scopes_unavailable(error: impl std::fmt::Display) -> ApiError {
    tracing::warn!("Could not read a principal's scopes from the instance: {error}");
    ApiError::unavailable("Could not read your permissions from the instance; try again.")
}

/// The scopes stored with a credential: a token's scopes (`token.get_scopes(refresh=True)`), or
/// `['*']` for a user (whose permissions are [`principal_scopes`]).
pub(crate) async fn stored_scopes(
    state: &AppState,
    principal: &Principal,
) -> Result<Vec<String>, ApiError> {
    match principal {
        Principal::User(_) => Ok(vec!["*".into()]),
        Principal::Execution(identity) => Ok(identity.grant.permissions.iter().cloned().collect()),
        Principal::Token(t) => match t.id {
            Some(id) => state
                .instance()
                .get_token_scopes(&id)
                .await
                .map_err(scopes_unavailable),
            None => Ok(Vec::new()),
        },
    }
}

/// What a principal may do (the access model, [`crate::access`]): a user's effective
/// permissions (every permission for an administrator, else its own, else the default role), a
/// token's scopes capped by its owner's. An administrator's is `['*']`.
///
/// A read that fails is an error (`503`), never a guess: a user whose attributes cannot be read
/// gets no permissions rather than v4's "no `scopes` attribute = every scope".
pub async fn principal_scopes(
    state: &AppState,
    principal: &Principal,
) -> Result<Vec<String>, ApiError> {
    let granted = Scopes::List(stored_scopes(state, principal).await?);
    // Read now, never from the identity cache: a login, a new credential and running actions
    // are decided on the instance's current answer (and refused when it cannot be read).
    let access = crate::access::access_of_fresh(state, principal.clone(), &granted).await?;
    Ok(access.scopes().to_list())
}

/// The scopes of a credential loaded for this request: a token's as read with it (one instance
/// read per request), else [`stored_scopes`].
async fn request_scopes(state: &AppState, principal: &Principal) -> Result<Vec<String>, ApiError> {
    match principal {
        Principal::Token(t) => Ok(t.scopes.clone()),
        _ => stored_scopes(state, principal).await,
    }
}

/// `get_granted_scopes(request, user_or_token)`: what the credential itself grants. API keys
/// are resolved against the instance on every request; JWTs carry their own scopes. The access
/// model caps them with the owner's permissions ([`crate::access::resolve`]). `principal` is
/// the one this request loaded from the instance.
pub async fn granted_scopes(
    state: &AppState,
    headers: &HeaderMap,
    principal: &Principal,
) -> Result<Scopes, ApiError> {
    if state.config.no_auth {
        return Ok(Scopes::List(vec!["*".into()]));
    }
    let auth = authorization(headers).unwrap_or_default();
    if auth.contains("mrsm-key:") {
        return Ok(Scopes::List(request_scopes(state, principal).await?));
    }
    let claimed = bearer_scopes(state, headers)?;
    // A JWT minted from an API token keeps no more than the token holds now: narrowing the
    // token's scopes reaches the JWTs already issued for it (as invalidation and expiry do).
    if let Principal::Token(_) = principal {
        let stored = request_scopes(state, principal).await?;
        let claimed = crate::access::granted_list(&claimed);
        return Ok(Scopes::List(crate::access::rules::narrow_to_token_scopes(
            &claimed, &stored,
        )));
    }
    Ok(claimed)
}

/// Decode the presented bearer and its scopes without database or cache access. Calling
/// this after a fresh execution-identity load also checks expiration after that awaited work.
pub(crate) fn bearer_scopes(state: &AppState, headers: &HeaderMap) -> Result<Scopes, ApiError> {
    let auth = authorization(headers).unwrap_or_default();
    if auth.is_empty() {
        return Err(ApiError::unauthorized("Not authenticated.", None));
    }
    let (scheme, _, token) = partition(&auth, ' ');
    if token.is_empty() || !scheme.eq_ignore_ascii_case("bearer") {
        return Err(ApiError::unauthorized(
            "Unsupported authentication scheme.",
            None,
        ));
    }
    let payload = jwt_decode(token, state.secret(), Utc::now())
        .map_err(|_| ApiError::unauthorized("Invalid access token.", Some("Bearer")))?;
    Ok(Scopes::from_claim(payload.get("scopes")))
}

/// The scopes a principal may hand to a token it registers or edits: `None` when it may grant
/// anything (an administrator, a holder of `*`, or `--no-auth`), else the scopes it holds. A
/// failed read of the principal's type or scopes is an error, never a wider grant.
///
/// FIX (intentional v4 change): v4 let any user register a token with any scopes, `*` included.
pub async fn grantable_scopes(
    state: &AppState,
    principal: Option<&Principal>,
) -> Result<Option<Vec<String>>, ApiError> {
    if matches!(principal, Some(Principal::Execution(_))) {
        return Err(ApiError::new(
            403,
            "Execution credentials cannot mint reusable credentials.",
        ));
    }
    let Some(principal) = principal else {
        return Ok(None);
    };
    if let Principal::User(user) = principal {
        let user_type = state
            .instance()
            .get_user_type(user)
            .await
            .map_err(scopes_unavailable)?;
        if user_type.as_deref() == Some("admin") {
            return Ok(None);
        }
    }
    let held = principal_scopes(state, principal).await?;
    if held.iter().any(|s| s == "*") {
        return Ok(None);
    }
    Ok(Some(held))
}

/// The requested scopes outside `cap` and `already` (scopes a token being edited already holds
/// stay), in request order.
pub fn disallowed_scopes(requested: &[String], cap: &[String], already: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for scope in requested {
        if !cap.contains(scope) && !already.contains(scope) && !out.contains(scope) {
            out.push(scope.clone());
        }
    }
    out
}

/// The 403 for scopes a caller may not grant.
pub fn scope_cap_error(disallowed: &[String]) -> ApiError {
    let names: Vec<String> = disallowed.iter().map(|s| format!("'{s}'")).collect();
    ApiError::new(
        403,
        format!(
            "Cannot grant scopes you do not hold: {}. A token may only carry the scopes of its owner (`*` only for administrators and holders of `*`).",
            names.join(", ")
        ),
    )
}

/// `ScopedAuth(scopes)`: authenticate a user session or a scoped token and require every scope.
/// Returns `None` under `--no-auth`.
pub async fn scoped_auth(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
) -> Result<Option<Principal>, ApiError> {
    scoped_auth_with_aliases(state, headers, scopes, &[]).await
}

/// [`scoped_auth`] where a required scope may also be satisfied by a legacy spelling: each
/// `(scope, legacy)` pair of `aliases` accepts a caller who holds `legacy` in place of `scope`.
/// The 403 still names the current scope.
///
/// The scopes are checked against the caller's effective permissions
/// ([`crate::access`]): the credential's scopes capped by its owner's current permissions.
pub async fn scoped_auth_with_aliases(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
    aliases: &[(&str, &str)],
) -> Result<Option<Principal>, ApiError> {
    if state.config.no_auth {
        return Ok(None);
    }
    let required = meerschaum_connector_api::models::ScopedAuth::new(scopes);
    let required: Vec<&str> = required.scopes.iter().map(String::as_str).collect();
    let access = crate::access::require_with_aliases(state, headers, &required, aliases).await?;
    Ok(access.auth)
}

/// `ScopedAuth(scopes)` only when the server runs with `--private` (`... if private else None`).
pub async fn scoped_auth_if_private(
    state: &AppState,
    headers: &HeaderMap,
    scopes: &[&str],
) -> Result<Option<Principal>, ApiError> {
    if state.config.private {
        scoped_auth(state, headers, scopes).await
    } else {
        Ok(None)
    }
}

/// `CurrentScopes`: the caller's permissions without requiring any (`['*']` for an
/// administrator with every permission; see [`crate::access`]).
pub async fn current_scopes(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(Option<Principal>, Scopes), ApiError> {
    if state.config.no_auth {
        return Ok((None, Scopes::List(vec!["*".into()])));
    }
    let access = crate::access::resolve(state, headers).await?;
    let scopes = access.scopes();
    Ok((access.auth, scopes))
}

/// `fastapi.Depends(manager) if not no_auth else None`.
pub async fn manager_unless_no_auth(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<Principal>, ApiError> {
    if state.config.no_auth {
        return Ok(None);
    }
    manager(state, headers).await.map(Some)
}

/// Whether the caller is an administrator. Without a principal (`--no-auth`) everyone is.
pub async fn is_admin(state: &AppState, principal: Option<&Principal>) -> bool {
    let Some(principal) = principal else {
        return true;
    };
    match principal {
        Principal::User(u) => {
            state
                .instance()
                .get_user_type(u)
                .await
                .ok()
                .flatten()
                .unwrap_or_default()
                == "admin"
        }
        Principal::Token(_) => false,
        Principal::Execution(_) => false,
    }
}

/// `is_user_allowed_to_execute(user)`: who may run arbitrary actions (`/actions`, the job
/// routes, MCP's `execute_action`, `POST /execute`): administrators, and other users who hold
/// `actions:execute` and `jobs:execute` (the role `operator`, or permissions of their own) unless
/// the server runs with `--secure` (`api:permissions:actions:non_admin: false`).
///
/// FIX (intentional v4 change, access model): v4 gated `/actions` and the job routes on
/// `system:api:permissions:actions:non_admin`, a key its default config does not define, and the
/// console on `api:permissions:actions:non_admin`; both now follow the caller's permissions.
pub async fn is_user_allowed_to_execute(
    state: &AppState,
    principal: Option<&Principal>,
) -> SuccessTuple {
    is_user_allowed_to_execute_with(state, principal, state.config.actions_non_admin).await
}

/// Synchronous action endpoints require their action permission; internal job tracking does
/// not turn the endpoint into public job creation authority.
pub async fn is_user_allowed_to_execute_action(
    state: &AppState,
    principal: Option<&Principal>,
) -> SuccessTuple {
    is_user_allowed_to_execute_scopes(
        state,
        principal,
        state.config.actions_non_admin,
        &["actions:execute"],
    )
    .await
}

/// The web console's `POST /execute` and job-log stream: the same rule as
/// [`is_user_allowed_to_execute`] (kept as its own name for the callers that ask it).
pub async fn is_user_allowed_to_execute_console(
    state: &AppState,
    principal: Option<&Principal>,
) -> SuccessTuple {
    is_user_allowed_to_execute_with(state, principal, state.config.actions_non_admin).await
}

/// `is_user_allowed_to_execute(user)` with the "non-administrators may run actions" switch given
/// by the caller (`api:permissions:actions:non_admin`, false under `--secure`): a
/// non-administrator also needs the permissions [`NECESSARY_SCOPES`].
pub async fn is_user_allowed_to_execute_with(
    state: &AppState,
    principal: Option<&Principal>,
    allow_non_admin: bool,
) -> SuccessTuple {
    is_user_allowed_to_execute_scopes(state, principal, allow_non_admin, NECESSARY_SCOPES).await
}

async fn is_user_allowed_to_execute_scopes(
    state: &AppState,
    principal: Option<&Principal>,
    allow_non_admin: bool,
    required: &[&str],
) -> SuccessTuple {
    let Some(principal) = principal else {
        return SuccessTuple::success();
    };
    if is_admin(state, Some(principal)).await {
        return SuccessTuple::success();
    }
    if !allow_non_admin {
        return SuccessTuple::fail(
            "The administrator for this server has not allowed users to perform actions.",
        );
    }
    // A failed read refuses (fail closed).
    let scopes = match principal_scopes(state, principal).await {
        Ok(scopes) => scopes,
        Err(e) if e.status.as_u16() == 401 => {
            return SuccessTuple::fail("Invalid or revoked token.");
        }
        Err(_) => {
            return SuccessTuple::fail(
                "Could not read your permissions from the instance; try again.",
            );
        }
    };
    // FIX (intentional v4 change): a literal `*` grants every scope, so it satisfies the
    // necessary scopes too (v4 compared `scope not in scopes`, which refused a `*` holder).
    if scopes.iter().any(|s| s == "*") {
        return SuccessTuple::success();
    }
    for scope in required {
        if !scopes.iter().any(|s| s == scope) {
            return SuccessTuple::fail(format!(
                "Missing permission '{scope}': running actions needs the role 'operator' (or \
                 '{scope}' among your own permissions)."
            ));
        }
    }
    SuccessTuple::success()
}

#[cfg(test)]
mod tests {
    #[test]
    fn credential_fingerprints_match_the_python_host() {
        // `tests/api_host/test_host_credential_caps.py` pins the same vector.
        assert_eq!(
            super::credential_fingerprint(b"0123456789abcdef", "$pbkdf2-sha256$1$c2FsdA$aGFzaA"),
            "yTngG9oGz5X69a6RX22jLw"
        );
    }

    use super::*;

    #[test]
    fn jwt_roundtrip_matches_pyjwt_layout() {
        let mut claims = meerschaum_core::Map::new();
        claims.insert("sub".into(), Value::Str("alice".into()));
        claims.insert("scopes".into(), Value::List(vec![Value::Str("*".into())]));
        claims.insert("type".into(), Value::Str("admin".into()));
        claims.insert("exp".into(), Value::Int(4_102_444_800));
        let token = jwt_encode(&claims, b"secret");
        assert!(token.starts_with("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9."));
        let payload = jwt_decode(&token, b"secret", Utc::now()).unwrap();
        assert_eq!(payload["sub"], "alice");
        assert_eq!(
            jwt_decode(&token, b"other", Utc::now()),
            Err(JwtError::Signature)
        );
        let mut expired = claims.clone();
        expired.insert("exp".into(), Value::Int(1));
        assert_eq!(
            jwt_decode(&jwt_encode(&expired, b"s"), b"s", Utc::now()),
            Err(JwtError::Expired)
        );
    }

    #[test]
    fn secret_key_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("api").join(".api_secret_key");
        let a = generate_secret_key(&path).unwrap();
        assert_eq!(a.len(), 48);
        assert_eq!(generate_secret_key(&path).unwrap(), a);
    }

    #[test]
    fn string_scopes_are_substring_tests() {
        let s = Scopes::from_claim(Some(&Json::String("[\"pipes:read\"]".into())));
        assert!(s.has("pipes:read"));
        assert!(!s.has("*"));
    }
}
