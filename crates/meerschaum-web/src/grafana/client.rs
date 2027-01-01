//! Authenticate Grafana HTTP requests and cache the administrator check and anonymous policy.

use super::settings::{DEFAULT_ADMIN_PASSWORD, GrafanaSettings};
use serde_json::{Value as Json, json};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Grafana's main organization (the stack's dashboards, users without a team).
pub const MAIN_ORG_ID: i64 = 1;

/// How long Grafana's anonymous policy is trusted.
const POLICY_TTL: Duration = Duration::from_secs(30);

/// How long rejected administrator credentials are not tried again (Grafana locks an account
/// out after five failed logins in five minutes).
const ADMIN_RETRY: Duration = Duration::from_secs(300);

/// Tell the server's administrator (stderr, where the server's other notices go, and `tracing`).
pub(super) fn tell_administrator(warning: bool, message: &str) {
    if warning {
        tracing::warn!("{message}");
        eprintln!("Warning: {message}");
    } else {
        tracing::info!("{message}");
        eprintln!("Info: {message}");
    }
}

/// Whether two organization names are the same to Grafana. Grafana's lookups by name follow
/// its database's collation (case-sensitive on SQLite and PostgreSQL, not on MySQL); they are
/// compared without case here, so a name that matches on any backend is refused.
pub fn same_org_name(a: &str, b: &str) -> bool {
    a.trim().to_lowercase() == b.trim().to_lowercase()
}

/// Whether `username` is (to Grafana, which compares logins without case) the login of the
/// account this server authenticates as.
pub fn is_admin_login(username: &str, admin_user: &str) -> bool {
    username.to_lowercase() == admin_user.to_lowercase()
}

/// Grafana's anonymous access (`auth.anonymous`), as Grafana reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnonymousPolicy {
    pub enabled: bool,
    /// The anonymous organization's name (`org_name`).
    pub org_name: String,
    /// Its id, when it exists.
    pub org_id: Option<i64>,
    /// `org_role`.
    pub role: String,
    /// Grafana's session cookies (`auth.login_cookie_name` and its `_expiry`).
    pub cookie_names: Vec<String>,
}

impl AnonymousPolicy {
    /// Why `org` (`name`) cannot be a team's organization, if it cannot.
    pub(super) fn refuses(&self, org: Option<i64>, name: Option<&str>) -> Option<String> {
        if org == Some(MAIN_ORG_ID) {
            return Some("it is Grafana's main organization".into());
        }
        if org.is_some() && org == self.org_id {
            return Some(format!(
                "it is Grafana's anonymous organization ('{}')",
                self.org_name
            ));
        }
        if name.is_some_and(|name| same_org_name(name, &self.org_name)) {
            return Some(format!(
                "Grafana's anonymous organization is named '{}'",
                self.org_name
            ));
        }
        None
    }
}

/// The cookies Grafana keeps its own sign-in in, whatever `login_cookie_name` says.
const GRAFANA_COOKIES: &[&str] = &[
    "grafana_session",
    "grafana_session_expiry",
    "grafana_remember",
    "grafana_user",
];

#[derive(Debug, Default)]
enum AdminCheck {
    #[default]
    Unknown,
    Ready,
    Failed(Instant, String),
}

#[derive(Debug, Default)]
struct ClientState {
    admin: AdminCheck,
    policy: Option<(Instant, AnonymousPolicy)>,
}

/// Grafana's HTTP API, as its server administrator.
#[derive(Debug, Clone)]
pub struct GrafanaClient {
    pub(super) settings: GrafanaSettings,
    pub(super) http: reqwest::Client,
    state: Arc<tokio::sync::Mutex<ClientState>>,
}

pub(super) fn failed(what: &str, e: impl std::fmt::Display) -> String {
    format!("Grafana: {what} failed: {e}")
}

impl GrafanaClient {
    /// A client for `settings`.
    pub fn new(settings: GrafanaSettings) -> Result<GrafanaClient, String> {
        let http = reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            // Answers pass through as Grafana encoded them for the browser.
            .no_gzip()
            .no_zstd()
            .build()
            .map_err(|e| failed("building the client", e))?;
        Ok(GrafanaClient {
            settings,
            http,
            state: Arc::new(tokio::sync::Mutex::new(ClientState::default())),
        })
    }

    /// The settings.
    pub fn settings(&self) -> &GrafanaSettings {
        &self.settings
    }

    /// Whether `username` is the account this client authenticates as.
    pub fn is_server_account(&self, username: &str) -> bool {
        is_admin_login(username, &self.settings.admin_user)
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        org: Option<i64>,
        body: Option<Json>,
        password: &str,
    ) -> Result<(u16, Json), String> {
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.settings.url))
            .basic_auth(&self.settings.admin_user, Some(password))
            .timeout(Duration::from_secs(15));
        if let Some(org) = org {
            req = req.header("X-Grafana-Org-Id", org.to_string());
        }
        if let Some(body) = body {
            req = req.json(&body);
        }
        let resp = req.send().await.map_err(|e| failed(path, e))?;
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        Ok((
            status,
            serde_json::from_str(&text).unwrap_or(Json::String(text)),
        ))
    }

    /// Whether `password` signs the administrator in (`Ok(false)`: rejected).
    async fn accepted(&self, password: &str) -> Result<bool, String> {
        let (status, body) = self
            .send(reqwest::Method::GET, "/api/user", None, None, password)
            .await?;
        match status {
            200 if body["isGrafanaAdmin"].as_bool() == Some(true) => Ok(true),
            200 => Err(format!(
                "Grafana: '{}' is not a Grafana server administrator.",
                self.settings.admin_user
            )),
            401 | 403 => Ok(false),
            other => Err(failed("signing the administrator in", other)),
        }
    }

    /// Make sure the configured administrator credentials work: when Grafana rejects them but
    /// still takes its default password, its administrator's password becomes the configured
    /// one (once). When neither works the integration is inactive (retried after five minutes).
    pub async fn ensure_admin(&self) -> Result<(), String> {
        let mut state = self.state.lock().await;
        match &state.admin {
            AdminCheck::Ready => return Ok(()),
            AdminCheck::Failed(at, e) if at.elapsed() < ADMIN_RETRY => return Err(e.clone()),
            _ => {}
        }
        let result = self.check_admin().await;
        if let Err(e) = &result {
            tell_administrator(true, e);
        }
        state.admin = match &result {
            Ok(()) => AdminCheck::Ready,
            Err(e) => AdminCheck::Failed(Instant::now(), e.clone()),
        };
        result
    }

    async fn check_admin(&self) -> Result<(), String> {
        let configured = self.settings.admin_password.clone();
        if configured == DEFAULT_ADMIN_PASSWORD {
            return Err("Grafana: the administrator password must not be 'admin'.".into());
        }
        if self.accepted(&configured).await? {
            return Ok(());
        }
        let rejected = || {
            format!(
                "Grafana rejects the administrator credentials of `api:grafana` (user '{}'), \
                 so the Grafana integration is inactive. Set `api:grafana:admin_password` to \
                 Grafana's administrator password, or reset Grafana's (`grafana cli admin \
                 reset-admin-password <password>`) to the one Meerschaum uses.",
                self.settings.admin_user
            )
        };
        if !self.accepted(DEFAULT_ADMIN_PASSWORD).await? {
            return Err(rejected());
        }
        // A Grafana initialized before Meerschaum owned its password: rotate it.
        let res = self
            .send(
                reqwest::Method::PUT,
                "/api/user/password",
                None,
                Some(json!({
                    "oldPassword": DEFAULT_ADMIN_PASSWORD,
                    "newPassword": configured,
                    "confirmNew": configured,
                })),
                DEFAULT_ADMIN_PASSWORD,
            )
            .await?;
        Self::check("changing the administrator's password", res)?;
        if !self.accepted(&configured).await? {
            return Err(rejected());
        }
        tell_administrator(
            false,
            &format!(
                "Grafana's administrator '{}' still had Grafana's default password: it was \
                 changed to the one Meerschaum uses (`api:grafana:admin_password`, or the \
                 generated one).",
                self.settings.admin_user
            ),
        );
        Ok(())
    }

    pub(super) async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        org: Option<i64>,
        body: Option<Json>,
    ) -> Result<(u16, Json), String> {
        self.ensure_admin().await?;
        let res = self
            .send(method, path, org, body, &self.settings.admin_password)
            .await?;
        if res.0 == 401 {
            // The password changed under this client: check the credentials again (at most
            // once in [`ADMIN_RETRY`] when they keep failing).
            let mut state = self.state.lock().await;
            if matches!(state.admin, AdminCheck::Ready) {
                state.admin = AdminCheck::Unknown;
            }
        }
        Ok(res)
    }

    pub(super) fn check(what: &str, (status, body): (u16, Json)) -> Result<Json, String> {
        if (200..300).contains(&status) {
            return Ok(body);
        }
        let message = body["message"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| body.to_string());
        Err(failed(what, format!("{status}: {message}")))
    }

    pub(super) fn encoded(text: &str) -> String {
        percent_encoding::utf8_percent_encode(text, percent_encoding::NON_ALPHANUMERIC).to_string()
    }

    /// Grafana's anonymous access (cached for a few seconds).
    pub async fn anonymous_policy(&self) -> Result<AnonymousPolicy, String> {
        if let Some((at, policy)) = &self.state.lock().await.policy
            && at.elapsed() < POLICY_TTL
        {
            return Ok(policy.clone());
        }
        let settings = Self::check(
            "reading Grafana's settings",
            self.call(reqwest::Method::GET, "/api/admin/settings", None, None)
                .await?,
        )?;
        let anonymous = &settings["auth.anonymous"];
        let text = |value: &Json| value.as_str().unwrap_or("").trim().to_string();
        let org_name = text(&anonymous["org_name"]);
        let org_id = if org_name.is_empty() {
            None
        } else {
            self.org_id(&org_name).await?
        };
        let mut cookie_names: Vec<String> = GRAFANA_COOKIES.iter().map(|c| c.to_string()).collect();
        let login_cookie = text(&settings["auth"]["login_cookie_name"]);
        if !login_cookie.is_empty() {
            cookie_names.push(format!("{login_cookie}_expiry"));
            cookie_names.push(login_cookie);
        }
        let policy = AnonymousPolicy {
            enabled: text(&anonymous["enabled"]).eq_ignore_ascii_case("true"),
            org_name,
            org_id,
            role: text(&anonymous["org_role"]),
            cookie_names,
        };
        self.state.lock().await.policy = Some((Instant::now(), policy.clone()));
        Ok(policy)
    }

    /// The id of the organization named `name`, if it exists.
    pub async fn org_id(&self, name: &str) -> Result<Option<i64>, String> {
        let res = self
            .call(
                reqwest::Method::GET,
                &format!("/api/orgs/name/{}", Self::encoded(name)),
                None,
                None,
            )
            .await?;
        if res.0 == 404 {
            return Ok(None);
        }
        Ok(Self::check("reading an organization", res)?["id"].as_i64())
    }

    /// The name of organization `id`, if it exists.
    pub async fn org_name(&self, id: i64) -> Result<Option<String>, String> {
        let res = self
            .call(reqwest::Method::GET, &format!("/api/orgs/{id}"), None, None)
            .await?;
        if res.0 == 404 {
            return Ok(None);
        }
        Ok(Self::check("reading an organization", res)?["name"]
            .as_str()
            .map(str::to_string))
    }
}
