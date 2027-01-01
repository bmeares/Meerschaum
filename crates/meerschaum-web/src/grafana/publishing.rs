//! Opt-in interactive dashboards. Each publication lives in a separate, operator-owned
//! Grafana organization. Visitors may query the entire public PostgreSQL source, so the
//! database grants of its dedicated login are the data boundary. A public request never
//! carries a console session, an auth-proxy login or administrator credentials upstream.

use super::client::{GrafanaClient, MAIN_ORG_ID};
use super::headers::response_headers;
use super::organizations::team_org_id;
use super::settings::PATH;
use super::{GrafanaProxy, sharing};
use crate::WebState;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect, Response};
use meerschaum_core::Value;
use meerschaum_core::access::{self, Team, TeamRole};
use meerschaum_core::terminal_request::is_dashboard_uid;
use meerschaum_server::backends::{
    DashboardError, DashboardPublisher, PublishOutcome, PublishedDashboard,
};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

mod viewer;

const PUBLISHED: &str = "/grafana/published";
const MANAGE: &str = "/grafana/publish";
const DASHBOARDS_API: &str = "/grafana/dashboards";
const POSTGRES: &str = "grafana-postgresql-datasource";
const MAX_PUBLISH_BODY_BYTES: usize = 16 * 1024;
const MAX_LISTED_DASHBOARDS: usize = 1000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    org_id: i64,
    viewer_token_file: PathBuf,
    source_uid: String,
    public_uid: String,
    database_user: String,
    database: String,
    database_url: String,
}

fn uid(s: &str) -> bool {
    is_dashboard_uid(s)
}

type ResultCode<T> = Result<T, StatusCode>;
const CLOSED: StatusCode = StatusCode::NOT_FOUND;
const BUSY: StatusCode = StatusCode::SERVICE_UNAVAILABLE;

impl GrafanaClient {
    async fn admin(
        &self,
        method: Method,
        path: &str,
        org: i64,
        body: Option<Json>,
    ) -> ResultCode<Json> {
        let (status, json) = self
            .call(method, path, Some(org), body)
            .await
            .map_err(|_| BUSY)?;
        match status {
            200..=299 => Ok(json),
            404 => Err(CLOSED),
            _ => Err(StatusCode::BAD_GATEWAY),
        }
    }
}

struct TeamSite<'a> {
    config: Publication,
    client: &'a GrafanaClient,
    team: Team,
    team_id: String,
    private: i64,
}

impl<'a> TeamSite<'a> {
    async fn load_from(
        server: &meerschaum_server::AppState,
        proxy: &'a GrafanaProxy,
        id: &str,
    ) -> ResultCode<Self> {
        let client = proxy.client.as_ref().map_err(|_| BUSY)?;
        let settings = server
            .config
            .grafana
            .get("public_dashboards")
            .and_then(Value::as_map)
            .ok_or(CLOSED)?;
        let config: Publication = serde_json::from_value(
            serde_json::to_value(settings.get(id).ok_or(CLOSED)?).map_err(|_| BUSY)?,
        )
        .map_err(|_| BUSY)?;
        if !uid(id)
            || !uid(&config.source_uid)
            || !uid(&config.public_uid)
            || config.org_id <= MAIN_ORG_ID
            || config.database_user.trim().is_empty()
            || config.database.trim().is_empty()
            || config.database_url.trim().is_empty()
            || !config.viewer_token_file.is_absolute()
            || settings
                .values()
                .filter(|v| v.get("org_id").and_then(Value::as_i64) == Some(config.org_id))
                .count()
                != 1
        {
            return Err(CLOSED);
        }
        let teams = server.instance().get_teams().await.map_err(|_| BUSY)?;
        let team = teams
            .iter()
            .find(|t| !t.is_everyone() && t.id.as_deref() == Some(id))
            .ok_or(CLOSED)?;
        let private = team_org_id(team)
            .filter(|org| *org > MAIN_ORG_ID)
            .ok_or(CLOSED)?;
        if teams.iter().any(|t| {
            team_org_id(t) == Some(config.org_id)
                || (t.id != team.id && team_org_id(t) == Some(private))
        }) {
            return Err(CLOSED);
        }
        Ok(Self {
            config,
            client,
            team: team.clone(),
            team_id: id.to_string(),
            private,
        })
    }

    fn marker(&self) -> String {
        format!("mrsm-public-{}", self.team_id)
    }

    async fn list_dashboards(&self) -> Result<Vec<PublishedDashboard>, DashboardError> {
        let org = self.config.org_id;
        // Refuse reads if an intermediary drops Grafana's organization header.
        let verified = self
            .client
            .admin(Method::GET, "/api/org", org, None)
            .await
            .map_err(|code| status_error(code, "verify Grafana organization"))?;
        if verified["id"] != org {
            return Err(DashboardError::new(
                404,
                "Grafana organization verification failed.",
            ));
        }
        let marker = self.marker();
        let path = format!(
            "/api/search?type=dash-db&tag={}",
            GrafanaClient::encoded(&marker)
        );
        let items = self
            .client
            .admin(Method::GET, &path, org, None)
            .await
            .map_err(|code| status_error(code, "list published dashboards"))?;
        let mut out = Vec::new();
        for item in items
            .as_array()
            .into_iter()
            .flatten()
            .take(MAX_LISTED_DASHBOARDS)
        {
            let Some(dash_uid) = item["uid"].as_str().filter(|u| uid(u)) else {
                continue;
            };
            let has_marker = item["tags"]
                .as_array()
                .is_some_and(|tags| tags.contains(&json!(marker)));
            if !has_marker {
                continue;
            }
            let title = item["title"].as_str().unwrap_or(dash_uid).to_string();
            let url = format!(
                "{PUBLISHED}/{}/{dash_uid}/d/{dash_uid}/view?kiosk",
                self.team_id
            );
            out.push(PublishedDashboard {
                team: self.team.name.clone(),
                team_id: self.team_id.clone(),
                uid: dash_uid.to_string(),
                title,
                url,
            });
        }
        Ok(out)
    }

    fn for_dashboard(self, dashboard: &'a str) -> ResultCode<Site<'a>> {
        if !uid(dashboard) {
            return Err(CLOSED);
        }
        let prefix = format!("{PUBLISHED}/{}/{dashboard}", self.team_id);
        Ok(Site {
            config: self.config,
            client: self.client,
            team: self.team,
            private: self.private,
            dashboard,
            prefix,
        })
    }
}

struct Site<'a> {
    config: Publication,
    client: &'a GrafanaClient,
    team: Team,
    private: i64,
    dashboard: &'a str,
    prefix: String,
}

impl<'a> Site<'a> {
    async fn load_from(
        server: &meerschaum_server::AppState,
        proxy: &'a GrafanaProxy,
        id: &str,
        dashboard: &'a str,
    ) -> ResultCode<Self> {
        if !uid(dashboard) {
            return Err(CLOSED);
        }
        TeamSite::load_from(server, proxy, id)
            .await?
            .for_dashboard(dashboard)
    }

    async fn load(state: &'a WebState, id: &str, dashboard: &'a str) -> ResultCode<Self> {
        let proxy = state.grafana.as_deref().ok_or(CLOSED)?;
        Self::load_from(&state.server, proxy, id, dashboard).await
    }

    fn dashboard_path(&self) -> String {
        format!("/api/dashboards/uid/{}", self.dashboard)
    }

    fn public_url(&self) -> String {
        format!("{}/d/{}/view?kiosk", self.prefix, self.dashboard)
    }

    fn team_id(&self) -> &str {
        self.team.id.as_deref().unwrap_or_default()
    }

    fn marker(&self) -> String {
        format!("mrsm-public-{}", self.team_id())
    }

    fn draft_marker(&self) -> String {
        format!("mrsm-draft-{}", self.team_id())
    }

    fn published(&self, doc: &Json) -> bool {
        doc["dashboard"]["uid"] == self.dashboard
            && doc["dashboard"]["tags"]
                .as_array()
                .is_some_and(|tags| tags.contains(&json!(self.marker())))
    }

    fn is_draft(&self, doc: &Json) -> bool {
        doc["dashboard"]["uid"] == self.dashboard
            && doc["dashboard"]["tags"] == json!([self.draft_marker()])
    }

    fn owned(&self, doc: &Json) -> bool {
        self.published(doc) || self.is_draft(doc)
    }

    async fn verify_org(&self, target: i64) -> Result<(), DashboardError> {
        let verified = self
            .client
            .admin(Method::GET, "/api/org", target, None)
            .await
            .map_err(|code| status_error(code, "verify Grafana organization"))?;
        if verified["id"] != target {
            return Err(DashboardError::new(
                404,
                "Grafana organization verification failed.",
            ));
        }
        Ok(())
    }

    async fn check_existing(&self) -> Result<Option<PublishedDashboard>, DashboardError> {
        let org = self.config.org_id;
        self.verify_org(org).await?;
        let path = self.dashboard_path();
        match self.client.admin(Method::GET, &path, org, None).await {
            Ok(doc) if self.published(&doc) => Ok(Some(PublishedDashboard {
                team: self.team.name.clone(),
                team_id: self.team_id().to_string(),
                uid: self.dashboard.to_string(),
                title: doc["dashboard"]["title"]
                    .as_str()
                    .unwrap_or(self.dashboard)
                    .to_string(),
                url: self.public_url(),
            })),
            Ok(_) | Err(CLOSED) => Ok(None),
            Err(code) => Err(status_error(code, "check existing published dashboard")),
        }
    }

    async fn publish_copy(&self, overwrite: bool) -> Result<PublishOutcome, DashboardError> {
        let path = self.dashboard_path();
        let org = self.config.org_id;
        // Refuse writes if an intermediary drops Grafana's organization header.
        self.verify_org(org).await?;
        self.verify_org(self.private).await?;
        let draft = self.draft_marker();
        // Never overwrite an unrelated dashboard with a matching UID.
        let old = self.client.admin(Method::GET, &path, org, None).await;
        let (existing, replaced) = match old {
            Ok(doc) if self.published(&doc) => {
                if !overwrite {
                    return Err(DashboardError::existing(format!(
                        "Dashboard '{}' is already published for team '{}'. Pass --yes or --force to overwrite it.",
                        self.dashboard, self.team.name
                    )));
                }
                (Some(doc), true)
            }
            Ok(doc) if self.is_draft(&doc) => (Some(doc), false),
            Ok(_) => {
                return Err(DashboardError::new(
                    409,
                    format!(
                        "Dashboard UID '{}' already exists in the public Grafana organization and is not managed by Meerschaum.",
                        self.dashboard
                    ),
                ));
            }
            Err(CLOSED) => (None, false),
            Err(code) => {
                return Err(status_error(code, "check existing published dashboard"));
            }
        };
        let (viewer_id, _) = self.viewer().await.map_err(|code| match code {
            CLOSED => DashboardError::new(
                404,
                "Public dashboard publishing is not ready: verify the Viewer service account, public data source, and that Grafana anonymous access is disabled.",
            ),
            other => status_error(other, "verify public Grafana Viewer service account"),
        })?;
        let source = self
            .client
            .admin(Method::GET, &path, self.private, None)
            .await
            .map_err(|code| match code {
                CLOSED => DashboardError::new(
                    404,
                    format!(
                        "Dashboard '{}' was not found in the Grafana organization for team '{}'.",
                        self.dashboard, self.team.name
                    ),
                ),
                other => status_error(other, "read source dashboard from Grafana"),
            })?;
        let mut copy = source["dashboard"].clone();
        if copy["uid"] != self.dashboard || !copy["panels"].is_array() {
            return Err(DashboardError::new(
                422,
                "Check that the saved dashboard uses standard panels and only the configured PostgreSQL source or a data source variable.",
            ));
        }
        self.config.map_sources(&mut copy).map_err(|_| {
            DashboardError::new(
                422,
                "Check that the saved dashboard uses standard panels and only the configured PostgreSQL source or a data source variable.",
            )
        })?;
        // Set permissions before committing new content. Grafana requires an existing
        // dashboard for the grant. On first publish reserve the UID with an empty,
        // unservable draft that the next save can reuse after an interrupted publish.
        let previous = if let Some(doc) = existing {
            doc
        } else {
            let shell = json!({"uid":self.dashboard,"title":format!("Draft {}",self.dashboard),
                "tags":[draft],"panels":[],"schemaVersion":39});
            self.client
                .admin(
                    Method::POST,
                    "/api/dashboards/db",
                    org,
                    Some(json!({"dashboard":shell,"overwrite":false})),
                )
                .await
                .map_err(|code| status_error(code, "reserve public dashboard UID"))?;
            let doc = self
                .client
                .admin(Method::GET, &path, org, None)
                .await
                .map_err(|code| status_error(code, "read reserved public dashboard draft"))?;
            if !self.owned(&doc) {
                return Err(DashboardError::new(
                    409,
                    format!(
                        "Dashboard UID '{}' already exists in the public Grafana organization and is not managed by Meerschaum.",
                        self.dashboard
                    ),
                ));
            }
            doc
        };
        copy["id"] = previous["dashboard"]["id"].clone();
        copy["version"] = previous["dashboard"]["version"].clone();
        copy["tags"] = json!([self.marker()]);
        // Grafana service accounts may need an explicit dashboard grant even with
        // the Viewer role. Limit the copy to this account and organization admins.
        self.client
            .admin(
                Method::POST,
                &format!("{path}/permissions"),
                org,
                Some(json!({"items":[{"userId":viewer_id,"permission":1}]})),
            )
            .await
            .map_err(|code| status_error(code, "grant Viewer permission on public dashboard"))?;
        self.client
            .admin(
                Method::POST,
                "/api/dashboards/db",
                org,
                Some(json!({"dashboard":copy,"overwrite":false})),
            )
            .await
            .map_err(|code| status_error(code, "save public dashboard copy"))?;
        Ok(PublishOutcome {
            team: self.team.name.clone(),
            team_id: self.team_id().to_string(),
            uid: self.dashboard.to_string(),
            url: self.public_url(),
            replaced,
        })
    }

    async fn withdraw_copy(&self) -> Result<String, DashboardError> {
        let path = self.dashboard_path();
        let org = self.config.org_id;
        // Refuse writes if an intermediary drops Grafana's organization header.
        self.verify_org(org).await?;
        let old = self.client.admin(Method::GET, &path, org, None).await;
        match old {
            Ok(doc) if self.owned(&doc) => {}
            Ok(_) => {
                return Err(DashboardError::new(
                    409,
                    format!(
                        "Dashboard UID '{}' in the public Grafana organization is not managed by Meerschaum.",
                        self.dashboard
                    ),
                ));
            }
            Err(CLOSED) => {
                return Err(DashboardError::new(
                    404,
                    format!(
                        "Dashboard '{}' is not currently published for team '{}'.",
                        self.dashboard, self.team.name
                    ),
                ));
            }
            Err(code) => {
                return Err(status_error(code, "check published dashboard"));
            }
        }
        // The operator may have revoked the Viewer token to stop access immediately.
        // A manager must still be able to withdraw that copy.
        self.client
            .admin(Method::DELETE, &path, org, None)
            .await
            .map_err(|code| status_error(code, "withdraw public dashboard"))?;
        Ok(format!(
            "Withdrew public dashboard '{}' from team '{}'.",
            self.dashboard, self.team.name
        ))
    }

    async fn update(&self, withdraw: bool) -> ResultCode<Response> {
        if withdraw {
            self.withdraw_copy()
                .await
                .map_err(|e| StatusCode::from_u16(e.status).unwrap_or(BUSY))?;
            return Ok(page("<p>Dashboard withdrawn.</p>"));
        }
        let outcome = self
            .publish_copy(true)
            .await
            .map_err(|e| StatusCode::from_u16(e.status).unwrap_or(BUSY))?;
        Ok(page(&format!(
            r#"<h1>Dashboard published</h1><a href="{}">Open public dashboard</a>"#,
            outcome.url
        )))
    }
}

fn status_error(code: StatusCode, what: &str) -> DashboardError {
    let message = match code {
        StatusCode::SERVICE_UNAVAILABLE => {
            "Grafana is not available right now. Try again in a moment.".to_string()
        }
        StatusCode::BAD_GATEWAY => format!("Grafana returned an error while trying to {what}."),
        StatusCode::NOT_FOUND => format!("Could not {what}: resource or configuration not found."),
        _ => format!("Failed to {what} (HTTP {}).", code.as_u16()),
    };
    DashboardError::new(code.as_u16(), message)
}

/// Server-side [`DashboardPublisher`] backed by [`GrafanaProxy`] and the instance's live teams.
pub(crate) struct GrafanaPublisher {
    server: meerschaum_server::AppState,
    proxy: Arc<GrafanaProxy>,
}

impl GrafanaPublisher {
    pub(crate) fn new(server: meerschaum_server::AppState, proxy: Arc<GrafanaProxy>) -> Self {
        Self { server, proxy }
    }

    async fn resolve_team_ids(
        &self,
        username: &str,
        requested: Option<&str>,
        allow_multiple: bool,
    ) -> Result<Vec<String>, DashboardError> {
        if self.server.config.no_auth {
            return Err(DashboardError::new(
                403,
                "Publishing dashboards requires authentication.",
            ));
        }
        let Some(settings) = self
            .server
            .config
            .grafana
            .get("public_dashboards")
            .and_then(Value::as_map)
            .filter(|m| !m.is_empty())
        else {
            return Err(DashboardError::new(
                404,
                "Grafana public dashboard publishing is not configured on this server.",
            ));
        };
        let teams = self.server.instance().get_teams().await.map_err(|_| {
            DashboardError::new(503, "Could not read teams from the server instance.")
        })?;
        if let Some(requested) = requested.map(str::trim).filter(|t| !t.is_empty()) {
            let Some(team) = teams
                .iter()
                .find(|t| !t.is_everyone() && access::same_team(Some(&t.name), Some(requested)))
            else {
                return Err(DashboardError::new(
                    404,
                    format!("Team '{requested}' was not found."),
                ));
            };
            if team.role_of(username) != Some(TeamRole::Manager) {
                return Err(DashboardError::new(
                    403,
                    format!(
                        "You must be a Manager of team '{}' to manage its public dashboards.",
                        team.name
                    ),
                ));
            }
            let Some(id) = team
                .id
                .as_deref()
                .filter(|id| uid(id) && settings.contains_key(*id))
            else {
                return Err(DashboardError::new(
                    404,
                    format!(
                        "Public dashboard publishing is not configured for team '{}'. Ask an administrator to configure api:grafana:public_dashboards for this team.",
                        team.name
                    ),
                ));
            };
            return Ok(vec![id.to_string()]);
        }
        let managed: Vec<&Team> = teams
            .iter()
            .filter(|t| !t.is_everyone() && t.role_of(username) == Some(TeamRole::Manager))
            .collect();
        if managed.is_empty() {
            return Err(DashboardError::new(
                403,
                "You must be a team Manager to manage public dashboards.",
            ));
        }
        let mut configured: Vec<(&str, &str)> = managed
            .into_iter()
            .filter_map(|t| {
                let id =
                    t.id.as_deref()
                        .filter(|id| uid(id) && settings.contains_key(*id))?;
                Some((t.name.as_str(), id))
            })
            .collect();
        configured.sort_by(|a, b| a.0.cmp(b.0));
        if configured.is_empty() {
            return Err(DashboardError::new(
                404,
                "None of the teams you manage have api:grafana:public_dashboards configured. Ask an administrator to configure a public Grafana organization for your team.",
            ));
        }
        if !allow_multiple && configured.len() > 1 {
            let names: Vec<&str> = configured.iter().map(|(name, _)| *name).collect();
            return Err(DashboardError::new(
                400,
                format!(
                    "You manage multiple teams with public dashboard publishing configured ({}). Specify one with --team <name>.",
                    names.join(", ")
                ),
            ));
        }
        Ok(configured
            .into_iter()
            .map(|(_, id)| id.to_string())
            .collect())
    }

    fn load_error(code: StatusCode) -> DashboardError {
        match code {
            CLOSED => DashboardError::new(
                404,
                "Public dashboard publishing configuration for this team is invalid or incomplete.",
            ),
            other => status_error(other, "load public dashboard configuration"),
        }
    }
}

#[async_trait::async_trait]
impl DashboardPublisher for GrafanaPublisher {
    async fn list(
        &self,
        username: &str,
        team: Option<&str>,
    ) -> Result<Vec<PublishedDashboard>, DashboardError> {
        let team_ids = self.resolve_team_ids(username, team, true).await?;
        let mut all = Vec::new();
        for id in team_ids {
            let site = TeamSite::load_from(&self.server, &self.proxy, &id)
                .await
                .map_err(Self::load_error)?;
            all.extend(site.list_dashboards().await?);
        }
        all.sort_by(|a, b| a.team.cmp(&b.team).then_with(|| a.uid.cmp(&b.uid)));
        Ok(all)
    }

    async fn check_existing(
        &self,
        username: &str,
        team: Option<&str>,
        dashboard: &str,
    ) -> Result<Option<PublishedDashboard>, DashboardError> {
        if !uid(dashboard) {
            return Err(DashboardError::new(
                400,
                "Invalid dashboard UID: use 1-40 ASCII letters, digits, '-' or '_'.",
            ));
        }
        let [id] = self
            .resolve_team_ids(username, team, false)
            .await?
            .try_into()
            .map_err(|_| DashboardError::new(400, "Specify one team with --team <name>."))?;
        let site = Site::load_from(&self.server, &self.proxy, &id, dashboard)
            .await
            .map_err(Self::load_error)?;
        site.check_existing().await
    }

    async fn publish(
        &self,
        username: &str,
        team: Option<&str>,
        dashboard: &str,
        overwrite: bool,
    ) -> Result<PublishOutcome, DashboardError> {
        if !uid(dashboard) {
            return Err(DashboardError::new(
                400,
                "Invalid dashboard UID: use 1-40 ASCII letters, digits, '-' or '_'.",
            ));
        }
        let [id] = self
            .resolve_team_ids(username, team, false)
            .await?
            .try_into()
            .map_err(|_| DashboardError::new(400, "Specify one team with --team <name>."))?;
        let site = Site::load_from(&self.server, &self.proxy, &id, dashboard)
            .await
            .map_err(Self::load_error)?;
        let _guard = self.proxy.publication_lock.try_lock().map_err(|_| {
            DashboardError::new(
                409,
                "Another dashboard publication is already in progress. Try again in a moment.",
            )
        })?;
        site.publish_copy(overwrite).await
    }

    async fn withdraw(
        &self,
        username: &str,
        team: Option<&str>,
        dashboard: &str,
    ) -> Result<String, DashboardError> {
        if !uid(dashboard) {
            return Err(DashboardError::new(
                400,
                "Invalid dashboard UID: use 1-40 ASCII letters, digits, '-' or '_'.",
            ));
        }
        let [id] = self
            .resolve_team_ids(username, team, false)
            .await?
            .try_into()
            .map_err(|_| DashboardError::new(400, "Specify one team with --team <name>."))?;
        let site = Site::load_from(&self.server, &self.proxy, &id, dashboard)
            .await
            .map_err(Self::load_error)?;
        let _guard = self.proxy.publication_lock.try_lock().map_err(|_| {
            DashboardError::new(
                409,
                "Another dashboard publication is already in progress. Try again in a moment.",
            )
        })?;
        site.withdraw_copy().await
    }
}

pub(crate) fn publisher(
    server: meerschaum_server::AppState,
    proxy: Arc<GrafanaProxy>,
) -> Arc<dyn DashboardPublisher> {
    Arc::new(GrafanaPublisher::new(server, proxy))
}

impl Publication {
    /// Rewrite explicit references in panels, nested rows, targets and variable definitions.
    /// A datasource variable resolves in the public organization, which has only one source.
    fn map_sources(&self, value: &mut Json) -> ResultCode<()> {
        match value {
            Json::Array(items) => {
                for item in items {
                    self.map_sources(item)?;
                }
            }
            Json::Object(fields) => {
                if let Some(ds) = fields.get_mut("datasource").filter(|v| !v.is_null()) {
                    let id = ds["uid"].as_str().ok_or(StatusCode::UNPROCESSABLE_ENTITY)?;
                    if id == self.source_uid {
                        *ds = json!({"type":POSTGRES,"uid":self.public_uid});
                    } else if id != "-- Grafana --" && !id.starts_with('$') {
                        return Err(StatusCode::UNPROCESSABLE_ENTITY);
                    }
                }
                for item in fields.values_mut() {
                    self.map_sources(item)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) fn matches_path(path: &str) -> bool {
    path == MANAGE
        || path.starts_with("/grafana/publish/")
        || path.starts_with("/grafana/published/")
}

fn has_bearer_auth(headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.len() > 7 && v[..7].eq_ignore_ascii_case("bearer "))
}

fn has_basic_auth(headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.len() > 6 && v[..6].eq_ignore_ascii_case("basic "))
}

fn wants_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/json"))
}

fn wants_html(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/html"))
}

/// Whether `req` targets one of the Bearer-authenticated JSON dashboard routes:
/// - `GET /grafana/dashboards` (keeping browser UI visits with a console session or `Accept: text/html`
///   going to Grafana's own Dashboards page)
/// - `POST /grafana/dashboards/{uid}/publish`
/// - `DELETE /grafana/dashboards/{uid}`
pub(super) fn matches_api_request(req: &Request) -> bool {
    let path = req.uri().path();
    let Some(tail) = path.strip_prefix(DASHBOARDS_API) else {
        return false;
    };
    match (req.method(), tail) {
        (&Method::GET, "") => {
            let headers = req.headers();
            has_bearer_auth(headers)
                || wants_json(headers)
                || (crate::cookie(headers).is_none()
                    && !wants_html(headers)
                    && !has_basic_auth(headers))
        }
        (&Method::POST, rest) => {
            let rest = rest.strip_prefix('/').unwrap_or("");
            let Some((dash, suffix)) = rest.split_once('/') else {
                return false;
            };
            !dash.is_empty() && suffix == "publish"
        }
        (&Method::DELETE, rest) => {
            let rest = rest.strip_prefix('/').unwrap_or("");
            !rest.is_empty() && !rest.contains('/')
        }
        _ => false,
    }
}

#[derive(Deserialize, Default)]
struct TeamQuery {
    #[serde(default)]
    team: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct PublishRequest {
    #[serde(default)]
    team: Option<String>,
    #[serde(default)]
    overwrite: bool,
}

fn api_error_response(error: DashboardError) -> Response {
    let status = StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = if error.existing_copy {
        json!({"detail": error.message, "exists": true})
    } else {
        json!({"detail": error.message})
    };
    (status, axum::Json(body)).into_response()
}

/// Authenticate a Bearer request for the JSON dashboard management API: rejects `--no-auth`,
/// requires a fresh user login or owned API token (never an executor callback credential).
async fn bearer_username(state: &WebState, headers: &HeaderMap) -> Result<String, DashboardError> {
    if state.server.config.no_auth {
        return Err(DashboardError::new(
            403,
            "Publishing dashboards requires authentication.",
        ));
    }
    let caller = meerschaum_server::access::require_fresh(&state.server, headers, &[])
        .await
        .map_err(|e| DashboardError::new(e.status.as_u16(), e.detail_text()))?;
    let username = caller
        .username()
        .filter(|_| {
            matches!(
                caller.auth,
                Some(meerschaum_server::auth::Principal::User(_))
                    | Some(meerschaum_server::auth::Principal::Token(_))
            )
        })
        .ok_or_else(|| {
            DashboardError::new(
                403,
                "A personal user login or owned API token is required to manage public dashboards.",
            )
        })?;
    Ok(username.to_owned())
}

pub(super) async fn handle_disabled_api(State(state): State<WebState>, req: Request) -> Response {
    if !matches_api_request(&req) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut response = match bearer_username(&state, req.headers()).await {
        Ok(_) => api_error_response(DashboardError::new(
            404,
            "Grafana integration is not enabled on this server.",
        )),
        Err(error) => api_error_response(error),
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    response
}

pub(super) async fn handle_api(state: &WebState, req: Request) -> Response {
    let username = match bearer_username(state, req.headers()).await {
        Ok(username) => username,
        Err(error) => return api_error_response(error),
    };
    let Some(proxy) = state.grafana.clone() else {
        return api_error_response(DashboardError::new(
            404,
            "Grafana integration is not enabled on this server.",
        ));
    };
    let publisher = GrafanaPublisher::new(state.server.clone(), proxy);
    let path = req.uri().path().to_owned();
    let tail = path
        .strip_prefix(DASHBOARDS_API)
        .unwrap_or("")
        .trim_start_matches('/');
    match (req.method().clone(), tail) {
        (Method::GET, "") => {
            let team = req
                .uri()
                .query()
                .and_then(|_| axum::extract::Query::<TeamQuery>::try_from_uri(req.uri()).ok())
                .and_then(|axum::extract::Query(q)| q.team);
            match publisher.list(&username, team.as_deref()).await {
                Ok(dashboards) => (
                    StatusCode::OK,
                    axum::Json(json!({"dashboards": dashboards})),
                )
                    .into_response(),
                Err(error) => api_error_response(error),
            }
        }
        (Method::POST, rest) => {
            let Some((dash_uid, "publish")) = rest.split_once('/') else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let bytes = match axum::body::to_bytes(req.into_body(), MAX_PUBLISH_BODY_BYTES).await {
                Ok(bytes) => bytes,
                Err(_) => {
                    return api_error_response(DashboardError::new(
                        413,
                        "Publish request body is too large.",
                    ));
                }
            };
            let body: PublishRequest = if bytes.is_empty() {
                PublishRequest::default()
            } else {
                match serde_json::from_slice(&bytes) {
                    Ok(parsed) => parsed,
                    Err(_) => {
                        return api_error_response(DashboardError::new(
                            400,
                            "Invalid JSON body: expected {\"team\": <optional string>, \"overwrite\": <optional bool>}.",
                        ));
                    }
                }
            };
            match publisher
                .publish(&username, body.team.as_deref(), dash_uid, body.overwrite)
                .await
            {
                Ok(outcome) => (StatusCode::OK, axum::Json(outcome)).into_response(),
                Err(error) => api_error_response(error),
            }
        }
        (Method::DELETE, dash_uid) if !dash_uid.is_empty() && !dash_uid.contains('/') => {
            let team = req
                .uri()
                .query()
                .and_then(|_| axum::extract::Query::<TeamQuery>::try_from_uri(req.uri()).ok())
                .and_then(|axum::extract::Query(q)| q.team);
            match publisher
                .withdraw(&username, team.as_deref(), dash_uid)
                .await
            {
                Ok(detail) => {
                    (StatusCode::OK, axum::Json(json!({"detail": detail}))).into_response()
                }
                Err(error) => api_error_response(error),
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

pub(super) async fn handle(state: &WebState, req: Request) -> ResultCode<Response> {
    let path = req.uri().path().to_owned();
    if path == MANAGE && req.method() == Method::GET {
        return chooser(state, req).await;
    }
    let (manage, tail) = if let Some(tail) = path
        .strip_prefix(MANAGE)
        .and_then(|tail| tail.strip_prefix('/'))
    {
        (true, tail)
    } else {
        (
            false,
            path.strip_prefix(PUBLISHED)
                .and_then(|tail| tail.strip_prefix('/'))
                .ok_or(CLOSED)?,
        )
    };
    let (id, tail) = tail.split_once('/').ok_or(CLOSED)?;
    let (dashboard, rest) = tail.split_once('/').unwrap_or((tail, ""));
    if req.headers().contains_key(header::UPGRADE) {
        return Err(CLOSED);
    }
    if !manage
        && matches!(*req.method(), Method::GET | Method::HEAD)
        && sharing::asset(&format!("/{rest}"))
    {
        return viewer::asset(state, rest, req).await;
    }
    let site = Site::load(state, id, dashboard).await?;
    if !manage {
        return site.serve(rest, req).await;
    }
    let username = signed_in(state, req.headers()).await?;
    if site.team.role_of(&username) != Some(TeamRole::Manager) {
        return Err(StatusCode::FORBIDDEN);
    }
    match (req.method(), rest) {
        (&Method::GET, "") => {
            let action = format!("{MANAGE}/{id}/{dashboard}");
            let team = ammonia::clean_text(&site.team.name);
            let body = format!(
                r#"<h1>Publish <code>{dashboard}</code> from {team}</h1>
<p>Anyone can read the copy, including its saved values and queries, and query all data available to the public database user. Review the saved dashboard before publishing.</p>
<form method="post" action="{action}/save"><button>Publish or update public copy</button></form>
<form method="post" action="{action}/withdraw"><button>Withdraw public copy</button></form>"#
            );
            Ok(page(&body))
        }
        (&Method::POST, "save" | "withdraw") => {
            if !req
                .headers()
                .get("sec-fetch-site")
                .is_some_and(|v| v == "same-origin")
            {
                return Err(StatusCode::FORBIDDEN);
            }
            let _guard = state
                .grafana
                .as_ref()
                .ok_or(CLOSED)?
                .publication_lock
                .try_lock()
                .map_err(|_| StatusCode::CONFLICT)?;
            match site.update(rest == "withdraw").await {
                Err(StatusCode::UNPROCESSABLE_ENTITY) => Ok((StatusCode::UNPROCESSABLE_ENTITY,
                    page("<p>Check that the saved dashboard uses standard panels and only the configured PostgreSQL source or a data source variable.</p>")).into_response()),
                result => result,
            }
        }
        _ => Err(CLOSED),
    }
}

async fn signed_in(state: &WebState, headers: &HeaderMap) -> ResultCode<String> {
    if state.server.config.no_auth {
        return Err(StatusCode::FORBIDDEN);
    }
    let session = crate::session(state, headers).await?;
    crate::bound_username(&state.server, &session)
        .await
        .map_err(|_| BUSY)?
        .ok_or(StatusCode::UNAUTHORIZED)
}

fn page(body: &str) -> Response {
    Html(format!(r#"<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Publish a Grafana dashboard</title>
<style>body{{color-scheme:light dark;background:Canvas;color:CanvasText;max-width:38rem;margin:8vh auto;padding:1rem;font:1rem/1.6 system-ui}}h1{{line-height:1.25}}button,input,select{{display:block;font:inherit;margin:.5rem 0 1rem;padding:.45rem .8rem}}button{{cursor:pointer}}button:first-child{{font-weight:600}}a{{color:LinkText}}</style>
<main>{body}</main></html>"#)).into_response()
}

#[derive(Deserialize)]
struct Selection {
    team: String,
    dashboard: String,
}

async fn chooser(state: &WebState, req: Request) -> ResultCode<Response> {
    let username = signed_in(state, req.headers()).await?;
    let config = state
        .server
        .config
        .grafana
        .get("public_dashboards")
        .and_then(Value::as_map)
        .ok_or(CLOSED)?;
    let teams = state
        .server
        .instance()
        .get_teams()
        .await
        .map_err(|_| BUSY)?;
    let mut options = String::new();
    for team in teams {
        let Some(id) = team
            .id
            .as_deref()
            .filter(|id| uid(id) && config.contains_key(*id))
        else {
            continue;
        };
        if team.is_everyone() || team.role_of(&username) != Some(TeamRole::Manager) {
            continue;
        }
        let name = ammonia::clean_text(&team.name);
        options.push_str(&format!(r#"<option value="{id}">{name}</option>"#));
    }
    if options.is_empty() {
        return Err(StatusCode::FORBIDDEN);
    }
    if req.uri().query().is_some() {
        let axum::extract::Query(Selection { team, dashboard }) =
            axum::extract::Query::try_from_uri(req.uri()).map_err(|_| StatusCode::BAD_REQUEST)?;
        if !uid(&team) || !uid(&dashboard) {
            return Err(StatusCode::BAD_REQUEST);
        }
        return Ok(Redirect::to(&format!("{MANAGE}/{team}/{dashboard}")).into_response());
    }
    Ok(page(&format!(
        r#"<h1>Publish a Grafana dashboard</h1>
<p>Save your dashboard in Grafana first. Copy its UID from the address immediately after <code>/d/</code>.</p>
<form><label>Team<select name="team">{options}</select></label>
<label>Dashboard UID<input name="dashboard" required maxlength="40" pattern="[A-Za-z0-9_\-]+"></label>
<button>Review sharing</button></form>"#
    )))
}
