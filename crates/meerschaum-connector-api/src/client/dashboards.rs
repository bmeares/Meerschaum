//! Interactive public Grafana dashboard management over the Meerschaum API
//! (`GET /grafana/dashboards`, `POST /grafana/dashboards/{uid}/publish`,
//! `DELETE /grafana/dashboards/{uid}`).

use meerschaum_core::terminal_request::is_dashboard_uid;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::wire::QueryValue;

use super::{APIConnector, ApiResponse, Body, RequestOptions};

/// `/grafana/dashboards`.
pub const DASHBOARDS: &str = "/grafana/dashboards";

/// One published interactive Grafana dashboard copy returned by `GET /grafana/dashboards`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedDashboard {
    /// The Meerschaum team name.
    pub team: String,
    /// The team's stable UUID.
    pub team_id: String,
    /// The dashboard UID.
    pub uid: String,
    /// The dashboard title.
    pub title: String,
    /// The server-relative public URL (`/grafana/published/<team_id>/<uid>/d/<uid>/view?kiosk`).
    pub url: String,
}

/// The result of `POST /grafana/dashboards/{uid}/publish`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishOutcome {
    /// The Meerschaum team name.
    pub team: String,
    /// The team's stable UUID.
    pub team_id: String,
    /// The dashboard UID.
    pub uid: String,
    /// The server-relative public URL (`/grafana/published/<team_id>/<uid>/d/<uid>/view?kiosk`).
    pub url: String,
    /// Whether an existing public copy was overwritten.
    pub replaced: bool,
}

/// Why a dashboard publishing request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DashboardApiError {
    /// An owned public copy already exists and `overwrite` was `false` (HTTP 409 with `exists: true`).
    AlreadyPublished(String),
    /// Any other validation, authorization, server, or transport error.
    Message(String),
}

impl DashboardApiError {
    /// Consume into the user-facing error message.
    pub fn into_message(self) -> String {
        match self {
            DashboardApiError::AlreadyPublished(m) | DashboardApiError::Message(m) => m,
        }
    }
}

impl std::fmt::Display for DashboardApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DashboardApiError::AlreadyPublished(m) | DashboardApiError::Message(m) => {
                f.write_str(m)
            }
        }
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Accept".into(), "application/json".into())]
}

fn team_query(team: Option<&str>) -> Vec<(String, QueryValue)> {
    match team.map(str::trim).filter(|t| !t.is_empty()) {
        Some(t) => vec![("team".into(), QueryValue::One(t.to_string()))],
        None => Vec::new(),
    }
}

fn error_of(r: &ApiResponse, what: &str) -> DashboardApiError {
    if let Ok(j) = r.json() {
        let detail = j.get("detail").and_then(Json::as_str).map(str::to_string);
        if r.status == 409 && j.get("exists").and_then(Json::as_bool) == Some(true) {
            return DashboardApiError::AlreadyPublished(detail.unwrap_or_else(|| {
                "This dashboard is already published. Pass --yes or --force to overwrite it.".into()
            }));
        }
        if let Some(detail) = detail {
            if r.status == 404 && detail == "Not Found" {
                return DashboardApiError::Message(
                    "This API server does not support Grafana dashboard publishing routes (or Grafana is not enabled).".into(),
                );
            }
            return DashboardApiError::Message(detail);
        }
    }
    if r.status == 404 {
        return DashboardApiError::Message(
            "Grafana dashboard publishing is not enabled or configured on this server.".into(),
        );
    }
    let text = r.text();
    let trimmed = text.trim();
    if !trimmed.is_empty() && trimmed.len() <= 400 && !trimmed.starts_with('<') {
        DashboardApiError::Message(trimmed.to_string())
    } else {
        DashboardApiError::Message(format!("Failed to {what} (HTTP {}).", r.status))
    }
}

impl APIConnector {
    /// Turn a server-relative path (such as `/grafana/published/...`) into a full URL under this
    /// API connector's base URL.
    pub fn absolute_url(&self, path: &str) -> String {
        if path.starts_with('/') {
            format!("{}{path}", self.url.trim_end_matches('/'))
        } else {
            path.to_string()
        }
    }

    /// `GET /grafana/dashboards` (optional `?team=<name>`).
    pub async fn list_published_dashboards(
        &self,
        team: Option<&str>,
    ) -> Result<Vec<PublishedDashboard>, DashboardApiError> {
        let r = self
            .get(
                DASHBOARDS,
                RequestOptions {
                    query: team_query(team),
                    headers: json_headers(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| DashboardApiError::Message(e.to_string()))?;
        if !r.ok() {
            return Err(error_of(&r, "list published dashboards"));
        }
        let j = r
            .json()
            .map_err(|_| DashboardApiError::Message("Invalid API response.".into()))?;
        let items = j.get("dashboards").cloned().unwrap_or_else(|| json!([]));
        serde_json::from_value::<Vec<PublishedDashboard>>(items).map_err(|_| {
            DashboardApiError::Message("Invalid published dashboards response.".into())
        })
    }

    /// `POST /grafana/dashboards/{uid}/publish`.
    pub async fn publish_dashboard(
        &self,
        uid: &str,
        team: Option<&str>,
        overwrite: bool,
    ) -> Result<PublishOutcome, DashboardApiError> {
        if !is_dashboard_uid(uid) {
            return Err(DashboardApiError::Message(
                "Invalid dashboard UID: use 1-40 ASCII letters, digits, '-' or '_'.".into(),
            ));
        }
        let body = json!({
            "team": team.map(str::trim).filter(|t| !t.is_empty()),
            "overwrite": overwrite,
        });
        let r = self
            .post(
                &format!("{DASHBOARDS}/{uid}/publish"),
                RequestOptions {
                    headers: json_headers(),
                    body: Body::Json(body.to_string()),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| DashboardApiError::Message(e.to_string()))?;
        if !r.ok() {
            return Err(error_of(&r, &format!("publish dashboard '{uid}'")));
        }
        let j = r
            .json()
            .map_err(|_| DashboardApiError::Message("Invalid API response.".into()))?;
        serde_json::from_value::<PublishOutcome>(j)
            .map_err(|_| DashboardApiError::Message("Invalid publish dashboard response.".into()))
    }

    /// `DELETE /grafana/dashboards/{uid}` (optional `?team=<name>`).
    pub async fn withdraw_dashboard(
        &self,
        uid: &str,
        team: Option<&str>,
    ) -> Result<String, DashboardApiError> {
        if !is_dashboard_uid(uid) {
            return Err(DashboardApiError::Message(
                "Invalid dashboard UID: use 1-40 ASCII letters, digits, '-' or '_'.".into(),
            ));
        }
        let r = self
            .delete(
                &format!("{DASHBOARDS}/{uid}"),
                RequestOptions {
                    query: team_query(team),
                    headers: json_headers(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| DashboardApiError::Message(e.to_string()))?;
        if !r.ok() {
            return Err(error_of(&r, &format!("withdraw dashboard '{uid}'")));
        }
        let j = r
            .json()
            .map_err(|_| DashboardApiError::Message("Invalid API response.".into()))?;
        Ok(j.get("detail")
            .and_then(Json::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("Withdrew dashboard '{uid}'.")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absolute_url_joins_connector_origin_with_relative_path() {
        let api = APIConnector::from_uri("https://example.test:8443", Some("demo")).unwrap();
        assert_eq!(
            api.absolute_url("/grafana/published/team-1/rivers/d/rivers/view?kiosk"),
            "https://example.test:8443/grafana/published/team-1/rivers/d/rivers/view?kiosk"
        );
        assert_eq!(
            api.absolute_url("https://other.test/view"),
            "https://other.test/view"
        );
    }

    #[test]
    fn conflict_error_distinguishes_owned_existing_copy_from_other_conflicts() {
        let existing = ApiResponse {
            status: 409,
            content_type: "application/json".into(),
            bytes: br#"{"detail":"Already published.","exists":true}"#.to_vec(),
        };
        assert!(matches!(
            error_of(&existing, "publish"),
            DashboardApiError::AlreadyPublished(msg) if msg == "Already published."
        ));

        let unrelated = ApiResponse {
            status: 409,
            content_type: "application/json".into(),
            bytes: br#"{"detail":"UID belongs to another dashboard."}"#.to_vec(),
        };
        assert!(matches!(
            error_of(&unrelated, "publish"),
            DashboardApiError::Message(msg) if msg == "UID belongs to another dashboard."
        ));
    }
}
