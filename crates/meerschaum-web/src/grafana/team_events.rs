//! Propagate Meerschaum team renames and deletions to Grafana.

use super::client::GrafanaClient;
use super::organizations::team_org_id;
use super::settings::GrafanaSettings;
use meerschaum_core::Map;
use meerschaum_core::access::Team;
use std::path::Path;

/// Keeps the teams' Grafana organizations in step with changes made through the API server
/// (`meerschaum_server::backends::TeamEvents`); nothing when `api:grafana` is not enabled.
#[derive(Debug, Clone)]
pub struct GrafanaTeams(Result<Option<GrafanaSettings>, String>);

impl GrafanaTeams {
    /// For `api:grafana` (`section`); `password_file`: [`super::settings::admin_password_path`].
    pub fn from_section(section: &Map, password_file: &Path) -> GrafanaTeams {
        GrafanaTeams(GrafanaSettings::from_section(section, password_file))
    }

    /// Why the enabled integration cannot be used, if it cannot.
    pub fn error(&self) -> Option<&str> {
        self.0.as_ref().err().map(String::as_str)
    }
}

/// Rename the organization (`org`: the team's saved id) of a team renamed to `new` (`Ok(false)`:
/// it has none, or Grafana is off).
pub async fn rename_team(
    settings: Option<&GrafanaSettings>,
    org: Option<i64>,
    new: &str,
) -> Result<bool, String> {
    match (settings, org) {
        (Some(settings), Some(org)) => {
            GrafanaClient::new(settings.clone())?
                .rename_org(org, new)
                .await
        }
        _ => Ok(false),
    }
}

/// Retire the organization (`org`: its saved id) of the deleted team `team` (`Ok(false)`: it has
/// none, or Grafana is off).
pub async fn retire_team(
    settings: Option<&GrafanaSettings>,
    team: &str,
    org: Option<i64>,
) -> Result<bool, String> {
    match (settings, org) {
        (Some(settings), Some(org)) => {
            GrafanaClient::new(settings.clone())?
                .retire_org(team, org)
                .await
        }
        _ => Ok(false),
    }
}

#[async_trait::async_trait]
impl meerschaum_server::backends::TeamEvents for GrafanaTeams {
    async fn renamed(&self, team: &Team, _old: &str) -> Result<(), String> {
        let settings = self.0.clone()?;
        rename_team(settings.as_ref(), team_org_id(team), &team.name)
            .await
            .map(|_| ())
    }

    async fn deleted(&self, team: &Team) -> Result<(), String> {
        let settings = self.0.clone()?;
        retire_team(settings.as_ref(), &team.name, team_org_id(team))
            .await
            .map(|_| ())
    }
}
