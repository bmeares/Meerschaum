//! Provision, rename and retire team organizations and their PostgreSQL data sources.

use super::client::{GrafanaClient, failed};
use super::settings::GrafanaSettings;
use meerschaum_core::Value;
use meerschaum_core::access::{self, TEAM_GRAFANA_ATTRIBUTE, Team};
use serde_json::json;

/// How a retired organization's name starts. Team names never contain a space, so a tombstone
/// can never be taken for a team's organization.
pub const TOMBSTONE_PREFIX: &str = "Deleted team ";

/// The organization id saved in a team's attributes (`grafana: {org_id}`), if any.
pub fn team_org_id(team: &Team) -> Option<i64> {
    let record = team.attributes.get(TEAM_GRAFANA_ATTRIBUTE)?;
    match record.get("org_id")? {
        Value::Int(id) => Some(*id),
        Value::Str(text) => text.trim().parse().ok(),
        other => other.as_i64(),
    }
    .filter(|id| *id > 0)
}

/// The name a deleted team's organization is given (never a team's name: it has spaces).
pub fn tombstone_name(team: &str, org: i64) -> String {
    format!("{TOMBSTONE_PREFIX}{team} #{org}")
}

/// A PostgreSQL data source of a team's organization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Datasource {
    pub name: String,
    /// `host:port`, as Grafana reaches the database.
    pub url: String,
    pub database: String,
    pub user: String,
    pub password: String,
    pub timescaledb: bool,
}

/// The organizations recorded for the instance's teams: `(team, org id)`.
pub fn recorded_orgs(records: &[Team]) -> Vec<(String, i64)> {
    records
        .iter()
        .filter(|team| !team.is_everyone())
        .filter_map(|team| team_org_id(team).map(|org| (team.name.clone(), org)))
        .collect()
}

/// Make the organization of `team` (the administrator's setup: an organization of that name is
/// adopted unless `recorded` gives it to another team) and, with `database`, its data source
/// reading the team's database with the read-only role. `(organization id, created)`.
pub async fn ensure_team(
    settings: &GrafanaSettings,
    team: &str,
    datasource: Option<&Datasource>,
    recorded: &[(String, i64)],
) -> Result<(i64, bool), String> {
    let client = GrafanaClient::new(settings.clone())?;
    let (org, created) = client.ensure_team_org(team, recorded).await?;
    if let Some(source) = datasource {
        client.ensure_datasource(org, source).await?;
    }
    Ok((org, created))
}

impl GrafanaClient {
    /// The server's administrator in organization `org` as an Admin (what using it with
    /// `X-Grafana-Org-Id` needs, and what keeps it from being left without an Admin).
    async fn ensure_admin_member(&self, org: i64) -> Result<(), String> {
        let res = self
            .call(
                reqwest::Method::POST,
                &format!("/api/orgs/{org}/users"),
                None,
                Some(json!({"loginOrEmail": self.settings.admin_user, "role": "Admin"})),
            )
            .await?;
        if res.0 == 409 {
            return Ok(());
        }
        Self::check("adding the administrator to an organization", res).map(|_| ())
    }

    /// The organization of `team` for the administrator's setup: `(id, created)`. An existing
    /// organization of the team's name is adopted unless `recorded` (every team's saved
    /// organization) gives it to another team. Never the main or the anonymous organization.
    pub async fn ensure_team_org(
        &self,
        team: &str,
        recorded: &[(String, i64)],
    ) -> Result<(i64, bool), String> {
        let policy = self.anonymous_policy().await?;
        let refused = |why: String| {
            format!("Grafana: team '{team}' cannot have the organization it would get: {why}.")
        };
        if let Some(why) = policy.refuses(None, Some(team)) {
            return Err(refused(why));
        }
        if let Some((_, id)) = recorded
            .iter()
            .find(|(name, _)| access::same_team(Some(name), Some(team)))
            && let Some(name) = self.org_name(*id).await?
        {
            if let Some(why) = policy.refuses(Some(*id), Some(&name)) {
                return Err(refused(why));
            }
            return Ok((*id, false));
        }
        if let Some(id) = self.org_id(team).await? {
            if let Some((owner, _)) = recorded
                .iter()
                .find(|(name, org)| *org == id && !access::same_team(Some(name), Some(team)))
            {
                return Err(refused(format!(
                    "the organization '{team}' (id {id}) belongs to team '{owner}'"
                )));
            }
            if let Some(why) = policy.refuses(Some(id), Some(team)) {
                return Err(refused(why));
            }
            self.ensure_admin_member(id).await?;
            return Ok((id, false));
        }
        let res = self
            .call(
                reqwest::Method::POST,
                "/api/orgs",
                None,
                Some(json!({"name": team})),
            )
            .await?;
        let id = Self::check("creating an organization", res)?["orgId"]
            .as_i64()
            .ok_or_else(|| failed("creating an organization", "no id was returned"))?;
        if let Some(why) = policy.refuses(Some(id), Some(team)) {
            return Err(refused(why));
        }
        Ok((id, true))
    }

    /// Rename organization `id` to `new` (`Ok(false)`: it does not exist). Never the main or the
    /// anonymous organization, nor to the anonymous organization's name.
    pub async fn rename_org(&self, id: i64, new: &str) -> Result<bool, String> {
        let policy = self.anonymous_policy().await?;
        if let Some(why) = policy
            .refuses(Some(id), None)
            .or_else(|| policy.refuses(None, Some(new)))
        {
            return Err(format!(
                "Grafana: the organization {id} was not renamed to '{new}': {why}."
            ));
        }
        if self.org_name(id).await?.is_none() {
            return Ok(false);
        }
        let res = self
            .call(
                reqwest::Method::PUT,
                &format!("/api/orgs/{id}"),
                None,
                Some(json!({"name": new})),
            )
            .await?;
        Self::check("renaming an organization", res).map(|_| true)
    }

    /// Retire the organization `id` of the deleted team `team` (`Ok(false)`: it does not exist).
    /// Its dashboards stay; it is renamed to [`tombstone_name`], every member but the server's
    /// administrator leaves it, and its data sources (the team's credentials) are deleted.
    pub async fn retire_org(&self, team: &str, id: i64) -> Result<bool, String> {
        let policy = self.anonymous_policy().await?;
        if let Some(why) = policy.refuses(Some(id), None) {
            return Err(format!(
                "Grafana: the organization {id} of team '{team}' was left as it is: {why}."
            ));
        }
        if self.org_name(id).await?.is_none() {
            return Ok(false);
        }
        let res = self
            .call(
                reqwest::Method::PUT,
                &format!("/api/orgs/{id}"),
                None,
                Some(json!({"name": tombstone_name(team, id)})),
            )
            .await?;
        Self::check("renaming an organization", res)?;
        self.ensure_admin_member(id).await?;
        let users = Self::check(
            "reading an organization's users",
            self.call(
                reqwest::Method::GET,
                &format!("/api/orgs/{id}/users"),
                None,
                None,
            )
            .await?,
        )?;
        for user in users.as_array().into_iter().flatten() {
            let (Some(user_id), Some(login)) = (user["userId"].as_i64(), user["login"].as_str())
            else {
                continue;
            };
            if self.is_server_account(login) {
                continue;
            }
            let res = self
                .call(
                    reqwest::Method::DELETE,
                    &format!("/api/orgs/{id}/users/{user_id}"),
                    None,
                    None,
                )
                .await?;
            Self::check("removing a user from an organization", res)?;
        }
        let sources = Self::check(
            "reading an organization's data sources",
            self.call(reqwest::Method::GET, "/api/datasources", Some(id), None)
                .await?,
        )?;
        for source in sources.as_array().into_iter().flatten() {
            // `X-Grafana-Org-Id` is honored for members only; never delete another org's.
            if source["orgId"].as_i64() != Some(id) {
                return Err(failed(
                    "deleting a data source",
                    "Grafana answered for another organization",
                ));
            }
            let Some(uid) = source["uid"].as_str() else {
                continue;
            };
            let res = self
                .call(
                    reqwest::Method::DELETE,
                    &format!("/api/datasources/uid/{}", Self::encoded(uid)),
                    Some(id),
                    None,
                )
                .await?;
            Self::check("deleting a data source", res)?;
        }
        Ok(true)
    }

    /// The data source `source` in the team organization `org`, created or updated. Never in
    /// the main or the anonymous organization.
    pub async fn ensure_datasource(&self, org: i64, source: &Datasource) -> Result<(), String> {
        let policy = self.anonymous_policy().await?;
        if let Some(why) = policy.refuses(Some(org), None) {
            return Err(format!(
                "Grafana: the data source '{}' was not saved in organization {org}: {why}.",
                source.name
            ));
        }
        let body = json!({
            "name": source.name,
            "type": "postgres",
            "access": "proxy",
            "url": source.url,
            "user": source.user,
            "isDefault": true,
            "jsonData": {
                "database": source.database,
                "sslmode": "disable",
                "timescaledb": source.timescaledb,
            },
            "secureJsonData": {"password": source.password},
        });
        let existing = self
            .call(
                reqwest::Method::GET,
                &format!("/api/datasources/name/{}", Self::encoded(&source.name)),
                Some(org),
                None,
            )
            .await?;
        let res = match existing.1["uid"].as_str().filter(|_| existing.0 == 200) {
            Some(uid) => {
                self.call(
                    reqwest::Method::PUT,
                    &format!("/api/datasources/uid/{uid}"),
                    Some(org),
                    Some(body),
                )
                .await?
            }
            None => {
                self.call(
                    reqwest::Method::POST,
                    "/api/datasources",
                    Some(org),
                    Some(body),
                )
                .await?
            }
        };
        Self::check("saving a data source", res).map(|_| ())
    }
}
