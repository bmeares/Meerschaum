//! Synchronize Grafana users, organization memberships, roles and the primary organization.

use super::client::{GrafanaClient, MAIN_ORG_ID, failed, tell_administrator};
use super::organizations::{TOMBSTONE_PREFIX, team_org_id};
use meerschaum_core::access::{self, Team, TeamGrants, TeamRole};
use serde_json::json;

/// One of a user's teams, as Grafana sees it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TeamOrg {
    pub name: String,
    /// The user manages the team.
    pub manages: bool,
    /// The team's saved organization id (`None`: the team has no organization).
    pub org: Option<i64>,
}

/// Who a user is to Grafana.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GrafanaUser {
    pub username: String,
    /// A Meerschaum administrator (a Grafana server administrator).
    pub is_admin: bool,
    /// Walled off: not in the main organization.
    pub isolated: bool,
    /// Their teams other than Everyone.
    pub teams: Vec<TeamOrg>,
    /// The organization they land in (their primary team's).
    pub primary: Option<String>,
}

impl GrafanaUser {
    /// A user in `user_teams`, given the instance's team `records`.
    pub fn new(
        username: &str,
        is_admin: bool,
        user_teams: &[(String, TeamRole)],
        records: &[Team],
        primary: &str,
    ) -> GrafanaUser {
        let grants = TeamGrants::of(user_teams, records, Some(primary));
        let mut teams: Vec<TeamOrg> = user_teams
            .iter()
            .filter(|(name, _)| !access::is_everyone(Some(name)))
            .map(|(name, role)| TeamOrg {
                name: name.clone(),
                manages: *role == TeamRole::Manager,
                org: records
                    .iter()
                    .find(|team| access::same_team(Some(&team.name), Some(name)))
                    .and_then(team_org_id),
            })
            .collect();
        teams.sort();
        GrafanaUser {
            username: username.to_string(),
            is_admin,
            isolated: !is_admin && grants.isolated,
            teams,
            primary: (!access::is_everyone(Some(primary))).then(|| primary.to_string()),
        }
    }
}

/// What a synchronization changed (for tests and logs).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncReport {
    pub created_user: bool,
    pub joined: Vec<String>,
    pub left: Vec<String>,
    /// Teams whose organization was not used, with why.
    pub skipped: Vec<String>,
}

impl GrafanaClient {
    async fn user_id(&self, username: &str) -> Result<Option<i64>, String> {
        let res = self
            .call(
                reqwest::Method::GET,
                &format!("/api/users/lookup?loginOrEmail={}", Self::encoded(username)),
                None,
                None,
            )
            .await?;
        if res.0 == 404 {
            return Ok(None);
        }
        Ok(Self::check("looking a user up", res)?["id"].as_i64())
    }

    async fn ensure_user(&self, username: &str) -> Result<(i64, bool), String> {
        if let Some(id) = self.user_id(username).await? {
            return Ok((id, false));
        }
        // The password is never used (the auth proxy signs the user in) and never kept.
        let password = meerschaum_core::users::random_hex_token();
        let res = self
            .call(
                reqwest::Method::POST,
                "/api/admin/users",
                None,
                Some(json!({"login": username, "name": username, "password": password})),
            )
            .await?;
        Self::check("creating a user", res)?["id"]
            .as_i64()
            .map(|id| (id, true))
            .ok_or_else(|| failed("creating a user", "no id was returned"))
    }

    /// Make `user`'s organizations match their teams. A team's organization is its saved id
    /// only: a team without one, or whose organization is gone, the main or the anonymous one,
    /// is skipped (and logged); nothing is created or looked up by name here. `team_orgs` is
    /// every team's saved organization: the user leaves those of the teams they are not in (and
    /// retired ones); other organizations are left alone. The server's own account is never
    /// demoted nor taken out of an organization.
    pub async fn sync_user(
        &self,
        user: &GrafanaUser,
        team_orgs: &[i64],
    ) -> Result<SyncReport, String> {
        let server_account = self.is_server_account(&user.username);
        if server_account && !user.is_admin {
            return Err(format!(
                "Grafana: '{}' is Grafana's administrator login and the Meerschaum user is not \
                 an administrator.",
                user.username
            ));
        }
        let policy = self.anonymous_policy().await?;
        let mut report = SyncReport::default();
        let (id, created) = self.ensure_user(&user.username).await?;
        report.created_user = created;
        if !server_account {
            let res = self
                .call(
                    reqwest::Method::PUT,
                    &format!("/api/admin/users/{id}/permissions"),
                    None,
                    Some(json!({"isGrafanaAdmin": user.is_admin})),
                )
                .await?;
            Self::check("setting a user's permissions", res)?;
        }

        let current = Self::check(
            "reading a user's organizations",
            self.call(
                reqwest::Method::GET,
                &format!("/api/users/{id}/orgs"),
                None,
                None,
            )
            .await?,
        )?;
        let current: Vec<(i64, String, String)> = current
            .as_array()
            .map(|orgs| {
                orgs.iter()
                    .filter_map(|org| {
                        Some((
                            org["orgId"].as_i64()?,
                            org["name"].as_str()?.to_string(),
                            org["role"].as_str().unwrap_or("").to_string(),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let mut landing = None;
        let mut joined_orgs: Vec<i64> = Vec::new();
        for team in &user.teams {
            let mut skip = |why: String| {
                let note = format!(
                    "Grafana: team '{}' is skipped for '{}': {why}.",
                    team.name, user.username
                );
                tell_administrator(true, &note);
                report.skipped.push(note);
            };
            let Some(org) = team.org else {
                skip("it has no saved organization (an administrator sets it up)".into());
                continue;
            };
            let name = match current.iter().find(|(org_id, _, _)| *org_id == org) {
                Some((_, name, _)) => name.clone(),
                None => match self.org_name(org).await? {
                    Some(name) => name,
                    None => {
                        skip(format!("its organization {org} does not exist"));
                        continue;
                    }
                },
            };
            if name.starts_with(TOMBSTONE_PREFIX) {
                skip(format!("its organization {org} was retired"));
                continue;
            }
            if let Some(why) = policy.refuses(Some(org), Some(&name)) {
                skip(why);
                continue;
            }
            let role = if team.manages || user.is_admin {
                "Admin"
            } else {
                "Editor"
            };
            match current.iter().find(|(org_id, _, _)| *org_id == org) {
                Some((_, _, existing)) if existing == role || server_account => {}
                Some(_) => {
                    let res = self
                        .call(
                            reqwest::Method::PATCH,
                            &format!("/api/orgs/{org}/users/{id}"),
                            None,
                            Some(json!({"role": role})),
                        )
                        .await?;
                    Self::check("changing a role", res)?;
                }
                None => {
                    let res = self
                        .call(
                            reqwest::Method::POST,
                            &format!("/api/orgs/{org}/users"),
                            None,
                            Some(json!({"loginOrEmail": user.username, "role": role})),
                        )
                        .await?;
                    // Already a member (a concurrent request): fine.
                    if res.0 != 409 {
                        Self::check("adding a user to an organization", res)?;
                    }
                    report.joined.push(team.name.clone());
                }
            }
            joined_orgs.push(org);
            if landing.is_none() || user.primary.as_deref() == Some(team.name.as_str()) {
                landing = Some(org);
            }
        }

        // A walled-off user without a usable team organization is not let in: they would land
        // in the main organization.
        if user.isolated && joined_orgs.is_empty() {
            return Err(format!(
                "Grafana: '{}' is in isolated teams only and none of them has a usable \
                 organization.",
                user.username
            ));
        }

        // Leave the organizations of the teams the user is not in and the retired ones, and,
        // when walled off, the main organization. A user always keeps one organization.
        for (org, name, _) in &current {
            if server_account {
                break;
            }
            let leave = if *org == MAIN_ORG_ID {
                user.isolated
            } else {
                (team_orgs.contains(org) || name.starts_with(TOMBSTONE_PREFIX))
                    && !joined_orgs.contains(org)
            };
            if !leave {
                continue;
            }
            let res = self
                .call(
                    reqwest::Method::DELETE,
                    &format!("/api/orgs/{org}/users/{id}"),
                    None,
                    None,
                )
                .await?;
            Self::check("removing a user from an organization", res)?;
            report.left.push(name.clone());
        }

        if let Some(org) = landing {
            let landed = current
                .iter()
                .any(|(org_id, _, _)| *org_id == org && report.left.is_empty() && !created);
            if !landed || !report.joined.is_empty() {
                let res = self
                    .call(
                        reqwest::Method::POST,
                        &format!("/api/users/{id}/using/{org}"),
                        None,
                        None,
                    )
                    .await?;
                Self::check("choosing a user's organization", res)?;
            }
        }
        Ok(report)
    }
}
