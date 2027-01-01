//! Grafana for teams (5.1): one Grafana organization per Meerschaum team, and a reverse proxy
//! that signs the console's users in to Grafana with their Meerschaum session.
//!
//! - **Organizations.** Grafana (OSS) keeps data sources apart per organization only, so each
//!   team gets an organization when an administrator sets the team up
//!   ([`GrafanaClient::ensure_team_org`]); its id is saved in the team's attributes
//!   (`grafana: {org_id}`), and from then on the team's organization is that id, never a name.
//!   A team with a database of its own gets a data source there that reads it with the team's
//!   read-only role ([`GrafanaClient::ensure_datasource`]). Renaming a team renames its
//!   organization ([`GrafanaClient::rename_org`]); deleting it retires the organization
//!   ([`GrafanaClient::retire_org`]: a tombstone name, no members but the server's administrator,
//!   no data sources; the dashboards stay).
//! - **Anonymous access.** Grafana's own anonymous policy (`auth.anonymous`, read from Grafana)
//!   is left as it is. A team's organization is never the anonymous organization nor the main
//!   one, and a team's data source is only ever made in its team's organization.
//! - **Sign-in.** `/grafana/*` (`routes`) forwards to Grafana with the session's username in
//!   the auth-proxy header (`X-WEBAUTH-USER`). Grafana must trust only this server for that
//!   header (`GF_AUTH_PROXY_WHITELIST`) and be served under the same sub-path
//!   (`GF_SERVER_SERVE_FROM_SUB_PATH`). Before forwarding, the user's organizations are made to
//!   match their teams ([`GrafanaClient::sync_user`], at most once a minute per user): members
//!   are editors, managers are organization administrators, Meerschaum administrators are
//!   Grafana administrators, and the members of isolated teams are taken out of the main
//!   organization. When that cannot be done the request is refused: a user is never forwarded
//!   with memberships that may be stale. A signed-out request is forwarded without any identity
//!   (Grafana's session cookies removed) when Grafana's anonymous access is on, else it is sent
//!   to the console's login. External shares go to Grafana without an identity for token
//!   validation. Interactive copies use a dedicated public organization and Viewer account.
//!
//! The configuration is `api:grafana`: `enabled`, `url` (how this server reaches Grafana),
//! `admin_user` and `admin_password` (Grafana's server administrator, for its HTTP API). Without
//! `admin_password`, a strong one is generated once and kept beside the API's secret key
//! ([`admin_password_path`]); Grafana's default `admin` password is never used.

mod anonymous;
mod client;
mod headers;
mod organizations;
mod proxy;
mod publishing;
mod settings;
mod sharing;
mod team_events;
mod users;

pub use anonymous::warn_about_anonymous_datasources;
pub use client::{AnonymousPolicy, GrafanaClient, MAIN_ORG_ID, is_admin_login, same_org_name};
pub use organizations::{
    Datasource, TOMBSTONE_PREFIX, ensure_team, recorded_orgs, team_org_id, tombstone_name,
};
pub use proxy::may_sign_in_as;
pub(crate) use proxy::{dashboard_publisher, routes};
pub use settings::{
    ADMIN_PASSWORD_FILENAME, DEFAULT_ADMIN_PASSWORD, DEFAULT_PROXY_SUBNET, GrafanaSettings, PATH,
    USER_HEADER, admin_password_path, read_or_generate_admin_password, setting_text,
};
pub use team_events::{GrafanaTeams, rename_team, retire_team};
pub use users::{GrafanaUser, SyncReport, TeamOrg};

pub use meerschaum_core::config::grafana_readonly::{
    MAIN_DATASOURCE_NAME, READONLY_PASSWORD_FILENAME, read_or_generate_secret,
    readonly_password_path,
};

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a user's synchronized memberships are trusted.
const SYNC_TTL: Duration = Duration::from_secs(60);

/// The proxy's state: the client (or why the integration is inactive) and when each user was
/// last synchronized.
pub(crate) struct GrafanaProxy {
    client: Result<GrafanaClient, String>,
    publication_lock: tokio::sync::Mutex<()>,
    synced: Mutex<HashMap<String, (Instant, GrafanaUser)>>,
}

impl GrafanaProxy {
    pub(crate) fn from_state(server: &meerschaum_server::AppState) -> Option<Arc<GrafanaProxy>> {
        let client = match GrafanaSettings::from_section(
            &server.config.grafana,
            &server.config.grafana_password_path,
        ) {
            Ok(None) => return None,
            Ok(Some(settings)) => GrafanaClient::new(settings),
            Err(e) => Err(e),
        };
        if let Err(e) = &client {
            tracing::warn!("The Grafana integration is inactive: {e}");
        }
        Some(Arc::new(GrafanaProxy {
            client,
            publication_lock: tokio::sync::Mutex::new(()),
            synced: Mutex::new(HashMap::new()),
        }))
    }

    fn is_synced(&self, user: &GrafanaUser) -> bool {
        self.synced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&user.username)
            .is_some_and(|(at, last)| at.elapsed() < SYNC_TTL && last == user)
    }

    fn mark_synced(&self, user: GrafanaUser) {
        let mut synced = self.synced.lock().unwrap_or_else(|e| e.into_inner());
        if synced.len() > 4096 {
            synced.retain(|_, (at, _)| at.elapsed() < SYNC_TTL);
        }
        synced.insert(user.username.clone(), (Instant::now(), user));
    }
}

#[cfg(test)]
mod tests;
