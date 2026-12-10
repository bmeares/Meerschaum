//! The API server's record of its isolated teams' scopes.
//!
//! The server keeps `team_scopes/<key>/scope.json` (connector keys and plugins, never
//! credentials) for every isolated team, so the jobs of those teams are launched with the team's
//! configuration only, also by the restart monitor after a reboot (`meerschaum_jobs::config_files`).
//! [`TeamScopes::refresh`] runs when the server starts, after every team change it makes, and
//! every [`REFRESH_INTERVAL`] (the console and the Python SDK change teams directly in the
//! instance):
//!
//! - an isolated team's record follows its settings; a team that is no longer isolated gets an
//!   `open` record (its jobs get the server's configuration again), a deleted team a `deleted`
//!   one (its jobs get no connector at all);
//! - when a team loses a connector or a plugin (revoked, or the team deleted), its running jobs
//!   are restarted and its team terminals end
//!   (`meerschaum_server::webterm::team::revoke_team_terminals`), so no process of the team keeps
//!   a revoked grant (a widened grant applies to the team's next processes);
//! - team worker pools whose configuration changed are retired at once (they would be at their
//!   next call anyway).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use meerschaum_connector::InstanceConnector;
use meerschaum_core::config::Config;
use meerschaum_core::team_scope::{
    self as ts, SCOPES_DIR, TeamScope, read_scope_record, write_scope_record,
};
use meerschaum_jobs::daemon::JobsContext;

use crate::native::Session;

/// How often the records are refreshed from the instance.
pub const REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// What one refresh changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Refreshed {
    /// The isolated teams' keys.
    pub isolated: Vec<String>,
    /// Teams whose connectors or plugins were revoked (or which were deleted).
    pub revoked: Vec<String>,
    /// The jobs restarted for them.
    pub restarted: Vec<String>,
    /// Team pools retired.
    pub retired: Vec<String>,
}

/// The server's team scopes.
#[derive(Clone)]
pub struct TeamScopes {
    session: Session,
    instance: Arc<dyn InstanceConnector>,
    config: Arc<dyn Fn() -> Option<Config> + Send + Sync>,
    root: PathBuf,
    jobs: Option<JobsContext>,
}

/// Checkpoint file owned exclusively by [`TeamScopes::refresh`] so concurrent
/// [`Session::for_team`] updates to `scope.json` never mask a pending revocation.
const REFRESH_CHECKPOINT_FILE: &str = "refresh_checkpoint.json";

fn read_checkpoint(root: &Path, key: &str) -> Option<TeamScope> {
    let path = ts::scope_dir(root, key).join(REFRESH_CHECKPOINT_FILE);
    if let Ok(text) = std::fs::read_to_string(&path)
        && let Ok(scope) = serde_json::from_str::<TeamScope>(&text)
    {
        return Some(scope);
    }
    read_scope_record(root, key)
}

fn write_checkpoint(root: &Path, scope: &TeamScope) -> std::io::Result<()> {
    let dir = ts::scope_dir(root, &scope.key());
    ts::create_private_dir(&dir)?;
    let path = dir.join(REFRESH_CHECKPOINT_FILE);
    let json = serde_json::to_string_pretty(scope).map_err(std::io::Error::other)?;
    ts::write_private(&path, &json)
}

impl TeamScopes {
    /// The scopes of the teams of `instance`, recorded under `root`; `config` builds the
    /// server's configuration (read fresh each time); `jobs` is the root's jobs (to restart).
    pub fn new(
        session: Session,
        instance: Arc<dyn InstanceConnector>,
        config: Arc<dyn Fn() -> Option<Config> + Send + Sync>,
        root: PathBuf,
        jobs: Option<JobsContext>,
    ) -> TeamScopes {
        TeamScopes {
            session,
            instance,
            config,
            root,
            jobs,
        }
    }

    /// The keys of the scopes recorded under the root.
    fn recorded_keys(&self) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(self.root.join(SCOPES_DIR)) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter(|e| {
                e.path().join(ts::SCOPE_FILE).is_file()
                    || e.path().join(REFRESH_CHECKPOINT_FILE).is_file()
            })
            .filter_map(|e| e.file_name().into_string().ok())
            .collect()
    }

    /// Bring the records in line with the instance's teams (see the module documentation).
    pub async fn refresh(&self) -> Result<Refreshed, String> {
        let teams = self
            .instance
            .get_teams()
            .await
            .map_err(|e| format!("The teams could not be read: {e}"))?;
        crate::executor::registry::Registry::new(&self.root).reconcile(&teams)?;
        let config = (self.config)().ok_or("The configuration could not be read.")?;
        config.refresh_connectors();
        let connectors = config
            .get(&["meerschaum", "connectors"])
            .map(|v| v.to_map())
            .unwrap_or_default();
        let mut out = Refreshed::default();
        let mut current: BTreeMap<String, TeamScope> = BTreeMap::new();
        let mut revoked_teams: BTreeSet<String> = BTreeSet::new();
        let mut pending_checkpoints: Vec<TeamScope> = Vec::new();
        for team in teams.iter().filter(|t| !t.is_everyone()) {
            let scope = if team.is_isolated() {
                TeamScope::of(team, &connectors)
            } else {
                TeamScope::opened(team)
            };
            let key = scope.key();
            let previous = read_checkpoint(&self.root, &key);
            if !team.is_isolated() && previous.is_none() {
                continue;
            }
            if team.is_isolated() {
                out.isolated.push(key.clone());
            }
            if read_scope_record(&self.root, &key).as_ref() != Some(&scope) {
                write_scope_record(&self.root, &scope).map_err(|e| e.to_string())?;
            }
            if let Some(previous) = &previous
                && !previous.open
                && team.is_isolated()
                && previous.revokes(&scope)
            {
                out.revoked.push(key.clone());
                revoked_teams.extend([previous.team.clone(), scope.team.clone()]);
            }
            if previous.as_ref() != Some(&scope) {
                pending_checkpoints.push(scope.clone());
            }
            current.insert(key, scope);
        }
        for key in self.recorded_keys() {
            if current.contains_key(&key) {
                continue;
            }
            let Some(previous) = read_checkpoint(&self.root, &key) else {
                continue;
            };
            if previous.deleted {
                continue;
            }
            let deleted = TeamScope::deleted(&previous.team, previous.team_id.as_deref());
            write_scope_record(&self.root, &deleted).map_err(|e| e.to_string())?;
            pending_checkpoints.push(deleted);
            if !previous.open {
                out.revoked.push(key.clone());
                revoked_teams.insert(previous.team);
            }
        }
        // Team pools whose configuration is no longer the team's.
        let expected: BTreeMap<String, String> = current
            .iter()
            .filter(|(_, scope)| !scope.open)
            .map(|(key, scope)| {
                (
                    key.clone(),
                    ts::fingerprint(scope, &ts::team_config(&config, scope)),
                )
            })
            .collect();
        out.retired = self
            .session
            .retire_teams(|key, fingerprint| expected.get(key).is_some_and(|f| f == fingerprint));
        for team in &revoked_teams {
            meerschaum_server::webterm::team::revoke_team_terminals(team);
        }
        if !out.revoked.is_empty() {
            out.restarted = self.restart_jobs(&out.revoked).await;
        }
        for scope in &pending_checkpoints {
            write_checkpoint(&self.root, scope).map_err(|e| e.to_string())?;
        }
        Ok(out)
    }

    /// Restart the running jobs of the scopes `keys`.
    async fn restart_jobs(&self, keys: &[String]) -> Vec<String> {
        let Some(jobs) = self.jobs.clone() else {
            return Vec::new();
        };
        let keys: BTreeSet<String> = keys.iter().cloned().collect();
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let mut restarted = Vec::new();
            for name in meerschaum_jobs::daemon::get_daemon_ids(&jobs.paths) {
                let Ok(mut job) = meerschaum_jobs::job::Job::open(&name, &jobs) else {
                    continue;
                };
                if job.status() != meerschaum_jobs::daemon::Status::Running {
                    continue;
                }
                let props = job.daemon().properties();
                let key = props
                    .get(meerschaum_jobs::config_files::TEAM_SCOPE_PROPERTY)
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .or_else(|| {
                        meerschaum_jobs::config_files::job_team_scope(&root, &props).map(|(k, _)| k)
                    });
                if key.is_some_and(|k| keys.contains(&k)) && job.restart(None).success {
                    restarted.push(name);
                }
            }
            restarted
        })
        .await
        .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_connector_sql::SqlConnector;
    use meerschaum_connector_sql::uri::ConnectionSpec;
    use meerschaum_core::access::Team;
    use meerschaum_core::config::ConfigOptions;
    use meerschaum_core::{Map, Value};

    #[test]
    fn refresh_detects_revocation_after_concurrent_scope_record_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        let plugins = dir.path().join("plugins");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&plugins).unwrap();
        let db = dir.path().join("instance.sqlite");
        let spec =
            ConnectionSpec::from_uri(&format!("sqlite:///{}", db.display()), Some("main"), None)
                .unwrap();
        let session = Session::new();
        session.block_on(async {
            let instance: Arc<dyn InstanceConnector> =
                Arc::new(SqlConnector::connect("main", spec).await.unwrap());
            let mut lab = Team::new("Lab");
            lab.attributes.insert("isolated".into(), Value::Bool(true));
            lab.set_names("plugins", &["gauge".to_string()]);
            assert!(instance.register_team(&mut lab).await.success);

            let root_for_cfg = root.clone();
            let plugins_for_cfg = plugins.clone();
            let scopes = TeamScopes::new(
                session.clone(),
                instance.clone(),
                Arc::new(move || {
                    Config::new(ConfigOptions::with_env(vec![
                        ("MRSM_ROOT_DIR".into(), root_for_cfg.display().to_string()),
                        (
                            "MRSM_PLUGINS_DIR".into(),
                            plugins_for_cfg.display().to_string(),
                        ),
                    ]))
                    .ok()
                }),
                root.clone(),
                None,
            );

            let initial = scopes.refresh().await.unwrap();
            assert_eq!(initial.isolated.len(), 1);
            assert!(initial.revoked.is_empty());
            let key = initial.isolated[0].clone();

            // Revoke `gauge` in the instance, then simulate a concurrent `Session::for_team`
            // overwriting `scope.json` with the narrowed scope before `TeamScopes::refresh` runs.
            let mut updated = instance.get_team("Lab").await.unwrap().unwrap();
            updated.set_names("plugins", &[]);
            assert!(instance.edit_team(&updated).await.success);
            let narrowed = TeamScope::of(&updated, &Map::new());
            write_scope_record(&root, &narrowed).unwrap();
            assert_eq!(read_scope_record(&root, &key).as_ref(), Some(&narrowed));

            let refreshed = scopes.refresh().await.unwrap();
            assert_eq!(
                refreshed.revoked,
                vec![key],
                "refresh must still detect revocation after scope.json was updated concurrently"
            );
        });
    }
}
