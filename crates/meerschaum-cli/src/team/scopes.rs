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

#[cfg(test)]
type RestartHook = Arc<dyn Fn(&[String]) -> (Vec<String>, BTreeSet<String>) + Send + Sync>;

/// The server's team scopes.
#[derive(Clone)]
pub struct TeamScopes {
    session: Session,
    refresh_lock: Arc<tokio::sync::Mutex<()>>,
    publisher: std::sync::Weak<meerschaum_core::team_secrets::Publisher>,
    instance: Arc<dyn InstanceConnector>,
    config: Arc<dyn Fn() -> Option<Config> + Send + Sync>,
    root: PathBuf,
    jobs: Option<JobsContext>,
    #[cfg(test)]
    restart_hook: Option<RestartHook>,
}

/// Checkpoint file owned exclusively by [`TeamScopes::refresh`] so concurrent
/// [`Session::for_team`] updates to `scope.json` never mask a pending revocation.
const REFRESH_CHECKPOINT_FILE: &str = "refresh_checkpoint.json";

fn checkpoint_path(root: &Path, key: &str) -> PathBuf {
    ts::scope_dir(root, key).join(REFRESH_CHECKPOINT_FILE)
}

fn read_checkpoint(root: &Path, key: &str) -> Option<TeamScope> {
    let path = checkpoint_path(root, key);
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
            refresh_lock: Default::default(),
            publisher: Default::default(),
            instance,
            config,
            root,
            jobs,
            #[cfg(test)]
            restart_hook: None,
        }
    }

    /// Attach credential reconciliation to the active HTTP API publisher's lifetime.
    pub fn with_publisher(
        mut self,
        publisher: Option<&Arc<meerschaum_core::team_secrets::Publisher>>,
    ) -> Self {
        self.publisher = publisher.map(Arc::downgrade).unwrap_or_default();
        self
    }

    async fn reconcile_credentials(
        &self,
        store: &meerschaum_core::team_secrets::Store,
        mut prior: BTreeSet<uuid::Uuid>,
        teams: &[meerschaum_core::access::Team],
        config: &Config,
        connectors: &meerschaum_core::value::Map,
    ) -> std::io::Result<()> {
        use meerschaum_core::team_scope::sandbox::{Mode, cached_probe};
        let local = matches!(self.instance.connector_type(), "sql" | "valkey");
        for team in teams {
            let Some(id) = team
                .id
                .as_deref()
                .and_then(|id| uuid::Uuid::parse_str(id).ok())
                .filter(|id| !id.is_nil())
            else {
                continue;
            };
            prior.remove(&id);
            let eligible = team.is_isolated()
                && team.may_write_plugins()
                && team
                    .execution()
                    .is_ok_and(|settings| !settings.mode.is_remote())
                && TeamScope::of(team, connectors)
                    .check_host_execution(config)
                    .is_ok()
                && Mode::from_config(config) != Mode::Off
                && cached_probe(Mode::RequireSockets, &self.root)
                    .require_sockets_verdict()
                    .is_ok();
            if let Err(error) = store.reconcile_team(id, eligible) {
                tracing::warn!(team = %id, %error, "Could not publish team credentials");
                store.reconcile_team(id, false)?;
            }
        }
        let catalog = self.instance.get_teams_pipe();
        for id in prior {
            // Withdraw on loss of visibility. Destruction requires an explicit zero-row
            // result on the owning store; a filtered API listing never establishes deletion.
            store.reconcile_team(id, false)?;
            if !local || !matches!(self.instance.pipe_exists(&catalog).await, Ok(true)) {
                continue;
            }
            let query = meerschaum_connector::DataQuery {
                params: Some(
                    [(
                        "team_id".into(),
                        meerschaum_core::value::Value::Str(id.to_string()),
                    )]
                    .into_iter()
                    .collect(),
                ),
                ..Default::default()
            };
            if matches!(
                self.instance.get_pipe_rowcount(&catalog, &query).await,
                Ok(Some(0))
            ) {
                store.delete_team(id)?;
            }
        }
        Ok(())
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
        let _refresh = self.refresh_lock.lock().await;
        let publisher = self.publisher.upgrade();
        let result = self.refresh_catalog(publisher.as_deref()).await;
        if result.is_err()
            && let Some(owner) = publisher
            && let Err(error) = owner.suspend()
        {
            tracing::error!(%error, "Could not invalidate team credentials after a failed refresh");
        }
        result
    }

    async fn refresh_catalog(
        &self,
        publisher: Option<&meerschaum_core::team_secrets::Publisher>,
    ) -> Result<Refreshed, String> {
        let secrets = meerschaum_core::team_secrets::Store::for_root(&self.root);
        // Snapshot before reading the catalog so a concurrent registration survives this refresh.
        let saved = publisher.map(|owner| (owner, secrets.recorded_ids()));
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
        if let Some((owner, snapshot)) = saved {
            let result = async {
                let ids = snapshot?;
                owner.resume()?;
                self.reconcile_credentials(&secrets, ids, &teams, &config, &connectors)
                    .await
            }
            .await;
            if let Err(error) = result {
                tracing::error!(%error, "Could not reconcile team credentials");
                if let Err(error) = owner.suspend() {
                    tracing::error!(%error, "Could not withdraw team credentials");
                }
            }
        }
        let mut out = Refreshed::default();
        let mut current: BTreeMap<String, TeamScope> = BTreeMap::new();
        let mut revoked_teams: BTreeSet<String> = BTreeSet::new();
        let mut pending_checkpoints: Vec<(String, TeamScope)> = Vec::new();
        for team in teams.iter().filter(|t| !t.is_everyone()) {
            let scope = if team.is_isolated() {
                TeamScope::of(team, &connectors)
            } else {
                TeamScope::opened(team)
            };
            let key = scope.key();
            let has_checkpoint = checkpoint_path(&self.root, &key).is_file();
            let previous = read_checkpoint(&self.root, &key);
            if !team.is_isolated() && previous.is_none() {
                continue;
            }
            if team.is_isolated() {
                out.isolated.push(key.clone());
            }
            // Before overwriting `scope.json` on the first refresh after upgrade (no checkpoint
            // yet), persist `previous` as the initial checkpoint so a failed job restart/stop
            // still sees the pending revocation on the next refresh instead of reading the
            // already-narrowed `scope.json`.
            if !has_checkpoint
                && let Some(prev) = &previous
                && prev != &scope
            {
                write_checkpoint(&self.root, prev).map_err(|e| e.to_string())?;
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
            if !has_checkpoint || previous.as_ref() != Some(&scope) {
                pending_checkpoints.push((key.clone(), scope.clone()));
            }
            current.insert(key, scope);
        }
        for key in self.recorded_keys() {
            if current.contains_key(&key) {
                continue;
            }
            let has_checkpoint = checkpoint_path(&self.root, &key).is_file();
            let Some(previous) = read_checkpoint(&self.root, &key) else {
                continue;
            };
            if previous.deleted {
                if !has_checkpoint {
                    pending_checkpoints.push((key.clone(), previous));
                }
                continue;
            }
            if !has_checkpoint {
                write_checkpoint(&self.root, &previous).map_err(|e| e.to_string())?;
            }
            let deleted = TeamScope::deleted(&previous.team, previous.team_id.as_deref());
            write_scope_record(&self.root, &deleted).map_err(|e| e.to_string())?;
            pending_checkpoints.push((key.clone(), deleted));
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
        let mut failed_keys = BTreeSet::new();
        if !out.revoked.is_empty() {
            let (restarted, failed) = self.restart_jobs(&out.revoked).await;
            out.restarted = restarted;
            failed_keys = failed;
        }
        for (key, scope) in &pending_checkpoints {
            if failed_keys.contains(key) {
                continue;
            }
            write_checkpoint(&self.root, scope).map_err(|e| e.to_string())?;
        }
        Ok(out)
    }

    /// Restart running jobs (and stop paused ones so they cannot resume with stale grants) for
    /// the scopes `keys`. Returns `(restarted_or_stopped_names, keys_with_failures)`.
    async fn restart_jobs(&self, keys: &[String]) -> (Vec<String>, BTreeSet<String>) {
        #[cfg(test)]
        if let Some(hook) = &self.restart_hook {
            return hook(keys);
        }
        let Some(jobs) = self.jobs.clone() else {
            return (Vec::new(), BTreeSet::new());
        };
        let keys: BTreeSet<String> = keys.iter().cloned().collect();
        let fallback_keys = keys.clone();
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let mut restarted = Vec::new();
            let mut failed_keys = BTreeSet::new();
            for name in meerschaum_jobs::daemon::get_daemon_ids(&jobs.paths) {
                let Ok(mut job) = meerschaum_jobs::job::Job::open(&name, &jobs) else {
                    continue;
                };
                let status = job.status();
                if !matches!(
                    status,
                    meerschaum_jobs::daemon::Status::Running
                        | meerschaum_jobs::daemon::Status::Paused
                ) {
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
                let Some(key) = key.filter(|k| keys.contains(k)) else {
                    continue;
                };
                let outcome = if status == meerschaum_jobs::daemon::Status::Paused {
                    job.stop(None)
                } else {
                    job.restart(None)
                };
                if outcome.success {
                    restarted.push(name);
                } else {
                    tracing::warn!(
                        "Could not restart/stop job '{name}' for revoked team scope '{key}': {}",
                        outcome.message
                    );
                    failed_keys.insert(key);
                }
            }
            (restarted, failed_keys)
        })
        .await
        .unwrap_or_else(|_| (Vec::new(), fallback_keys))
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

    #[test]
    fn refresh_seeds_missing_checkpoint_when_scope_record_already_exists() {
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

            // Simulate an upgraded root that already has `scope.json` matching the instance
            // team, with no `refresh_checkpoint.json` yet.
            let loaded = instance.get_team("Lab").await.unwrap().unwrap();
            let initial_scope = TeamScope::of(&loaded, &Map::new());
            let key = initial_scope.key();
            write_scope_record(&root, &initial_scope).unwrap();
            assert!(!checkpoint_path(&root, &key).is_file());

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

            // First refresh sees scope == scope.json and must still initialize the checkpoint.
            let first = scopes.refresh().await.unwrap();
            assert!(first.revoked.is_empty());
            assert!(
                checkpoint_path(&root, &key).is_file(),
                "refresh must seed refresh_checkpoint.json even when scope.json already matches"
            );

            // Now revoke `gauge` and overwrite `scope.json` concurrently; refresh must detect it.
            let mut updated = instance.get_team("Lab").await.unwrap().unwrap();
            updated.set_names("plugins", &[]);
            assert!(instance.edit_team(&updated).await.success);
            let narrowed = TeamScope::of(&updated, &Map::new());
            write_scope_record(&root, &narrowed).unwrap();

            let second = scopes.refresh().await.unwrap();
            assert_eq!(second.revoked, vec![key]);
        });
    }

    #[test]
    fn first_refresh_after_upgrade_persists_prior_checkpoint_before_scope_overwrite() {
        // When upgrading with a pre-existing `scope.json` and no `refresh_checkpoint.json`,
        // deleting a team whose revocation fails to advance must leave `refresh_checkpoint.json`
        // holding the prior scope rather than losing the revocation behind the new `scope.json`.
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
            let loaded = instance.get_team("Lab").await.unwrap().unwrap();
            let old_scope = TeamScope::of(&loaded, &Map::new());
            let key = old_scope.key();
            write_scope_record(&root, &old_scope).unwrap();
            assert!(!checkpoint_path(&root, &key).is_file());

            // Revoke before the very first refresh runs.
            let mut updated = instance.get_team("Lab").await.unwrap().unwrap();
            updated.set_names("plugins", &[]);
            assert!(instance.edit_team(&updated).await.success);
            let narrowed_scope = TeamScope::of(&updated, &Map::new());

            let fail_next = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let fail_flag = fail_next.clone();
            let root_for_cfg = root.clone();
            let plugins_for_cfg = plugins.clone();
            let mut scopes = TeamScopes::new(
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
            scopes.restart_hook = Some(Arc::new(move |revoked_keys: &[String]| {
                if fail_flag.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    (Vec::new(), revoked_keys.iter().cloned().collect())
                } else {
                    (vec!["job-1".into()], BTreeSet::new())
                }
            }));

            // Refresh 1: restart fails -> scope.json is narrowed, checkpoint stays pinned at old_scope.
            let first = scopes.refresh().await.unwrap();
            assert_eq!(first.revoked, vec![key.clone()]);
            assert!(first.restarted.is_empty());
            assert_eq!(
                read_scope_record(&root, &key).as_ref(),
                Some(&narrowed_scope)
            );
            assert_eq!(read_checkpoint(&root, &key).as_ref(), Some(&old_scope));

            // Refresh 2: restart succeeds -> detects revocation again and advances checkpoint.
            let second = scopes.refresh().await.unwrap();
            assert_eq!(second.revoked, vec![key.clone()]);
            assert_eq!(second.restarted, vec!["job-1"]);
            assert_eq!(read_checkpoint(&root, &key).as_ref(), Some(&narrowed_scope));

            // Same sequence for an upgraded deleted team (pre-existing scope.json, no checkpoint).
            std::fs::remove_file(checkpoint_path(&root, &key)).unwrap();
            write_scope_record(&root, &old_scope).unwrap();
            assert!(instance.delete_team("Lab").await.success);
            fail_next.store(true, std::sync::atomic::Ordering::SeqCst);

            let del1 = scopes.refresh().await.unwrap();
            assert_eq!(del1.revoked, vec![key.clone()]);
            assert!(read_scope_record(&root, &key).is_some_and(|s| s.deleted));
            assert_eq!(read_checkpoint(&root, &key).as_ref(), Some(&old_scope));

            let del2 = scopes.refresh().await.unwrap();
            assert_eq!(del2.revoked, vec![key.clone()]);
            assert_eq!(del2.restarted, vec!["job-1"]);
            assert!(read_checkpoint(&root, &key).is_some_and(|s| s.deleted));
        });
    }
}
