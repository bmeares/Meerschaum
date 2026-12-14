//! A session's team binding: the team's worker pools, the session a team member's command
//! runs in, and the guard on what the team's plugin code may change.

use meerschaum_worker::{PoolConfig, PoolScope, TeamPools};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::builtin::ActionError;
use meerschaum_core::access::Principal;
use meerschaum_core::config::Config;
use meerschaum_core::value::{Value, apply_patch_maps};

use super::instances::{
    ConfiguredSqlProvider, connector_attributes, full_keys, split_keys, sql_spec,
};
use super::*;

/// Separator between a team's scope key and the digest of the acting principal in session/pool
/// caches so distinct members (or roles/grants) never share a callback guard.
const PRINCIPAL_KEY_SEP: &str = "\0principal:";

fn session_key(scope_key: &str, member: Option<&Principal>) -> String {
    let Some(member) = member else {
        return scope_key.to_string();
    };
    let bytes = serde_json::to_vec(member).unwrap_or_default();
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    format!("{scope_key}{PRINCIPAL_KEY_SEP}{hex}")
}

fn scope_key_of(session_key: &str) -> &str {
    session_key
        .split_once(PRINCIPAL_KEY_SEP)
        .map_or(session_key, |(scope_key, _)| scope_key)
}

impl Session {
    /// The team this session runs for (`None`: the server's own session).
    pub fn team(&self) -> Option<&Arc<TeamBinding>> {
        self.team.as_ref()
    }

    /// The isolated teams' pools of this process, created with the limit of `config`
    /// (`system.engine.python_team_workers`) on first use.
    pub fn team_pools(&self, config: &Config) -> TeamPools {
        self.teams
            .pools
            .get_or_init(|| TeamPools::new(meerschaum_worker::pool::team_workers_limit(config)))
            .clone()
    }

    /// The session of an isolated team: its own connectors and worker pool, built from the
    /// team's configuration only ([`meerschaum_core::team_scope::team_config`] of the server's
    /// `config`). Python code the session runs starts in workers that never receive the
    /// server's configuration (`MRSM_CONFIG`, `MRSM_PATCH`, connector variables, config files)
    /// nor any other server variable outside an allowlist
    /// ([`meerschaum_core::team_scope::team_env`]), and whose callbacks may only touch the team's instances (and, with `member`, pipes that
    /// member may change). Reused while the team's configuration is unchanged; a change (a
    /// connector granted or revoked, a rename, a deletion, a rotated password) retires the
    /// team's workers and builds a new session. Returns the session and how it was found.
    pub fn for_team(
        &self,
        scope: &meerschaum_core::team_scope::TeamScope,
        member: Option<meerschaum_core::access::Principal>,
        config: &Config,
    ) -> Result<(Session, TeamLookup), ActionError> {
        scope
            .check_host_execution(config)
            .map_err(|message| ActionError::new("RuntimeError", message))?;
        use meerschaum_core::team_scope as ts;
        let io = |e: std::io::Error| ActionError::new("OSError", e.to_string());
        // A connector another process registered (a team's database) since the last read.
        config.refresh_connectors();
        let team_map = ts::team_config(config, scope);
        let fingerprint = ts::fingerprint(scope, &team_map);
        let scope_key = scope.key();
        let cache_key = session_key(&scope_key, member.as_ref());
        {
            let sessions = self
                .teams
                .sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((current, session)) = sessions.get(&cache_key)
                && *current == fingerprint
            {
                return Ok((session.clone(), TeamLookup::Warm));
            }
        }
        let paths = config.paths();
        let files = ts::write_scope_files(&ts::scope_dir(&paths.root_dir, &scope_key), &team_map)
            .map_err(io)?;
        ts::write_scope_record(&paths.root_dir, scope).map_err(io)?;
        let mut base: Vec<(String, String)> = meerschaum_core::process_env::vars()
            .into_iter()
            .filter(|(k, _)| k != "MRSM_ROOT_DIR" && k != "MRSM_PLUGINS_DIR")
            .collect();
        base.push((
            "MRSM_ROOT_DIR".into(),
            paths.root_dir.to_string_lossy().into_owned(),
        ));
        if !paths.plugins_dirs.is_empty() {
            let dirs: Vec<String> = paths
                .plugins_dirs
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect();
            base.push((
                "MRSM_PLUGINS_DIR".into(),
                serde_json::to_string(&dirs).unwrap_or_default(),
            ));
        }
        // An allowlist (`meerschaum_core::team_scope::team_env`): nothing else of the server's
        // environment (cloud credentials, tokens) reaches the team's workers.
        let passthrough = ts::Passthrough::from_config(config);
        passthrough.warn_refused();
        let mut team_env = ts::team_env(&base, &[], &files, scope, &fingerprint, &passthrough);
        // The team's filesystem sandbox: each worker restricts itself to these rules before
        // it imports anything of the team's (`system.engine.python_team_sandbox`). In `require`
        // mode on a system without Landlock, nothing of the team's starts.
        let sandbox = ts::sandbox::prepare(
            config,
            scope,
            &files,
            None,
            &files.dir.join(ts::sandbox::SPEC_FILE),
        )
        .map_err(|e| ActionError::new("RuntimeError", e.to_string()))?;
        if let Some(prepared) = &sandbox {
            ts::sandbox::apply_env(&mut team_env, prepared);
        }
        let team_config = Arc::new(
            Config::new(meerschaum_core::config::ConfigOptions::with_env(
                team_env.clone(),
            ))
            .map_err(|e| ActionError::new("ConfigError", e.to_string()))?,
        );
        let configured: std::collections::BTreeSet<String> = config
            .get(&["meerschaum", "connectors"])
            .map(|v| v.to_map())
            .unwrap_or_default()
            .iter()
            .flat_map(|(typ, labels)| {
                labels
                    .to_map()
                    .into_iter()
                    .filter(|(label, attrs)| label != "default" && !attrs.is_null())
                    .map(|(label, _)| format!("{typ}:{label}"))
                    .collect::<Vec<_>>()
            })
            .collect();

        let mut child = Session {
            rt: Arc::new(super::SessionRuntime::Shared(self.handle())),
            instances: Arc::new(Mutex::new(HashMap::new())),
            registered: Arc::new(Mutex::new(HashSet::new())),
            registered_only: Arc::new(AtomicBool::new(false)),
            python_worker: self.python_worker.clone(),
            pool: Arc::new(Mutex::new(None)),
            worker_environment: Arc::new(Mutex::new(None)),
            worker_python: self.worker_python.clone(),
            hook_results: Arc::new(Mutex::new(Vec::new())),
            // Each isolated team keeps its own manifest state so the team's workers never read
            // or overwrite the server's plugin manifest (nor learn of ungranted plugins' hooks).
            manifests: Arc::new(Mutex::new(ManifestState::default())),
            source_compiler: self.source_compiler.clone(),
            teams: self.teams.clone(),
            team: None,
        };
        let guard: Option<Arc<dyn meerschaum_worker::callback::CallbackGuard>> =
            member.map(|member| {
                Arc::new(TeamPipeGuard {
                    instances: child.instances.clone(),
                    registered_only: child.registered_only.clone(),
                    config: team_config.clone(),
                    member,
                }) as Arc<dyn meerschaum_worker::callback::CallbackGuard>
            });
        let pool_scope = PoolScope {
            scope: Arc::new(scope.clone()),
            configured: Arc::new(configured),
            guard,
        };
        let worker_python = self
            .worker_python
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let (pool, lookup) = self
            .team_pools(config)
            .get(&cache_key, &fingerprint, |live| {
                let mut settings = PoolConfig::for_team(&team_config, pool_scope, live);
                // Workers start from an empty environment: the team's allowlisted one only.
                settings.worker.env_clear = true;
                settings.worker.env = team_env.clone();
                // Each worker proves it loaded this configuration before it runs the team's code.
                settings.worker.team = Some(meerschaum_worker::worker::TeamExpectation {
                    team: scope.team.clone(),
                    fingerprint: fingerprint.clone(),
                    connectors: scope.connectors.clone(),
                    sandbox: sandbox.as_ref().map(|p| p.mode),
                });
                // A sandboxed worker works in the team's temporary directory (the server's working
                // directory is outside its rules).
                if let Some(prepared) = &sandbox {
                    settings.worker.current_dir = Some(prepared.tmp_dir.clone());
                }
                if !std::env::var("MRSM_PYTHON").is_ok_and(|v| !v.trim().is_empty())
                    && let Some(python) = &worker_python
                {
                    settings.worker.python = python.into();
                }
                settings
            });
        *child.pool.lock().unwrap_or_else(|e| e.into_inner()) = Some(pool);
        // The keys of the team's configuration, loaded once: an action run for the team reads
        // them from memory.
        for key in team_map.keys() {
            let _ = team_config.get(&[key.as_str()]);
        }
        let mut snapshot = team_config.snapshot();
        // The values are substituted already; the originals would only slow every lookup (the
        // team's configuration is never written back).
        snapshot.shift_remove("_symlinks");
        // The engine's settings (v5-only defaults, absent from a written `system` file) in the
        // snapshot: each lookup of one finds it instead of re-substituting every default.
        if let Some(Value::Map(engine)) = team_config
            .defaults()
            .get("system")
            .and_then(|s| s.as_map())
            .and_then(|s| s.get("engine"))
            .cloned()
            && let Some(Value::Map(system)) = snapshot.get_mut("system")
        {
            let merged = match system.get("engine") {
                Some(Value::Map(own)) => apply_patch_maps(&engine, own),
                _ => engine,
            };
            system.insert("engine".into(), Value::Map(merged));
        }
        child.team = Some(Arc::new(TeamBinding {
            scope: scope.clone(),
            config: team_config,
            fingerprint: fingerprint.clone(),
            files,
            env: team_env,
            snapshot,
        }));
        let lookup = match lookup {
            TeamLookup::Warm => TeamLookup::Replaced,
            other => other,
        };
        self.teams
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(cache_key, (fingerprint, child.clone()));
        Ok((child, lookup))
    }

    /// Retire the sessions (and workers) of the teams `keep` refuses (a deleted team's, or
    /// one whose configuration changed). Returns the retired teams' deduplicated scope keys.
    pub fn retire_teams(&self, keep: impl Fn(&str, &str) -> bool) -> Vec<String> {
        let mut retired = Vec::new();
        let mut seen = HashSet::new();
        let pools = self.teams.pools.get().cloned();
        let mut sessions = self
            .teams
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        sessions.retain(|key, (fingerprint, _)| {
            let team_key = scope_key_of(key);
            let kept = keep(team_key, fingerprint);
            if !kept {
                if seen.insert(team_key.to_string()) {
                    retired.push(team_key.to_string());
                }
                if let Some(pools) = &pools {
                    pools.retire(key);
                }
            }
            kept
        });
        retired
    }
}

/// What a callback from a team's plugin code may do to a pipe: what a member of the team
/// may change through the API ([`meerschaum_core::access::can_edit`] of the pipe's stored
/// access). Instances not yet opened in the team session are resolved from the team's
/// configuration before allowing mutations, failing closed if the instance or pipe attributes
/// cannot be read.
struct TeamPipeGuard {
    instances: Arc<Mutex<HashMap<String, Instance>>>,
    registered_only: Arc<AtomicBool>,
    member: Principal,
    config: Arc<Config>,
}

impl TeamPipeGuard {
    async fn resolve_instance(&self, keys: &str) -> Result<Instance, String> {
        let (typ, label) = split_keys(keys);
        let full = format!("{typ}:{label}");
        if let Some(alias) =
            meerschaum_connector_api::APIConnector::execution_alias_from_config(&self.config, &full)
                .map_err(|e| format!("Could not resolve instance '{full}': {e}"))?
        {
            return Ok(Instance::Other(Arc::new(alias)));
        }
        if let Some(cached) = self
            .instances
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&full)
            .cloned()
        {
            return Ok(cached);
        }
        if self.registered_only.load(Ordering::SeqCst) {
            return Err(format!(
                "Could not verify access on '{full}': no connector was registered."
            ));
        }
        let built = match typ.as_str() {
            "sql" => {
                let spec = sql_spec(&label, &self.config)
                    .map_err(|e| format!("Could not resolve instance '{full}': {}", e.message))?;
                let settings = meerschaum_connector_sql::instance::InstanceSettings::from_config(
                    spec.flavor,
                    &self.config,
                );
                let conn =
                    meerschaum_connector_sql::SqlConnector::connect_with(&label, spec, settings)
                        .await
                        .map_err(|e| format!("Could not connect to instance '{full}': {e}"))?;
                conn.set_instance_provider(Arc::new(ConfiguredSqlProvider::new(&self.config)));
                Instance::Sql(Arc::new(conn))
            }
            "api" => {
                if connector_attributes(&self.config, "api", &label).is_empty() {
                    return Err(format!("Instance '{full}' is not configured."));
                }
                let conn =
                    meerschaum_connector_api::APIConnector::from_config(&self.config, &label)
                        .map_err(|e| format!("Could not resolve instance '{full}': {e}"))?;
                Instance::Other(Arc::new(conn))
            }
            "valkey" => {
                if connector_attributes(&self.config, "valkey", &label).is_empty() {
                    return Err(format!("Instance '{full}' is not configured."));
                }
                let attrs = meerschaum_connector_valkey::ValkeyConnector::attributes_from_config(
                    &self.config,
                    &label,
                );
                let conn = meerschaum_connector_valkey::ValkeyConnector::connect(&label, attrs)
                    .await
                    .map_err(|e| format!("Could not connect to instance '{full}': {e}"))?;
                Instance::Other(Arc::new(conn))
            }
            _ => {
                return Err(format!(
                    "Could not verify pipe access on unsupported instance '{full}'."
                ));
            }
        };
        let stored = self
            .instances
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(full)
            .or_insert(built)
            .clone();
        Ok(stored)
    }
}

#[meerschaum_connector::async_trait]
impl meerschaum_worker::callback::CallbackGuard for TeamPipeGuard {
    async fn check(&self, request: &meerschaum_worker::CallbackRequest) -> Result<(), String> {
        let Some(pipe) = request.pipe.as_ref() else {
            return Ok(());
        };
        let cached = self
            .instances
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&full_keys(pipe.instance_keys()))
            .cloned();
        let instance = match cached {
            Some(cached) => cached,
            None => self.resolve_instance(pipe.instance_keys()).await?,
        };
        let conn = instance.conn();
        let connectors = self
            .config
            .get(&["meerschaum", "connectors"])
            .map(|value| value.to_map())
            .unwrap_or_default();
        use meerschaum_core::access::{PipeAccess, can_edit, connector_reservation};
        let reservation =
            connector_reservation(&connectors, &conn.connector_keys()).unwrap_or_default();
        let stored = conn
            .get_pipe_attributes(pipe)
            .await
            .map_err(|error| format!("Could not read {pipe}: {error}"))?;
        if stored.is_empty() {
            return Ok(());
        }
        let parsed;
        let parameters = match stored.get("parameters") {
            Some(Value::Map(parameters)) => parameters,
            Some(Value::Str(text)) => {
                let Ok(Value::Map(parameters)) = Value::from_json_str(text) else {
                    return Err(format!(
                        "The registered parameters of {pipe} are unavailable."
                    ));
                };
                parsed = parameters;
                &parsed
            }
            _ => {
                return Err(format!(
                    "The registered parameters of {pipe} are unavailable."
                ));
            }
        };
        if PipeAccess::for_authorization(parameters, &reservation, &self.member)
            .is_some_and(|access| can_edit(&self.member, &access, &reservation))
        {
            Ok(())
        } else {
            Err(format!("You may not change {pipe}."))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_core::Pipe;
    use meerschaum_core::access::{Role, Team, TeamRole};
    use meerschaum_core::config::ConfigOptions;
    use meerschaum_core::team_scope::TeamScope;
    use meerschaum_worker::CallbackRequest;

    fn team_fixture() -> (tempfile::TempDir, tempfile::TempDir, Config, TeamScope) {
        let root = tempfile::tempdir().unwrap();
        let plugins = tempfile::tempdir().unwrap();
        let config_dir = root.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let db = root.path().join("wetlands.db").display().to_string();
        std::fs::write(
            config_dir.join("meerschaum.yaml"),
            format!(
                "connectors:\n  sql:\n    wetlands:\n      flavor: sqlite\n      database: {db}\n      teams: [wetlands]\n"
            ),
        )
        .unwrap();
        std::fs::write(
            config_dir.join("system.yaml"),
            "engine:\n  python_team_sandbox: 'off'\n",
        )
        .unwrap();
        let config = Config::new(ConfigOptions::with_env(vec![
            ("MRSM_ROOT_DIR".into(), root.path().display().to_string()),
            (
                "MRSM_PLUGINS_DIR".into(),
                plugins.path().display().to_string(),
            ),
        ]))
        .unwrap();
        let connectors = config.get(&["meerschaum", "connectors"]).unwrap().to_map();
        let mut team = Team::new("wetlands");
        team.id = Some("id-wetlands".into());
        team.attributes.insert("isolated".into(), Value::Bool(true));
        let scope = TeamScope::of(&team, &connectors);
        (root, plugins, config, scope)
    }

    fn principal(username: &str, role: TeamRole) -> Principal {
        Principal::new(
            username,
            false,
            Role::Editor.permissions(),
            vec![("wetlands".into(), role)],
        )
    }

    fn callback_request(pipe: Pipe) -> CallbackRequest {
        CallbackRequest {
            op: "sync".into(),
            call_id: 1,
            pipe: Some(pipe),
            chunk: None,
            kwargs: meerschaum_core::Map::new(),
        }
    }

    #[test]
    fn distinct_principals_never_share_team_session_or_callback_guard() {
        let (_root, _plugins, config, scope) = team_fixture();
        let session = Session::new();

        // Register a manager-owned private pipe directly on the SQLite database.
        let mut private_pipe = Pipe::builder("plugin:demo", "secret")
            .instance("sql:wetlands")
            .build()
            .unwrap();
        private_pipe.set_parameters(meerschaum_core::Map::from_iter([(
            "access".into(),
            Value::Map(meerschaum_core::Map::from_iter([
                ("owner".into(), Value::Str("alice".into())),
                ("visibility".into(), Value::Str("private".into())),
                ("team".into(), Value::Str("wetlands".into())),
            ])),
        )]));
        let conn = session.instance("sql:wetlands", &config).unwrap().conn();
        let registered = session.block_on(conn.register_pipe(&private_pipe));
        assert!(registered.success, "{}", registered.message);

        let manager = principal("alice", TeamRole::Manager);
        let member = principal("bob", TeamRole::Member);

        // Manager first, then regular member: each gets its own session and pool guard.
        let (mgr_session, mgr_lookup) = session
            .for_team(&scope, Some(manager.clone()), &config)
            .unwrap();
        assert_eq!(mgr_lookup, TeamLookup::Created);
        let (mem_session, mem_lookup) = session
            .for_team(&scope, Some(member.clone()), &config)
            .unwrap();
        assert_eq!(mem_lookup, TeamLookup::Created);

        // Same principal reuses its own warm session.
        let (_, mem_warm) = session
            .for_team(&scope, Some(member.clone()), &config)
            .unwrap();
        assert_eq!(mem_warm, TeamLookup::Warm);

        // Unscoped (`member = None`) also stays separate from scoped member sessions.
        let (none_session, none_lookup) = session.for_team(&scope, None, &config).unwrap();
        assert_eq!(none_lookup, TeamLookup::Created);

        let mgr_cfg = mgr_session.team().unwrap().new_config().unwrap();
        let mem_cfg = mem_session.team().unwrap().new_config().unwrap();
        let none_cfg = none_session.team().unwrap().new_config().unwrap();

        let mgr_guard = mgr_session
            .pool(&mgr_cfg)
            .config()
            .scope
            .as_ref()
            .unwrap()
            .guard
            .clone()
            .expect("manager callback guard");
        let mem_guard = mem_session
            .pool(&mem_cfg)
            .config()
            .scope
            .as_ref()
            .unwrap()
            .guard
            .clone()
            .expect("member callback guard");
        assert!(
            none_session
                .pool(&none_cfg)
                .config()
                .scope
                .as_ref()
                .unwrap()
                .guard
                .is_none()
        );

        // Neither team session has opened `sql:wetlands` in `child.instances` yet: the guard
        // must still resolve it and enforce stored pipe access rather than returning Ok(()).
        assert!(mgr_session.cached_instance("sql:wetlands").is_none());
        assert!(mem_session.cached_instance("sql:wetlands").is_none());

        let probe_pipe = Pipe::builder("plugin:demo", "secret")
            .instance("sql:wetlands")
            .build()
            .unwrap();
        let req = callback_request(probe_pipe);

        assert!(
            session.block_on(mgr_guard.check(&req)).is_ok(),
            "manager owning the private pipe should be allowed"
        );
        let denied = session.block_on(mem_guard.check(&req));
        assert!(
            denied.is_err(),
            "regular member must not inherit manager's guard or bypass uncached instance check"
        );

        // An unresolvable instance must fail closed rather than returning Ok(()).
        let unresolvable = callback_request(
            Pipe::builder("plugin:demo", "secret")
                .instance("sql:not_configured")
                .build()
                .unwrap(),
        );
        assert!(session.block_on(mem_guard.check(&unresolvable)).is_err());

        // Reverse order (member first, then manager) on a fresh session also isolates guards.
        let reverse_session = Session::new();
        let (rev_mem, _) = reverse_session
            .for_team(&scope, Some(member), &config)
            .unwrap();
        let (rev_mgr, rev_mgr_lookup) = reverse_session
            .for_team(&scope, Some(manager), &config)
            .unwrap();
        assert_eq!(rev_mgr_lookup, TeamLookup::Created);
        let rev_mem_guard = rev_mem
            .pool(&rev_mem.team().unwrap().new_config().unwrap())
            .config()
            .scope
            .as_ref()
            .unwrap()
            .guard
            .clone()
            .unwrap();
        let rev_mgr_guard = rev_mgr
            .pool(&rev_mgr.team().unwrap().new_config().unwrap())
            .config()
            .scope
            .as_ref()
            .unwrap()
            .guard
            .clone()
            .unwrap();
        assert!(reverse_session.block_on(rev_mem_guard.check(&req)).is_err());
        assert!(reverse_session.block_on(rev_mgr_guard.check(&req)).is_ok());

        // Retiring the team retires all per-principal sessions and pools, returning the team key once.
        let retired = session.retire_teams(|key, _| key != scope.key());
        assert_eq!(retired, vec![scope.key()]);
        assert!(session.team_pools(&config).keys().is_empty());

        session.shutdown();
        reverse_session.shutdown();
    }
}
