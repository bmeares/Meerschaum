//! Live remote and host job maintenance must not suspend a starting job inside its startup
//! grace window or a job with an in-flight native metadata inference, must keep renewing
//! long-running writes that infer columns, and must still suspend dead supervisors and external
//! edits.

use super::*;
use crate::executor::contexts::{Contexts, native_model_host};
use crate::executor::registry::Registry;
use axum::extract::Path as AxumPath;
use axum::response::IntoResponse;
use indexmap::IndexMap;
use meerschaum_connector::mutation::{MetadataInference, MutationCheck};
use meerschaum_connector::{ConnectorResult, InstanceConnector, SyncOptions};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_connector_sql::instance::sync::snapshot::Frames;
use meerschaum_core::access::{Principal, Role, Team, TeamGrants, TeamRole};
use meerschaum_core::config::ConfigOptions;
use meerschaum_core::users::User;
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_jobs::JobsContext;
use meerschaum_kernel::Frame;
use meerschaum_kernel::value::Value as KValue;
use meerschaum_server::AppState;
use meerschaum_server::ServerConfig;
use meerschaum_server::access::Access;
use meerschaum_server::backends::JobsBackend;
use meerschaum_server::executor::environment::Profile;
use meerschaum_server::executor::gateway::{
    CONFIGURATION_PATH, CONTEXTS_PATH, Configuration, HEALTH_PATH,
};
use meerschaum_server::executor::pipe_operation::{
    GraphOperation, NodeWindow, PipeOperation, Snapshot, SnapshotMember, StoredIntent, StoredPipe,
    WindowAxis, WindowCoverage, WindowRange,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

fn map(value: serde_json::Value) -> Map {
    Value::from_json_str(&value.to_string()).unwrap().to_map()
}

struct ControlledExecutor {
    port: u16,
    revoked: Arc<AtomicUsize>,
    hold_config: Arc<AtomicBool>,
    config_entered: Arc<Notify>,
    config_release: Arc<Notify>,
    job_reply: Arc<Mutex<serde_json::Value>>,
    started_at: Arc<AtomicI64>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for ControlledExecutor {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl ControlledExecutor {
    async fn start(team_id: Uuid, generation: Uuid) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let sha = Arc::new(Mutex::new(String::new()));
        let revoked = Arc::new(AtomicUsize::new(0));
        let hold_config = Arc::new(AtomicBool::new(false));
        let config_entered = Arc::new(Notify::new());
        let config_release = Arc::new(Notify::new());
        let job_reply = Arc::new(Mutex::new(json!({"status": "running"})));
        let started_at = Arc::new(AtomicI64::new(0));

        let put_sha = sha.clone();
        let put_hold = hold_config.clone();
        let put_entered = config_entered.clone();
        let put_release = config_release.clone();
        let health_sha = sha.clone();
        let delete_revoked = revoked.clone();
        let get_reply = job_reply.clone();

        let router = axum::Router::new()
            .route(
                CONFIGURATION_PATH,
                axum::routing::put(move |body: String| {
                    let sha = put_sha.clone();
                    let hold = put_hold.clone();
                    let entered = put_entered.clone();
                    let release = put_release.clone();
                    async move {
                        let config: Configuration = serde_json::from_str(&body).unwrap();
                        *sha.lock().unwrap() = config.fingerprint().unwrap();
                        if hold.swap(false, Ordering::SeqCst) {
                            entered.notify_one();
                            release.notified().await;
                        }
                        (axum::http::StatusCode::OK, "{}").into_response()
                    }
                }),
            )
            .route(
                HEALTH_PATH,
                axum::routing::get(move || {
                    let sha = health_sha.clone();
                    async move {
                        let digest = sha.lock().unwrap().clone();
                        let body = json!({
                            "ready": true,
                            "version": env!("CARGO_PKG_VERSION"),
                            "protocol": meerschaum_server::executor::control::PROTOCOL,
                            "team_id": team_id.to_string(),
                            "generation": generation.to_string(),
                            "configuration_sha256": digest,
                        })
                        .to_string();
                        (axum::http::StatusCode::OK, body).into_response()
                    }
                }),
            )
            .route(
                &format!("{CONTEXTS_PATH}{{id}}"),
                axum::routing::put(|| async { (axum::http::StatusCode::OK, "{}").into_response() })
                    .delete(move |AxumPath(_id): AxumPath<String>| {
                        let revoked = delete_revoked.clone();
                        async move {
                            revoked.fetch_add(1, Ordering::SeqCst);
                            (axum::http::StatusCode::OK, r#"{"success":true}"#).into_response()
                        }
                    }),
            )
            .route(
                "/jobs/{name}",
                axum::routing::get(move |AxumPath(_name): AxumPath<String>| {
                    let reply = get_reply.clone();
                    async move {
                        let body = reply.lock().unwrap().to_string();
                        (axum::http::StatusCode::OK, body).into_response()
                    }
                }),
            );

        // A slow start: the executor confirms it after more than a second.
        let confirmed = started_at.clone();
        let router = router.route(
            "/jobs/{name}/{operation}",
            axum::routing::any(
                move |AxumPath((_, operation)): AxumPath<(String, String)>| {
                    let confirmed = confirmed.clone();
                    async move {
                        if operation == "exists" {
                            return "true";
                        }
                        if operation == "start" {
                            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
                            confirmed.store(chrono::Utc::now().timestamp(), Ordering::SeqCst);
                        }
                        r#"[true, "Success"]"#
                    }
                },
            ),
        );

        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            port,
            revoked,
            hold_config,
            config_entered,
            config_release,
            job_reply,
            started_at,
            server,
        }
    }
}

struct TestActions;

#[async_trait::async_trait]
impl meerschaum_server::backends::ActionsBackend for TestActions {
    fn api_execution(&self) -> meerschaum_server::backends::ApiExecution {
        meerschaum_server::backends::ApiExecution::Tracked { terminals: false }
    }

    fn list(&self) -> Vec<String> {
        crate::actions::CORE_ACTIONS
            .iter()
            .map(|action| action.name.to_string())
            .collect()
    }

    async fn execute(&self, _: &str, _: Map) -> SuccessTuple {
        SuccessTuple::success()
    }
}

struct Fixture {
    _root: tempfile::TempDir,
    root_path: std::path::PathBuf,
    controller: Arc<Controller>,
    state: AppState,
    instance: Arc<SqlConnector>,
    team: Team,
    team_id: Uuid,
    caller: Access,
    executor: ControlledExecutor,
}

impl Fixture {
    async fn new(placement: JobPlacement) -> Self {
        native_model_host().unwrap();
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_path_buf();
        std::fs::create_dir_all(root_path.join("plugins")).unwrap();
        let instance = Arc::new(
            SqlConnector::from_uri(
                "main",
                &format!("sqlite:///{}", root_path.join("main.db").display()),
            )
            .await
            .unwrap(),
        );
        let mut user = User::new("alice", Some("synthetic-maintain-pass"));
        user.user_type = Some("regular".into());
        user.attributes = Some(map(json!({
            "role": "operator",
            "primary_team": "ApiFixture"
        })));
        assert!(instance.register_user(&mut user).await.success);
        user.user_id = instance.get_user_id(&user).await.unwrap();

        let mut team = Team::new("ApiFixture");
        team.add_member("alice", TeamRole::Member);
        team.attributes = if placement == JobPlacement::Remote {
            map(json!({
                "isolated": true,
                "plugins_write": false,
                "instance": "sql:main",
                "connectors": ["sql:main"],
                "plugins": [],
                "execution": {"mode": "api", "connector": "api:team_exec"}
            }))
        } else {
            map(json!({
                "isolated": true,
                "plugins_write": false,
                "instance": "sql:main",
                "connectors": ["sql:main"],
                "plugins": [],
                "execution": {"mode": "host"}
            }))
        };
        assert!(instance.register_team(&mut team).await.success);
        let team_id = Uuid::parse_str(team.id.as_deref().unwrap()).unwrap();

        let desired = Registry::new(&root_path)
            .reconcile(std::slice::from_ref(&team))
            .unwrap();
        let generation = desired
            .teams
            .get(&team_id)
            .map(|r| r.verifier.generation)
            .unwrap_or_else(Uuid::new_v4);
        let executor = ControlledExecutor::start(team_id, generation).await;

        let snapshot = map(json!({
            "meerschaum": {
                "instance": "sql:main",
                "connectors": {
                    "sql": {
                        "main": {
                            "flavor": "sqlite",
                            "database": root_path.join("main.db")
                        }
                    },
                    "api": {
                        "team_exec": {
                            "host": "127.0.0.1",
                            "port": executor.port,
                            "protocol": "http"
                        }
                    }
                }
            },
            "api": {
                "execution": {
                    "callback_url": "http://127.0.0.1:8989"
                },
                "permissions": {
                    "actions": {"non_admin": true}
                }
            }
        }));
        let mut options = ConfigOptions::with_env(vec![
            ("MRSM_ROOT_DIR".into(), root_path.display().to_string()),
            (
                "MRSM_PLUGINS_DIR".into(),
                root_path.join("plugins").display().to_string(),
            ),
            ("PATH".into(), "/usr/bin:/bin".into()),
        ]);
        options.home = root_path.clone();
        options.allow_writes = false;

        let mut server_config = ServerConfig::for_root("sql:main", &root_path);
        server_config.no_auth = false;
        server_config.actions_non_admin = true;
        server_config.system_actions_non_admin = true;
        server_config.execution_callback_url = Some("http://127.0.0.1:8989".into());
        server_config.connectors = snapshot
            .get("meerschaum")
            .and_then(|v| v.get("connectors"))
            .map(Value::to_map)
            .unwrap_or_default();
        let state = AppState::builder(server_config, instance.clone())
            .secret(b"synthetic-maintain-jobs-secret-01234567890123456789".to_vec())
            .actions(Arc::new(TestActions))
            .build()
            .unwrap();

        let controller = Arc::new(Controller::new(
            root_path.clone(),
            instance.clone(),
            options,
            snapshot,
        ));
        controller.bind_state(&state).unwrap();
        if placement == JobPlacement::HostApi {
            let mut jobs_ctx = JobsContext::for_root(&root_path)
                .with_process_runner(Arc::new(meerschaum_jobs::FakeSystemctl::new()));
            jobs_ctx.config.executor = Some("local".into());
            controller.bind_host_jobs(jobs_ctx).unwrap();
        }

        let credential = meerschaum_server::auth::user_credential(&state, &user)
            .await
            .unwrap();
        let mut caller = Access::everything();
        caller.no_auth = false;
        caller.auth = Some(meerschaum_server::auth::Principal::User(user));
        caller.credential = credential;
        caller.primary_team = team.name.clone();
        caller.team_records = vec![team.clone()];
        caller.principal = Principal::new(
            "alice",
            false,
            Role::Operator.permissions(),
            vec![(team.name.clone(), TeamRole::Member)],
        )
        .with_grants(TeamGrants::of(
            &[(team.name.clone(), TeamRole::Member)],
            std::slice::from_ref(&team),
            Some(&team.name),
        ));

        Self {
            _root: root,
            root_path,
            controller,
            state,
            instance,
            team,
            team_id,
            caller,
            executor,
        }
    }

    async fn reserve_pipe_operation_job(
        &self,
        placement: JobPlacement,
        parameters: Map,
    ) -> (Pipe, Record, Uuid, Uuid) {
        let pipe = Pipe::builder("sql:main", "api_resource")
            .instance("sql:main")
            .parameters(parameters)
            .build()
            .unwrap();
        assert!(self.instance.register_pipe(&pipe).await.success);
        let registration = Value::Int(self.instance.get_pipe_id(&pipe).await.unwrap().unwrap());
        let before = self.instance.get_pipe_attributes(&pipe).await.unwrap()["parameters"].to_map();
        let mut stored_pipe = pipe.clone();
        stored_pipe.set_parameters(before.clone());

        let axis = match stored_pipe.column("datetime") {
            Some(column) => WindowAxis::Integer {
                column,
                explicit_unit: None,
            },
            None => WindowAxis::WholeRelation,
        };
        let window = NodeWindow::from_main_plan(
            &stored_pipe,
            registration.clone(),
            axis,
            vec![WindowRange {
                begin: None,
                end: None,
            }],
            WindowCoverage::WholeRelation,
            false,
        )
        .unwrap();
        let pipe_op = PipeOperation {
            row_params: None,
            pipe_ref: stored_pipe.pipe_ref(),
            registration: registration.clone(),
            verify: false,
            begin: None,
            end: None,
            parents: None,
            children: None,
            metadata: Some(
                Snapshot::new(BTreeMap::from([(
                    stored_pipe.pipe_ref(),
                    SnapshotMember {
                        registration,
                        parameters: before,
                        writable: true,
                        node_window: Some(window),
                    },
                )]))
                .unwrap(),
            ),
        };
        let original_words = vec![
            "sync".into(),
            "pipes".into(),
            "-i".into(),
            "sql:main".into(),
            "-c".into(),
            "sql:main".into(),
            "-m".into(),
            "api_resource".into(),
        ];
        let stored = StoredPipe {
            intent: StoredIntent::capture(&original_words).unwrap(),
            normalized_at: chrono::Utc::now().timestamp(),
            pipe: pipe_op,
        };
        let sysargs = stored.worker_args().unwrap();

        let mut properties = Map::new();
        meerschaum_core::job_access::JobAccess::stamp(
            &mut properties,
            Some("alice"),
            Some(&self.team.name),
        );
        let mut record = Record::new("api-delivery", self.team_id, sysargs, properties);
        record.placement = placement;
        record.profile = Profile::Api;
        record.operation = Some(GraphOperation::Stored(stored));
        record.admitted_at = chrono::Utc::now().timestamp() - 60;
        let launch_id = launch(&record).unwrap();
        let grant = callbacks::register_graph_with_sources(
            &self.state,
            &self.caller,
            launch_id,
            Some(self.team_id),
            &["jobs:execute", "pipes:write"],
            Default::default(),
        )
        .await
        .unwrap();
        let grant = callbacks::bind_graph_origin(&self.state, grant.id, launch_id, 1, None)
            .await
            .unwrap();
        let identity = callbacks::load_identity(&self.state, grant.id, launch_id)
            .await
            .unwrap();
        record.callback = Some(grant.id);
        record.owner_binding = identity.owner_binding();
        assert!(
            Catalog::new(&self.root_path)
                .reserve(record.clone())
                .unwrap()
        );
        admit_job(&self.controller, &self.state, &record, grant.id)
            .await
            .expect("initial job admission must pass");
        (stored_pipe, record, grant.id, launch_id)
    }

    async fn reserve_unstarted_supervisor_job(
        &self,
        placement: JobPlacement,
        admitted_age_seconds: i64,
    ) -> (tempfile::TempDir, Record, Uuid, Uuid) {
        let mut properties = Map::new();
        meerschaum_core::job_access::JobAccess::stamp(
            &mut properties,
            Some("alice"),
            Some(&self.team.name),
        );
        let mut record = Record::new(
            "starting-job",
            self.team_id,
            vec!["show".into(), "version".into()],
            properties,
        );
        record.placement = placement;
        record.profile = Profile::Api;
        record.admitted_at = chrono::Utc::now().timestamp() - admitted_age_seconds;
        let launch_id = launch(&record).unwrap();
        let grant = callbacks::register(
            &self.state,
            &self.caller,
            launch_id,
            Some(self.team_id),
            &["jobs:execute"],
            callbacks::Purpose::Command,
        )
        .await
        .unwrap();
        let identity = callbacks::load_identity(&self.state, grant.id, launch_id)
            .await
            .unwrap();
        record.callback = Some(grant.id);
        record.owner_binding = identity.owner_binding();
        assert!(
            Catalog::new(&self.root_path)
                .reserve(record.clone())
                .unwrap()
        );
        admit_job(&self.controller, &self.state, &record, grant.id)
            .await
            .expect("initial job admission must pass");

        let remote_root = tempfile::tempdir().unwrap();
        let (backend, jobs_dir, context_dir) = if placement == JobPlacement::HostApi {
            let mut deliver_rec = record.clone();
            self.controller
                .deliver_job_context(&mut deliver_rec, false)
                .await
                .unwrap();
            (
                self.controller.host_jobs().unwrap().backend(),
                self.root_path.join("jobs"),
                self.root_path.join("execution-contexts"),
            )
        } else {
            let contexts = Arc::new(Contexts::new(remote_root.path().to_path_buf()));
            let base = map(json!({
                "meerschaum": {
                    "instance": "sql:main",
                    "connectors": {"sql": {"main": {}}}
                }
            }));
            contexts
                .configure_runtime(base, vec![("PATH".into(), "/usr/bin:/bin".into())])
                .unwrap();
            let credential = callbacks::credential(&self.state, grant.id, launch_id)
                .await
                .unwrap();
            let actor = meerschaum_server::executor::control::Actor {
                owner: "alice".into(),
                username: Some("alice".into()),
                permissions: Default::default(),
                administrator: true,
            };
            let update = environment::Update {
                metadata_deadline: None,
                id: launch_id,
                revision: 1,
                owner: "alice".into(),
                owner_id: None,
                profile: Profile::Api,
                target: environment::Target::Job {
                    name: record.remote_name.clone(),
                },
                extension: None,
                registration: None,
                discovery_catalog_sha256: None,
                callback_url: "http://127.0.0.1:8989".into(),
                credential,
            };
            contexts.update(&actor, update).unwrap();
            let ctx = JobsContext::for_root(remote_root.path())
                .with_process_runner(Arc::new(meerschaum_jobs::FakeSystemctl::new()))
                .with_launch_resolver(contexts);
            (
                Arc::new(crate::jobs_backend::LocalJobsBackend::new(ctx)) as Arc<dyn JobsBackend>,
                remote_root.path().join("jobs"),
                remote_root.path().join("execution-contexts"),
            )
        };

        let job_dir = jobs_dir.join(&record.remote_name);
        std::fs::create_dir_all(&job_dir).unwrap();
        let props = json!({
            "mrsm_launch_context": launch_id.to_string(),
            "process": {
                "launched": "2026-01-01T00:00:00",
                "launch_id": "startinglaunch01"
            },
            "result": null
        });
        std::fs::write(job_dir.join("properties.json"), props.to_string()).unwrap();

        // Mark identity.json attempted=true with no process.pid and no result/ended:
        // LocalJobsBackend::try_get reports completion_unavailable = true.
        let id_path = context_dir
            .join(launch_id.simple().to_string())
            .join("identity.json");
        let mut proof: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&id_path).unwrap()).unwrap();
        proof["attempted"] = json!(true);
        std::fs::write(&id_path, serde_json::to_vec(&proof).unwrap()).unwrap();

        let meta = context::scope(None, backend.try_get(&record.remote_name))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            meta["completion_unavailable"], true,
            "{placement:?}: test setup must produce completion_unavailable: {meta}"
        );
        if placement == JobPlacement::Remote {
            *self.executor.job_reply.lock().unwrap() = meta;
        }
        (remote_root, record, grant.id, launch_id)
    }
}

struct PausedInferenceCheck {
    controller: Arc<Controller>,
    caller: Access,
    entered_after_commit: Arc<Notify>,
    release_after_commit: Arc<Notify>,
    hold_after_commit: Arc<AtomicBool>,
    accepted: Arc<Mutex<Option<Result<bool, String>>>>,
}

#[meerschaum_connector::async_trait]
impl MutationCheck for PausedInferenceCheck {
    fn tracks_metadata_inference(&self) -> bool {
        true
    }

    async fn check(&self) -> Result<(), String> {
        Ok(())
    }

    async fn metadata_inferred(&self, change: MetadataInference) -> Result<(), String> {
        if self.hold_after_commit.swap(false, Ordering::SeqCst) {
            self.entered_after_commit.notify_one();
            self.release_after_commit.notified().await;
        }
        let outcome = self
            .controller
            .accept_pipe_inference(&self.caller, change)
            .await;
        *self.accepted.lock().unwrap() = Some(outcome.clone());
        outcome.map(|_| ())
    }
}

struct PausedFrames {
    frames: Vec<Frame>,
    next: usize,
    pause_on_index: Option<usize>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[meerschaum_connector::async_trait]
impl Frames for PausedFrames {
    async fn next(&mut self) -> ConnectorResult<Option<Frame>> {
        if self.pause_on_index == Some(self.next) {
            self.pause_on_index = None;
            self.entered.notify_one();
            self.release.notified().await;
        }
        let item = self.frames.get(self.next).cloned();
        self.next += 1;
        Ok(item)
    }

    async fn rewind(&mut self) -> ConnectorResult<()> {
        self.next = 0;
        Ok(())
    }
}

/// The pipe as the job's own write leaves it after inferring a column.
fn with_inferred_column(pipe: &Pipe) -> Pipe {
    let mut inferred = pipe.clone();
    let mut params = pipe.raw_parameters().clone();
    params.insert(
        "dtypes".into(),
        Value::Map(Map::from_iter([("payload".into(), "bytes".into())])),
    );
    inferred.set_parameters(params);
    inferred
}

fn pipe_params_basic() -> Map {
    map(json!({
        "columns": {"id": "id"},
        "access": {"owner": "alice", "team": "ApiFixture", "visibility": "team"}
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_in_memory_record_keeps_authority_after_inference_receipt() {
    for placement in [JobPlacement::Remote, JobPlacement::HostApi] {
        let fixture = Fixture::new(placement).await;
        let (stored_pipe, stale_record, grant_id, launch_id) = fixture
            .reserve_pipe_operation_job(placement, pipe_params_basic())
            .await;

        let inferred = with_inferred_column(&stored_pipe);

        let maintain_task = if placement == JobPlacement::Remote {
            fixture.executor.hold_config.store(true, Ordering::SeqCst);
            let controller = fixture.controller.clone();
            let task = tokio::spawn(async move {
                controller.maintain_jobs().await;
            });
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                fixture.executor.config_entered.notified(),
            )
            .await
            .expect("maintain_jobs did not reach executor configuration");
            Some(task)
        } else {
            None
        };

        let exec_caller = callbacks::load_identity(&fixture.state, grant_id, launch_id)
            .await
            .unwrap()
            .caller();
        let accepted = Arc::new(Mutex::new(None));
        let check = Arc::new(PausedInferenceCheck {
            controller: fixture.controller.clone(),
            caller: exec_caller,
            entered_after_commit: Arc::new(Notify::new()),
            release_after_commit: Arc::new(Notify::new()),
            hold_after_commit: Arc::new(AtomicBool::new(false)),
            accepted: accepted.clone(),
        });
        let edited = meerschaum_connector::mutation::scope(
            check,
            fixture.instance.edit_pipe(&inferred, false),
        )
        .await;
        assert!(edited.success, "{placement:?}: {}", edited.message);
        assert_eq!(
            accepted.lock().unwrap().as_ref().unwrap().as_ref().ok(),
            Some(&true)
        );

        if let Some(task) = maintain_task {
            fixture.executor.config_release.notify_one();
            task.await.unwrap();
            let after = Catalog::new(&fixture.root_path)
                .get("api-delivery")
                .unwrap()
                .unwrap();
            assert!(
                !after.callback_suspended,
                "Remote: maintain_jobs suspended a live job whose snapshot advanced during deliver_job_context"
            );
            assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 0);
        }

        // Both placements: keep_running_job invoked with an old in-memory record must reload the
        // canonical record instead of suspending the live job.
        let kept = fixture.controller.keep_running_job(&stale_record).await;
        assert!(
            kept.success,
            "{placement:?}: keep_running_job refused a live job with a stale record: {}",
            kept.message
        );
        let after = Catalog::new(&fixture.root_path)
            .get("api-delivery")
            .unwrap()
            .unwrap();
        assert!(!after.callback_suspended);
        assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 0);
        assert!(
            callbacks::load_identity(&fixture.state, grant_id, launch_id)
                .await
                .is_ok()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_between_inference_commit_and_receipt_keeps_authority() {
    for placement in [JobPlacement::Remote, JobPlacement::HostApi] {
        let fixture = Fixture::new(placement).await;
        let (stored_pipe, record, grant_id, launch_id) = fixture
            .reserve_pipe_operation_job(placement, pipe_params_basic())
            .await;

        let inferred = with_inferred_column(&stored_pipe);

        let exec_caller = callbacks::load_identity(&fixture.state, grant_id, launch_id)
            .await
            .unwrap()
            .caller();
        let entered_commit = Arc::new(Notify::new());
        let release_commit = Arc::new(Notify::new());
        let accepted = Arc::new(Mutex::new(None));
        let check = Arc::new(PausedInferenceCheck {
            controller: fixture.controller.clone(),
            caller: exec_caller,
            entered_after_commit: entered_commit.clone(),
            release_after_commit: release_commit.clone(),
            hold_after_commit: Arc::new(AtomicBool::new(true)),
            accepted: accepted.clone(),
        });
        let edit_instance = fixture.instance.clone();
        let edit_task = tokio::spawn(async move {
            meerschaum_connector::mutation::scope(check, edit_instance.edit_pipe(&inferred, false))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered_commit.notified())
            .await
            .expect("edit_inferred_metadata did not reach post-commit hook");
        assert!(
            admit_job(&fixture.controller, &fixture.state, &record, grant_id)
                .await
                .is_err(),
            "{placement:?}: the pipe must differ from the record until the receipt arrives"
        );

        let maintain_controller = fixture.controller.clone();
        let maintain_task = tokio::spawn(async move {
            maintain_controller.maintain_jobs().await;
        });
        // Hold past the first admission attempts so maintain_jobs sees the committed DB row
        // before the receipt lands in catalog.json.
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        release_commit.notify_one();

        let edit_result = edit_task.await.unwrap();
        maintain_task.await.unwrap();
        assert!(
            edit_result.success,
            "{placement:?}: mid-inference maintenance killed inference: {}",
            edit_result.message
        );
        assert_eq!(
            accepted.lock().unwrap().as_ref().unwrap().as_ref().ok(),
            Some(&true)
        );
        let after = Catalog::new(&fixture.root_path)
            .get("api-delivery")
            .unwrap()
            .unwrap();
        assert!(
            !after.callback_suspended,
            "{placement:?}: maintain_jobs suspended a live job between inference commit and receipt"
        );
        assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 0);
        assert!(
            callbacks::load_identity(&fixture.state, grant_id, launch_id)
                .await
                .is_ok()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_pipe_edit_suspends_job_authority() {
    for placement in [JobPlacement::Remote, JobPlacement::HostApi] {
        let fixture = Fixture::new(placement).await;
        let (stored_pipe, _record, grant_id, launch_id) = fixture
            .reserve_pipe_operation_job(placement, pipe_params_basic())
            .await;

        let mut external = stored_pipe.clone();
        let mut params = external.raw_parameters().clone();
        params.insert("tags".into(), Value::List(vec!["external-edit".into()]));
        external.set_parameters(params);
        assert!(fixture.instance.edit_pipe(&external, false).await.success);

        fixture.controller.maintain_jobs().await;
        let after = Catalog::new(&fixture.root_path)
            .get("api-delivery")
            .unwrap()
            .unwrap();
        assert!(
            after.callback_suspended,
            "{placement:?}: external pipe edit must suspend the job's authority"
        );
        assert!(
            callbacks::load_identity(&fixture.state, grant_id, launch_id)
                .await
                .is_err()
        );
        if placement == JobPlacement::Remote {
            assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn starting_job_inside_grace_period_keeps_authority() {
    for placement in [JobPlacement::Remote, JobPlacement::HostApi] {
        let fixture = Fixture::new(placement).await;
        let (_remote_root, _record, grant_id, launch_id) = fixture
            .reserve_unstarted_supervisor_job(placement, 10)
            .await;

        fixture.controller.maintain_jobs().await;
        let after = Catalog::new(&fixture.root_path)
            .get("starting-job")
            .unwrap()
            .unwrap();
        assert!(
            !after.callback_suspended,
            "{placement:?}: maintain_jobs suspended a starting job 10 s after launch"
        );
        assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 0);
        assert!(
            callbacks::load_identity(&fixture.state, grant_id, launch_id)
                .await
                .is_ok()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dead_supervisor_past_grace_period_loses_authority() {
    for placement in [JobPlacement::Remote, JobPlacement::HostApi] {
        let fixture = Fixture::new(placement).await;
        let (_remote_root, _record, grant_id, launch_id) = fixture
            .reserve_unstarted_supervisor_job(placement, 35)
            .await;

        fixture.controller.maintain_jobs().await;
        let after = Catalog::new(&fixture.root_path)
            .get("starting-job")
            .unwrap()
            .unwrap();
        assert!(
            after.callback_suspended,
            "{placement:?}: dead supervisor past the grace period must lose its authority"
        );
        assert!(
            callbacks::load_identity(&fixture.state, grant_id, launch_id)
                .await
                .is_err()
        );
        if placement == JobPlacement::Remote {
            assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 1);
        }
    }
}

/// The executor's answer about a job that has finished.
fn finished(mut metadata: serde_json::Value) -> serde_json::Value {
    metadata["status"] = json!("stopped");
    metadata["completion_unavailable"] = json!(false);
    metadata["daemon"]["properties"]["process"]["ended"] = json!("2026-01-01T00:00:01");
    metadata["daemon"]["properties"]["result"] = json!([true, "Success"]);
    metadata
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finished_job_is_recorded_without_waiting_for_the_startup_grace_period() {
    let fixture = Fixture::new(JobPlacement::Remote).await;
    let (_remote_root, _record, _, _) = fixture
        .reserve_unstarted_supervisor_job(JobPlacement::Remote, 10)
        .await;
    let answer = finished(fixture.executor.job_reply.lock().unwrap().clone());
    assert!(crate::executor::client::completed_result(&answer).is_some());
    *fixture.executor.job_reply.lock().unwrap() = answer;

    fixture.controller.maintain_jobs().await;
    let after = Catalog::new(&fixture.root_path)
        .get("starting-job")
        .unwrap()
        .unwrap();
    assert!(after.completed_at.is_some());
    assert!(after.callback_suspended);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_counts_from_its_confirmation_and_an_early_stop_is_recorded() {
    let fixture = Fixture::new(JobPlacement::Remote).await;
    let (_remote_root, _record, _, _) = fixture
        .reserve_unstarted_supervisor_job(JobPlacement::Remote, 60)
        .await;
    let answer = finished(fixture.executor.job_reply.lock().unwrap().clone());
    *fixture.executor.job_reply.lock().unwrap() = answer;
    let jobs = crate::executor::jobs::DelegatingJobs::new(
        &fixture.root_path,
        Arc::new(crate::jobs_backend::LocalJobsBackend::new(
            JobsContext::for_root(&fixture.root_path),
        )),
        fixture.controller.clone(),
    );
    let caller = Some(Arc::new(fixture.caller.clone()));

    let started = context::scope(caller.clone(), jobs.start("starting-job")).await;
    assert!(started.success, "{}", started.message);
    let running = Catalog::new(&fixture.root_path)
        .get("starting-job")
        .unwrap()
        .unwrap();
    let confirmed = fixture.executor.started_at.load(Ordering::SeqCst);
    assert!(confirmed > 0 && running.admitted_at >= confirmed);
    assert!(running.completed_at.is_none() && !running.callback_suspended);

    let stopped = context::scope(caller, jobs.stop("starting-job")).await;
    assert!(stopped.success, "{}", stopped.message);
    let after = Catalog::new(&fixture.root_path)
        .get("starting-job")
        .unwrap()
        .unwrap();
    assert!(after.callback_suspended);
    assert!(
        after.completed_at.is_some(),
        "a stop right after the start must record its time"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_write_with_inferred_columns_keeps_renewing_lease() {
    let row_frame = |id: i64, bytes: Option<&[u8]>| -> Frame {
        let mut row = IndexMap::from_iter([("id".into(), KValue::Int(id))]);
        if let Some(payload) = bytes {
            row.insert("payload".into(), KValue::Bytes(payload.to_vec()));
        }
        meerschaum_kernel::docs::frame_from_docs(&[row]).unwrap()
    };

    for placement in [JobPlacement::Remote, JobPlacement::HostApi] {
        let fixture = Fixture::new(placement).await;
        let params = map(json!({
            "columns": {"datetime": "id", "id": "id"},
            "dtypes": {"id": "int"},
            "upsert": true,
            "access": {"owner": "alice", "team": "ApiFixture", "visibility": "team"}
        }));
        let (stored_pipe, _record, grant_id, launch_id) =
            fixture.reserve_pipe_operation_job(placement, params).await;
        let seeded = fixture
            .instance
            .sync_pipe(&stored_pipe, row_frame(0, None), &SyncOptions::default())
            .await;
        assert!(seeded.success, "{}", seeded.message);

        let write_entered = Arc::new(Notify::new());
        let write_release = Arc::new(Notify::new());
        let mut frames = PausedFrames {
            frames: vec![row_frame(1, Some(b"first")), row_frame(2, Some(b"second"))],
            next: 0,
            pause_on_index: None,
            entered: write_entered.clone(),
            release: write_release.clone(),
        };
        let options = SyncOptions {
            replace: true,
            ..Default::default()
        };
        let plan = fixture
            .instance
            .plan_snapshot_replace(&stored_pipe, &stored_pipe, &mut frames, &options, true)
            .await
            .unwrap();
        frames.pause_on_index = Some(1);

        let exec_caller = callbacks::load_identity(&fixture.state, grant_id, launch_id)
            .await
            .unwrap()
            .caller();
        let accepted = Arc::new(Mutex::new(None));
        let check = Arc::new(PausedInferenceCheck {
            controller: fixture.controller.clone(),
            caller: exec_caller,
            entered_after_commit: Arc::new(Notify::new()),
            release_after_commit: Arc::new(Notify::new()),
            hold_after_commit: Arc::new(AtomicBool::new(false)),
            accepted: accepted.clone(),
        });
        let instance = fixture.instance.clone();
        let write_task = tokio::spawn(async move {
            meerschaum_connector::mutation::scope(
                check,
                instance.apply_snapshot_replace(
                    &plan,
                    &mut frames,
                    Arc::new(AtomicBool::new(false)),
                    std::time::Duration::from_secs(30),
                ),
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), write_entered.notified())
            .await
            .expect("apply_snapshot_replace did not pause inside open write");

        let lease_0 = callbacks::load_identity(&fixture.state, grant_id, launch_id)
            .await
            .unwrap()
            .grant
            .lease_until;
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        fixture.controller.maintain_jobs().await;
        let lease_1 = callbacks::load_identity(&fixture.state, grant_id, launch_id)
            .await
            .unwrap()
            .grant
            .lease_until;
        assert!(
            lease_1 > lease_0,
            "{placement:?}: lease did not move forward on first open-write pass ({lease_0} -> {lease_1})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        fixture.controller.maintain_jobs().await;
        let lease_2 = callbacks::load_identity(&fixture.state, grant_id, launch_id)
            .await
            .unwrap()
            .grant
            .lease_until;
        assert!(
            lease_2 > lease_1,
            "{placement:?}: lease did not move forward on second open-write pass ({lease_1} -> {lease_2})"
        );

        write_release.notify_one();
        let sync_result = write_task.await.unwrap().unwrap();
        assert!(
            sync_result.success,
            "{placement:?}: {}",
            sync_result.message
        );
        assert_eq!(
            accepted.lock().unwrap().as_ref().unwrap().as_ref().ok(),
            Some(&true)
        );

        fixture.controller.maintain_jobs().await;
        let after = Catalog::new(&fixture.root_path)
            .get("api-delivery")
            .unwrap()
            .unwrap();
        assert!(!after.callback_suspended);
        assert_eq!(fixture.executor.revoked.load(Ordering::SeqCst), 0);
        assert!(
            callbacks::load_identity(&fixture.state, grant_id, launch_id)
                .await
                .is_ok()
        );
    }
}
