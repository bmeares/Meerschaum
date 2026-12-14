//! The pluggable backends behind the routes that are not pipe operations: action dispatch
//! (`/actions`), jobs (`/jobs/*`, `/logs/*`), engine state (`/engine/*`, §5.8) and extra
//! instances (`instance_keys=`).
//!
//! The server owns the HTTP contract; these traits own the behavior. Each has a default that
//! answers like a v4 server with nothing installed (no actions, no jobs) or an in-memory store
//! (engine state), so the server runs and is testable before `meerschaum-jobs`, the CLI action
//! table and the instance-backed engine state land.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use meerschaum_connector::InstanceConnector;
use meerschaum_connector::pipe_ops::Doc;
use meerschaum_connector_api::engine_pipes::EnginePipeQuery;
use meerschaum_connector_api::models::{
    EdgeCursor, EngineEvent, EngineRunEvent, EngineState, LedgerEntry, RunRecord,
};
use meerschaum_core::{Map, SuccessTuple};
use meerschaum_kernel::Frame;
use serde_json::Value as Json;
use tokio::sync::mpsc;

// ------------------------------------------------------------------------------------------------
// Actions
// ------------------------------------------------------------------------------------------------

/// Native canonical SQL source reads. The HTTP route authorizes and freezes a registered
/// definition before this trusted host backend sees it; no plugin or action dispatch belongs here.
#[async_trait]
pub trait SourceFetchBackend: Send + Sync {
    /// Return a native SQL instance for metadata only. Never resolve Python, API aliases or
    /// arbitrary connector types. Returned connector keys must exactly equal the requested keys.
    async fn native_instance(
        &self,
        _keys: &str,
    ) -> Result<Arc<dyn InstanceConnector>, SourceFetchError> {
        Err(SourceFetchError::Unsupported)
    }

    /// Read one bounded page of a native snapshot. The plan is freshly authorized for every
    /// call; a cursor is bound to its original actor and exact canonical query proof.
    async fn page(
        &self,
        _plan: crate::routes::source_fetch::Plan,
        _cursor: Option<meerschaum_connector_api::source_fetch::Cursor>,
    ) -> Result<SourcePage, SourceFetchError> {
        Err(SourceFetchError::Unsupported)
    }

    /// Release only the named caller's state. A last-used credential fingerprint may close
    /// its own revoked snapshot, but never authorizes reading another page.
    async fn close_snapshot(
        &self,
        _cursor: &meerschaum_connector_api::source_fetch::Cursor,
        _owner: Option<&str>,
        _credential: &str,
    ) -> Result<(), SourceFetchError> {
        Err(SourceFetchError::Unsupported)
    }

    /// Prepare a registered source replacement without destination mutations.
    async fn prepare_replacement(
        &self,
        _plan: crate::routes::source_fetch::ReplacementPlan,
    ) -> Result<meerschaum_connector_api::source_replace::Response, SourceFetchError> {
        Err(SourceFetchError::Unsupported)
    }

    /// Consume one owned prepared lease in a single destination transaction.
    async fn commit_replacement(
        &self,
        _plan: crate::routes::source_fetch::ReplacementPlan,
        _id: &str,
    ) -> Result<meerschaum_core::success::SyncResult, SourceFetchError> {
        Err(SourceFetchError::Unsupported)
    }

    /// Release only the named original caller's prepared source state.
    async fn close_replacement(
        &self,
        id: &str,
        owner: Option<&str>,
        credential: &str,
    ) -> Result<(), SourceFetchError> {
        self.close_snapshot(
            &meerschaum_connector_api::source_fetch::Cursor {
                id: id.into(),
                page: 0,
            },
            owner,
            credential,
        )
        .await
    }

    /// Read a bounded, already authorized source without resolving more templates or running
    /// hooks. Guard the final generated SQL with Plan::check_sql before executing it.
    async fn fetch(
        &self,
        _plan: crate::routes::source_fetch::Plan,
    ) -> Result<meerschaum_connector_api::source_fetch::Response, SourceFetchError> {
        Err(SourceFetchError::Unsupported)
    }
}

/// A page plus its bounded response allocation lease. The HTTP body retains the lease until
/// its encoded bytes are released, so slow clients cannot build an unbounded page queue.
pub struct SourcePage {
    /// Wire response; contains no private paths or credentials.
    pub response: meerschaum_connector_api::source_fetch::PageResponse,
    /// Host resource ownership, never serialized into the response.
    pub lease: Box<dyn std::any::Any + Send + Sync>,
}

/// A source broker is absent unless the host explicitly injects a native implementation.
#[derive(Debug, Default)]
pub struct NoSourceFetch;

#[async_trait]
impl SourceFetchBackend for NoSourceFetch {}

/// Safe, non-driver errors (never source SQL, database paths or credentials).
#[derive(Debug, Clone, Copy)]
pub enum SourceFetchError {
    /// No supported native implementation or connector.
    Unsupported,
    /// The native connector or concurrency allowance is unavailable.
    Unavailable,
    /// The guarded query failed.
    Failed,
    /// The bounded response cannot represent this result.
    TooLarge,
    /// The final native query failed the broker's SQL guard.
    Forbidden,
    /// Snapshot metadata, query or page position changed.
    Stale,
    /// The snapshot expired, was closed or does not belong to this caller.
    Closed,
    /// The exact operation is still committing; a retry never starts another write.
    InProgress,
    /// The lease/receipt has expired; a previous commit may already have completed.
    Uncertain,
}

/// Action dispatch for `/actions` (`meerschaum.actions.actions`).
#[async_trait]
pub trait ActionsBackend: Send + Sync {
    /// Trusted host capability, never a user configuration flag. The tracked bridge must
    /// refuse execution when its native runtime cannot enforce the mandatory API profile.
    fn api_execution(&self) -> ApiExecution {
        ApiExecution::Unavailable
    }
    /// Pure confined-source Metadata. This is separate from action dispatch and never
    /// imports a plugin on Main. Missing support is explicit.
    async fn extension_catalog(
        &self,
    ) -> Result<Option<crate::executor::plugins::Validated>, String> {
        Ok(None)
    }
    /// Invoke one exact source-bound handler in its private executor runtime.
    async fn extension_invoke(
        &self,
        _invocation: crate::executor::plugin_handlers::Invocation,
    ) -> Result<crate::executor::plugin_handlers::Reply, String> {
        Err("This server has no confined extension runtime.".into())
    }
    /// `list(actions)`, in the action table's order.
    fn list(&self) -> Vec<String>;

    /// Run `actions[action](**keywords)`. `keywords` already carries `mrsm_instance` and
    /// `debug`.
    async fn execute(&self, action: &str, keywords: Map) -> SuccessTuple;

    /// Advance a registered Pipeline's provisional child from actual Main completion
    /// evidence. Hosts without a native completion adapter cannot issue that window.
    async fn ready_pipe_operation(
        &self,
        _caller: &crate::access::Access,
        _reference: &str,
    ) -> Result<(), String> {
        Err("Main has no native parent-window completion adapter.".into())
    }

    /// Main-only canonical write-operation read primitives. This does not add a permission
    /// to a user or callback; each route must constrain its response to this exact snapshot.
    async fn pipe_operation_read(
        &self,
        caller: &crate::access::Access,
    ) -> Result<Option<crate::executor::pipe_operation::ReadAccess>, String> {
        if let Some(crate::auth::Principal::Execution(identity)) = &caller.auth
            && (identity.grant.graph_origin.is_some()
                || identity.grant.graph_pending
                || identity.grant.graph_tracking != 1)
        {
            return Err("This server has no trusted provider for the execution's captured or unknown graph. Ordinary data-scope fallback is unavailable.".into());
        }
        Ok(None)
    }

    /// Reserve or acknowledge delivery of Main's canonical native batch state.
    /// A wire identifier never proves that a native transaction started or committed.
    async fn graph_batch(
        &self,
        _caller: &crate::access::Access,
        _request: &meerschaum_connector_api::graph_batch::BatchRequest,
    ) -> Result<Option<meerschaum_connector_api::graph_batch::BatchReply>, String> {
        Err("This server has no canonical native batch provider.".into())
    }

    /// Only Main's actual data-route adapter may claim the exact decoded request.
    /// Implementations construct an opaque native owner after their durable claim CAS.
    async fn claim_pipe_batch(
        &self,
        _caller: &crate::access::Access,
        _reference: &str,
        _selector: &meerschaum_connector_api::graph_batch::BatchSelector,
        _actual_request_sha256: &str,
    ) -> Result<meerschaum_connector::mutation::BatchClaimOutcome, String> {
        Err("This server has no native batch claim adapter.".into())
    }

    /// Recheck an owned native data-route claim against the current journal.
    async fn confirm_pipe_batch(
        &self,
        _caller: &crate::access::Access,
        _batch: &meerschaum_connector::mutation::NativeBatch,
    ) -> Result<(), String> {
        Err("This server has no native batch claim adapter.".into())
    }

    /// Read the accepted native receipt after the original transaction completes.
    async fn accepted_pipe_batch(
        &self,
        _caller: &crate::access::Access,
        _batch: &meerschaum_connector::mutation::NativeBatch,
    ) -> Result<meerschaum_connector::mutation::NativeBatchReceipt, String> {
        Err("This server has no native batch claim adapter.".into())
    }

    /// A Main native data writer, never a public RPC, supplies a committed inference receipt.
    async fn prepare_pipe_commit(
        &self,
        _caller: &crate::access::Access,
        _effect: meerschaum_connector::mutation::NativeDataEffect,
    ) -> Result<std::sync::Arc<dyn meerschaum_connector::mutation::PendingDataCommit>, String> {
        Err("This server has no durable native graph commit provider.".into())
    }

    /// A Main native data writer, never a public RPC, supplies a committed inference receipt.
    async fn accept_pipe_inference(
        &self,
        _caller: &crate::access::Access,
        _change: meerschaum_connector::mutation::MetadataInference,
    ) -> Result<bool, String> {
        Ok(false)
    }

    /// What the dispatcher would run for one step of a command line (`step`: the words between
    /// `+`, before any `:`, flags included): a Meerschaum action, or the system shell for words
    /// that name no action (5.1, [`crate::execute_policy::check_non_admin_resolved`]). The
    /// default knows only [`list`](Self::list) and the first word; the CLI's backend resolves
    /// the step exactly as its dispatcher does.
    async fn resolve(&self, step: &[String]) -> ActionTarget {
        match step.first() {
            Some(first) if self.list().iter().any(|name| name == first) => ActionTarget::Action {
                name: first.clone(),
                plugin: None,
                sub: step.get(1).filter(|w| !w.starts_with('-')).cloned(),
            },
            _ => ActionTarget::Shell,
        }
    }

    /// Whether fresh host configuration permits credential delivery for this team.
    fn host_credentials_eligible(&self, _team: &meerschaum_core::access::Team) -> bool {
        false
    }

    /// 5.1: what team execution of `team` needs from the host of the actions
    /// ([`crate::team_execution`]): the sandbox mode, and a probe of a process of the team started
    /// the way its jobs are (its configuration, the environment allowlist, the sandbox required).
    /// `None` (the default): this backend cannot start the team's processes, so its members'
    /// commands never run as team execution.
    async fn team_execution_probe(
        &self,
        _team: &meerschaum_core::access::Team,
    ) -> Option<crate::team_execution::HostFacts> {
        None
    }

    /// Validate the selected separate executor against current team settings and signed health.
    /// This does not attest a host sandbox; remote execution has its own process boundary.
    async fn executor_ready(&self, _team: &meerschaum_core::access::Team) -> Result<(), String> {
        Err("this server cannot reach the team's selected executor".into())
    }

    /// Open a bounded, typed terminal through a separate team executor. Console credentials
    /// remain on main; the backend assigns and leases a distinct owner-bound terminal identity.
    async fn executor_terminal(
        &self,
        _team: &meerschaum_core::access::Team,
        _caller: &crate::access::Access,
    ) -> Result<crate::webterm::remote::Terminal, String> {
        Err("This API cannot open the team's separate terminal.".into())
    }

    /// Revoke this owner's canonical terminal after current authorization is lost.
    async fn revoke_executor_terminal(&self, _team_id: uuid::Uuid, _owner: &str) {}

    /// An API-only host terminal has a private runtime and original-user callback authority.
    /// Selecting this mode never authorizes the ambient host shell as a fallback.
    async fn host_api_terminal(
        &self,
        _team_id: Option<uuid::Uuid>,
        _caller: &crate::access::Access,
    ) -> Result<crate::webterm::remote::Terminal, String> {
        Err("This API cannot prepare a private host terminal.".into())
    }

    async fn revoke_host_api_terminal(
        &self,
        _team_id: Option<uuid::Uuid>,
        _owner: &str,
        _credential: &str,
    ) {
    }

    /// 5.1: the shell of a team terminal for `team`: an `mrsm` shell that is itself a process of
    /// the team (its configuration, the environment allowlist, and the sandbox, required, applied
    /// before the shell starts). Its environment is complete: the terminal starts it from an
    /// empty one. `Err` (the default): this backend cannot.
    fn team_shell(
        &self,
        _team: &meerschaum_core::access::Team,
    ) -> Result<crate::webterm::ShellCommand, String> {
        Err("this server cannot start the team's processes".to_string())
    }

    /// Run an unpack install ([`UnpackJob`], ADR 0015) as a local job and wait for it to
    /// end; its result. The default: this backend cannot.
    async fn run_plugin_unpack(&self, _job: UnpackJob) -> SuccessTuple {
        SuccessTuple::fail("This server cannot install plugins for its teams.")
    }

    /// Start a console plugin install that reads this server's repository
    /// (`POST /execute/plugins/{name}`) as a local job of the host with its own environment, and
    /// return once it started; the job is kept among its owner's runs. Either an unpack install
    /// ([`meerschaum_core::plugin_unpack::check_job`]) or a plugin manager's install of exactly
    /// [`meerschaum_core::plugin_unpack::sysargs`] (or `force_sysargs`) whose only variable is
    /// [`meerschaum_core::plugin_unpack::REPOSITORY_VAR`]. It is created on the host's local jobs
    /// directly: the jobs backend never takes a client's environment, and would place a member's
    /// team-less job as API-only work. The default: this backend cannot.
    async fn start_plugin_run(&self, _job: UnpackJob) -> SuccessTuple {
        SuccessTuple::fail("This server cannot run plugin actions for the console.")
    }
}

/// An unpack install for a member of an isolated team
/// ([`meerschaum_core::plugin_unpack`]): a local job outside the team's scope, owned by the member
/// and with no `team`, whose command and environment the server built.
#[derive(Debug, Clone, PartialEq)]
pub struct UnpackJob {
    /// The job's name (`execute-<hex>`, a console run).
    pub name: String,
    /// [`meerschaum_core::plugin_unpack::sysargs`].
    pub sysargs: Vec<String>,
    /// `MRSM_PLUGIN_UNPACK` and `MRSM_API_THIS_SERVER` (the member's short-lived bearer).
    pub env: Vec<(String, String)>,
    /// The owner and the console's `mrsm_execution` record (no `team`).
    pub properties: Map,
}

/// The host's implemented execution path, separate from a caller's roles and scopes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ApiExecution {
    /// An inert/legacy backend cannot restore isolated callers' execution permissions.
    #[default]
    Unavailable,
    /// Every accepted operation is tracked and confined before loading user code.
    Tracked {
        /// Restricted terminals also have their required native lifecycle acceptance.
        terminals: bool,
    },
}

/// What one step of a command line resolves to ([`ActionsBackend::resolve`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionTarget {
    /// A Meerschaum action: its name, and the plugin that provides it (`None` for a core action).
    Action {
        /// The action's name (`show`, a plugin's `foo_bar`).
        name: String,
        /// The plugin that provides it.
        plugin: Option<String>,
        /// The subaction it resolved to (`pipes` of `show pipes`), for a core action.
        sub: Option<String>,
    },
    /// No Meerschaum action: the dispatcher runs the words as a shell command (v4).
    Shell,
}

/// No actions installed: every action is invalid.
#[derive(Debug, Default, Clone)]
pub struct NoActions;

#[async_trait]
impl ActionsBackend for NoActions {
    fn list(&self) -> Vec<String> {
        Vec::new()
    }

    async fn execute(&self, action: &str, _keywords: Map) -> SuccessTuple {
        SuccessTuple::fail(format!("Invalid action '{action}'."))
    }
}

// ------------------------------------------------------------------------------------------------
// Jobs
// ------------------------------------------------------------------------------------------------

/// One event of a job's log stream (`Job.monitor_logs_async` callbacks).
#[derive(Debug, Clone, PartialEq)]
pub enum LogEvent {
    /// A chunk of log text (`callback_function`).
    Line(String),
    /// The job is blocking on stdin (`input_callback_function`); the next client message is
    /// its input.
    StdinRequested,
    /// The job stopped (`stop_callback_function`) with its result.
    Stopped(SuccessTuple),
}

/// A live log monitor: events out, stdin in.
#[derive(Debug)]
pub struct LogMonitor {
    /// The log events.
    pub events: mpsc::Receiver<LogEvent>,
    /// Lines typed by clients, forwarded to the job's stdin.
    pub input: mpsc::Sender<String>,
}

/// The job outcome of `POST /jobs/{name}`.
#[derive(Debug, Clone, PartialEq)]
pub enum CreateJob {
    /// The job was created; the start result.
    Started(SuccessTuple),
    /// The job already exists (409 `"{job} already exists."`).
    Exists,
    /// The selected executor or main-owned placement catalog cannot admit work.
    Unavailable(String),
}

/// Jobs for `/jobs/*` and `/logs/*` (`meerschaum.jobs.Job` with the `local` executor, falling
/// back from `systemd`).
#[async_trait]
pub trait JobsBackend: Send + Sync {
    /// Whether authenticated jobs from callers without system-command authority
    /// are bound to the original user on the API-only profile before launch.
    fn supports_bound_commands(&self) -> bool {
        false
    }

    /// Check a known job's execution environment before a mutation; never silently fall back.
    async fn ready(&self, _name: &str) -> Result<(), String> {
        Ok(())
    }
    /// `str(Job(name))` (`Job("name", "sysargs")`), used in error details.
    fn job_str(&self, name: &str) -> String {
        format!("Job(\"{name}\")")
    }

    /// Every job's metadata (`GET /jobs`): `{name: {sysargs, result, restart, status, daemon}}`.
    async fn list(&self) -> IndexMap<String, Json>;

    /// Listing with an explicit storage/transport failure. Public routes and authorization
    /// use this form so an unavailable executor catalog never looks like an empty job set.
    async fn try_list(&self) -> Result<IndexMap<String, Json>, String> {
        Ok(self.list().await)
    }

    /// The same jobs as [`JobsBackend::list`] with only `{sysargs, daemon: {properties}}`: what
    /// matching commands and checking visibility need, without each job's status, pid, result or
    /// health (which can cost a process or `systemctl` query per job). Defaults to `list()`.
    async fn list_definitions(&self) -> IndexMap<String, Json> {
        self.list().await
    }

    /// Canonical definitions with explicit failure, for visibility and command selection.
    async fn try_list_definitions(&self) -> Result<IndexMap<String, Json>, String> {
        Ok(self.list_definitions().await)
    }

    /// One job's metadata, or `None` when the job does not exist.
    async fn get(&self, name: &str) -> Option<Json>;

    /// Canonical metadata with an explicit catalog failure, distinct from an absent name.
    async fn try_get(&self, name: &str) -> Result<Option<Json>, String> {
        Ok(self.get(name).await)
    }

    /// `job.exists()`.
    async fn exists(&self, name: &str) -> bool;

    /// Create and start a job with cleaned `sysargs` and optional properties.
    async fn create(&self, name: &str, sysargs: Vec<String>, properties: Option<Map>) -> CreateJob;

    /// Promote an automatic execution to a persistent user-managed Job.
    async fn promote(&self, _name: &str) -> SuccessTuple {
        SuccessTuple::fail("This jobs backend does not support promotion.")
    }

    /// `job.delete()`.
    async fn delete(&self, name: &str) -> SuccessTuple;

    /// `job.start()`.
    async fn start(&self, name: &str) -> SuccessTuple;

    /// `job.stop()`.
    async fn stop(&self, name: &str) -> SuccessTuple;

    /// `job.pause()`.
    async fn pause(&self, name: &str) -> SuccessTuple;

    /// `job.get_logs()`.
    async fn logs(&self, name: &str) -> Option<String>;

    /// `job.stop_time`.
    async fn stop_time(&self, name: &str) -> Option<DateTime<Utc>>;

    /// Natural completion timestamp, falling back to a manual stop for legacy backends.
    async fn completion_time(&self, name: &str) -> Option<DateTime<Utc>> {
        self.stop_time(name).await
    }

    /// `job.is_blocking_on_stdin()`.
    async fn is_blocking_on_stdin(&self, name: &str) -> bool;

    /// `job.get_prompt_kwargs()`.
    async fn prompt_kwargs(&self, name: &str) -> Map;

    /// Start monitoring a job's logs (`None` when it cannot be monitored).
    async fn monitor_logs(&self, name: &str) -> Option<LogMonitor>;

    /// The jobs whose `team` is `team` (names compare without case; `Everyone`: the jobs without
    /// a team), e.g. for the confirmation of a team's deletion.
    async fn team_jobs(&self, _team: &str) -> Vec<String> {
        Vec::new()
    }

    /// Rename team `old` to `new` in the jobs that name it, or move them to Everyone (`new` of
    /// `None`, as deleting the team does). Returns the jobs that changed.
    async fn retag_team(&self, _old: &str, _new: Option<&str>) -> Vec<String> {
        Vec::new()
    }
}

/// No jobs: nothing exists, and creating or starting one fails.
#[derive(Debug, Default, Clone)]
pub struct NoJobs;

const NO_JOBS: &str = "Jobs are not available on this server.";

#[async_trait]
impl JobsBackend for NoJobs {
    async fn list(&self) -> IndexMap<String, Json> {
        IndexMap::new()
    }
    async fn get(&self, _name: &str) -> Option<Json> {
        None
    }
    async fn exists(&self, _name: &str) -> bool {
        false
    }
    async fn create(&self, _: &str, _: Vec<String>, _: Option<Map>) -> CreateJob {
        CreateJob::Started(SuccessTuple::fail(NO_JOBS))
    }
    async fn delete(&self, _name: &str) -> SuccessTuple {
        SuccessTuple::fail(NO_JOBS)
    }
    async fn start(&self, _name: &str) -> SuccessTuple {
        SuccessTuple::fail(NO_JOBS)
    }
    async fn stop(&self, _name: &str) -> SuccessTuple {
        SuccessTuple::fail(NO_JOBS)
    }
    async fn pause(&self, _name: &str) -> SuccessTuple {
        SuccessTuple::fail(NO_JOBS)
    }
    async fn logs(&self, _name: &str) -> Option<String> {
        None
    }
    async fn stop_time(&self, _name: &str) -> Option<DateTime<Utc>> {
        None
    }
    async fn is_blocking_on_stdin(&self, _name: &str) -> bool {
        false
    }
    async fn prompt_kwargs(&self, _name: &str) -> Map {
        Map::new()
    }
    async fn monitor_logs(&self, _name: &str) -> Option<LogMonitor> {
        None
    }
}

// ------------------------------------------------------------------------------------------------
// Saved Pipelines
// ------------------------------------------------------------------------------------------------

/// The options of a plan (`POST /pipelines/{name}/plan`, MCP `plan_pipeline`): the bounds of the
/// sync window, as the CLI's `--begin` / `--end` take them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanOptions {
    /// `--begin`.
    pub begin: Option<String>,
    /// `--end`.
    pub end: Option<String>,
}

/// Why a plan could not be made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    /// This server cannot plan (no Syncing Engine behind it): `501`.
    Unavailable,
    /// Current confined source classification is missing; retry after an authorized refresh.
    MetadataUnavailable(String),
    /// The Pipeline cannot be planned as it is (a missing member, a cycle, a bad bound): `400`.
    Invalid(String),
    /// The planner or an instance failed: `500`.
    Failed(String),
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PlanError::Unavailable => {
                f.write_str("This server cannot plan Pipelines (it runs no Syncing Engine).")
            }
            PlanError::Invalid(m) | PlanError::Failed(m) | PlanError::MetadataUnavailable(m) => {
                f.write_str(m)
            }
        }
    }
}

/// Plans of saved Pipelines (`mrsm plan pipelines NAME`) for `POST /pipelines/{name}/plan` and
/// the MCP `plan_pipeline` tool. The CLI implements it with the Syncing Engine; [`NoPipelines`]
/// is a server without one.
#[async_trait]
pub trait PipelinesBackend: Send + Sync {
    /// Plan the saved Pipeline `name` of the registry instance `registry`, moving no data and
    /// registering nothing: `{"plan": <Plan>, "text": <plan table>, "warnings": [...]}`.
    async fn plan(
        &self,
        name: &str,
        registry: &str,
        options: &PlanOptions,
    ) -> Result<Json, PlanError>;
}

/// No Syncing Engine: every plan is [`PlanError::Unavailable`].
#[derive(Debug, Default, Clone)]
pub struct NoPipelines;

#[async_trait]
impl PipelinesBackend for NoPipelines {
    async fn plan(&self, _: &str, _: &str, _: &PlanOptions) -> Result<Json, PlanError> {
        Err(PlanError::Unavailable)
    }
}

// ------------------------------------------------------------------------------------------------
// Engine state (§5.8)
// ------------------------------------------------------------------------------------------------

/// Which runs `GET /engine/runs` (and the MCP `list_runs` tool) return. Every filter is
/// optional; the stores push them into their reads where they can.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunsFilter {
    /// Exactly this run (its node rows come back too).
    pub run_id: Option<String>,
    /// Only runs of the saved Pipeline with this name (the Pipeline definitions a run recorded,
    /// or, for older runs, a run ID named after it).
    pub pipeline: Option<String>,
    /// Only runs that targeted or synced this pipe (`instance|connector|metric|location`).
    pub pipe_ref: Option<String>,
    /// Only runs with this status: `success`, `failed` or `running`.
    pub status: Option<RunStatusFilter>,
    /// Only runs started at or after this time.
    pub since: Option<DateTime<Utc>>,
    /// At most this many runs (newest first).
    pub limit: Option<usize>,
}

/// The `status` filter of [`RunsFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatusFilter {
    /// Finished successfully.
    Success,
    /// Finished with a failure.
    Failed,
    /// Not finished.
    Running,
}

impl RunStatusFilter {
    /// Parse `success` / `failed` / `running` (and `succeeded`, `failure`).
    pub fn parse(text: &str) -> Option<RunStatusFilter> {
        match text.trim().to_lowercase().as_str() {
            "success" | "succeeded" | "successful" => Some(RunStatusFilter::Success),
            "failed" | "failure" | "fail" => Some(RunStatusFilter::Failed),
            "running" => Some(RunStatusFilter::Running),
            _ => None,
        }
    }

    /// The `status` of a run record this filter keeps.
    pub fn name(&self) -> &'static str {
        match self {
            RunStatusFilter::Success => "success",
            RunStatusFilter::Failed => "failed",
            RunStatusFilter::Running => "running",
        }
    }
}

impl RunsFilter {
    /// Whether a run record (`pipe_ref: None`) passes the filters that do not need its nodes.
    pub fn keeps_run(&self, run: &RunRecord) -> bool {
        self.run_id.as_ref().is_none_or(|id| *id == run.run_id)
            && self.since.is_none_or(|since| run.started >= since)
            && self.status.is_none_or(|s| s.name() == run.status)
            && self
                .pipeline
                .as_ref()
                .is_none_or(|name| run_belongs_to_pipeline(run, name))
    }
}

/// Whether a run record belongs to the saved Pipeline `name`: one of the Pipeline definitions it
/// recorded (`selection.pipeline_definitions`) is named so, or (runs without definitions) its run
/// ID was generated from the name (`<name>-<timestamp>-<8 hex>`).
pub fn run_belongs_to_pipeline(run: &RunRecord, name: &str) -> bool {
    let definitions = run
        .extra
        .get("selection")
        .and_then(|s| match s {
            meerschaum_core::Value::Str(text) => serde_json::from_str::<Json>(text).ok(),
            other => serde_json::to_value(other).ok(),
        })
        .and_then(|selection| selection.get("pipeline_definitions").cloned())
        .and_then(|d| d.as_array().cloned())
        .unwrap_or_default();
    if definitions.is_empty() {
        return run_id_names_pipeline(&run.run_id, name);
    }
    definitions
        .iter()
        .any(|definition| definition["name"].as_str() == Some(name))
}

/// The pipe refs a run record targeted (`targets`: a JSON list, or its text).
pub fn run_targets(run: &RunRecord) -> Vec<String> {
    match run.extra.get("targets") {
        Some(meerschaum_core::Value::List(items)) => {
            items.iter().map(meerschaum_core::Value::py_str).collect()
        }
        Some(meerschaum_core::Value::Str(text)) => {
            serde_json::from_str::<Vec<String>>(text).unwrap_or_default()
        }
        _ => Vec::new(),
    }
}

/// Whether `run_id` was generated for the Pipeline `name` (`<name>-<%Y-%m-%dT%H-%M-%S%.6fZ>-<8
/// hex>`, `meerschaum_engine::runs::new_named_run_id`).
fn run_id_names_pipeline(run_id: &str, name: &str) -> bool {
    let Some(rest) = run_id.strip_prefix(&format!("{name}-")) else {
        return false;
    };
    let Some((timestamp, suffix)) = rest.rsplit_once('-') else {
        return false;
    };
    suffix.len() == 8
        && suffix.bytes().all(|b| b.is_ascii_hexdigit())
        && chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H-%M-%S%.6fZ").is_ok()
}

/// Engine state for the `/engine/*` routes. The shapes are `meerschaum_connector_api::models`.
#[async_trait]
pub trait EngineBackend: Send + Sync {
    /// `POST /engine/ledger`.
    async fn append_ledger(&self, entries: Vec<LedgerEntry>) -> SuccessTuple;
    /// `GET /engine/ledger?child_ref=&after_seq=`: the child's parents' entries.
    async fn ledger_after(&self, child_ref: &str, after_seq: Option<i64>) -> Vec<LedgerEntry>;
    /// `PUT /engine/cursors`.
    async fn put_cursors(&self, cursors: Vec<EdgeCursor>) -> SuccessTuple;
    /// `GET /engine/state?pipe_ref=`.
    async fn get_state(&self, pipe_ref: &str) -> Option<EngineState>;
    /// `PUT /engine/state`.
    async fn put_states(&self, states: Vec<EngineState>) -> SuccessTuple;
    /// `POST /engine/runs`.
    async fn record_runs(&self, runs: Vec<RunRecord>) -> SuccessTuple;
    /// `GET /engine/runs` (newest first): the runs passing `filter`, followed by the node rows of
    /// `filter.run_id` when one is given. A store that cannot be read is an error, never "no
    /// runs".
    async fn get_runs(&self, filter: &RunsFilter) -> Result<Vec<RunRecord>, EngineStoreError>;
    /// `POST /engine/events`.
    async fn record_events(&self, events: Vec<EngineEvent>) -> SuccessTuple;
    /// `POST /engine/leases`: acquire or extend. `Ok(false)` only when another holder has the
    /// lease: a store that cannot be written is an error, never contention.
    async fn acquire_lease(
        &self,
        pipe_ref: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<bool, EngineStoreError>;
    /// `DELETE /engine/leases`. `Ok(false)` when `holder` does not hold the lease.
    async fn release_lease(&self, pipe_ref: &str, holder: &str) -> Result<bool, EngineStoreError>;
    /// `GET /engine/leases`: read-only check for a live lease on `pipe_ref`.
    async fn has_live_lease(
        &self,
        pipe_ref: &str,
        holder: Option<&str>,
    ) -> Result<bool, EngineStoreError> {
        let _ = (pipe_ref, holder);
        Err(EngineStoreError::Unavailable)
    }

    /// `POST /engine/pipes/{metric}/read`: rows of an engine state pipe (`None`: none).
    /// The default (no instance behind the store) is [`EngineStoreError::Unavailable`].
    async fn read_pipe(
        &self,
        metric: &str,
        query: &EnginePipeQuery,
    ) -> Result<Option<Frame>, EngineStoreError> {
        let _ = (metric, query);
        Err(EngineStoreError::Unavailable)
    }
    /// `POST /engine/pipes/{metric}/write`: append (upsert for the upsert pipes) rows.
    async fn write_pipe(
        &self,
        metric: &str,
        docs: Vec<Doc>,
    ) -> Result<SuccessTuple, EngineStoreError> {
        let _ = (metric, docs);
        Err(EngineStoreError::Unavailable)
    }
    /// `POST /engine/pipes/{metric}/clear`: delete the rows matching the query.
    async fn clear_pipe(
        &self,
        metric: &str,
        query: &EnginePipeQuery,
    ) -> Result<SuccessTuple, EngineStoreError> {
        let _ = (metric, query);
        Err(EngineStoreError::Unavailable)
    }
    /// `GET /engine/pipes/{metric}/exists`.
    async fn pipe_exists(&self, metric: &str) -> Result<bool, EngineStoreError> {
        let _ = metric;
        Err(EngineStoreError::Unavailable)
    }
    /// The persisted events of a run with `seq > after_seq`, at or after `since` (their `ts`),
    /// ordered by `seq`: what `GET /engine/runs/{run_id}/events/stream` tails.
    async fn run_events(
        &self,
        run_id: &str,
        after_seq: Option<i64>,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<EngineRunEvent>, EngineStoreError> {
        let _ = (run_id, after_seq, since);
        Err(EngineStoreError::Unavailable)
    }
}

/// Why an engine-pipe primitive could not run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineStoreError {
    /// The store keeps no state pipes (the in-memory backend): `501`.
    Unavailable,
    /// The instance failed: `500` with the message.
    Failed(String),
}

impl std::fmt::Display for EngineStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineStoreError::Unavailable => f.write_str(
                "This server keeps no engine state pipes (no instance-backed engine store).",
            ),
            EngineStoreError::Failed(m) => f.write_str(m),
        }
    }
}

#[derive(Debug, Default)]
struct MemoryEngineData {
    ledger: Vec<LedgerEntry>,
    cursors: IndexMap<(String, String), EdgeCursor>,
    states: IndexMap<String, EngineState>,
    runs: Vec<RunRecord>,
    events: Vec<EngineEvent>,
    leases: HashMap<String, (String, Instant)>,
}

/// An in-memory [`EngineBackend`] (tests and builds without an instance; `start api` uses
/// [`crate::engine_store::InstanceEngine`]). A child's parents are the parents of its edge
/// cursors. It keeps no state pipes, so the `/engine/pipes/*` primitives answer `501`.
#[derive(Debug, Default)]
pub struct MemoryEngine {
    data: Mutex<MemoryEngineData>,
}

impl MemoryEngine {
    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryEngineData> {
        self.data.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The number of recorded events (for tests).
    pub fn num_events(&self) -> usize {
        self.lock().events.len()
    }
}

#[async_trait]
impl EngineBackend for MemoryEngine {
    async fn append_ledger(&self, entries: Vec<LedgerEntry>) -> SuccessTuple {
        let n = entries.len();
        self.lock().ledger.extend(entries);
        SuccessTuple::ok(format!("Appended {n} ledger entries."))
    }

    async fn ledger_after(&self, child_ref: &str, after_seq: Option<i64>) -> Vec<LedgerEntry> {
        let data = self.lock();
        let parents: Vec<&String> = data
            .cursors
            .keys()
            .filter(|(_, c)| c == child_ref)
            .map(|(p, _)| p)
            .collect();
        data.ledger
            .iter()
            .filter(|e| parents.contains(&&e.pipe_ref))
            .filter(|e| after_seq.is_none_or(|s| e.seq > s))
            .cloned()
            .collect()
    }

    async fn put_cursors(&self, cursors: Vec<EdgeCursor>) -> SuccessTuple {
        let mut data = self.lock();
        let n = cursors.len();
        for c in cursors {
            data.cursors
                .insert((c.parent_ref.clone(), c.child_ref.clone()), c);
        }
        SuccessTuple::ok(format!("Upserted {n} cursors."))
    }

    async fn get_state(&self, pipe_ref: &str) -> Option<EngineState> {
        self.lock().states.get(pipe_ref).cloned()
    }

    async fn put_states(&self, states: Vec<EngineState>) -> SuccessTuple {
        let mut data = self.lock();
        let n = states.len();
        for s in states {
            data.states.insert(s.pipe_ref.clone(), s);
        }
        SuccessTuple::ok(format!("Upserted {n} states."))
    }

    async fn record_runs(&self, runs: Vec<RunRecord>) -> SuccessTuple {
        let n = runs.len();
        self.lock().runs.extend(runs);
        SuccessTuple::ok(format!("Recorded {n} runs."))
    }

    async fn get_runs(&self, filter: &RunsFilter) -> Result<Vec<RunRecord>, EngineStoreError> {
        let data = self.lock();
        // The runs that targeted or synced the pipe: a node row of it, or a target.
        let with_pipe: Option<std::collections::HashSet<&str>> =
            filter.pipe_ref.as_ref().map(|r| {
                data.runs
                    .iter()
                    .filter(|run| {
                        run.pipe_ref.as_deref() == Some(r.as_str())
                            || run_targets(run).iter().any(|t| t == r)
                    })
                    .map(|run| run.run_id.as_str())
                    .collect()
            });
        // A run's own record, or (older stores recorded only nodes) its rows as one.
        let mut runs: Vec<RunRecord> = data
            .runs
            .iter()
            .filter(|r| {
                (filter.run_id.is_some() || r.pipe_ref.is_none())
                    && (r.pipe_ref.is_some() || filter.keeps_run(r))
                    && filter.run_id.as_ref().is_none_or(|id| *id == r.run_id)
                    && with_pipe
                        .as_ref()
                        .is_none_or(|ids| ids.contains(r.run_id.as_str()))
            })
            .cloned()
            .collect();
        runs.sort_by_key(|r| std::cmp::Reverse(r.started));
        if let Some(limit) = filter.limit {
            let mut kept = 0;
            runs.retain(|r| {
                if r.pipe_ref.is_some() {
                    return true;
                }
                kept += 1;
                kept <= limit
            });
        }
        Ok(runs)
    }

    async fn record_events(&self, events: Vec<EngineEvent>) -> SuccessTuple {
        let n = events.len();
        self.lock().events.extend(events);
        SuccessTuple::ok(format!("Recorded {n} events."))
    }

    /// A run's events are numbered from 1 in the order they were recorded (as
    /// [`crate::engine_store::InstanceEngine`] numbers `POST /engine/events`).
    async fn run_events(
        &self,
        run_id: &str,
        after_seq: Option<i64>,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<EngineRunEvent>, EngineStoreError> {
        Ok(self
            .lock()
            .events
            .iter()
            .filter(|e| e.run_id == run_id)
            .enumerate()
            .map(|(i, e)| {
                EngineRunEvent::from_row(
                    &e.run_id,
                    i as i64 + 1,
                    e.created,
                    e.pipe_ref.clone(),
                    &e.event,
                    serde_json::to_value(&e.payload).unwrap_or(Json::Null),
                )
            })
            .filter(|e| after_seq.is_none_or(|s| e.seq > s))
            .filter(|e| since.is_none_or(|t| e.ts >= t))
            .collect())
    }

    async fn acquire_lease(
        &self,
        pipe_ref: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<bool, EngineStoreError> {
        let mut data = self.lock();
        let now = Instant::now();
        Ok(match data.leases.get(pipe_ref) {
            Some((h, expires)) if h != holder && *expires > now => false,
            _ => {
                data.leases
                    .insert(pipe_ref.to_string(), (holder.to_string(), now + ttl));
                true
            }
        })
    }

    async fn release_lease(&self, pipe_ref: &str, holder: &str) -> Result<bool, EngineStoreError> {
        let mut data = self.lock();
        Ok(match data.leases.get(pipe_ref) {
            Some((h, _)) if h == holder => {
                data.leases.remove(pipe_ref);
                true
            }
            _ => false,
        })
    }

    async fn has_live_lease(
        &self,
        pipe_ref: &str,
        holder: Option<&str>,
    ) -> Result<bool, EngineStoreError> {
        let data = self.lock();
        let now = Instant::now();
        Ok(match data.leases.get(pipe_ref) {
            Some((h, expires)) if *expires > now => holder.is_none_or(|expected| h == expected),
            _ => false,
        })
    }
}

// ------------------------------------------------------------------------------------------------
// Extra instances
// ------------------------------------------------------------------------------------------------

/// Resolves `instance_keys=` other than the server's own instance (`parse_instance_keys`).
pub trait InstanceResolver: Send + Sync {
    /// The connector for `keys`, or `None` (422 `Invalid instance keys.`).
    fn resolve(&self, keys: &str) -> Option<Arc<dyn InstanceConnector>>;

    /// The current `meerschaum:connectors` section, when the resolver follows the config files
    /// (connectors registered while the server runs, e.g. a new team's database). `None`: the
    /// section the server started with.
    fn connectors(&self) -> Option<Arc<meerschaum_core::Map>> {
        None
    }
}

/// What follows a change of teams outside the instance (5.1: a team's Grafana organization).
/// Best effort: a failure is reported in the answer's `notes`, never undone.
#[async_trait]
pub trait TeamEvents: Send + Sync {
    /// The team `old` was renamed (`POST /teams/{name}/rename`); `team` is its record under the
    /// new name (its attributes name what it owns outside the instance).
    async fn renamed(
        &self,
        _team: &meerschaum_core::access::Team,
        _old: &str,
    ) -> Result<(), String> {
        Ok(())
    }

    /// The team `team` (its record before deletion) was deleted (`DELETE /teams/{name}/delete`).
    async fn deleted(&self, _team: &meerschaum_core::access::Team) -> Result<(), String> {
        Ok(())
    }

    /// A team or its members changed through this server (registered, edited, a member added or
    /// removed): what depends on the teams' settings follows (5.1: the isolated teams' scopes).
    async fn changed(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Nothing follows.
#[derive(Debug, Default, Clone)]
pub struct NoTeamEvents;

impl TeamEvents for NoTeamEvents {}

/// Resolves nothing: only the server's own instance is served.
#[derive(Debug, Default, Clone)]
pub struct NoInstances;

impl InstanceResolver for NoInstances {
    fn resolve(&self, _keys: &str) -> Option<Arc<dyn InstanceConnector>> {
        None
    }
}

// ------------------------------------------------------------------------------------------------
// Interactive Public Grafana Dashboards (ADR 0017)
// ------------------------------------------------------------------------------------------------

/// One published interactive Grafana dashboard copy.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PublishedDashboard {
    /// The Meerschaum team name.
    pub team: String,
    /// The team's stable UUID.
    pub team_id: String,
    /// The dashboard UID.
    pub uid: String,
    /// The dashboard title in Grafana.
    pub title: String,
    /// The server-relative public URL (`/grafana/published/<team_id>/<uid>/d/<uid>/view?kiosk`).
    pub url: String,
}

/// The outcome of publishing or updating a public Grafana dashboard copy.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PublishOutcome {
    /// The Meerschaum team name.
    pub team: String,
    /// The team's stable UUID.
    pub team_id: String,
    /// The dashboard UID.
    pub uid: String,
    /// The server-relative public URL (`/grafana/published/<team_id>/<uid>/d/<uid>/view?kiosk`).
    pub url: String,
    /// Whether an existing published copy was replaced.
    pub replaced: bool,
}

/// Why a public Grafana dashboard operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DashboardError {
    /// HTTP status code (`400`, `403`, `404`, `409`, `422`, `502`, `503`).
    pub status: u16,
    /// User-facing explanation.
    pub message: String,
    /// `true` when `status == 409` because this team already owns a published copy of the
    /// requested UID and `overwrite` was `false` (distinct from an unrelated UID conflict or lock
    /// contention).
    pub existing_copy: bool,
}

impl DashboardError {
    /// A generic failure with HTTP `status` and `message`.
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            existing_copy: false,
        }
    }

    /// A `409 Conflict` indicating an owned public copy already exists and `overwrite` was false.
    pub fn existing(message: impl Into<String>) -> Self {
        Self {
            status: 409,
            message: message.into(),
            existing_copy: true,
        }
    }
}

/// Manages opt-in interactive public Grafana dashboards (`api:grafana:public_dashboards`).
/// Implemented by `meerschaum-web`; [`NoDashboardPublisher`] refuses every request when Grafana
/// publishing is disabled.
#[async_trait]
pub trait DashboardPublisher: Send + Sync {
    /// List published copies across the teams `username` manages (or only `team`).
    async fn list(
        &self,
        username: &str,
        team: Option<&str>,
    ) -> Result<Vec<PublishedDashboard>, DashboardError>;

    /// Check whether `uid` already has an owned published copy for `team` (or the user's sole
    /// configured team).
    async fn check_existing(
        &self,
        username: &str,
        team: Option<&str>,
        uid: &str,
    ) -> Result<Option<PublishedDashboard>, DashboardError>;

    /// Publish or update `uid` for `team` (or the user's sole configured team). When `overwrite`
    /// is `false` and an owned published copy already exists, fails with `409`
    /// (`existing_copy == true`).
    async fn publish(
        &self,
        username: &str,
        team: Option<&str>,
        uid: &str,
        overwrite: bool,
    ) -> Result<PublishOutcome, DashboardError>;

    /// Withdraw the published copy of `uid` for `team` (or the user's sole configured team).
    async fn withdraw(
        &self,
        username: &str,
        team: Option<&str>,
        uid: &str,
    ) -> Result<String, DashboardError>;
}

/// No Grafana dashboard publisher configured.
#[derive(Debug, Default, Clone)]
pub struct NoDashboardPublisher;

const NO_DASHBOARD_PUBLISHER: &str = "Grafana dashboard publishing is not enabled on this server.";

#[async_trait]
impl DashboardPublisher for NoDashboardPublisher {
    async fn list(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> Result<Vec<PublishedDashboard>, DashboardError> {
        Err(DashboardError::new(404, NO_DASHBOARD_PUBLISHER))
    }

    async fn check_existing(
        &self,
        _: &str,
        _: Option<&str>,
        _: &str,
    ) -> Result<Option<PublishedDashboard>, DashboardError> {
        Err(DashboardError::new(404, NO_DASHBOARD_PUBLISHER))
    }

    async fn publish(
        &self,
        _: &str,
        _: Option<&str>,
        _: &str,
        _: bool,
    ) -> Result<PublishOutcome, DashboardError> {
        Err(DashboardError::new(404, NO_DASHBOARD_PUBLISHER))
    }

    async fn withdraw(&self, _: &str, _: Option<&str>, _: &str) -> Result<String, DashboardError> {
        Err(DashboardError::new(404, NO_DASHBOARD_PUBLISHER))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_leases() {
        let e = MemoryEngine::default();
        assert!(
            e.acquire_lease("p", "a", Duration::from_secs(60))
                .await
                .unwrap()
        );
        assert!(
            !e.acquire_lease("p", "b", Duration::from_secs(60))
                .await
                .unwrap()
        );
        assert!(
            e.acquire_lease("p", "a", Duration::from_secs(60))
                .await
                .unwrap()
        );
        assert!(!e.release_lease("p", "b").await.unwrap());
        assert!(e.release_lease("p", "a").await.unwrap());
        assert!(
            e.acquire_lease("p", "b", Duration::from_millis(0))
                .await
                .unwrap()
        );
        assert!(
            e.acquire_lease("p", "a", Duration::from_secs(1))
                .await
                .unwrap()
        );
    }
}
