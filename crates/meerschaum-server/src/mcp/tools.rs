//! The built-in MCP tool handlers (`meerschaum/mcp/_tools.py`).
//!
//! Handlers return a [`Value`]; the dispatcher renders it as the `content` text block
//! (`json.dumps(result, indent=2)`) and, when the tool declares an output schema, as
//! `structuredContent`. A failure is a [`ToolError`], reported to the model as
//! `"{ExceptionType}: {message}"` like v4's `except Exception as e` handler.

use std::sync::Arc;

use chrono::TimeDelta;
use indexmap::IndexMap;
use meerschaum_connector::{DataQuery, DateBound, InstanceConnector, PipesKeys, PipesKeysQuery};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::serialize::GeometryFormat;
use meerschaum_kernel::value::DateTimeValue;

use super::protocol::{decode_cursor, encode_cursor, map_of, paginate, s};
use super::registry::builtin;
use super::security;
use super::{Caller, McpServer, SqlReadError};
use crate::access::{self, Access, rules::LockOp};
use crate::error::ApiError;
use crate::pipe_methods::{self, SyncKwargs, SyncPayload};
use crate::serialize::{DataJsonOptions, DateUnit, data_to_json};
use crate::state::{AppState, hydrate, normalize_location, pipe_attributes};

/// A failed tool call: the Python exception type and its message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolError {
    /// `PermissionError`, `ValueError`, `TypeError`, ...
    pub kind: &'static str,
    /// `str(e)`.
    pub message: String,
    /// The tool refused one of its arguments (reported as "Invalid arguments"), as opposed to
    /// failing while it ran.
    pub invalid_argument: bool,
}

impl ToolError {
    /// `PermissionError(message)`.
    pub fn permission(message: impl Into<String>) -> ToolError {
        ToolError {
            kind: "PermissionError",
            message: message.into(),
            invalid_argument: false,
        }
    }

    /// `ValueError(message)`.
    pub fn value(message: impl Into<String>) -> ToolError {
        ToolError {
            kind: "ValueError",
            message: message.into(),
            invalid_argument: false,
        }
    }

    /// `TypeError(message)` raised while the tool runs: reported as `TypeError: {message}`.
    pub fn type_error(message: impl Into<String>) -> ToolError {
        ToolError {
            kind: "TypeError",
            message: message.into(),
            invalid_argument: false,
        }
    }

    /// An argument the tool refuses (`TypeError(message)`): reported as
    /// `Invalid arguments for '{tool}': {message}`.
    pub fn invalid_argument(message: impl Into<String>) -> ToolError {
        ToolError {
            invalid_argument: true,
            ..ToolError::type_error(message)
        }
    }

    /// Any other failure.
    pub fn other(message: impl Into<String>) -> ToolError {
        ToolError {
            kind: "Exception",
            message: message.into(),
            invalid_argument: false,
        }
    }
}

fn api_error_str(e: &ApiError) -> String {
    let detail = match &e.detail {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
        None => "Internal Server Error".into(),
    };
    // `str(APIPermissionError(msg))` is the message; `str(HTTPException)` is
    // `"{status_code}: {detail}"`.
    if e.status.as_u16() == 403 {
        detail
    } else {
        format!("{}: {detail}", e.status.as_u16())
    }
}

/// The caller's access: over HTTP its effective permissions, teams and visibility;
/// over stdio (and under `--no-auth`) everything (local trust).
pub async fn caller_access(cx: &ToolCx<'_>) -> Result<Access, ToolError> {
    match (&cx.caller.principal, cx.caller.api) {
        (Some(principal), true) => {
            access::access_of(cx.state, principal.clone(), &cx.caller.scopes)
                .await
                .map_err(|e| ToolError::permission(api_error_str(&e)))
        }
        _ => Ok(Access::everything()),
    }
}

/// Run `future` for the isolated team that owns `pipe` when the caller acts for one (5.1): a
/// caller in several isolated teams syncs a pipe of one of them with that team's workers.
async fn for_pipe_team<F: std::future::Future>(
    cx: &ToolCx<'_>,
    pipe: &Pipe,
    future: F,
) -> F::Output {
    if !cx.caller.api {
        return future.await;
    }
    let Ok(caller) = caller_access(cx).await else {
        return future.await;
    };
    let team = access::PipeAccess::of_pipe(pipe).team_name();
    let acting = access::acting_for(cx.state, &caller, Some(&team));
    meerschaum_connector::acting_team::scope(acting, future).await
}

/// A pipe the caller cannot see, as the tools report it (a pipe that does not exist).
fn hidden(pipe: &Pipe) -> ToolError {
    ToolError::value(format!("{pipe} was not found."))
}

/// The context of a tool call.
pub struct ToolCx<'a> {
    /// The MCP server.
    pub server: &'a McpServer,
    /// The API state (instance connectors, config, actions).
    pub state: &'a AppState,
    /// The caller.
    pub caller: &'a Caller,
}

/// `args.get(key) or None`.
fn truthy_arg<'a>(args: &'a Map, key: &str) -> Option<&'a Value> {
    args.get(key).filter(|v| v.truthy())
}

fn str_arg(args: &Map, key: &str) -> Option<String> {
    truthy_arg(args, key).map(Value::py_str)
}

fn map_arg(args: &Map, key: &str) -> Option<Map> {
    truthy_arg(args, key).and_then(|v| v.as_map().cloned())
}

fn list_arg(args: &Map, key: &str) -> Vec<String> {
    match truthy_arg(args, key) {
        Some(Value::List(items)) => items.iter().map(Value::py_str).collect(),
        Some(other) => vec![other.py_str()],
        None => Vec::new(),
    }
}

/// `pipe.target`.
pub fn target(pipe: &Pipe) -> String {
    pipe.target(None).unwrap_or_else(|_| pipe.target_legacy())
}

fn is_protected(t: &str) -> bool {
    crate::sql_guard::PROTECTED_TABLES.contains(&t)
}

/// The instance connector for `instance_keys`: the API's instance permissions over HTTP
/// (`check_instance_keys`), any resolvable instance over stdio.
pub fn connector(
    cx: &ToolCx<'_>,
    instance_keys: Option<&str>,
) -> Result<Arc<dyn InstanceConnector>, ToolError> {
    if cx.caller.api {
        // The caller's teams decide which instances they may name, and their default (5.1).
        let keys = cx
            .caller
            .scope_instance(cx.state, instance_keys)
            .map_err(ToolError::permission)?;
        return cx
            .state
            .get_api_connector(keys.as_deref())
            .map_err(|e| ToolError::permission(api_error_str(&e)));
    }
    let default = cx.state.config.instance_keys.as_str();
    match instance_keys {
        None => Ok(cx.state.instance()),
        Some(k) if k == default || k == cx.state.instance().connector_keys() => {
            Ok(cx.state.instance())
        }
        Some(k) => cx
            .state
            .resolver
            .resolve(k)
            .ok_or_else(|| ToolError::value(format!("Invalid instance keys '{k}'."))),
    }
}

fn build_pipe(
    cx: &ToolCx<'_>,
    conn: &Arc<dyn InstanceConnector>,
    connector_keys: &str,
    metric_key: &str,
    location_key: Option<&str>,
    parameters: Option<Map>,
) -> Result<Pipe, ToolError> {
    let mut b = Pipe::builder(connector_keys, metric_key)
        .location(location_key)
        .instance(&conn.connector_keys())
        .defaults(cx.state.config.pipe_defaults.clone());
    if let Some(p) = parameters {
        b = b.parameters(p);
    }
    b.build().map_err(|e| ToolError::value(e.to_string()))
}

fn location_of(args: &Map) -> Option<String> {
    match args.get("location_key") {
        None | Some(Value::Null) => None,
        Some(Value::Str(s)) if s == "None" || s.is_empty() || s == "null" => None,
        Some(other) => Some(other.py_str()),
    }
}

/// The refusal of the internal `mrsm` connector keys (saved Pipelines' registrations, the
/// engine's state): the pipe tools never reach them, like the HTTP pipe routes
/// (`refuse_mrsm_connector`). Pipelines have their own tools.
fn refuse_internal_keys(connector_keys: &str) -> Result<(), ToolError> {
    match meerschaum_connector_api::routes::refuse_mrsm_connector(connector_keys) {
        Some((_, detail)) => Err(ToolError::permission(detail)),
        None => Ok(()),
    }
}

/// `_resolve_pipe(args)`: the addressed pipe with its registered parameters, refusing
/// protected targets and the internal `mrsm` connector keys.
pub async fn resolve_pipe(
    cx: &ToolCx<'_>,
    args: &Map,
) -> Result<(Arc<dyn InstanceConnector>, Pipe), ToolError> {
    let lk = location_of(args);
    let ik = str_arg(args, "instance_keys");
    let ck = args
        .get("connector_keys")
        .map(Value::py_str)
        .unwrap_or_default();
    refuse_internal_keys(&ck)?;
    let conn = connector(cx, ik.as_deref())?;
    let mk = args
        .get("metric_key")
        .map(Value::py_str)
        .unwrap_or_default();
    let mut pipe = build_pipe(cx, &conn, &ck, &mk, lk.as_deref(), None)?;
    let hydrated = hydrate(&conn, &mut pipe)
        .await
        .map_err(|e| ToolError::other(api_error_str(&e)))?;
    check_protected_target(&pipe)?;
    // Over HTTP: only the pipes the caller can see.
    if cx.caller.api {
        let caller = caller_access(cx).await?;
        let pipe_access = caller.for_instance(cx.state, pipe.instance_keys());
        if (!hydrated && pipe_access.needs_authoritative_registration())
            || !pipe_access.can_see_pipe(&pipe)
        {
            return Err(hidden(&pipe));
        }
        if !caller.is_admin() {
            let index = access::pipe_index(cx.state, ik.as_deref())
                .await
                .map_err(|e| ToolError::other(api_error_str(&e)))?;
            access::guard::check_pipe_target(
                conn.as_ref(),
                &pipe,
                &index.hidden_targets(cx.state, &caller),
            )
            .map_err(|_| hidden(&pipe))?;
        }
    }
    Ok((conn, pipe))
}

/// [`resolve_pipe`] for a pipe the caller may change (refusing `op` under the pipe's locks).
pub async fn resolve_editable(
    cx: &ToolCx<'_>,
    args: &Map,
    op: Option<LockOp>,
) -> Result<(Arc<dyn InstanceConnector>, Pipe), ToolError> {
    let (conn, pipe) = resolve_pipe(cx, args).await?;
    if cx.caller.api {
        let caller = caller_access(cx).await?;
        if !caller.can_edit_pipe(cx.state, &pipe) {
            return Err(ToolError::permission(
                access::not_editable(&pipe).detail_text(),
            ));
        }
    }
    if let Some(op) = op
        && let Some(e) = access::guard::lock_conflict(&pipe, op)
    {
        return Err(ToolError::permission(e.detail_text()));
    }
    Ok((conn, pipe))
}

fn check_protected_target(pipe: &Pipe) -> Result<(), ToolError> {
    let t = target(pipe);
    if is_protected(&t) {
        return Err(ToolError::permission(format!(
            "Refusing to access protected table '{t}'."
        )));
    }
    Ok(())
}

/// `json_serialize_value` of a sync time or bound.
pub fn bound_value(b: &Option<DateBound>) -> Value {
    match b {
        None => Value::Null,
        Some(DateBound::Int(i)) => Value::Int(*i),
        // `dt.isoformat() + ('Z' if naive else '')`.
        Some(DateBound::Datetime(dt)) => {
            let iso = dt.isoformat();
            if dt.tz.is_none() {
                s(format!("{iso}Z"))
            } else {
                s(iso)
            }
        }
    }
}

/// `_pipe_summary(pipe)`.
pub async fn pipe_summary(conn: &Arc<dyn InstanceConnector>, pipe: &Pipe) -> Value {
    let dtypes =
        meerschaum_connector::pipe_ops::get_dtypes(conn.as_ref(), pipe, pipe.parameters(), true)
            .await
            .unwrap_or_default();
    let tags = match pipe.tags() {
        Value::Null => Value::List(Vec::new()),
        t => t,
    };
    Value::Map(map_of([
        ("connector_keys", s(pipe.connector_keys())),
        ("metric_key", s(pipe.metric_key())),
        (
            "location_key",
            pipe.location_key().map(s).unwrap_or_default(),
        ),
        ("instance_keys", s(pipe.instance_keys())),
        ("tags", tags),
        ("columns", Value::Map(pipe.columns())),
        (
            "dtypes",
            Value::Map(
                dtypes
                    .into_iter()
                    .map(|(k, v)| (k, Value::Str(v)))
                    .collect(),
            ),
        ),
    ]))
}

/// `mrsm.get_pipes(as_list=True, ...)` on a connector: the pipes in the pipes dictionary's
/// order (grouped by connector keys, then metric key).
pub async fn get_pipes(
    cx: &ToolCx<'_>,
    conn: &Arc<dyn InstanceConnector>,
    query: &PipesKeysQuery,
) -> Result<Vec<Pipe>, ToolError> {
    type Grouped = IndexMap<String, IndexMap<String, Vec<Pipe>>>;
    let mut grouped: Grouped = IndexMap::new();
    // Over HTTP: only the pipes the caller can see.
    let caller = if cx.caller.api {
        Some(caller_access(cx).await?)
    } else {
        None
    };
    let access = match &caller {
        Some(caller) => Some(
            caller
                .for_listing(cx.state, Some(&conn.connector_keys()))
                .await
                .map_err(|e| ToolError::other(api_error_str(&e)))?,
        ),
        None => None,
    };
    let authoritative = access
        .as_ref()
        .is_some_and(access::InstanceAccess::needs_authoritative_registration);
    let keys: Vec<_> = if authoritative {
        conn.registered_pipes(query)
            .await
            .map_err(|e| ToolError::other(e.to_string()))?
    } else {
        match conn
            .fetch_pipes_keys(query)
            .await
            .map_err(|e| ToolError::other(e.to_string()))?
        {
            PipesKeys::List(entries) => entries.into_iter().map(|entry| (None, entry)).collect(),
            PipesKeys::Dict(entries) => entries
                .into_iter()
                .map(|(id, entry)| (Some(id), entry))
                .collect(),
        }
    };
    for (identity, entry) in keys {
        let lk = normalize_location(entry.location_key.as_deref());
        let params = match &entry.extra {
            Some(Value::Map(m)) => Some(m.clone()),
            Some(Value::Str(st)) => match Value::from_json_str(st) {
                Ok(Value::Map(m)) => Some(m),
                _ => None,
            },
            _ => None,
        };
        let has_params = params.is_some();
        let pipe = if authoritative {
            cx.state
                .registered_handle(conn, identity, &entry, lk.as_deref())
                .await
                .map_err(|e| ToolError::other(api_error_str(&e)))?
                .pipe
                .clone()
        } else {
            let mut pipe = build_pipe(
                cx,
                conn,
                &entry.connector_keys,
                &entry.metric_key,
                lk.as_deref(),
                params,
            )?;
            if !has_params {
                hydrate(conn, &mut pipe)
                    .await
                    .map_err(|e| ToolError::other(api_error_str(&e)))?;
            }
            pipe
        };
        if access
            .as_ref()
            .is_some_and(|access| !access.can_see_pipe(&pipe))
        {
            continue;
        }
        grouped
            .entry(entry.connector_keys.clone())
            .or_default()
            .entry(entry.metric_key.clone())
            .or_default()
            .push(pipe);
    }
    Ok(grouped
        .into_values()
        .flat_map(|m| m.into_values().flatten())
        .collect())
}

fn parse_location_filter(l: &str) -> Option<String> {
    normalize_location(Some(l))
}

/// `_clamp_limit(value)`: `int(value)` within `[1, MAX_ROW_LIMIT]`, else the default.
fn clamp_limit(v: Option<&Value>) -> i64 {
    let b = builtin();
    let n = match v {
        None => return b.default_row_limit,
        Some(Value::Int(i)) => *i,
        Some(Value::Bool(x)) => i64::from(*x),
        Some(Value::Float(f)) if f.is_finite() => f.trunc() as i64,
        Some(Value::Str(st)) => match st.trim().replace('_', "").parse::<i64>() {
            Ok(i) => i,
            Err(_) => return b.default_row_limit,
        },
        _ => return b.default_row_limit,
    };
    n.clamp(1, b.max_row_limit)
}

fn tuple_value(t: &SuccessTuple) -> Value {
    Value::Map(map_of([
        ("success", Value::Bool(t.success)),
        ("message", s(t.message.clone())),
    ]))
}

async fn bound_arg(
    cx: &ToolCx<'_>,
    conn: &Arc<dyn InstanceConnector>,
    pipe: &Pipe,
    args: &Map,
    key: &str,
) -> Result<Option<DateBound>, ToolError> {
    let Some(v) = truthy_arg(args, key) else {
        return Ok(None);
    };
    let raw = v.py_str();
    pipe_methods::parse_date_bound(conn, pipe, Some(&raw), &cx.state.config.pipe_defaults)
        .await
        .map_err(|e| ToolError::other(api_error_str(&e)))
}

/// Pipe data as JSON records (`to_json(df, orient='records')` with v4's defaults).
fn frame_records(df: Option<meerschaum_kernel::Frame>) -> Vec<Value> {
    let Some(df) = df else {
        return Vec::new();
    };
    let opts = DataJsonOptions {
        epoch: false,
        date_unit: DateUnit::Us,
        double_precision: 15,
        geometry_format: GeometryFormat::GeoJson,
    };
    match Value::from_json_str(&data_to_json(&df, &opts)) {
        Ok(Value::List(rows)) => rows,
        _ => Vec::new(),
    }
}

fn page_of(records: Vec<Value>, offset: usize, limit: usize) -> Value {
    let end = (offset + limit).min(records.len());
    let start = offset.min(end);
    let window: Vec<Value> = records[start..end].to_vec();
    let has_more = records.len() > offset + limit;
    let count = window.len();
    Value::Map(map_of([
        ("rows", Value::List(window)),
        (
            "count",
            Value::Int(i64::try_from(count).unwrap_or(i64::MAX)),
        ),
        (
            "next_cursor",
            if has_more {
                s(encode_cursor(offset + count))
            } else {
                Value::Null
            },
        ),
    ]))
}

/// Dispatch a built-in tool.
pub fn call<'a>(
    name: &'a str,
    args: &'a Map,
    cx: &'a ToolCx<'_>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, ToolError>> + Send + 'a>> {
    // Registration enters another tracked worker with its original HTTP source on this
    // task. Select its future before polling the other built-in tools' large dispatch frame.
    match name {
        "register_pipe" => Box::pin(register_pipe(args, cx)),
        _ => Box::pin(call_builtin(name, args, cx)),
    }
}

async fn call_builtin(name: &str, args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    match name {
        "list_pipes" => list_pipes(args, cx).await,
        "get_pipe_attributes" => {
            let (conn, pipe) = resolve_pipe(cx, args).await?;
            let attrs = pipe_attributes(&conn, &pipe)
                .await
                .map_err(|e| ToolError::other(api_error_str(&e)))?;
            Ok(Value::Map(map_of([("attributes", Value::Map(attrs))])))
        }
        "get_pipe_stats" => get_pipe_stats(args, cx).await,
        "get_pipe_data" => get_pipe_data(args, cx).await,
        "edit_pipe" => edit_pipe(args, cx).await,
        "sync_pipe" => {
            let (conn, pipe) = resolve_editable(cx, args, Some(LockOp::Sync)).await?;
            let parents = depth_arg(args, "parents")?;
            let children = depth_arg(args, "children")?;
            if (parents.is_some() || children.is_some()) && cx.caller.api {
                // The traversal may reach pipes the caller may not change.
                let caller = caller_access(cx).await?;
                if !caller.is_admin() {
                    let index = access::pipe_index(cx.state, Some(&conn.connector_keys()))
                        .await
                        .map_err(|e| ToolError::other(api_error_str(&e)))?;
                    let caller = caller.for_instance(cx.state, &index.instance_keys);
                    let blocked = index.pipes.iter().any(|p| {
                        !caller.can_edit(&p.parameters)
                            && !access::Locks::from_parameters(&p.parameters)
                                .contains(access::Lock::Sync)
                    });
                    if blocked {
                        return Err(ToolError::permission(
                            "Syncing a pipe with its parents or children is not available \
                             while this instance has pipes you may not change: sync the pipes \
                             one by one, or run a saved Pipeline.",
                        ));
                    }
                }
            }
            let res = for_pipe_team(cx, &pipe, async {
                if parents.is_none() && children.is_none() {
                    cx.server
                        .backend
                        .sync_pipe(&pipe, str_arg(args, "begin"), str_arg(args, "end"))
                        .await
                } else {
                    cx.server
                        .backend
                        .sync_pipe_graph(
                            &pipe,
                            str_arg(args, "begin"),
                            str_arg(args, "end"),
                            parents,
                            children,
                        )
                        .await
                }
            })
            .await;
            Ok(tuple_value(&res))
        }
        "sync_documents" => {
            let (conn, pipe) = resolve_editable(cx, args, Some(LockOp::Sync)).await?;
            let admission = if cx.caller.api {
                let headers = crate::executor::context::request_headers().ok_or_else(|| {
                    ToolError::permission("Document sync lost its original HTTP credential.")
                })?;
                Some(crate::routes::pipes::document_admission(
                    cx.state, headers, &pipe,
                ))
            } else {
                None
            };
            let docs = match args.get("documents") {
                Some(v) if v.truthy() => crate::json::from_core(v),
                _ => serde_json::Value::Array(Vec::new()),
            };
            let started = std::time::Instant::now();
            let registration = meerschaum_connector::sync_metrics::observed_registration(&pipe);
            let res = pipe_methods::sync_with_admission(
                &conn,
                &pipe,
                &SyncPayload::Json(docs),
                &SyncKwargs {
                    special_dtypes: Map::new(),
                    check_existing: true,
                    force: false,
                    workers: None,
                    replace: false,
                    begin: Default::default(),
                    end: Default::default(),
                    params: None,
                },
                &cx.state.config.pipe_defaults,
                admission,
            )
            .await
            .map_err(|error| ToolError::permission(api_error_str(&error)))?;
            // The pipe's sync status, like a data post.
            crate::routes::sync_status::record_server_sync(
                &conn,
                &pipe,
                &res,
                started,
                registration,
            );
            Ok(tuple_value(&res))
        }
        "verify_pipe" => {
            let (_, pipe) = resolve_editable(cx, args, Some(LockOp::Sync)).await?;
            let res = for_pipe_team(
                cx,
                &pipe,
                cx.server
                    .backend
                    .verify_pipe(&pipe, str_arg(args, "begin"), str_arg(args, "end")),
            )
            .await;
            Ok(tuple_value(&res))
        }
        "deduplicate_pipe" | "clear_pipe" => {
            let op = if name == "clear_pipe" {
                LockOp::Clear
            } else {
                LockOp::Deduplicate
            };
            let (conn, pipe) = resolve_editable(cx, args, Some(op)).await?;
            let query = DataQuery {
                begin: bound_arg(cx, &conn, &pipe, args, "begin").await?,
                end: bound_arg(cx, &conn, &pipe, args, "end").await?,
                params: map_arg(args, "params"),
                ..Default::default()
            };
            let res = if name == "clear_pipe" {
                mutate_http(
                    cx,
                    &conn,
                    &pipe,
                    crate::routes::pipes::mutation::Operation::Clear,
                    conn.clear_pipe(&pipe, &query),
                )
                .await?
            } else {
                mutate_http(
                    cx,
                    &conn,
                    &pipe,
                    crate::routes::pipes::mutation::Operation::Deduplicate,
                    conn.deduplicate_pipe(&pipe, &query),
                )
                .await?
            };
            Ok(tuple_value(&res))
        }
        "drop_pipe" => {
            let (conn, pipe) = resolve_editable(cx, args, Some(LockOp::Drop)).await?;
            Ok(tuple_value(
                &mutate_http(
                    cx,
                    &conn,
                    &pipe,
                    crate::routes::pipes::mutation::Operation::Drop,
                    conn.drop_pipe(&pipe),
                )
                .await?,
            ))
        }
        "delete_pipe" => {
            let (conn, pipe) = resolve_editable(cx, args, Some(LockOp::Delete)).await?;
            let res = mutate_http(
                cx,
                &conn,
                &pipe,
                crate::routes::pipes::mutation::Operation::Delete,
                conn.delete_pipe(&pipe),
            )
            .await?;
            cx.state.access_cache().forget_pipes();
            Ok(tuple_value(&res))
        }
        "read_sql" => read_sql(args, cx).await,
        "execute_action" => execute_action(args, cx).await,
        "list_pipelines" => super::pipelines::list_pipelines(args, cx).await,
        "plan_pipeline" => super::pipelines::plan_pipeline(args, cx).await,
        "sync_pipeline" => super::pipelines::sync_pipeline(args, cx).await,
        "list_runs" => super::pipelines::list_runs(args, cx).await,
        "get_run" => super::pipelines::get_run(args, cx).await,
        "list_jobs" => super::pipelines::list_jobs(args, cx).await,
        "get_job_logs" => super::pipelines::get_job_logs(args, cx).await,
        "list_connectors" => super::pipelines::list_connectors(args, cx).await,
        other => Err(ToolError::other(format!("Unknown tool: '{other}'."))),
    }
}

/// A `parents` / `children` argument: `true` (every generation) or a positive number of
/// generations; `false`, `0` and null are no traversal.
fn depth_arg(args: &Map, key: &str) -> Result<Option<Value>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true)) => Ok(Some(Value::Bool(true))),
        Some(Value::Int(0)) => Ok(None),
        Some(Value::Int(n)) if *n > 0 => Ok(Some(Value::Int(*n))),
        Some(other) => Err(ToolError::invalid_argument(format!(
            "`{key}` must be true or a positive number of generations, got {}.",
            other.py_str()
        ))),
    }
}

async fn list_pipes(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    let ik = str_arg(args, "instance_keys");
    let conn = connector(cx, ik.as_deref())?;
    let query = PipesKeysQuery {
        connector_keys: list_arg(args, "connector_keys"),
        metric_keys: list_arg(args, "metric_keys"),
        location_keys: list_arg(args, "location_keys")
            .iter()
            .map(|l| parse_location_filter(l))
            .collect(),
        tags: list_arg(args, "tags"),
        params: None,
    };
    // Internal `mrsm` pipes (saved Pipelines' registrations) are never listed.
    let pipes: Vec<Pipe> = get_pipes(cx, &conn, &query)
        .await?
        .into_iter()
        .filter(|p| !is_protected(&target(p)) && p.connector_keys() != "mrsm")
        .collect();
    let b = builtin();
    let (page, next) = paginate(
        &pipes,
        args.get("cursor"),
        b.default_page_size,
        b.max_cursor_offset,
    )
    .map_err(ToolError::value)?;
    let mut summaries = Vec::with_capacity(page.len());
    for p in &page {
        summaries.push(pipe_summary(&conn, p).await);
    }
    Ok(Value::Map(map_of([
        ("pipes", Value::List(summaries)),
        ("count", Value::Int(page.len() as i64)),
        ("total", Value::Int(pipes.len() as i64)),
        ("next_cursor", next.map(Value::Str).unwrap_or_default()),
    ])))
}

/// `pipe.get_bound_time()` (`core/Pipe/_verify.py`).
async fn get_bound_time(
    cx: &ToolCx<'_>,
    conn: &Arc<dyn InstanceConnector>,
    pipe: &Pipe,
) -> Result<Value, ToolError> {
    const SUFFIXES: &[&str] = &["minutes", "hours", "days", "weeks", "years", "seconds"];
    let verify = pipe
        .parameters()
        .get("verify")
        .and_then(Value::as_map)
        .cloned()
        .unwrap_or_default();
    // PARITY: the first matching key in the dict's order wins, not the documented priority
    // (`_verify.py:575`).
    let found = verify.iter().find_map(|(k, v)| {
        let suffix = k.strip_prefix("bound_")?;
        SUFFIXES
            .contains(&suffix)
            .then(|| (suffix.to_string(), v.clone()))
    });
    let Some((suffix, value)) = found else {
        return Ok(Value::Null);
    };
    if value.is_null() {
        return Ok(Value::Null);
    }
    let Some(dt_col) = pipe.column("datetime") else {
        // The interval is the raw value, but there is no sync time without a datetime column.
        return Ok(Value::Null);
    };
    let defaults = &cx.state.config.pipe_defaults;
    let dtypes =
        meerschaum_connector::pipe_ops::get_dtypes(conn.as_ref(), pipe, pipe.parameters(), true)
            .await
            .unwrap_or_default();
    let dt_typ = dtypes
        .get(&dt_col)
        .cloned()
        .unwrap_or_else(|| "datetime".into());
    enum Interval {
        Int(i64),
        Delta(TimeDelta),
    }
    let interval = if dt_typ.to_lowercase().contains("int") {
        let n = match &value {
            Value::Int(i) => *i,
            Value::Float(f) => f.trunc() as i64,
            Value::Bool(b) => i64::from(*b),
            Value::Str(st) => st.trim().parse::<i64>().map_err(|_| {
                ToolError::value(format!("invalid literal for int() with base 10: '{st}'"))
            })?,
            other => {
                return Err(ToolError::type_error(format!(
                    "int() argument must be a string, a bytes-like object or a real number, \
                     not '{}'",
                    other.type_name()
                )));
            }
        };
        Interval::Int(n)
    } else {
        if suffix == "years" {
            // PARITY: `timedelta(years=...)` raises (`_verify.py:596`).
            return Err(ToolError::type_error(
                "'years' is an invalid keyword argument for __new__()",
            ));
        }
        let amount = match &value {
            Value::Int(i) => *i as f64,
            Value::Float(f) => *f,
            Value::Bool(b) => f64::from(u8::from(*b)),
            other => {
                return Err(ToolError::type_error(format!(
                    "unsupported type for timedelta {suffix} component: {}",
                    other.type_name()
                )));
            }
        };
        let seconds_per = match suffix.as_str() {
            "minutes" => 60.0,
            "hours" => 3600.0,
            "days" => 86400.0,
            "weeks" => 604_800.0,
            _ => 1.0,
        };
        let micros = (amount * seconds_per * 1e6).round() as i64;
        Interval::Delta(TimeDelta::microseconds(micros))
    };
    let sync_time = pipe_methods::get_sync_time(conn, pipe, None, true, false, defaults)
        .await
        .map_err(|e| ToolError::other(api_error_str(&e)))?;
    let Some(sync_time) = sync_time else {
        return Ok(Value::Null);
    };
    let oldest = pipe_methods::get_sync_time(conn, pipe, None, false, false, defaults)
        .await
        .map_err(|e| ToolError::other(api_error_str(&e)))?;
    let max_days = meerschaum_core::static_config::static_config()
        .pipes
        .max_bound_time_days;
    let bound = match (&sync_time, &interval) {
        (DateBound::Int(i), Interval::Int(n)) => DateBound::Int(i - n),
        (DateBound::Datetime(dt), Interval::Delta(d)) => DateBound::Datetime(DateTimeValue {
            utc: dt.utc - *d,
            tz: dt.tz.clone(),
        }),
        _ => {
            return Err(ToolError::type_error(
                "unsupported operand type(s) for -: the sync time and the bound interval",
            ));
        }
    };
    let (greater, extreme) = match (&bound, &oldest, &sync_time) {
        (DateBound::Int(b), Some(DateBound::Int(o)), _) => (b > o, false),
        (DateBound::Datetime(b), Some(DateBound::Datetime(o)), DateBound::Datetime(st)) => {
            (b.utc > o.utc, (st.utc - o.utc) >= TimeDelta::days(max_days))
        }
        _ => (false, false),
    };
    Ok(if greater || extreme {
        bound_value(&Some(bound))
    } else {
        Value::Null
    })
}

async fn get_pipe_stats(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    let (conn, pipe) = resolve_pipe(cx, args).await?;
    let params = map_arg(args, "params");
    let exists = conn
        .pipe_exists(&pipe)
        .await
        .map_err(|e| ToolError::other(e.to_string()))?;
    let mut stats = map_of([
        ("exists", Value::Bool(exists)),
        ("target", s(target(&pipe))),
        ("rowcount", Value::Null),
        ("newest_sync_time", Value::Null),
        ("oldest_sync_time", Value::Null),
        ("bound_time", Value::Null),
        ("columns_types", Value::Null),
    ]);
    if !exists {
        return Ok(Value::Map(stats));
    }
    let defaults = &cx.state.config.pipe_defaults;
    let begin = bound_arg(cx, &conn, &pipe, args, "begin").await?;
    let end = bound_arg(cx, &conn, &pipe, args, "end").await?;
    let rowcount =
        pipe_methods::get_rowcount(&conn, &pipe, begin, end, params.clone(), false, false).await;
    stats.insert("rowcount".into(), Value::Int(rowcount));
    for (key, newest) in [("newest_sync_time", true), ("oldest_sync_time", false)] {
        let st =
            pipe_methods::get_sync_time(&conn, &pipe, params.as_ref(), newest, false, defaults)
                .await
                .map_err(|e| ToolError::other(api_error_str(&e)))?;
        stats.insert(key.into(), bound_value(&st));
    }
    stats.insert("bound_time".into(), get_bound_time(cx, &conn, &pipe).await?);
    let types = conn
        .get_pipe_columns_types(&pipe)
        .await
        .map_err(|e| ToolError::other(e.to_string()))?;
    stats.insert(
        "columns_types".into(),
        Value::Map(types.into_iter().map(|(k, v)| (k, Value::Str(v))).collect()),
    );
    Ok(Value::Map(stats))
}

async fn get_pipe_data(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    let (conn, pipe) = resolve_pipe(cx, args).await?;
    let limit = usize::try_from(clamp_limit(args.get("limit"))).unwrap_or(1);
    let offset =
        decode_cursor(args.get("cursor"), builtin().max_cursor_offset).map_err(ToolError::value)?;
    let params = map_arg(args, "params");
    let fetch_limit = i64::try_from(offset + limit + 1).unwrap_or(i64::MAX);
    let backtrack = args.get("backtrack_minutes").filter(|v| !v.is_null());
    let df = if let Some(minutes) = backtrack {
        let minutes = minutes
            .as_i64()
            .or_else(|| minutes.as_f64().map(|f| f.trunc() as i64))
            .or_else(|| minutes.as_str().and_then(|st| st.trim().parse().ok()))
            .ok_or_else(|| {
                ToolError::value(format!(
                    "invalid literal for int() with base 10: '{}'",
                    minutes.py_str()
                ))
            })?;
        conn.get_backtrack_data(
            &pipe,
            minutes,
            &DataQuery {
                params,
                limit: Some(fetch_limit),
                // PARITY: v4's instance `get_backtrack_data` reads newest-first when limited.
                order: Some("desc".into()),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| ToolError::other(e.to_string()))?
    } else {
        let list = |k: &str| {
            let l = list_arg(args, k);
            (!l.is_empty()).then_some(l)
        };
        let order = match args.get("order") {
            None => Some("asc".to_string()),
            Some(Value::Null) => None,
            Some(v) => Some(v.py_str()),
        };
        let query = DataQuery {
            select_columns: list("select_columns"),
            omit_columns: list("omit_columns"),
            begin: bound_arg(cx, &conn, &pipe, args, "begin").await?,
            end: bound_arg(cx, &conn, &pipe, args, "end").await?,
            params,
            limit: Some(fetch_limit),
            order,
            ..Default::default()
        };
        meerschaum_connector::pipe_ops::get_data(conn.as_ref(), &pipe, &query)
            .await
            .map_err(|e| ToolError::other(e.to_string()))?
    };
    Ok(page_of(frame_records(df), offset, limit))
}

struct RegistrationProof {
    state: AppState,
    grant: crate::executor::callbacks::Grant,
}

impl Drop for RegistrationProof {
    fn drop(&mut self) {
        let state = self.state.clone();
        let id = self.grant.id;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = crate::executor::callbacks::revoke(&state, id).await;
            });
        }
    }
}

impl RegistrationProof {
    async fn current(
        &self,
        connector_keys: &str,
        instance_keys: &str,
    ) -> Result<Access, ToolError> {
        let headers = crate::executor::context::request_headers().ok_or_else(|| {
            ToolError::permission("Registration lost its original HTTP credential.")
        })?;
        access::require_fresh(&self.state, &headers, &["pipes:register"])
            .await
            .map_err(|error| ToolError::permission(error.detail_text()))?;
        crate::executor::callbacks::load_identity(&self.state, self.grant.id, self.grant.launch_id)
            .await
            .and_then(|identity| {
                crate::executor::admission::registration_access(
                    &self.state,
                    &identity,
                    connector_keys,
                    instance_keys,
                )
            })
            .map_err(|error| ToolError::permission(error.detail_text()))
    }
}

async fn register_pipe(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    let lk = location_of(args);
    let ik = str_arg(args, "instance_keys");
    let ck = args
        .get("connector_keys")
        .map(Value::py_str)
        .unwrap_or_default();
    refuse_internal_keys(&ck)?;
    let conn = connector(cx, ik.as_deref())?;
    let mk = args
        .get("metric_key")
        .map(Value::py_str)
        .unwrap_or_default();
    // `mrsm.Pipe(..., columns=, dtypes=, tags=, parameters=)`: `columns`, `tags` and `dtypes`
    // override the same keys of `parameters`, in that order.
    let mut parameters = map_arg(args, "parameters").unwrap_or_default();
    if let Some(columns) = truthy_arg(args, "columns") {
        parameters.insert("columns".into(), columns.clone());
    }
    if let Some(tags) = truthy_arg(args, "tags") {
        parameters.insert("tags".into(), tags.clone());
    }
    if let Some(dtypes) = truthy_arg(args, "dtypes") {
        parameters.insert("dtypes".into(), dtypes.clone());
    }
    let mut caller = caller_access(cx).await?;
    // Retain the actual HTTP credential binding across the hook and native DB lock. A
    // reconstructed MCP scope list cannot stand in for its original registered source.
    let proof = if cx.caller.api && !caller.no_auth && !caller.full_admin() {
        let source = crate::executor::context::current()
            .filter(|source| !source.no_auth && source.auth.is_some())
            .ok_or_else(|| {
                ToolError::permission("Pipe registration lost its original authenticated source.")
            })?;
        let team = if meerschaum_core::access::is_everyone(Some(&source.primary_team)) {
            None
        } else {
            cx.state
                .instance()
                .get_team(&source.primary_team)
                .await
                .map_err(|_| {
                    ToolError::permission("The registration source's Team is unavailable.")
                })?
                .and_then(|team| team.id.and_then(|id| uuid::Uuid::parse_str(&id).ok()))
                .filter(|id| !id.is_nil())
                .map(Some)
                .ok_or_else(|| {
                    ToolError::permission("The registration source's Team no longer exists.")
                })?
        };
        let purpose = match &source.auth {
            Some(crate::auth::Principal::Execution(parent)) => parent.grant.purpose,
            _ => crate::executor::callbacks::Purpose::Command,
        };
        let sources = match &source.auth {
            Some(crate::auth::Principal::Execution(parent)) => {
                parent.grant.source_ceiling.clone().unwrap_or_default()
            }
            _ => Default::default(),
        };
        let grant = Box::pin(crate::executor::callbacks::register_with_sources(
            cx.state,
            &source,
            uuid::Uuid::new_v4(),
            team,
            &["pipes:register"],
            purpose,
            sources,
        ))
        .await
        .map_err(|error| ToolError::permission(error.detail_text()))?;
        let proof = RegistrationProof {
            state: cx.state.clone(),
            grant,
        };
        caller = proof.current(&ck, &conn.connector_keys()).await?;
        Some(proof)
    } else {
        None
    };
    let original = caller.clone();
    if cx.caller.api {
        caller
            .require(&["pipes:register"], &[])
            .map_err(|e| ToolError::permission(e.detail_text()))?;
        access::guard::check_source_connector(cx.state, &caller, &ck)
            .map_err(|e| ToolError::permission(e.detail_text()))?;
    }
    let mut pipe = build_pipe(cx, &conn, &ck, &mk, lk.as_deref(), Some(parameters))?;
    // Checked after construction because `target` may be set in `parameters`.
    check_protected_target(&pipe)?;
    if cx.caller.api
        && caller.full_admin()
        && conn
            .get_pipe_id(&pipe)
            .await
            .map_err(|error| ToolError::other(error.to_string()))?
            .is_some()
    {
        return Ok(tuple_value(&SuccessTuple::fail(format!(
            "{pipe} is already registered."
        ))));
    }
    // `Pipe.register()`: a plugin or custom connector's `register(pipe)` supplies the base
    // parameters under the ones given (`apply_patch_to_config(params, self.parameters)`).
    match cx.server.backend.connector_register(&pipe).await {
        super::ConnectorRegister::Parameters(params) => {
            let merged = meerschaum_core::value::apply_patch_maps(&params, pipe.raw_parameters());
            pipe.set_parameters(merged);
            // The plugin's parameters may name the table (`target`).
            check_protected_target(&pipe)?;
        }
        super::ConnectorRegister::Invalid(repr) => tracing::warn!(
            "Invalid parameters returned from `register()` in connector {ck}:\n{repr}"
        ),
        super::ConnectorRegister::Undefined => {}
        super::ConnectorRegister::Unavailable(message) => return Err(ToolError::other(message)),
    }
    // `Pipe.register()`: an empty parameters dict registers the default index columns.
    if pipe.raw_parameters().is_empty() {
        let cols = pipe.columns();
        let cols = if cols.is_empty() {
            map_of([("datetime", Value::Null), ("id", Value::Null)])
        } else {
            cols
        };
        pipe.set_parameters(map_of([("columns", Value::Map(cols))]));
    }
    if cx.caller.api {
        if let Some(proof) = &proof {
            caller = proof.current(&ck, &conn.connector_keys()).await?;
        } else {
            let headers = crate::executor::context::request_headers().ok_or_else(|| {
                ToolError::permission("Registration lost its original HTTP credential.")
            })?;
            caller = access::require_fresh(cx.state, &headers, &["pipes:register"])
                .await
                .map_err(|error| ToolError::permission(api_error_str(&error)))?;
        }
        // The new pipe is the caller's, and its SQL passes the SQL guard.
        let stamped = access::guard::stamp_new_pipe(&caller, pipe.raw_parameters())
            .map_err(|e| ToolError::permission(e.detail_text()))?;
        access::guard::check_parameters(cx.state, &caller, &conn, &pipe, None, &stamped)
            .await
            .map_err(|e| ToolError::permission(e.detail_text()))?;
        pipe.set_parameters(stamped);
    }
    let res = if let Some(proof) = &proof {
        Box::pin(crate::routes::pipes::mutation::run_registration(
            cx.state,
            &conn,
            &pipe,
            &original,
            proof.grant.id,
            proof.grant.launch_id,
            conn.register_pipe(&pipe),
        ))
        .await
        .map_err(|error| ToolError::permission(error.detail_text()))?
    } else if cx.caller.api {
        let headers = crate::executor::context::request_headers().ok_or_else(|| {
            ToolError::permission("Registration lost its original HTTP credential.")
        })?;
        Box::pin(crate::routes::pipes::mutation::run_headers(
            cx.state,
            headers,
            &conn,
            &pipe,
            &original,
            crate::routes::pipes::mutation::Operation::Register,
            conn.register_pipe(&pipe),
        ))
        .await
        .map_err(|error| ToolError::permission(api_error_str(&error)))?
    } else {
        conn.register_pipe(&pipe).await
    };
    if cx.caller.api {
        let _ = cx.state.pipes(ik.as_deref(), true).await;
        cx.state.access_cache().forget_pipes();
    }
    Ok(tuple_value(&res))
}

async fn mutate_http<F: std::future::Future<Output = SuccessTuple>>(
    cx: &ToolCx<'_>,
    conn: &Arc<dyn InstanceConnector>,
    pipe: &Pipe,
    operation: crate::routes::pipes::mutation::Operation,
    future: F,
) -> Result<SuccessTuple, ToolError> {
    if !cx.caller.api {
        return Ok(future.await);
    }
    let headers = crate::executor::context::request_headers()
        .ok_or_else(|| ToolError::permission("Pipe mutation lost its original HTTP credential."))?;
    let caller = caller_access(cx).await?;
    crate::routes::pipes::mutation::run_headers(
        cx.state, headers, conn, pipe, &caller, operation, future,
    )
    .await
    .map_err(|error| ToolError::permission(api_error_str(&error)))
}

async fn edit_pipe(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    let parameters = map_arg(args, "parameters").unwrap_or_default();
    // Don't let an edit re-point a pipe at a protected table.
    for key in ["target", "target_name", "target_table"] {
        let t = parameters.get(key).map(Value::py_str).unwrap_or_default();
        if is_protected(&t) {
            return Err(ToolError::permission(format!(
                "Refusing to target protected table '{t}'."
            )));
        }
    }
    let (conn, mut pipe) = resolve_editable(cx, args, None).await?;
    let old = pipe.raw_parameters().clone();
    let mut new = if args.get("replace").is_some_and(Value::truthy) {
        parameters
    } else {
        // `pipe.update_parameters(parameters, persist=True)`: deep-merge, then `edit()`.
        meerschaum_core::value::apply_patch_maps(&old, &parameters)
    };
    if cx.caller.api {
        // `access` and `locks` need the rights to change them; SQL passes the SQL guard.
        let caller = caller_access(cx).await?;
        new = access::guard::merge_edit(
            &caller.for_instance(cx.state, pipe.instance_keys()),
            &old,
            new,
        )
        .map_err(|e| ToolError::permission(e.detail_text()))?;
        access::guard::check_parameters(cx.state, &caller, &conn, &pipe, Some(&old), &new)
            .await
            .map_err(|e| ToolError::permission(e.detail_text()))?;
    }
    if let Some(e) = access::guard::parameters_lock_conflict(&pipe, &old, &new) {
        return Err(ToolError::permission(e.detail_text()));
    }
    pipe.set_parameters(new);
    let res = mutate_http(
        cx,
        &conn,
        &pipe,
        crate::routes::pipes::mutation::Operation::Edit(old),
        conn.edit_pipe(&pipe, false),
    )
    .await?;
    if cx.caller.api {
        let ik = str_arg(args, "instance_keys");
        let _ = cx.state.pipes(ik.as_deref(), true).await;
        cx.state.access_cache().forget_pipes();
    }
    Ok(tuple_value(&res))
}

async fn read_sql(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    use crate::sql_guard::{self, SqlError, SqlErrorKind, SqlPolicy};

    let map_sql_err = |err: SqlError| match err.kind {
        SqlErrorKind::InvalidQuery => ToolError::value(err.message),
        SqlErrorKind::Forbidden => ToolError::permission(err.message),
    };
    let query = args.get("query").map(Value::py_str).unwrap_or_default();
    let ck = args
        .get("connector_keys")
        .map(Value::py_str)
        .unwrap_or_default();
    if cx.caller.api {
        // Never reach a connector reserved for other teams or unserved instances, nor the
        // tables of pipes the caller cannot see (best effort: true isolation needs a
        // database user per team).
        let caller = caller_access(cx).await?;
        // A named SQL backend must be one of the instances this API serves, even for an
        // administrator. Its own registrations determine the hidden tables, not the default's.
        let served = connector(cx, Some(&ck))?;
        access::guard::check_connector_teams(cx.state, &caller, &ck)
            .map_err(|e| ToolError::permission(e.detail_text()))?;
        let hidden = if caller.is_admin() {
            None
        } else {
            let index = access::pipe_index(cx.state, Some(&ck))
                .await
                .map_err(|e| ToolError::other(api_error_str(&e)))?;
            Some(index.hidden_targets(cx.state, &caller))
        };
        sql_guard::check_sql(
            &query,
            &SqlPolicy::ReadOnlyApiQuery {
                hidden: hidden.as_ref(),
                flavor: served.sql_flavor(),
            },
        )
        .map_err(map_sql_err)?;
    } else {
        sql_guard::check_sql(&query, &SqlPolicy::ReadOnlyStdioQuery).map_err(map_sql_err)?;
    }
    let limit = usize::try_from(clamp_limit(args.get("limit"))).unwrap_or(1);
    let offset =
        decode_cursor(args.get("cursor"), builtin().max_cursor_offset).map_err(ToolError::value)?;
    match cx
        .server
        .backend
        .read_sql(&ck, &query, offset + limit + 1)
        .await
    {
        Ok(rows) => Ok(page_of(rows, offset, limit)),
        Err(SqlReadError::Unsupported) => Err(ToolError::value(format!(
            "Connector '{ck}' does not support SQL reads."
        ))),
        Err(SqlReadError::Failed) => Err(ToolError::value(
            "The query could not be executed. Check it for syntax errors, a missing table, or \
             insufficient database privileges.",
        )),
    }
}

async fn execute_action(args: &Map, cx: &ToolCx<'_>) -> Result<Value, ToolError> {
    let fail = |m: String| Ok(tuple_value(&SuccessTuple::fail(m)));
    let action = args.get("action").map(Value::py_str).unwrap_or_default();
    let parts: Vec<String> = action.split_whitespace().map(String::from).collect();
    let Some(action_name) = parts.first().cloned() else {
        return fail("No action was given.".into());
    };
    if !cx.state.actions.list().contains(&action_name) {
        return fail(format!(
            "Unknown action '{action_name}'. \
             Read the `mrsm://actions` resource for the available actions."
        ));
    }
    if let Err(m) = security::is_action_permitted(&cx.server.config, &action_name) {
        return fail(m);
    }
    // Same check as the REST `/actions` route.
    let remote_caller = if cx.caller.api {
        Some(caller_access(cx).await?)
    } else {
        None
    };
    if remote_caller
        .as_ref()
        .is_some_and(|caller| !caller.no_auth && !caller.full_admin())
    {
        let allowed =
            crate::auth::is_user_allowed_to_execute_action(cx.state, cx.caller.principal.as_ref())
                .await;
        if !allowed.success {
            return Ok(tuple_value(&allowed));
        }
    }
    let mut kwargs = map_arg(args, "kwargs").unwrap_or_default();
    if parts.len() > 1 && !kwargs.contains_key("action") {
        kwargs.insert(
            "action".into(),
            Value::List(parts[1..].iter().map(|p| s(p.clone())).collect()),
        );
    }
    // A denylisted action must not be reachable as another action's subaction.
    let mut chain: Vec<String> = parts[1..].to_vec();
    match kwargs.get("action") {
        Some(Value::List(items)) => chain.extend(items.iter().map(Value::py_str)),
        Some(v) if v.truthy() => chain.push(v.py_str()),
        _ => {}
    }
    if let Err(m) = security::check_action_chain(&cx.server.config, &chain) {
        return fail(m);
    }
    // A caller who is not an administrator: what the console offers, on the pipes it may
    // change, as for `POST /execute` and `POST /actions/{action}`.
    if let Some(caller) = remote_caller.as_ref()
        && !caller.no_auth
        && !caller.full_admin()
    {
        let words = crate::execute_access::sysargs_of_keywords(&action_name, &kwargs);
        if let Err(m) = crate::execute_policy::check_command(
            cx.state,
            caller,
            &words,
            crate::execute_policy::Place::Server,
        )
        .await
        {
            return fail(m);
        }
        if let Err(e) = crate::execute_access::check(cx.state, caller, &words).await {
            return fail(e.detail_text());
        }
    }
    // Pin the action to the API's own instance, as the REST route does.
    if cx.caller.api {
        let ik = kwargs
            .get("mrsm_instance")
            .filter(|v| !v.is_null())
            .map(Value::py_str);
        if let Err(e) = cx.state.get_api_connector(ik.as_deref()) {
            return fail(api_error_str(&e));
        }
        let pinned = match ik.filter(|k| !k.is_empty()) {
            Some(k) => k,
            None => cx.state.instance().connector_keys(),
        };
        kwargs.insert("mrsm_instance".into(), s(pinned));
    }
    let res = cx.state.actions.execute(&action_name, kwargs).await;
    Ok(tuple_value(&res))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits() {
        assert_eq!(clamp_limit(None), 200);
        assert_eq!(clamp_limit(Some(&Value::Int(0))), 1);
        assert_eq!(clamp_limit(Some(&Value::Int(1_000_000))), 10_000);
        assert_eq!(clamp_limit(Some(&Value::Str("5".into()))), 5);
        assert_eq!(clamp_limit(Some(&Value::Str("x".into()))), 200);
        assert_eq!(clamp_limit(Some(&Value::Float(2.9))), 2);
    }

    #[test]
    fn pages() {
        let rows: Vec<Value> = (0..3).map(Value::Int).collect();
        let p = page_of(rows.clone(), 0, 2);
        assert_eq!(p.get("count"), Some(&Value::Int(2)));
        assert_eq!(p.get("next_cursor"), Some(&s(encode_cursor(2))));
        let p = page_of(rows, 2, 2);
        assert_eq!(p.get("next_cursor"), Some(&Value::Null));
    }
}
