//! Job executors (`#[make_executor]`): the generated module answers `executor.<method>`; methods
//! it leaves out are unsupported, except those the packaged SDK derives from others.

use super::{Error, Reply, Request, Result, SuccessTuple, error, strings};
use serde_json::{Value, json};
use std::time::Duration;

/// The executor `<executor_type>:<label>` a call is for.
#[derive(Debug, Clone, Default)]
pub struct ExecutorInfo {
    pub executor_type: String,
    pub label: String,
    /// The connector configuration of `<type>:<label>`.
    pub config: Value,
    /// The Meerschaum root the jobs belong to (a compose project's root may differ from
    /// this process's `MRSM_ROOT_DIR`).
    pub root_dir: Option<String>,
    /// The command that runs the host's Meerschaum (`["/path/mrsm"]` or
    /// `["/path/python", "-P", "-m", "meerschaum"]`): run a job as `mrsm + sysargs`.
    pub mrsm: Vec<String>,
}

impl ExecutorInfo {
    fn from_request(request: &Request) -> Self {
        let mut mrsm = strings(&request.context["mrsm"]);
        if mrsm.is_empty() {
            mrsm.push(
                std::env::current_exe()
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| "mrsm".into()),
            );
        }
        Self {
            executor_type: request.connector_type.clone(),
            label: request.label.clone(),
            config: request.config.clone(),
            root_dir: request.context["root_dir"].as_str().map(str::to_owned),
            mrsm,
        }
    }
    /// `<type>:<label>`.
    pub fn keys(&self) -> String {
        format!("{}:{}", self.executor_type, self.label)
    }
}

/// One step of a followed log.
#[derive(Debug, Clone, PartialEq)]
pub enum LogEvent {
    Lines(Vec<String>),
    Timeout,
    /// The stream ended (`stop_on_exit` and the job stopped), with its result if known.
    End(Option<SuccessTuple>),
}

/// A followed log: `monitor_logs` returns a closure `FnMut(Duration) -> LogEvent` (or
/// `-> Result<LogEvent>`) or a type implementing this trait.
pub trait LogStream: Send {
    fn next_lines(&mut self, timeout: Duration) -> Result<LogEvent>;
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

pub trait IntoLogEvent {
    fn into_log_event(self) -> Result<LogEvent>;
}

impl IntoLogEvent for LogEvent {
    fn into_log_event(self) -> Result<LogEvent> {
        Ok(self)
    }
}

impl IntoLogEvent for Result<LogEvent> {
    fn into_log_event(self) -> Result<LogEvent> {
        self
    }
}

impl<F: FnMut(Duration) -> R + Send, R: IntoLogEvent> LogStream for F {
    fn next_lines(&mut self, timeout: Duration) -> Result<LogEvent> {
        self(timeout).into_log_event()
    }
}

/// The packaged SDK's return type: `monitor_logs` may answer `Box<dyn LogStream>`.
impl LogStream for Box<dyn LogStream> {
    fn next_lines(&mut self, timeout: Duration) -> Result<LogEvent> {
        (**self).next_lines(timeout)
    }
    fn close(&mut self) -> Result<()> {
        (**self).close()
    }
}

/// What a generated executor method answers.
pub enum ExecutorReply {
    Value(Value),
    Logs(Box<dyn LogStream>),
}

/// The generated per-type method table.
pub type Methods = fn(&str, &ExecutorInfo, &Value) -> Result<ExecutorReply>;
pub fn unsupported(method: &str) -> Error {
    Error::Unsupported(format!("`{method}` is not supported by this executor."))
}

pub fn name_of(context: &Value) -> Result<&str> {
    context["name"]
        .as_str()
        .ok_or_else(|| error("missing job name"))
}

fn value(methods: Methods, method: &str, info: &ExecutorInfo, context: &Value) -> Result<Value> {
    let reply = match methods(method, info, context) {
        Err(Error::Unsupported(message)) => {
            return derived(methods, method, info, context)
                .unwrap_or(Err(Error::Unsupported(message)));
        }
        other => other?,
    };
    match reply {
        ExecutorReply::Value(value) => Ok(value),
        ExecutorReply::Logs(_) => Err(error(format!("{method} returned a log stream"))),
    }
}

/// The defaults the packaged SDK derives from other methods.
fn derived(
    methods: Methods,
    method: &str,
    info: &ExecutorInfo,
    context: &Value,
) -> Option<Result<Value>> {
    const DERIVED: &[&str] = &[
        "get_job_exists",
        "get_jobs",
        "get_job_properties",
        "get_job_status",
        "get_job_began",
        "get_job_ended",
        "get_job_paused",
    ];
    if !DERIVED.contains(&method) {
        return None;
    }
    let call = |m: &str, c: &Value| value(methods, m, info, c);
    let names = || call("get_job_names", &json!({})).map(|v| strings(&v));
    Some((|| -> Result<Value> {
        Ok(match method {
            "get_job_exists" => {
                let name = name_of(context)?;
                json!(names()?.iter().any(|n| n == name))
            }
            "get_jobs" => {
                let mut jobs = serde_json::Map::new();
                for name in names()? {
                    let metadata = call("get_job_metadata", &json!({"name": name}))?;
                    if !metadata.is_null() {
                        jobs.insert(name, metadata);
                    }
                }
                Value::Object(jobs)
            }
            "get_job_properties" => {
                match &call("get_job_metadata", context)?["daemon"]["properties"] {
                    Value::Object(p) => Value::Object(p.clone()),
                    _ => json!({}),
                }
            }
            "get_job_status" => json!(
                call("get_job_metadata", context)?["daemon"]["status"]
                    .as_str()
                    .unwrap_or("stopped")
            ),
            // get_job_began / _ended / _paused: `properties.process.<key>`.
            _ => {
                let key = method.trim_start_matches("get_job_");
                let properties = call("get_job_properties", context)?;
                properties["process"][key]
                    .as_str()
                    .map_or(Value::Null, |s| json!(s))
            }
        })
    })())
}

/// Answer an `executor.<method>` call with the generated `methods`.
pub fn dispatch(request: &Request, methods: Methods) -> Result<Reply> {
    let method = request
        .method
        .strip_prefix("executor.")
        .unwrap_or(&request.method);
    let info = ExecutorInfo::from_request(request);
    if method == "monitor_logs" {
        return match methods(method, &info, &request.context)? {
            ExecutorReply::Logs(stream) => Ok(Reply::json(
                json!({"handle": super::streams::MONITORS.insert(stream)}),
            )),
            ExecutorReply::Value(_) => Err(error("monitor_logs returned no log stream")),
        };
    }
    value(methods, method, &info, &request.context).map(Reply::json)
}
