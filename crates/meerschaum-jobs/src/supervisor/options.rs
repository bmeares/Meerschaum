//! Encode and validate the launcher commands, result protocol and supervisor arguments.

use super::{
    ComputeDeadline, JobGeneration, LifecycleOwner, PROGRAM_ENV, SUPERVISOR_ARG, SUPERVISOR_ENV,
};
use crate::config::Seconds;
use crate::startup::StartupPolicy;
use std::path::PathBuf;

/// How jobs are launched: the supervisor command and the program which receives the sysargs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Launcher {
    /// The supervisor command (program and leading arguments).
    pub supervisor: Vec<String>,
    /// The program a job's sysargs are appended to (the `mrsm` binary by default).
    pub program: Vec<String>,
}

impl Launcher {
    /// `MRSM_JOB_SUPERVISOR` / `MRSM_JOB_PROGRAM` when set, else this program's own command
    /// ([`meerschaum_core::self_exe::self_command`]: the current executable, or
    /// `python -m meerschaum` inside the Python extension). The host must call
    /// [`super::run_if_requested`] (or [`super::run_if_requested_with`]) first thing.
    pub fn from_env() -> Launcher {
        let own = meerschaum_core::self_exe::self_command();
        let from_var = |var: &str| {
            std::env::var(var)
                .ok()
                .and_then(|v| crate::shlex::split(&v).ok())
                .filter(|v| !v.is_empty())
        };
        Launcher {
            supervisor: from_var(SUPERVISOR_ENV).unwrap_or_else(|| {
                let mut command = own.clone();
                command.push(SUPERVISOR_ARG.to_string());
                command
            }),
            program: from_var(PROGRAM_ENV).unwrap_or(own),
        }
    }
}

/// Result bounds are selected by the trusted host, never a worker file or persisted env.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResultProtocol {
    /// Legacy and ordinary jobs retain the two MiB encoded-file limit.
    #[default]
    Ordinary,
    /// Credential-free discovery, selected only by its signed native context.
    Metadata,
    /// Exact Main-created API connector registration, selected by its sealed descriptor.
    Registration,
    /// Exact Main-created extension, selected by its sealed private API descriptor.
    Extension,
}

impl ResultProtocol {
    /// Maximum encoded tuple file, accounting for JSON escapes without raising decoded caps.
    pub const fn envelope_limit(self) -> usize {
        match self {
            Self::Ordinary => 2 * 1024 * 1024,
            // A JSON escape uses at most six ASCII bytes for one input byte. This also
            // covers ensure_ascii surrogate pairs, quote-heavy documents and the tuple.
            Self::Metadata | Self::Extension => {
                meerschaum_core::team_scope::api_execution::MAX_METADATA_BYTES * 6 + 128
            }
            Self::Registration => {
                meerschaum_core::team_scope::api_execution::MAX_REGISTRATION_BYTES * 6 + 128
            }
        }
    }
    fn as_arg(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Metadata => "metadata",
            Self::Registration => "registration",
            Self::Extension => "extension",
        }
    }
}

/// Everything the supervisor needs, resolved by the launching process.
#[derive(Debug, Clone, PartialEq)]
pub struct SupervisorOptions {
    /// Immutable host-selected Metadata compute lifetime. Renewal never replaces it.
    pub compute_deadline: Option<ComputeDeadline>,
    /// The job's name.
    pub daemon_id: String,
    /// `DAEMON_RESOURCES_PATH`.
    pub jobs_dir: PathBuf,
    /// The rotating log's base path.
    pub log_path: PathBuf,
    /// `DAEMON_ERROR_LOG_PATH`.
    pub error_log_path: PathBuf,
    /// The log offset file (removed with the logs when the output is not kept).
    pub log_offset_path: PathBuf,
    /// `keep_daemon_output`.
    pub keep_output: bool,
    /// `logs.write_timestamps`.
    pub write_timestamps: bool,
    /// `logs.timestamp_format`.
    pub timestamp_format: String,
    /// `logs.num_files_to_keep`.
    pub num_files_to_keep: i64,
    /// `logs.max_file_size`.
    pub max_file_size: i64,
    /// `logs.refresh_files_seconds`.
    pub refresh_files_seconds: Seconds,
    /// `logs.stdin`: attach the FIFO as the worker's stdin.
    pub capture_stdin: bool,
    /// The worker's working directory.
    pub cwd: PathBuf,
    /// The worker command (program and sysargs).
    pub command: Vec<String>,
    /// The startup gate the supervisor passes before it starts the worker (`None`: none).
    pub startup: Option<StartupPolicy>,
    /// The launch this supervisor runs (`properties['process']['launch_id']`, see
    /// [`super::launch_state`]; `None`: an older launcher, nothing to compare).
    pub launch_id: Option<String>,
    /// Host-selected control API process. Its death stops this detached launch. Never read
    /// from job properties or environment; legacy standalone jobs have no lifecycle owner.
    pub lifecycle_owner: Option<LifecycleOwner>,
    /// Exact sealed API generation selected by the trusted runtime resolver.
    pub job_generation: Option<JobGeneration>,
    /// Signed-context-selected Metadata jobs may carry a larger encoded tuple only.
    pub result_protocol: ResultProtocol,
}

impl SupervisorOptions {
    pub(super) fn validate_compute_profile(&self) -> Result<(), String> {
        if self.compute_deadline.is_some() != (self.result_protocol == ResultProtocol::Metadata)
            || (self.compute_deadline.is_some()
                && (self.lifecycle_owner.is_none() || self.job_generation.is_none()))
        {
            return Err(
                "A compute deadline requires the host-selected sealed Metadata profile.".into(),
            );
        }
        Ok(())
    }
    /// Encode as supervisor arguments.
    pub fn to_args(&self) -> Vec<String> {
        let b = |v: bool| if v { "1" } else { "0" }.to_string();
        let mut args = vec![
            crate::process::daemon_marker(&self.daemon_id),
            "--daemon-id".into(),
            self.daemon_id.clone(),
            "--jobs-dir".into(),
            self.jobs_dir.to_string_lossy().to_string(),
            "--log-path".into(),
            self.log_path.to_string_lossy().to_string(),
            "--error-log-path".into(),
            self.error_log_path.to_string_lossy().to_string(),
            "--log-offset-path".into(),
            self.log_offset_path.to_string_lossy().to_string(),
            "--keep-output".into(),
            b(self.keep_output),
            "--write-timestamps".into(),
            b(self.write_timestamps),
            "--timestamp-format".into(),
            self.timestamp_format.clone(),
            "--num-files".into(),
            self.num_files_to_keep.to_string(),
            "--max-file-size".into(),
            self.max_file_size.to_string(),
            "--refresh-seconds".into(),
            self.refresh_files_seconds.as_f64().to_string(),
            "--stdin".into(),
            b(self.capture_stdin),
            "--cwd".into(),
            self.cwd.to_string_lossy().to_string(),
        ];
        if let Some(policy) = &self.startup {
            args.push("--startup".into());
            args.push(policy.to_arg());
        }
        if let Some(launch_id) = &self.launch_id {
            args.push("--launch-id".into());
            args.push(launch_id.clone());
        }
        if let Some(owner) = &self.lifecycle_owner {
            args.push("--_mrsm-lifecycle-owner".into());
            args.push(owner.to_arg());
        }
        if let Some(deadline) = self.compute_deadline {
            args.push("--_mrsm-compute-deadline".into());
            args.push(deadline.expires_at.to_string());
        }
        if let Some(generation) = &self.job_generation {
            args.push("--_mrsm-job-generation".into());
            args.push(serde_json::to_string(generation).expect("fixed generation binding"));
        }
        args.push("--_mrsm-result-protocol".into());
        args.push(self.result_protocol.as_arg().into());
        args.push("--".into());
        args.extend(self.command.iter().cloned());
        args
    }

    /// Decode supervisor arguments (with or without the leading [`SUPERVISOR_ARG`]).
    pub fn from_args<I: IntoIterator<Item = String>>(args: I) -> Result<SupervisorOptions, String> {
        let mut it = args.into_iter().peekable();
        let mut opts = SupervisorOptions {
            compute_deadline: None,
            daemon_id: String::new(),
            jobs_dir: PathBuf::new(),
            log_path: PathBuf::new(),
            error_log_path: PathBuf::new(),
            log_offset_path: PathBuf::new(),
            keep_output: true,
            write_timestamps: true,
            timestamp_format: "%Y-%m-%d %H:%M".into(),
            num_files_to_keep: 5,
            max_file_size: 100_000,
            refresh_files_seconds: Seconds::Int(5),
            capture_stdin: true,
            cwd: PathBuf::from("."),
            command: Vec::new(),
            startup: None,
            launch_id: None,
            lifecycle_owner: None,
            job_generation: None,
            result_protocol: ResultProtocol::Ordinary,
        };
        while let Some(arg) = it.next() {
            if arg == SUPERVISOR_ARG || arg.starts_with("daemon_id=") {
                continue;
            }
            if arg == "--" {
                opts.command = it.by_ref().collect();
                break;
            }
            let value = it
                .next()
                .ok_or_else(|| format!("Missing value for '{arg}'."))?;
            match arg.as_str() {
                "--daemon-id" => opts.daemon_id = value,
                "--jobs-dir" => opts.jobs_dir = value.into(),
                "--log-path" => opts.log_path = value.into(),
                "--error-log-path" => opts.error_log_path = value.into(),
                "--log-offset-path" => opts.log_offset_path = value.into(),
                "--keep-output" => opts.keep_output = value == "1",
                "--write-timestamps" => opts.write_timestamps = value == "1",
                "--timestamp-format" => opts.timestamp_format = value,
                "--num-files" => {
                    opts.num_files_to_keep = value.parse().map_err(|e| format!("{e}"))?
                }
                "--max-file-size" => {
                    opts.max_file_size = value.parse().map_err(|e| format!("{e}"))?
                }
                "--refresh-seconds" => {
                    opts.refresh_files_seconds =
                        Seconds::Float(value.parse().map_err(|e| format!("{e}"))?)
                }
                "--stdin" => opts.capture_stdin = value == "1",
                "--cwd" => opts.cwd = value.into(),
                "--startup" => opts.startup = Some(StartupPolicy::from_arg(&value)?),
                "--launch-id" => opts.launch_id = Some(value),
                "--_mrsm-lifecycle-owner" => {
                    opts.lifecycle_owner = Some(LifecycleOwner::from_arg(&value)?)
                }
                "--_mrsm-compute-deadline" => {
                    opts.compute_deadline = Some(ComputeDeadline {
                        expires_at: value
                            .parse()
                            .map_err(|_| "Invalid host compute deadline.")?,
                    });
                }
                "--_mrsm-result-protocol" => {
                    opts.result_protocol = match value.as_str() {
                        "ordinary" => ResultProtocol::Ordinary,
                        "metadata" => ResultProtocol::Metadata,
                        "registration" => ResultProtocol::Registration,
                        "extension" => ResultProtocol::Extension,
                        _ => return Err("Invalid host result protocol.".into()),
                    };
                }
                "--_mrsm-job-generation" => {
                    if value.len() > 8192 {
                        return Err("Invalid job generation binding.".into());
                    }
                    opts.job_generation = Some(
                        serde_json::from_str(&value)
                            .map_err(|_| "Invalid job generation binding.")?,
                    );
                }
                other => return Err(format!("Unknown supervisor argument '{other}'.")),
            }
        }
        if opts.result_protocol != ResultProtocol::Ordinary
            && (opts.job_generation.is_none() || opts.lifecycle_owner.is_none())
        {
            return Err("Typed results require a host-owned sealed native generation.".into());
        }
        opts.validate_compute_profile()?;
        if opts.daemon_id.is_empty() || opts.command.is_empty() {
            return Err("The supervisor needs a daemon ID and a command.".into());
        }
        if let Some(generation) = &opts.job_generation {
            generation
                .validate(&opts.daemon_id)
                .map_err(|_| "Invalid job generation binding.")?;
            if opts.lifecycle_owner.is_none() {
                return Err("An API generation needs its native lifetime owner.".into());
            }
        }
        Ok(opts)
    }
}
