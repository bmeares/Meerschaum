//! Decode worker results, interpret exit status and record the receipt for a Metadata launch.

use super::SupervisorOptions;
use meerschaum_core::value::Value;
use std::process::ExitStatus;

fn result_from_status(status: &ExitStatus, daemon_id: &str) -> Option<(bool, String)> {
    use std::os::unix::process::ExitStatusExt;
    if let Some(code) = status.code() {
        return Some(if code == 0 {
            (true, "Success".to_string())
        } else {
            (false, format!("Returned exit code: {code}"))
        });
    }
    match status.signal() {
        // PARITY: Python's SIGTERM handler raises `SystemExit(0)`, which `_run_exit` records
        // as `(True, "Stopped daemon '<id>'.")`.
        Some(s) if s == libc::SIGTERM => Some((true, format!("Stopped daemon '{daemon_id}'."))),
        // PARITY: an unhandled SIGINT surfaces as `KeyboardInterrupt`, recorded as a failure.
        Some(s) if s == libc::SIGINT => Some((false, "KeyboardInterrupt".to_string())),
        // v4 recorded nothing for a SIGKILLed daemon (the daemon was the process that died,
        // so the job read "No result available."). The supervisor outlives its worker and
        // records the failure with its cause.
        Some(s) => Some((false, super::signal_message(daemon_id, s))),
        None => Some((false, "Unknown exit status.".to_string())),
    }
}

#[cfg(test)]
pub(super) fn read_result_file(path: &std::path::Path) -> Option<(bool, String)> {
    read_result_file_with_protocol(path, super::ResultProtocol::Ordinary)
}

pub(super) fn read_result_file_with_protocol(
    path: &std::path::Path,
    protocol: super::ResultProtocol,
) -> Option<(bool, String)> {
    let refused = || {
        Some((
            false,
            "The job result file is invalid or unavailable.".into(),
        ))
    };
    let bytes = match crate::untrusted_file::read_regular(path, protocol.envelope_limit(), true) {
        Ok(None) => return None,
        Ok(Some(bytes)) => bytes,
        Err(_) => return refused(),
    };
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return refused();
    };
    match Value::from_json_str(text) {
        Ok(Value::List(items)) if items.len() == 2 => {
            match (items[0].as_bool(), items[1].as_str()) {
                (Some(_), Some(message))
                    if match protocol {
                        super::ResultProtocol::Ordinary => false,
                        super::ResultProtocol::Metadata | super::ResultProtocol::Extension => {
                            message.len()
                                > meerschaum_core::team_scope::api_execution::MAX_METADATA_BYTES
                        }
                        super::ResultProtocol::Registration => {
                            message.len()
                                > meerschaum_core::team_scope::api_execution::MAX_REGISTRATION_BYTES
                        }
                    } =>
                {
                    refused()
                }
                (Some(success), Some(message)) => Some((success, message.into())),
                _ => refused(),
            }
        }
        _ => refused(),
    }
}

pub(super) fn worker_result(
    opts: &SupervisorOptions,
    status: &std::io::Result<ExitStatus>,
    result_path: &std::path::Path,
    owner_dead: &std::sync::atomic::AtomicBool,
    lifecycle_message: impl FnOnce() -> &'static str,
) -> Option<(bool, String)> {
    use std::fs;
    use std::sync::atomic::Ordering;
    let mut received_metadata_result = false;
    let mut result = if owner_dead.load(Ordering::SeqCst) {
        let _ = fs::remove_file(result_path);
        Some((false, lifecycle_message().into()))
    } else {
        match status {
            // The worker writes its result as it exits: after a signal ended it, a result file
            // came from someone else (a descendant that inherited `MRSM_JOB_RESULT_PATH`), and
            // the signal is the result.
            Ok(s) if std::os::unix::process::ExitStatusExt::signal(s).is_some() => {
                let _ = fs::remove_file(result_path);
                result_from_status(s, &opts.daemon_id)
            }
            Ok(s) => {
                let decoded = read_result_file_with_protocol(result_path, opts.result_protocol);
                received_metadata_result = decoded.as_ref().is_some_and(|(success, _)| *success);
                decoded.or_else(|| result_from_status(s, &opts.daemon_id))
            }
            Err(e) => Some((false, e.to_string())),
        }
    };

    if opts.result_protocol == super::ResultProtocol::Metadata
        && result.as_ref().is_some_and(|(success, _)| *success)
    {
        // Only an actual bounded result-file tuple and normal worker exit may become
        // a native completion receipt. Exit-status fallback never establishes provenance.
        let recorded = match (
            opts.job_generation.as_ref(),
            opts.launch_id.as_deref(),
            opts.compute_deadline,
            result.as_ref(),
        ) {
            (Some(generation), Some(launch), Some(deadline), Some((true, message)))
                if received_metadata_result
                    && status.as_ref().is_ok_and(|status| status.success()) =>
            {
                super::owner::record_metadata_result(
                    generation,
                    launch,
                    deadline.expires_at,
                    true,
                    true,
                    message,
                )
            }
            _ => Err(std::io::Error::other("Missing native Metadata completion.")),
        };
        if recorded.is_err() {
            result = Some((
                false,
                "The native Metadata completion receipt could not be recorded.".into(),
            ));
        }
    }

    result
}
