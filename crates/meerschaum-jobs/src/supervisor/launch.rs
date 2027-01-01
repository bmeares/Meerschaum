//! Identify the current launch and detect deleted and superseded jobs.

use meerschaum_core::value::Value;
use std::path::Path;

/// The key under `properties['process']` that names the current launch (see [`launch_state`]).
pub const LAUNCH_ID_KEY: &str = "launch_id";

/// Whether a supervisor's launch is still the job's (see [`launch_state`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchState {
    /// The job exists and this is its current launch (or the launch carries no id).
    Current,
    /// The job was started again after this launch (`process.launch_id` differs).
    Superseded,
    /// The job's directory is gone: it was deleted.
    Deleted,
}

/// Whether the launch `launch_id` of the job whose files are `dir` / `properties` is still
/// current. A properties file that is being rewritten (missing or unparseable while the
/// directory exists) is read again for up to a second; one that stays unreadable, or a launch
/// without an id (an older launcher), counts as current, so a job is never refused on a
/// transient read.
pub fn launch_state(dir: &Path, properties: &Path, launch_id: Option<&str>) -> LaunchState {
    for _ in 0..20 {
        if !dir.is_dir() {
            return LaunchState::Deleted;
        }
        let Some(id) = launch_id else {
            return LaunchState::Current;
        };
        let parsed = std::fs::read_to_string(properties)
            .ok()
            .and_then(|text| Value::from_json_str(&text).ok())
            .and_then(|value| value.as_map().cloned());
        if let Some(props) = parsed {
            let recorded = props
                .get("process")
                .and_then(|p| p.get(LAUNCH_ID_KEY))
                .and_then(Value::as_str);
            return match recorded {
                Some(recorded) if recorded != id => LaunchState::Superseded,
                _ => LaunchState::Current,
            };
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    if dir.is_dir() {
        LaunchState::Current
    } else {
        LaunchState::Deleted
    }
}
