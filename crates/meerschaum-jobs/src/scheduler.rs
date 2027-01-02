//! Per-root schedule and debounce state (§5.5 "Continuous mode", §6.4).
//!
//! Everything here lives **under one `MRSM_ROOT_DIR`** (`{root}/.internal/schedules` and
//! `{root}/.internal/debounce`), and nothing is process-global: two roots on one host (or two
//! [`RootScheduler`]s in one process) never share a next-fire time, a last-fire time or a
//! debounce window, while two processes on the *same* root do (a restarted supervisor resumes
//! its schedule instead of firing twice, and two triggers for the same key are debounced
//! together).
//!
//! - [`RootScheduler::next_fire`] resolves the next fire time of a job's `-s` schedule. It
//!   resumes the persisted next-fire time when it is still in the future and the schedule text
//!   is unchanged, so a restart inside a long interval does not re-anchor the cadence; a
//!   changed schedule starts over.
//! - [`RootScheduler::record_fire`] persists a fire.
//! - [`RootScheduler::debounce`] is an atomic "may this key fire now?" with a window, shared by
//!   every process on the root (the engine's `system.engine.debounce_seconds` uses the same
//!   semantics in memory; this is the persisted form for separate job processes).

use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::daemon::JobsContext;
use crate::schedule::{
    Fire, JitterSpec, ScheduleAnchor, ScheduleError, isoformat, parse_schedule_jittered,
};

/// Maximum size of a persisted schedule state file read through [`crate::untrusted_file::read_regular`].
const MAX_SCHEDULE_BYTES: usize = 64 * 1024;

/// Schedule state filename inside a sandboxed team job's work directory, next to `laps.json`.
const WORK_DIR_SCHEDULE_FILE: &str = "schedule.json";

/// Per-root schedule and debounce state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootScheduler {
    root: PathBuf,
    schedule_file: Option<PathBuf>,
}

/// A job's persisted schedule state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleState {
    /// The schedule text the state belongs to.
    pub schedule: String,
    /// The last fire time.
    pub last_fire: Option<Fire>,
    /// The next fire time recorded after it.
    pub next_fire: Option<Fire>,
    /// What the schedule was first read with (`None` in records written before 5.3.3).
    pub anchor: Option<ScheduleAnchor>,
}

fn encode_key(key: &str) -> String {
    // A reversible, filesystem-safe name (names may contain `/`, `:` and spaces).
    key.bytes().map(|b| format!("{b:02x}")).collect()
}

fn parse_fire(text: &str) -> Option<Fire> {
    DateTime::parse_from_rfc3339(text.trim()).ok()
}

impl RootScheduler {
    /// The scheduler of a context's root.
    pub fn for_context(ctx: &JobsContext) -> RootScheduler {
        RootScheduler::for_root(&ctx.paths.root)
    }

    /// The scheduler of a root directory.
    pub fn for_root(root: impl AsRef<Path>) -> RootScheduler {
        RootScheduler {
            root: root.as_ref().to_path_buf(),
            schedule_file: None,
        }
    }

    /// The scheduler of a sandboxed team job whose schedule record lives in its own work
    /// directory (`jobs/<name>/.mrsm_team_work/schedule.json`), next to `laps.json`.
    pub fn for_job_work_dir(root: impl AsRef<Path>, work_dir: impl AsRef<Path>) -> RootScheduler {
        RootScheduler {
            root: root.as_ref().to_path_buf(),
            schedule_file: Some(work_dir.as_ref().join(WORK_DIR_SCHEDULE_FILE)),
        }
    }

    /// The root this scheduler belongs to.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn schedules_dir(&self) -> PathBuf {
        self.root.join(".internal").join("schedules")
    }

    fn debounce_dir(&self) -> PathBuf {
        self.root.join(".internal").join("debounce")
    }

    fn schedule_path(&self, name: &str) -> PathBuf {
        match &self.schedule_file {
            Some(path) => path.clone(),
            None => self
                .schedules_dir()
                .join(format!("{}.json", encode_key(name))),
        }
    }

    /// The persisted state of a job's schedule, if any.
    ///
    /// Team work-directory records are read through the bounded regular-file helper
    /// (`untrusted_file::read_regular`) after resolving the host-owned job directory, so symlinks,
    /// FIFOs and oversized files in a writable work directory are refused without blocking while
    /// a linked default root keeps working. Ordinary `{root}/.internal/schedules` records use a
    /// plain read.
    pub fn state(&self, name: &str) -> Option<ScheduleState> {
        let value: serde_json::Value = match &self.schedule_file {
            Some(path) => {
                // Resolve only the host-owned job directory (`jobs/<name>`, read-only to the
                // team) so a symlinked root works while `.mrsm_team_work` and `schedule.json`
                // stay guarded by `read_regular`.
                let safe_path = match path
                    .parent()
                    .and_then(|work| Some((work.parent()?, work.file_name()?, path.file_name()?)))
                {
                    Some((job_dir, work_name, file_name)) => fs::canonicalize(job_dir)
                        .ok()?
                        .join(work_name)
                        .join(file_name),
                    None => path.clone(),
                };
                let bytes =
                    crate::untrusted_file::read_regular(&safe_path, MAX_SCHEDULE_BYTES, false)
                        .ok()??;
                serde_json::from_slice(&bytes).ok()?
            }
            None => {
                let text = fs::read_to_string(self.schedule_path(name)).ok()?;
                serde_json::from_str(&text).ok()?
            }
        };
        Some(ScheduleState {
            schedule: value.get("schedule")?.as_str()?.to_string(),
            last_fire: value
                .get("last_fire")
                .and_then(|v| v.as_str())
                .and_then(parse_fire),
            next_fire: value
                .get("next_fire")
                .and_then(|v| v.as_str())
                .and_then(parse_fire),
            anchor: value.get("anchor").and_then(parse_anchor),
        })
    }

    fn write_state(
        &self,
        name: &str,
        schedule: &str,
        last: Option<Fire>,
        next: Option<Fire>,
        anchor: ScheduleAnchor,
    ) -> std::io::Result<()> {
        let path = self.schedule_path(name);
        if let Some(parent) = path.parent() {
            if self.schedule_file.is_some() {
                if !parent.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "the job's work directory is gone",
                    ));
                }
            } else {
                fs::create_dir_all(parent)?;
            }
        }
        let value = serde_json::json!({
            "schedule": schedule,
            "last_fire": last.map(|f| isoformat(&f)),
            "next_fire": next.map(|n| isoformat(&n)),
            "anchor": {
                "now": isoformat(&anchor.now),
                "today": anchor.today.to_string(),
                "host_zone": anchor.host.map(|tz| tz.name()),
                "jitter_us": anchor.jitter_us,
            },
        });
        write_atomic(&path, value.to_string().as_bytes())
    }

    /// Persist a fire of `name`'s `schedule`, the next fire time after it, and the `anchor` the
    /// schedule was first read with.
    pub fn record_fire(
        &self,
        name: &str,
        schedule: &str,
        fired: Fire,
        next: Option<Fire>,
        anchor: ScheduleAnchor,
    ) -> std::io::Result<()> {
        self.write_state(name, schedule, Some(fired), next, anchor)
    }

    /// Persist a planned future run before it fires (keeping any prior `last_fire` of the same
    /// schedule, or `None` before the first run) along with the schedule's `anchor`.
    pub fn record_planned(
        &self,
        name: &str,
        schedule: &str,
        next: Fire,
        anchor: ScheduleAnchor,
    ) -> std::io::Result<()> {
        let last = self
            .state(name)
            .filter(|s| s.schedule == schedule)
            .and_then(|s| s.last_fire);
        self.write_state(name, schedule, last, Some(next), anchor)
    }

    /// Forget `name`'s persisted schedule state.
    pub fn clear(&self, name: &str) {
        let _ = fs::remove_file(self.schedule_path(name));
    }

    /// The next fire time of `schedule` after `now`. A persisted next-fire time of the same
    /// schedule text that is still in the future is resumed as is.
    pub fn next_fire(
        &self,
        name: &str,
        schedule: &str,
        now: Fire,
    ) -> Result<Option<Fire>, ScheduleError> {
        self.next_fire_jittered(name, schedule, now, 0.0)
    }

    /// [`RootScheduler::next_fire`] for a schedule with a default jitter: a fresh schedule is
    /// parsed with `default_jitter_seconds` and the job's name as the seed of its fixed offset
    /// (a `jitter` suffix in the text wins). A resumed time already carries its offset.
    pub fn next_fire_jittered(
        &self,
        name: &str,
        schedule: &str,
        now: Fire,
        default_jitter_seconds: f64,
    ) -> Result<Option<Fire>, ScheduleError> {
        if let Some(state) = self.state(name)
            && state.schedule == schedule
            && let Some(next) = state.next_fire.filter(|n| *n > now)
        {
            return Ok(Some(next));
        }
        let spec = JitterSpec {
            default_seconds: default_jitter_seconds,
            seed: name,
        };
        let mut trigger = parse_schedule_jittered(schedule, now, Some(spec))?;
        Ok(trigger.next_after(now))
    }

    /// Whether `key` may fire at `now`: `true` (and the window restarts) when no fire was
    /// recorded for it on this root within `window`; `false` inside the window. Atomic across
    /// processes on this root.
    pub fn debounce(&self, key: &str, window: Duration, now: DateTime<Utc>) -> bool {
        let dir = self.debounce_dir();
        if fs::create_dir_all(&dir).is_err() {
            // Without state we cannot debounce; never block a fire on a read-only root.
            return true;
        }
        let path = dir.join(encode_key(key));
        let Ok(mut file) = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
        else {
            return true;
        };
        #[cfg(unix)]
        let _guard = {
            use nix::fcntl::{Flock, FlockArg};
            let Ok(clone) = file.try_clone() else {
                return true;
            };
            Flock::lock(clone, FlockArg::LockExclusive).ok()
        };
        let mut text = String::new();
        let _ = file.read_to_string(&mut text);
        let last = text
            .trim()
            .parse::<i64>()
            .ok()
            .and_then(DateTime::from_timestamp_micros);
        if let Some(last) = last {
            let elapsed = now.signed_duration_since(last);
            if elapsed >= chrono::TimeDelta::zero()
                && elapsed < chrono::TimeDelta::from_std(window).unwrap_or(chrono::TimeDelta::MAX)
            {
                return false;
            }
        }
        let _ = file.set_len(0);
        let _ = file.seek(SeekFrom::Start(0));
        let _ = write!(file, "{}", now.timestamp_micros());
        true
    }
}

fn parse_anchor(value: &serde_json::Value) -> Option<ScheduleAnchor> {
    Some(ScheduleAnchor {
        now: parse_fire(value.get("now")?.as_str()?)?,
        // Four-digit years only: `chrono` also reads later ones, and adding to those can overflow.
        today: value
            .get("today")?
            .as_str()
            .filter(|day| day.len() == "2026-01-15".len())?
            .parse()
            .ok()?,
        host: match value.get("host_zone")? {
            serde_json::Value::Null => None,
            name => Some(name.as_str()?.parse().ok()?),
        },
        jitter_us: value.get("jitter_us")?.as_i64().filter(|us| *us >= 0)?,
    })
}

static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| std::io::Error::other("no directory"))?;
    let seq = TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = parent.join(format!(".sched.{}.{seq}.tmp", std::process::id()));
    let _ = fs::remove_file(&tmp);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)?;
    if let Err(err) = file.write_all(bytes) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    drop(file);
    fs::rename(&tmp, path).inspect_err(|_| {
        let _ = fs::remove_file(&tmp);
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fire(s: &str) -> Fire {
        DateTime::parse_from_rfc3339(s).unwrap()
    }

    #[test]
    fn debounce_window_and_keys() {
        let dir = tempfile::tempdir().unwrap();
        let s = RootScheduler::for_root(dir.path());
        let t0 = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let w = Duration::from_secs(10);
        assert!(s.debounce("a", w, t0));
        assert!(!s.debounce("a", w, t0 + chrono::TimeDelta::seconds(9)));
        assert!(s.debounce("b/c d", w, t0 + chrono::TimeDelta::seconds(9)));
        assert!(s.debounce("a", w, t0 + chrono::TimeDelta::seconds(10)));
    }

    #[test]
    fn schedule_resumes_until_changed() {
        let dir = tempfile::tempdir().unwrap();
        let s = RootScheduler::for_root(dir.path());
        let now = fire("2026-01-01T00:00:00+00:00");
        let first = s.next_fire("job", "every 1 hour", now).unwrap().unwrap();
        let anchor = ScheduleAnchor {
            now,
            today: now.date_naive(),
            host: None,
            jitter_us: 0,
        };
        s.record_fire("job", "every 1 hour", now, Some(first), anchor)
            .unwrap();
        // A restart half an hour later resumes the recorded time.
        let later = fire("2026-01-01T00:30:00+00:00");
        assert_eq!(
            s.next_fire("job", "every 1 hour", later).unwrap(),
            Some(first)
        );
        // A changed schedule re-anchors.
        let other = s.next_fire("job", "every 2 hours", later).unwrap().unwrap();
        assert_ne!(other, first);
        s.clear("job");
        assert!(s.state("job").is_none());
    }
}
