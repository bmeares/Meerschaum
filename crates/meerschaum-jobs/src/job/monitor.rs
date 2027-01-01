//! Tail job logs, relay interactive input and wait for the final result across job executors.

use super::Value;
use super::{Job, Seconds, Status, SuccessTuple, py_strip, pytime};
use crate::rotating::RotatingFile;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// What a `monitor_logs` callback asks for (raising `StopMonitoringLogs` in Python).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MonitorControl {
    /// Keep monitoring.
    Continue,
    /// Stop monitoring (`StopMonitoringLogs`).
    Stop,
}

/// `stop_callback_function`: receives the job's result.
pub type StopCallback<'a> = Box<dyn FnMut(&SuccessTuple) + 'a>;

/// The options of [`Job::monitor_logs`].
pub struct MonitorOptions<'a> {
    /// `stop_on_exit`: stop when the job stops.
    pub stop_on_exit: bool,
    /// `strip_timestamps`: remove the leading timestamps from lines.
    pub strip_timestamps: bool,
    /// `accept_input`: answer the job when it blocks on stdin.
    pub accept_input: bool,
    /// `stop_event`.
    pub stop: Option<Arc<AtomicBool>>,
    /// `input_callback_function`: returns the text to write to the job's stdin.
    pub input: Option<Box<dyn FnMut() -> Option<String> + 'a>>,
    /// `stop_callback_function`: called with the job's result when it stops.
    pub on_stop: Option<StopCallback<'a>>,
    /// Called for the clear-screen token (Python calls `clear_screen()`).
    pub on_clear: Option<Box<dyn FnMut() + 'a>>,
    /// How often to poll the log files (Python waits on `watchfiles` events).
    pub poll_interval: Option<Duration>,
    /// `_wait_if_stopped`.
    pub wait_if_stopped: bool,
}

impl Default for MonitorOptions<'_> {
    fn default() -> Self {
        MonitorOptions {
            stop_on_exit: false,
            strip_timestamps: false,
            accept_input: true,
            stop: None,
            input: None,
            on_stop: None,
            on_clear: None,
            poll_interval: None,
            wait_if_stopped: true,
        }
    }
}

impl MonitorSource for Job {
    fn rotating_log(&mut self) -> Option<RotatingFile> {
        self.daemon().rotating_log()
    }

    fn lines_to_show(&mut self) -> i64 {
        self.daemon()
            .properties()
            .get("logs")
            .and_then(|l| l.get("lines_to_show"))
            .and_then(Value::as_i64)
            .unwrap_or(self.ctx.config.lines_to_show)
    }

    fn timestamp_format(&self) -> String {
        self.ctx.config.timestamp_format.clone()
    }

    fn refresh_seconds(&self) -> Seconds {
        self.refresh_seconds
    }

    fn status(&mut self) -> Status {
        Job::status(self)
    }

    fn result(&mut self) -> SuccessTuple {
        Job::result(self)
    }

    fn is_blocking_on_stdin(&mut self) -> bool {
        Job::is_blocking_on_stdin(self)
    }

    fn write_stdin(&mut self, data: &str) -> std::io::Result<()> {
        Job::write_stdin(self, data)
    }
}

/// The result of a job that has recorded none (v4's text).
pub const NO_RESULT_MESSAGE: &str = "No result available.";

/// How long [`monitor_log_stream`] waits for a job that has just stopped to record its result.
const RESULT_SETTLE: Duration = Duration::from_secs(2);

/// The result of a job that has just stopped. The supervisor records it a moment after the worker
/// exits, so a job seen as stopped may have none yet: it is read again for up to
/// [`RESULT_SETTLE`] before "no result" is reported (a follower takes the first answer as final).
fn settled_result(src: &mut dyn MonitorSource) -> SuccessTuple {
    let deadline = Instant::now() + RESULT_SETTLE;
    loop {
        let result = src.result();
        let recorded = result.success || result.message != NO_RESULT_MESSAGE;
        if recorded || Instant::now() >= deadline {
            return result;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// What [`monitor_log_stream`] needs from a job: its rotating log, status, result and stdin.
///
/// [`Job`] implements it for local jobs; the `systemd` executor implements it over the service's
/// log file and `systemctl` status (v4 passes `_rotating_log`, `_status_hook` and `_stdin_file`
/// to the hidden sister job instead).
pub trait MonitorSource {
    /// A fresh rotating log over the job's output.
    fn rotating_log(&mut self) -> Option<RotatingFile>;
    /// `logs.lines_to_show`.
    fn lines_to_show(&mut self) -> i64;
    /// The timestamp format of log lines.
    fn timestamp_format(&self) -> String;
    /// The poll interval (`system.cli.refresh_seconds`).
    fn refresh_seconds(&self) -> Seconds;
    /// The job's status.
    fn status(&mut self) -> Status;
    /// The job's result.
    fn result(&mut self) -> SuccessTuple;
    /// Whether the job waits for input.
    fn is_blocking_on_stdin(&mut self) -> bool;
    /// Send input to the job.
    fn write_stdin(&mut self, data: &str) -> std::io::Result<()>;
}

/// The first index of `lines[(-1 * lines_to_show):]`.
///
/// PARITY: Python slicing. A positive count is the last `n` lines; `0` is `lines[-0:]`, the whole
/// list (`do_action_async` relies on it to emit everything); a negative `n` is `lines[|n|:]`,
/// which skips the first `|n|` lines.
pub fn slice_start(len: usize, lines_to_show: i64) -> usize {
    match lines_to_show {
        0 => 0,
        n if n > 0 => len.saturating_sub(usize::try_from(n).unwrap_or(usize::MAX)),
        n => usize::try_from(n.unsigned_abs())
            .unwrap_or(usize::MAX)
            .min(len),
    }
}

/// `Job.monitor_logs_async` over a [`MonitorSource`].
pub fn monitor_log_stream(
    src: &mut dyn MonitorSource,
    mut callback: impl FnMut(&str) -> MonitorControl,
    mut opts: MonitorOptions<'_>,
) -> SuccessTuple {
    let sc = meerschaum_core::static_config::static_config();
    let stop_token = sc.jobs.stop_token.clone();
    let clear_token = sc.jobs.clear_token.clone();
    let flush_token = py_strip(&sc.jobs.flush_token).to_string();
    let fmt = src.timestamp_format();
    let lines_to_show = src.lines_to_show();
    let Some(mut log) = src.rotating_log() else {
        return SuccessTuple::fail("Could not open the job's logs.");
    };
    let poll = opts
        .poll_interval
        .unwrap_or_else(|| src.refresh_seconds().duration())
        .max(Duration::from_millis(10));
    let mut emitted_text = false;
    // Returns true to stop monitoring.
    let mut emit = |log: &mut crate::rotating::RotatingFile,
                    emitted_text: &mut bool,
                    opts: &mut MonitorOptions<'_>|
     -> bool {
        let lines = log.readlines();
        let start = slice_start(lines.len(), lines_to_show);
        for line in &lines[start..] {
            if opts
                .stop
                .as_ref()
                .is_some_and(|s| s.load(Ordering::Relaxed))
            {
                return true;
            }
            let stripped_extra = pytime::strip_timestamp_from_line(py_strip(line), &fmt);
            let mut out = line.clone();
            if stripped_extra == stop_token {
                return true;
            }
            if stripped_extra == clear_token {
                if let Some(on_clear) = opts.on_clear.as_mut() {
                    on_clear();
                }
                continue;
            }
            if stripped_extra == flush_token {
                out = String::new();
            }
            if opts.strip_timestamps && !out.is_empty() {
                out = pytime::strip_timestamp_from_line(&out, &fmt);
            }
            *emitted_text = true;
            if callback(&out) == MonitorControl::Stop {
                return true;
            }
        }
        false
    };

    if emit(&mut log, &mut emitted_text, &mut opts) {
        return SuccessTuple::success();
    }
    let signature = |log: &crate::rotating::RotatingFile| {
        let path = log.get_latest_subfile_path();
        let len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        (path, len)
    };
    let mut last_sig = signature(&log);
    let mut stopped_sleep = 0.1_f64;
    loop {
        if opts
            .stop
            .as_ref()
            .is_some_and(|s| s.load(Ordering::Relaxed))
        {
            break;
        }
        if opts.stop_on_exit && src.status() == Status::Stopped {
            // A follower may close its stream as soon as it receives the result.
            // Send the job's final output first, including writes after the last poll.
            if emit(&mut log, &mut emitted_text, &mut opts) {
                return SuccessTuple::success();
            }
            if !emitted_text && opts.wait_if_stopped && stopped_sleep < 0.2 {
                std::thread::sleep(Duration::from_secs_f64(stopped_sleep));
                stopped_sleep = (stopped_sleep * 1.1 * 1000.0).round() / 1000.0;
                continue;
            }
            if emitted_text || !opts.wait_if_stopped {
                let result = settled_result(src);
                if let Some(on_stop) = opts.on_stop.as_mut() {
                    on_stop(&result);
                }
            }
            // A deferred publisher may finish writing while the callback waits.
            break;
        }
        // v4 also waited until the job had printed something (`emitted_text`), so a job whose
        // first act was a silent read was never answered; the latest lines have been emitted
        // above, which is all that wait was for.
        if opts.accept_input && src.is_blocking_on_stdin() {
            if emit(&mut log, &mut emitted_text, &mut opts) {
                return SuccessTuple::success();
            }
            let data = match opts.input.as_mut() {
                Some(input) => input(),
                None => {
                    let mut line = String::new();
                    std::io::stdin().read_line(&mut line).ok().map(|_| line)
                }
            };
            if let Some(data) = data {
                let _ = src.write_stdin(&data);
            }
        }
        let sig = signature(&log);
        if sig != last_sig {
            last_sig = sig;
            if emit(&mut log, &mut emitted_text, &mut opts) {
                return SuccessTuple::success();
            }
        }
        let begin = Instant::now();
        while begin.elapsed() < poll {
            std::thread::sleep(Duration::from_millis(10).min(poll));
        }
    }
    emit(&mut log, &mut emitted_text, &mut opts);
    SuccessTuple::success()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lines_to_show_slices_like_python() {
        // lines[(-1 * n):] over 5 lines
        assert_eq!(slice_start(5, 2), 3);
        assert_eq!(slice_start(5, 30), 0);
        assert_eq!(slice_start(5, 0), 0);
        assert_eq!(slice_start(5, -2), 2);
        assert_eq!(slice_start(5, -9), 5);
    }

    #[test]
    fn a_stopped_job_emits_its_final_line_before_the_result() {
        use std::cell::RefCell;

        struct FinishingJob(std::path::PathBuf);

        impl MonitorSource for FinishingJob {
            fn rotating_log(&mut self) -> Option<RotatingFile> {
                RotatingFile::new(&self.0, Default::default()).ok()
            }
            fn lines_to_show(&mut self) -> i64 {
                0
            }
            fn timestamp_format(&self) -> String {
                String::new()
            }
            fn refresh_seconds(&self) -> Seconds {
                Seconds::Int(1)
            }
            fn status(&mut self) -> Status {
                self.rotating_log().unwrap().write("final line\n").unwrap();
                Status::Stopped
            }
            fn result(&mut self) -> SuccessTuple {
                SuccessTuple::success()
            }
            fn is_blocking_on_stdin(&mut self) -> bool {
                false
            }
            fn write_stdin(&mut self, _data: &str) -> std::io::Result<()> {
                unreachable!("the fixture never requests input")
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let mut job = FinishingJob(dir.path().join("job.log"));
        job.rotating_log().unwrap().write("first line\n").unwrap();
        let events = RefCell::new(Vec::new());
        monitor_log_stream(
            &mut job,
            |line| {
                events.borrow_mut().push(line.trim_end().to_owned());
                MonitorControl::Continue
            },
            MonitorOptions {
                stop_on_exit: true,
                on_stop: Some(Box::new(|_| events.borrow_mut().push("stopped".into()))),
                ..Default::default()
            },
        );
        assert_eq!(events.into_inner(), ["first line", "final line", "stopped"]);
    }

    /// A stopped job with one logged line whose result is recorded only at the `ready`th read.
    struct LateResult {
        log: std::path::PathBuf,
        reads: usize,
        ready: usize,
    }

    impl MonitorSource for LateResult {
        fn rotating_log(&mut self) -> Option<RotatingFile> {
            RotatingFile::new(&self.log, Default::default()).ok()
        }
        fn lines_to_show(&mut self) -> i64 {
            0
        }
        fn timestamp_format(&self) -> String {
            String::new()
        }
        fn refresh_seconds(&self) -> Seconds {
            Seconds::Int(1)
        }
        fn status(&mut self) -> Status {
            Status::Stopped
        }
        fn result(&mut self) -> SuccessTuple {
            self.reads += 1;
            if self.reads >= self.ready {
                SuccessTuple::ok("Success")
            } else {
                SuccessTuple::fail(NO_RESULT_MESSAGE)
            }
        }
        fn is_blocking_on_stdin(&mut self) -> bool {
            false
        }
        fn write_stdin(&mut self, _data: &str) -> std::io::Result<()> {
            unreachable!("the fixture never requests input")
        }
    }

    fn reported_result(ready: usize) -> (SuccessTuple, Duration) {
        let dir = tempfile::tempdir().unwrap();
        let mut job = LateResult {
            log: dir.path().join("job.log"),
            reads: 0,
            ready,
        };
        job.rotating_log().unwrap().write("a line\n").unwrap();
        let mut reported = None;
        let started = Instant::now();
        monitor_log_stream(
            &mut job,
            |_| MonitorControl::Continue,
            MonitorOptions {
                stop_on_exit: true,
                on_stop: Some(Box::new(|result| reported = Some(result.clone()))),
                ..Default::default()
            },
        );
        (reported.expect("on_stop ran"), started.elapsed())
    }

    #[test]
    fn a_result_recorded_just_after_the_job_stops_is_the_one_reported() {
        let (result, _) = reported_result(4);
        assert!(result.success, "{}", result.message);
        assert_eq!(result.message, "Success");
    }

    #[test]
    fn a_job_that_never_records_a_result_reports_none_after_a_bounded_wait() {
        let (result, waited) = reported_result(usize::MAX);
        assert!(!result.success);
        assert_eq!(result.message, NO_RESULT_MESSAGE);
        assert!(waited >= RESULT_SETTLE, "{waited:?}");
        assert!(waited < RESULT_SETTLE * 3, "{waited:?}");
    }
}
