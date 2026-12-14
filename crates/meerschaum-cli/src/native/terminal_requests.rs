//! Plugin actions in a team terminal (ADR 0015): the team's configuration has no repository,
//! so the CLI asks the terminal bridge, which acts for the member of the terminal's session
//! ([`meerschaum_core::terminal_request`]). `install plugins` asks for [`Verb::Install`] (an
//! unpack install), `delete plugins` for [`Verb::Delete`], `register plugins` for
//! [`Verb::Publish`] (the server packages the plugin from the team's plugins).
//!
//! - Only in a team scope whose terminal names its bridge ([`BRIDGE_VAR`]), with the terminal on
//!   stdin and stdout ([`Bridge::find`]). Anything else, or no answer within [`ACK_TIMEOUT`],
//!   is the caller's to answer ([`ask`] returns `None`).
//! - The request carries the plugin's name only: flags are not sent, and another repository than
//!   the default one is refused ([`other_repository`]): the bridge acts on this server's.
//! - While it waits for a reply, the terminal is in raw mode: keys are not echoed, and `Ctrl+C`
//!   stops waiting (the request goes on on the server).
//!
//! A new verb needs its [`Verb`] in `meerschaum_core::terminal_request`, its texts in [`Texts`],
//! the bridge's answer (`meerschaum_server::webterm::plugin_requests`), and a caller here.

use meerschaum_core::SuccessTuple;
use meerschaum_core::terminal_request::{
    BRIDGE_PTY, BRIDGE_TMUX, BRIDGE_VAR, Reply, Status, Verb, is_plugin_name, request,
};

use crate::builtin::ActionResult;
use crate::dispatch::Runtime;
use crate::format::TupleArgs;

use super::{info, print_tuple};

/// How long the bridge may take to accept or refuse a request.
pub const ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How long to wait for an accepted request to finish.
pub const DONE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// The terminal bridge of a team terminal.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bridge {
    /// Requests are wrapped in tmux's passthrough.
    tmux: bool,
}

impl Bridge {
    /// The bridge to ask, in a team scope whose terminal names one.
    pub(super) fn find(rt: &Runtime<'_>) -> Option<Bridge> {
        super::lifecycle::team_scope(rt)?;
        match (rt.env)(BRIDGE_VAR).as_deref() {
            Some(BRIDGE_TMUX) => Some(Bridge { tmux: true }),
            Some(BRIDGE_PTY) => Some(Bridge { tmux: false }),
            _ => None,
        }
    }
}

/// What the CLI says about a `verb` request.
struct Texts(Verb);

impl Texts {
    fn action(&self) -> &'static str {
        match self.0 {
            Verb::Install => "install",
            Verb::Delete => "delete",
            Verb::Publish => "publish",
            Verb::DashboardShow => "list",
            Verb::DashboardPublish => "publish",
            Verb::DashboardWithdraw => "withdraw",
        }
    }

    /// The action as the command names it (`register plugins` publishes).
    fn command(&self) -> &'static str {
        match self.0 {
            Verb::Publish => "register",
            Verb::DashboardShow => "show",
            _ => self.action(),
        }
    }

    fn asking(&self, name: &str) -> String {
        format!(
            "Asking the server to {} plugin '{name}' for you...",
            self.action()
        )
    }

    fn stopped_waiting(&self, name: &str) -> String {
        format!(
            "Stopped waiting for plugin '{name}': the {} goes on on the server. Its result is on \
             the Plugins page of the web console.",
            self.action()
        )
    }
}

/// The refusal of `verb` requests for `repository`, another than the default one the member
/// named: the bridge acts on this server's repository only, so it is refused rather than ignored.
pub(super) fn other_repository(verb: Verb, repository: &str) -> SuccessTuple {
    let texts = Texts(verb);
    let (action, command) = (texts.action(), texts.command());
    let (does, preposition) = match verb {
        Verb::Publish => ("publishes".to_string(), "to"),
        _ => (format!("{action}s"), "from"),
    };
    SuccessTuple::fail(format!(
        "A team terminal {does} plugins {preposition} this server's repository only, not \
         '{repository}': run `{command} plugins` without `-r`."
    ))
}

/// `install plugins <names>` through the bridge; `None` when no bridge can be asked (or none
/// answered).
pub(super) fn install(
    rt: &mut Runtime<'_>,
    names: &[String],
    repository: Option<String>,
) -> Option<ActionResult> {
    let bridge = Bridge::find(rt)?;
    if let Some(repository) = repository {
        return Some(Ok(other_repository(Verb::Install, &repository)));
    }
    ask(rt, bridge, Verb::Install, names)
}

/// Ask `bridge` to `verb` each of `names`, printing each result; `None` when the terminal is not
/// on stdin and stdout or the first request got no answer.
pub(super) fn ask(
    rt: &mut Runtime<'_>,
    bridge: Bridge,
    verb: Verb,
    names: &[String],
) -> Option<ActionResult> {
    let texts = Texts(verb);
    let mut terminal = Terminal::open()?;
    let mut all = SuccessTuple::success();
    for (index, name) in names.iter().enumerate() {
        if !is_plugin_name(name) {
            all = SuccessTuple::fail(format!("Invalid plugin name '{name}'."));
            print_tuple(rt, &all, TupleArgs::default());
            continue;
        }
        info(rt, &texts.asking(name));
        let request = request(verb, name, bridge.tmux)?;
        // Hold raw mode before writing the request and across the Accepted -> Done/Failed
        // transition so fast bridge replies never echo raw escape bytes back to the terminal.
        let _raw = Raw::on()?;
        let Some(first) = terminal.ask(&request) else {
            drop(_raw);
            if index == 0 {
                return None;
            }
            all = SuccessTuple::fail(format!("The server did not answer for plugin '{name}'."));
            print_tuple(rt, &all, TupleArgs::default());
            continue;
        };
        let last = if first.status == Status::Accepted {
            // Keep raw mode active across the transition and write CRLF-safe progress.
            let mut msg = first.message.replace('\n', "\r\n");
            msg.push_str("\r\n");
            let _ = std::io::Write::write_all(&mut std::io::stdout(), msg.as_bytes());
            let _ = std::io::Write::flush(&mut std::io::stdout());
            terminal.wait(DONE_TIMEOUT).unwrap_or_else(|| Reply {
                status: Status::Failed,
                message: texts.stopped_waiting(name),
            })
        } else {
            first
        };
        drop(_raw);
        let result = SuccessTuple {
            success: last.status == Status::Done,
            message: last.message,
        };
        print_tuple(rt, &result, TupleArgs::default());
        if !result.success {
            all = result;
        }
    }
    Some(Ok(if all.success {
        SuccessTuple::success()
    } else {
        all
    }))
}

/// Send one terminal request and wait for its final reply; `None` when stdin/stdout is not a
/// terminal or the bridge does not answer within [`ACK_TIMEOUT`]. When `quiet` is `true`,
/// intermediate [`Status::Accepted`] progress text is suppressed so `--nopretty` output stays
/// machine-readable.
pub(super) fn ask_single(bridge: Bridge, verb: Verb, payload: &str, quiet: bool) -> Option<Reply> {
    let mut terminal = Terminal::open()?;
    let wire = request(verb, payload, bridge.tmux)?;
    let _raw = Raw::on()?;
    let first = terminal.ask(&wire)?;
    let last = if first.status == Status::Accepted {
        if !quiet {
            let mut msg = first.message.replace('\n', "\r\n");
            msg.push_str("\r\n");
            let _ = std::io::Write::write_all(&mut std::io::stdout(), msg.as_bytes());
            let _ = std::io::Write::flush(&mut std::io::stdout());
        }
        terminal.wait(DONE_TIMEOUT).unwrap_or_else(|| Reply {
            status: Status::Failed,
            message: "Stopped waiting for the server to answer the dashboard request.".into(),
        })
    } else {
        first
    };
    drop(_raw);
    Some(last)
}

/// The terminal on stdin and stdout (in raw mode only while waiting for a reply).
struct Terminal {
    #[cfg(unix)]
    replies: meerschaum_core::terminal_request::ReplyReader,
    #[cfg(unix)]
    queued: std::collections::VecDeque<Reply>,
}

/// Raw mode while it lives.
struct Raw;

impl Raw {
    fn on() -> Option<Raw> {
        crossterm::terminal::enable_raw_mode().ok().map(|()| Raw)
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        let _ = crossterm::terminal::disable_raw_mode();
    }
}

impl Terminal {
    #[cfg(unix)]
    fn open() -> Option<Terminal> {
        use std::io::IsTerminal;
        if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
            return None;
        }
        Some(Terminal {
            replies: Default::default(),
            queued: Default::default(),
        })
    }

    #[cfg(not(unix))]
    fn open() -> Option<Terminal> {
        None
    }

    /// Write `request` and read the first reply.
    fn ask(&mut self, request: &str) -> Option<Reply> {
        use std::io::Write;
        let mut stdout = std::io::stdout();
        stdout.write_all(request.as_bytes()).ok()?;
        stdout.flush().ok()?;
        self.wait(ACK_TIMEOUT)
    }

    /// The next reply within `timeout`; `None` on `Ctrl+C`, end of input or timeout.
    /// Caller holds [`Raw`] for the full request/reply exchange.
    #[cfg(unix)]
    fn wait(&mut self, timeout: std::time::Duration) -> Option<Reply> {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        if let Some(reply) = self.queued.pop_front() {
            return Some(reply);
        }
        let deadline = std::time::Instant::now() + timeout;
        let stdin = std::io::stdin();
        let mut buffer = [0u8; 4096];
        loop {
            let left = deadline.checked_duration_since(std::time::Instant::now())?;
            let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
            let wait = Timespec {
                tv_sec: left.as_secs().min(1) as _,
                tv_nsec: if left.as_secs() == 0 {
                    left.subsec_nanos() as _
                } else {
                    0
                },
            };
            match poll(&mut fds, Some(&wait)) {
                Ok(0) => continue,
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => return None,
            }
            let read = rustix::io::read(&stdin, &mut buffer).ok()?;
            if read == 0 {
                return None;
            }
            let bytes = &buffer[..read];
            self.queued.extend(self.replies.push(bytes));
            if let Some(reply) = self.queued.pop_front() {
                return Some(reply);
            }
            // `Ctrl+C` in raw mode (outside a reply: replies are letters, digits, `.` and `;`).
            if bytes.contains(&0x03) {
                return None;
            }
        }
    }

    #[cfg(not(unix))]
    fn wait(&mut self, _timeout: std::time::Duration) -> Option<Reply> {
        None
    }
}
