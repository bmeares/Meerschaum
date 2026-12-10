//! `install plugins` in a team terminal (ADR 0015): the team's configuration has no
//! repository, so the CLI asks the terminal bridge, which unpack-installs each plugin for the
//! member of the terminal's session ([`meerschaum_core::terminal_request`]).
//!
//! - Only in a team scope whose terminal names its bridge ([`BRIDGE_VAR`]), with the terminal on
//!   stdin and stdout. Anything else, or no answer within [`ACK_TIMEOUT`], falls back to the
//!   caller's error (the repository is not available inside the team's sandbox).
//! - The request carries the plugin's name only: flags are not sent, and another repository than
//!   the default one is refused (the bridge installs from this server's).
//! - While it waits for a reply, the terminal is in raw mode: keys are not echoed, and `Ctrl+C`
//!   stops waiting (the install goes on on the server).

use meerschaum_core::SuccessTuple;
use meerschaum_core::terminal_request::{
    BRIDGE_PTY, BRIDGE_TMUX, BRIDGE_VAR, Reply, Status, install_request, is_plugin_name,
};

use crate::builtin::ActionResult;
use crate::dispatch::Runtime;
use crate::format::TupleArgs;

use super::{info, print_tuple};

/// How long the bridge may take to accept or refuse a request.
pub const ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How long to wait for an accepted install to finish.
pub const DONE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// Ask the bridge to install `names`; `None` when no bridge can be asked (or none answered).
/// The bridge installs from this server's repository only, so `repository` (another one the
/// member named) is refused rather than ignored.
pub(super) fn install(
    rt: &mut Runtime<'_>,
    names: &[String],
    repository: Option<String>,
) -> Option<ActionResult> {
    super::lifecycle::team_scope(rt)?;
    let tmux = match (rt.env)(BRIDGE_VAR).as_deref() {
        Some(BRIDGE_TMUX) => true,
        Some(BRIDGE_PTY) => false,
        _ => return None,
    };
    if let Some(repository) = repository {
        return Some(Ok(SuccessTuple::fail(format!(
            "A team terminal installs plugins from this server's repository only, not \
             '{repository}': run `install plugins` without `-r`."
        ))));
    }
    let mut terminal = Terminal::open()?;
    let mut all = SuccessTuple::success();
    for (index, name) in names.iter().enumerate() {
        if !is_plugin_name(name) {
            all = SuccessTuple::fail(format!("Invalid plugin name '{name}'."));
            print_tuple(rt, &all, TupleArgs::default());
            continue;
        }
        info(
            rt,
            &format!("Asking the server to install plugin '{name}' for you..."),
        );
        let request = install_request(name, tmux)?;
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
            // Print progress with CR+LF safety (or temporarily disable raw only? No: keep echo
            // off across the transition, write CRLF-safe info, then wait for completion).
            let mut msg = first.message.replace('\n', "\r\n");
            msg.push_str("\r\n");
            let _ = std::io::Write::write_all(&mut std::io::stdout(), msg.as_bytes());
            let _ = std::io::Write::flush(&mut std::io::stdout());
            terminal.wait(DONE_TIMEOUT).unwrap_or_else(|| Reply {
                status: Status::Failed,
                message: format!(
                    "Stopped waiting for plugin '{name}': the install goes on on the server. \
                     Its result is on the Plugins page of the web console."
                ),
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
