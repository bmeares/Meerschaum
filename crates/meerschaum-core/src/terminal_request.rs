//! Terminal requests ([ADR 0015](../../../docs/adr/0015-team-terminals-request-plugin-installs-in-band.md)):
//! what the `mrsm` CLI in a team terminal writes into its own output for the terminal bridge, and
//! what the bridge writes back into the terminal's input.
//!
//! - **Request**: `ESC ] 7701 ; mrsm.<verb> ; <payload> BEL` (or `ESC \`), and nothing else: no
//!   user, flags or repository. The [`Verb`]s are `install` (ADR 0015), `delete`, `publish`,
//!   `dashboard.show`, `dashboard.publish` and `dashboard.withdraw`. Under tmux the CLI wraps it
//!   in tmux's passthrough (`ESC P tmux; ... ESC \`, every `ESC` doubled), which tmux unwraps for
//!   the bridge.
//! - **Recognition** ([`Scanner`]): only a complete request of printable ASCII shorter than
//!   [`MAX_REQUEST_BYTES`]. Any other character before its terminator (a newline, an escape, a
//!   non-ASCII character) abandons it, and everything held passes through to the browser
//!   unchanged, so output interleaved into a request never becomes part of a payload. A request
//!   split across writes is reassembled. A complete request whose payload breaks its verb's rule
//!   is [`Found::Invalid`].
//! - **Reply** ([`encode_reply`]): `ESC ] 7701 ; mrsm.reply ; <status> ; <hex message> BEL`. Its
//!   body is letters, digits, `.` and `;`, so a reply that lands in a prompt is inert text.

/// The variable that tells the CLI in a team terminal how its output reaches the bridge:
/// [`BRIDGE_TMUX`] or [`BRIDGE_PTY`]. Without it, nothing reads a request.
pub const BRIDGE_VAR: &str = "MRSM_TERMINAL_BRIDGE";
/// The team terminal runs under tmux (requests are wrapped in its passthrough).
pub const BRIDGE_TMUX: &str = "tmux";
/// The team terminal is the shell on the bridge's own PTY.
pub const BRIDGE_PTY: &str = "pty";

/// The private OSC number of terminal requests and replies.
pub const OSC: &str = "7701";
/// The longest request recognized, from its `ESC` to its terminator.
pub const MAX_REQUEST_BYTES: usize = 160;
/// The longest plugin name a request may carry.
pub const MAX_NAME_BYTES: usize = 64;
/// The longest Grafana dashboard UID a request may carry.
pub const MAX_DASHBOARD_UID_BYTES: usize = 40;
/// The longest wire reply buffered by [`ReplyReader`] (fits a 32 KiB hex-encoded message).
pub const MAX_REPLY_BYTES: usize = 128 * 1024;

const ESC: char = '\x1b';
const BEL: char = '\x07';
const REPLY_PREFIX: &str = "\x1b]7701;mrsm.reply;";

/// The plugin-name rule (the console's `is_safe_plugin_name`): ASCII letters, digits, `_` and
/// `-`, at most [`MAX_NAME_BYTES`].
pub fn is_plugin_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The Grafana dashboard UID rule: ASCII letters, digits, `-` and `_`, length `1..=40`.
pub fn is_dashboard_uid(uid: &str) -> bool {
    (1..=MAX_DASHBOARD_UID_BYTES).contains(&uid.len())
        && uid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Parse the payload of [`Verb::DashboardPublish`]: `<uid>` or `<uid>;overwrite` (never a team
/// name or flags).
pub fn parse_dashboard_publish_payload(payload: &str) -> Option<(&str, bool)> {
    if let Some(uid) = payload.strip_suffix(";overwrite") {
        is_dashboard_uid(uid).then_some((uid, true))
    } else {
        is_dashboard_uid(payload).then_some((payload, false))
    }
}

/// What a request asks the bridge to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    /// Unpack-install the plugin from this server's repository (`install plugins`).
    Install,
    /// Delete the member's plugin from this server's repository (`delete plugins`).
    Delete,
    /// Publish the plugin from the terminal team's plugin store to this server's repository as
    /// the member (`register plugins`); the server packages it.
    Publish,
    /// List published interactive Grafana dashboards for the terminal's team (`show dashboards`).
    DashboardShow,
    /// Publish or update a Grafana dashboard copy for the terminal's team (`publish dashboards`).
    DashboardPublish,
    /// Withdraw a published Grafana dashboard copy for the terminal's team (`withdraw dashboards`).
    DashboardWithdraw,
}

impl Verb {
    /// Every verb the bridge recognizes.
    pub const ALL: [Verb; 6] = [
        Verb::Install,
        Verb::Delete,
        Verb::Publish,
        Verb::DashboardShow,
        Verb::DashboardPublish,
        Verb::DashboardWithdraw,
    ];

    /// The request up to the payload: `ESC ] 7701 ; mrsm.<verb> ;`.
    fn prefix(self) -> &'static str {
        match self {
            Verb::Install => "\x1b]7701;mrsm.install;",
            Verb::Delete => "\x1b]7701;mrsm.delete;",
            Verb::Publish => "\x1b]7701;mrsm.publish;",
            Verb::DashboardShow => "\x1b]7701;mrsm.dashboard.show;",
            Verb::DashboardPublish => "\x1b]7701;mrsm.dashboard.publish;",
            Verb::DashboardWithdraw => "\x1b]7701;mrsm.dashboard.withdraw;",
        }
    }

    /// Whether `payload` satisfies this verb's strict input rule.
    pub fn valid_payload(self, payload: &str) -> bool {
        match self {
            Verb::Install | Verb::Delete | Verb::Publish => is_plugin_name(payload),
            Verb::DashboardShow => payload.is_empty(),
            Verb::DashboardPublish => parse_dashboard_publish_payload(payload).is_some(),
            Verb::DashboardWithdraw => is_dashboard_uid(payload),
        }
    }
}

/// The request for `verb` with `payload`, as the CLI writes it (`tmux`: wrapped in tmux's
/// passthrough); `None` when `payload` breaks the verb's rule.
pub fn request(verb: Verb, payload: &str, tmux: bool) -> Option<String> {
    if !verb.valid_payload(payload) {
        return None;
    }
    let request = format!("{}{payload}{BEL}", verb.prefix());
    if request.len() > MAX_REQUEST_BYTES {
        return None;
    }
    Some(if tmux {
        format!("{ESC}Ptmux;{}{ESC}\\", request.replace(ESC, "\x1b\x1b"))
    } else {
        request
    })
}

/// A request the [`Scanner`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// Execute `Verb` with its validated payload.
    Request(Verb, String),
    /// A complete request whose payload breaks its verb's rule.
    Invalid,
}

/// Finds requests in a terminal's output and strips them (see the module docs).
#[derive(Debug, Default)]
pub struct Scanner {
    /// What may still be a request: empty, or starting with `ESC`.
    held: String,
    /// Inside another terminal escape string (`OSC`, `DCS`, `APC`, `PM`, `SOS`), whose body is
    /// forwarded verbatim without scanning for embedded requests until `BEL`, `ST` (`ESC \`),
    /// `CAN` (`0x18`), or `SUB` (`0x1a`).
    in_escape_string: bool,
    escape_esc: bool,
    /// The verb whose whole prefix `held` starts with (`held` is then in the name).
    verb: Option<Verb>,
}

impl Scanner {
    /// The output to show for `text`, and the requests it completed.
    pub fn push(&mut self, text: &str) -> (String, Vec<Found>) {
        let mut out = String::with_capacity(text.len());
        let mut found = Vec::new();
        for c in text.chars() {
            self.step(c, &mut out, &mut found);
        }
        (out, found)
    }

    /// What is held at the end of the output (an unfinished request is shown as it was).
    pub fn flush(&mut self) -> String {
        self.in_escape_string = false;
        self.escape_esc = false;
        self.release()
    }

    fn step(&mut self, c: char, out: &mut String, found: &mut Vec<Found>) {
        if self.in_escape_string {
            out.push(c);
            if self.escape_esc {
                self.escape_esc = false;
                if c == '\\' {
                    self.in_escape_string = false;
                } else if c == ESC {
                    self.escape_esc = true;
                }
            } else {
                match c {
                    BEL | '\x18' | '\x1a' => self.in_escape_string = false,
                    ESC => self.escape_esc = true,
                    _ => {}
                }
            }
            return;
        }
        if self.held.is_empty() {
            if c == ESC {
                self.held.push(c);
            } else {
                out.push(c);
            }
            return;
        }
        if self.verb.is_none() {
            self.held.push(c);
            if let Some(verb) = Verb::ALL.into_iter().find(|v| v.prefix() == self.held) {
                self.verb = Some(verb);
                return;
            }
            if Verb::ALL
                .into_iter()
                .any(|v| v.prefix().starts_with(self.held.as_str()))
            {
                return;
            }
            self.held.pop();
            let held_introducer = self.held == "\x1b" && matches!(c, 'P' | '_' | '^' | 'X');
            let held_osc = self.held.starts_with("\x1b]");
            if held_introducer || held_osc {
                self.enter_escape_string(c, out, found);
            } else {
                self.abandon(c, out);
            }
            return;
        }
        // In the name, or after the `ESC` of a closing `ESC \`.
        if self.held.ends_with(ESC) {
            if c == '\\' {
                self.held.pop();
                self.finish(found);
            } else {
                self.held.pop();
                out.push_str(&self.release());
                self.held.push(ESC);
                self.step(c, out, found);
            }
            return;
        }
        match c {
            BEL => self.finish(found),
            ESC => self.held.push(c),
            ' '..='~' if self.held.len() + 1 < MAX_REQUEST_BYTES => self.held.push(c),
            _ => self.enter_escape_string(c, out, found),
        }
    }

    /// What was held, no longer a request.
    fn release(&mut self) -> String {
        self.verb = None;
        std::mem::take(&mut self.held)
    }

    /// Show what was held as the start of another escape string, and forward `c` in it.
    fn enter_escape_string(&mut self, c: char, out: &mut String, found: &mut Vec<Found>) {
        out.push_str(&self.release());
        self.in_escape_string = true;
        self.escape_esc = false;
        self.step(c, out, found);
    }

    /// Show what was held, then read `c` afresh (it may start a request).
    fn abandon(&mut self, c: char, out: &mut String) {
        out.push_str(&self.release());
        let mut ignored = Vec::new();
        self.step(c, out, &mut ignored);
        debug_assert!(ignored.is_empty());
    }

    fn finish(&mut self, found: &mut Vec<Found>) {
        let Some(verb) = self.verb else {
            return;
        };
        let held = self.release();
        let payload = &held[verb.prefix().len()..];
        found.push(if verb.valid_payload(payload) {
            Found::Request(verb, payload.to_string())
        } else {
            Found::Invalid
        });
    }
}

/// How the bridge answered a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The request started; a final reply ([`Status::is_final`]) follows.
    Accepted,
    /// The request was done.
    Done,
    /// The request was refused (nothing was started).
    Refused,
    /// The target already exists and requires explicit overwrite confirmation.
    Conflict,
    /// The request ran and failed.
    Failed,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Status::Accepted => "accepted",
            Status::Done => "done",
            Status::Refused => "refused",
            Status::Conflict => "conflict",
            Status::Failed => "failed",
        }
    }

    fn parse(text: &str) -> Option<Status> {
        Some(match text {
            "accepted" => Status::Accepted,
            "done" => Status::Done,
            "refused" => Status::Refused,
            "conflict" => Status::Conflict,
            "failed" => Status::Failed,
            _ => return None,
        })
    }

    /// Whether no other reply follows this one.
    pub fn is_final(self) -> bool {
        self != Status::Accepted
    }
}

/// The bridge's answer to a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    /// What happened.
    pub status: Status,
    /// What to tell the member.
    pub message: String,
}

/// The reply as the bridge writes it into the terminal's input.
pub fn encode_reply(reply: &Reply) -> String {
    let hex: String = reply.message.bytes().map(|b| format!("{b:02x}")).collect();
    format!("{REPLY_PREFIX}{};{hex}{BEL}", reply.status.as_str())
}

/// Reads replies from the terminal's input (the CLI's stdin), skipping everything else.
#[derive(Debug, Default)]
pub struct ReplyReader {
    pending: Vec<u8>,
}

impl ReplyReader {
    /// The replies `bytes` completed.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Reply> {
        self.pending.extend_from_slice(bytes);
        let mut replies = Vec::new();
        let prefix = REPLY_PREFIX.as_bytes();
        loop {
            let Some(start) = find(&self.pending, prefix) else {
                // Keep only what may begin a reply.
                let keep = (1..=prefix.len().min(self.pending.len()))
                    .rev()
                    .find(|n| prefix.starts_with(&self.pending[self.pending.len() - n..]))
                    .unwrap_or(0);
                self.pending.drain(..self.pending.len() - keep);
                return replies;
            };
            self.pending.drain(..start);
            let Some(end) = self.pending.iter().position(|b| *b == BEL as u8) else {
                if self.pending.len() > MAX_REPLY_BYTES {
                    self.pending.clear();
                }
                return replies;
            };
            let body: Vec<u8> = self.pending.drain(..=end).collect();
            let body = &body[prefix.len()..body.len() - 1];
            if let Some(reply) = parse_reply_body(body) {
                replies.push(reply);
            }
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_reply_body(body: &[u8]) -> Option<Reply> {
    let body = std::str::from_utf8(body).ok()?;
    let (status, hex) = body.split_once(';')?;
    if !hex.is_ascii() || hex.len() % 2 != 0 {
        return None;
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    Some(Reply {
        status: Status::parse(status)?,
        message: String::from_utf8_lossy(&bytes).into_owned(),
    })
}

#[cfg(test)]
mod tests;
