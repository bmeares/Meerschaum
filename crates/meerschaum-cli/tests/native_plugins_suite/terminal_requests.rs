//! `install plugins` in a team terminal (ADR 0015): the CLI writes a terminal request
//! into its own output and reads the bridge's replies from its input. Each test plays the bridge
//! on a pseudo-terminal.

use std::io::{Read, Write};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::plugin_lifecycle_support::Home;
use meerschaum_core::terminal_request::{Reply, Status, encode_reply};
use portable_pty::{CommandBuilder, PtySize, native_pty_system};

const TEAM_SCOPE: (&str, &str) = ("MRSM_TEAM_SCOPE", "wetlands");
const NO_DEFAULT_REPOSITORY: (&str, &str) = (
    "MRSM_CONFIG",
    r#"{"meerschaum": {"connectors": {"api": {"mrsm": null}}}}"#,
);
const NO_PYTHON: (&str, &str) = ("MRSM_PYTHON", "/nonexistent/mrsm-test-python");
const SANDBOX_MESSAGE: &str = "is not available inside the sandbox of team 'wetlands'";

/// `mrsm <args>` on a pseudo-terminal: its output arrives on `output`, `input` writes to it.
struct Session {
    output: mpsc::Receiver<Vec<u8>>,
    input: Box<dyn Write + Send>,
    child: Box<dyn portable_pty::Child + Send + Sync>,
    seen: Vec<u8>,
}

impl Session {
    fn start(home: &Home, args: &[&str], extra: &[(&str, &str)]) -> Session {
        let pair = native_pty_system()
            .openpty(PtySize {
                rows: 40,
                cols: 200,
                pixel_width: 0,
                pixel_height: 0,
            })
            .unwrap();
        let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_mrsm-cli"));
        command.args(args);
        command.env_clear();
        let mut env = home.env();
        for (key, value) in extra {
            env.retain(|(k, _)| k != key);
            env.push((key.to_string(), value.to_string()));
        }
        for (key, value) in env {
            command.env(key, value);
        }
        command.env("TERM", "xterm-256color");
        let child = pair.slave.spawn_command(command).unwrap();
        drop(pair.slave);
        let mut reader = pair.master.try_clone_reader().unwrap();
        let input = pair.master.take_writer().unwrap();
        let (tx, output) = mpsc::channel();
        std::thread::spawn(move || {
            let _master = pair.master;
            let mut buffer = [0u8; 4096];
            while let Ok(n) = reader.read(&mut buffer) {
                if n == 0 || tx.send(buffer[..n].to_vec()).is_err() {
                    break;
                }
            }
        });
        Session {
            output,
            input,
            child,
            seen: Vec::new(),
        }
    }

    /// Read until `done` holds for everything seen (panics after `within`).
    fn until(&mut self, within: Duration, done: impl Fn(&str) -> bool) -> String {
        let deadline = Instant::now() + within;
        loop {
            let text = String::from_utf8_lossy(&self.seen).into_owned();
            if done(&text) {
                return text;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            match self
                .output
                .recv_timeout(left.min(Duration::from_millis(200)))
            {
                Ok(bytes) => self.seen.extend(bytes),
                Err(mpsc::RecvTimeoutError::Timeout) if Instant::now() < deadline => {}
                _ => panic!("timed out; seen: {text:?}"),
            }
        }
    }

    fn reply(&mut self, status: Status, message: &str) {
        let wire = encode_reply(&Reply {
            status,
            message: message.into(),
        });
        self.input.write_all(wire.as_bytes()).unwrap();
        self.input.flush().unwrap();
    }

    /// Wait for the process to end; `true` when it succeeded.
    fn finish(&mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                while let Ok(bytes) = self.output.recv_timeout(Duration::from_millis(300)) {
                    self.seen.extend(bytes);
                }
                return status.success();
            }
            assert!(Instant::now() < deadline, "the process did not end");
            if let Ok(bytes) = self.output.recv_timeout(Duration::from_millis(100)) {
                self.seen.extend(bytes);
            }
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.seen).into_owned()
    }
}

fn team_terminal(bridge: &str) -> Vec<(&str, &str)> {
    vec![
        NO_PYTHON,
        TEAM_SCOPE,
        NO_DEFAULT_REPOSITORY,
        ("MRSM_TERMINAL_BRIDGE", bridge),
    ]
}

const REQUEST: &str = "\x1b]7701;mrsm.install;gauge\x07";

#[test]
fn a_team_terminal_asks_its_bridge_and_shows_the_result() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["install", "plugins", "gauge", "--force", "-r", "api:mrsm"],
        &team_terminal("pty"),
    );
    let seen = session.until(Duration::from_secs(60), |text| text.contains(REQUEST));
    // The request names the plugin and nothing else (no flags, no repository, no user).
    assert_eq!(seen.matches("\x1b]7701;").count(), 1, "{seen:?}");
    session.reply(
        Status::Accepted,
        "Installing plugin 'gauge' on the server...",
    );
    session.until(Duration::from_secs(10), |text| {
        text.contains("Installing plugin 'gauge' on the server...")
    });
    session.reply(
        Status::Done,
        "Installed plugin 'gauge'. Reopen the terminal to use it.",
    );
    let success = session.finish();
    let text = session.text();
    assert!(success, "{text:?}");
    assert!(
        text.contains("Installed plugin 'gauge'. Reopen the terminal to use it."),
        "{text:?}"
    );
    assert!(!text.contains(SANDBOX_MESSAGE), "{text:?}");
}

#[test]
fn a_refusal_is_shown_and_fails_the_action() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["install", "plugins", "gauge"],
        &team_terminal("pty"),
    );
    session.until(Duration::from_secs(60), |text| text.contains(REQUEST));
    session.reply(
        Status::Refused,
        "Plugin 'gauge' may not exist on this server or may not be granted to your team.",
    );
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(text.contains("may not be granted to your team"), "{text:?}");
}

#[test]
fn under_tmux_the_request_is_wrapped_in_its_passthrough() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["install", "plugins", "gauge"],
        &team_terminal("tmux"),
    );
    session.until(Duration::from_secs(60), |text| {
        text.contains("\x1bPtmux;\x1b\x1b]7701;mrsm.install;gauge\x07\x1b\\")
    });
    session.reply(Status::Done, "Installed plugin 'gauge'.");
    assert!(session.finish(), "{:?}", session.text());
}

#[test]
fn without_an_answer_the_sandbox_message_stays() {
    let home = Home::new();
    // A terminal whose bridge never answers (an older server, or a detached session).
    let mut session = Session::start(
        &home,
        &["install", "plugins", "gauge"],
        &team_terminal("pty"),
    );
    session.until(Duration::from_secs(60), |text| text.contains(REQUEST));
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(text.contains(SANDBOX_MESSAGE), "{text:?}");

    // Not on a terminal, or not in a team terminal: no request at all.
    for extra in [
        team_terminal("pty"),
        vec![NO_PYTHON, TEAM_SCOPE, NO_DEFAULT_REPOSITORY],
    ] {
        let run = home.run_with(&["install", "plugins", "gauge"], &extra);
        let text = run.text();
        assert!(!run.success, "{text}");
        assert!(!text.contains("\x1b]7701"), "{text:?}");
        assert!(run.flat().contains(SANDBOX_MESSAGE), "{text}");
    }
}

#[test]
fn another_repository_is_refused_naming_this_servers() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["install", "plugins", "gauge", "-r", "api:other"],
        &team_terminal("pty"),
    );
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(!text.contains("\x1b]7701"), "{text:?}");
    assert!(
        text.contains("installs plugins from this server's repository")
            && text.contains("api:other"),
        "{text:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// `delete plugins` (the `mrsm.delete` verb)
// ---------------------------------------------------------------------------------------------

const DELETE: &str = "\x1b]7701;mrsm.delete;gauge\x07";

#[test]
fn a_team_terminal_asks_its_bridge_to_delete_and_shows_the_result() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["delete", "plugins", "gauge", "-y", "-r", "api:mrsm"],
        &team_terminal("tmux"),
    );
    let wrapped = "\x1bPtmux;\x1b\x1b]7701;mrsm.delete;gauge\x07\x1b\\";
    let seen = session.until(Duration::from_secs(60), |text| text.contains(wrapped));
    assert_eq!(seen.matches("\x1b]7701;").count(), 1, "{seen:?}");
    session.reply(
        Status::Accepted,
        "Deleting plugin 'gauge' from this server...",
    );
    session.until(Duration::from_secs(10), |text| {
        text.contains("Deleting plugin 'gauge' from this server...")
    });
    session.reply(Status::Done, "Deleted plugin 'gauge' from this server.");
    let success = session.finish();
    let text = session.text();
    assert!(success, "{text:?}");
    assert!(
        text.contains("Deleted plugin 'gauge' from this server."),
        "{text:?}"
    );
}

#[test]
fn a_refused_delete_fails_the_action_with_the_servers_answer() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["delete", "plugins", "gauge", "-y"],
        &team_terminal("pty"),
    );
    session.until(Duration::from_secs(60), |text| text.contains(DELETE));
    session.reply(Status::Refused, "User 'dax' cannot delete plugin 'gauge'.");
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(
        text.contains("User 'dax' cannot delete plugin 'gauge'."),
        "{text:?}"
    );
}

#[test]
fn a_delete_without_an_answer_points_to_the_console_and_a_local_cli() {
    let home = Home::new();
    // An old tmux without passthrough: the request never reaches the bridge.
    let mut session = Session::start(
        &home,
        &["delete", "plugins", "gauge", "-y"],
        &team_terminal("tmux"),
    );
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(flat.contains("Plugins page of the web console"), "{text:?}");
    assert!(flat.contains("delete plugins gauge -r api:"), "{text:?}");
}

#[test]
fn a_delete_from_another_repository_is_refused_naming_this_servers() {
    let home = Home::new();
    let mut session = Session::start(
        &home,
        &["delete", "plugins", "gauge", "-y", "-r", "api:other"],
        &team_terminal("pty"),
    );
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(!text.contains("\x1b]7701"), "{text:?}");
    assert!(
        text.contains("deletes plugins from this server's repository")
            && text.contains("api:other"),
        "{text:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// `register plugins` (the `mrsm.publish` verb)
// ---------------------------------------------------------------------------------------------

const PUBLISH: &str = "\x1b]7701;mrsm.publish;gauge\x07";

#[test]
fn a_team_terminal_asks_its_bridge_to_publish_and_shows_the_result() {
    let home = Home::new();
    home.write_plugin("gauge/__init__.py", "__version__ = '1.0'\n");
    let mut session = Session::start(
        &home,
        &["register", "plugins", "gauge", "--noask"],
        &team_terminal("pty"),
    );
    let seen = session.until(Duration::from_secs(60), |text| text.contains(PUBLISH));
    // The request names the plugin and nothing else: the server packages it.
    assert_eq!(seen.matches("\x1b]7701;").count(), 1, "{seen:?}");
    session.reply(
        Status::Accepted,
        "Publishing plugin 'gauge' to this server...",
    );
    session.until(Duration::from_secs(10), |text| {
        text.contains("Publishing plugin 'gauge' to this server...")
    });
    session.reply(Status::Done, "Published plugin 'gauge' to this server.");
    let success = session.finish();
    let text = session.text();
    assert!(success, "{text:?}");
    assert!(
        text.contains("Published plugin 'gauge' to this server."),
        "{text:?}"
    );
}

#[test]
fn a_refused_publish_fails_the_action_with_the_servers_answer() {
    let home = Home::new();
    home.write_plugin("gauge.py", "");
    let mut session = Session::start(
        &home,
        &["register", "plugins", "gauge"],
        &team_terminal("pty"),
    );
    session.until(Duration::from_secs(60), |text| text.contains(PUBLISH));
    session.reply(Status::Refused, "User 'pia' cannot edit plugin 'gauge'.");
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(
        text.contains("User 'pia' cannot edit plugin 'gauge'."),
        "{text:?}"
    );
}

#[test]
fn a_publish_without_an_answer_points_to_the_console_and_a_local_cli() {
    let home = Home::new();
    home.write_plugin("gauge.py", "");
    let mut session = Session::start(
        &home,
        &["register", "plugins", "gauge"],
        &team_terminal("tmux"),
    );
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(flat.contains("Plugins page of the web console"), "{text:?}");
    assert!(flat.contains("register plugins gauge -r api:"), "{text:?}");
}

#[test]
fn a_publish_to_another_repository_is_refused_naming_this_servers() {
    let home = Home::new();
    home.write_plugin("gauge.py", "");
    let mut session = Session::start(
        &home,
        &["register", "plugins", "gauge", "-r", "api:other"],
        &team_terminal("pty"),
    );
    let success = session.finish();
    let text = session.text();
    assert!(!success, "{text:?}");
    assert!(!text.contains("\x1b]7701"), "{text:?}");
    assert!(
        text.contains("publishes plugins to this server's repository")
            && text.contains("api:other"),
        "{text:?}"
    );
}
