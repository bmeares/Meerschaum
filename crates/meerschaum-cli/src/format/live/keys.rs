//! Read live monitor keys and restore the saved terminal mode.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(unix)]
static SAVED: Mutex<Option<rustix::termios::Termios>> = Mutex::new(None);
#[cfg(not(unix))]
static SAVED: Mutex<Option<()>> = Mutex::new(None);

pub(super) static PROMPT: AtomicBool = AtomicBool::new(false);

/// Whether a Python worker is waiting for input (its last output ended without a newline).
pub fn worker_prompting() -> bool {
    PROMPT.load(Ordering::SeqCst)
}

/// Single key presses from the terminal while a run is shown inline: canonical input and
/// echo are off (not raw mode: Ctrl-C still raises SIGINT), so typing never writes over the
/// region. Dropping it restores the modes.
pub struct Keys {
    /// The modes are wanted (started on a terminal and not paused).
    want: bool,
    read: bool,
}

impl Keys {
    /// Turn echo off when stdin is a terminal; `read`: also read the keys (else they stay
    /// queued for whatever reads the terminal next).
    pub fn start(read: bool) -> Keys {
        Keys {
            want: enable(),
            read,
        }
    }

    /// A reader that never touches the terminal.
    pub fn inert() -> Keys {
        Keys {
            want: false,
            read: false,
        }
    }

    /// Whether keys are read now.
    pub fn is_on(&self) -> bool {
        self.want && is_saved()
    }

    /// Give the terminal back (before a full-screen view), until [`Keys::resume`].
    pub fn pause(&mut self) {
        if self.want {
            restore_saved();
            self.want = false;
        }
    }

    /// Read keys again after [`Keys::pause`].
    pub fn resume(&mut self) {
        if !self.want {
            self.want = enable();
        }
    }

    /// The keys pressed since the last call (never blocks). The modes are taken again when
    /// something gave them back meanwhile (a worker's prompt was answered, or the process
    /// continued after Ctrl-Z); nothing is read while a worker waits for input.
    pub fn pressed(&mut self) -> Vec<char> {
        if !self.want || worker_prompting() {
            return Vec::new();
        }
        if !is_saved() && !enable() {
            return Vec::new();
        }
        if !self.read {
            return Vec::new();
        }
        read_pending()
    }
}

impl Drop for Keys {
    fn drop(&mut self) {
        self.pause();
    }
}

#[cfg(unix)]
fn enable() -> bool {
    use rustix::termios::{LocalModes, OptionalActions, SpecialCodeIndex, tcgetattr, tcsetattr};
    let stdin = std::io::stdin();
    if !std::io::IsTerminal::is_terminal(&stdin) {
        return false;
    }
    // Under the lock: a worker's prompt (which sets the flag, then restores under the lock)
    // either sees these modes and restores them, or is seen here.
    let mut saved = SAVED.lock().unwrap_or_else(|e| e.into_inner());
    if worker_prompting() {
        return false;
    }
    let Ok(original) = tcgetattr(&stdin) else {
        return false;
    };
    let mut modes = original.clone();
    modes
        .local_modes
        .remove(LocalModes::ICANON | LocalModes::ECHO);
    // Blocking reads (VMIN 1): a Python worker that reads its inherited stdin before its
    // prompt has come through here waits for the answer instead of getting end-of-file.
    // `read_pending` polls before it reads, so this thread never blocks.
    modes.special_codes[SpecialCodeIndex::VMIN] = 1;
    modes.special_codes[SpecialCodeIndex::VTIME] = 0;
    if tcsetattr(&stdin, OptionalActions::Now, &modes).is_err() {
        return false;
    }
    saved.get_or_insert(original);
    true
}

fn is_saved() -> bool {
    SAVED.lock().unwrap_or_else(|e| e.into_inner()).is_some()
}

#[cfg(unix)]
pub(super) fn restore_saved() {
    use rustix::termios::{OptionalActions, tcsetattr};
    let mut saved = SAVED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(original) = saved.take() {
        let _ = tcsetattr(std::io::stdin(), OptionalActions::Now, &original);
    }
}

#[cfg(unix)]
fn read_pending() -> Vec<char> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    let stdin = std::io::stdin();
    let mut keys = Vec::new();
    loop {
        let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
        let zero = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        match poll(&mut fds, Some(&zero)) {
            Ok(n) if n > 0 => {}
            _ => break,
        }
        let mut buf = [0u8; 64];
        match rustix::io::read(&stdin, &mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => keys.extend(String::from_utf8_lossy(&buf[..n]).chars()),
        }
    }
    keys
}

#[cfg(not(unix))]
fn enable() -> bool {
    let on = std::io::IsTerminal::is_terminal(&std::io::stdin()) && !worker_prompting();
    if on {
        *SAVED.lock().unwrap_or_else(|e| e.into_inner()) = Some(());
    }
    on
}

#[cfg(not(unix))]
pub(super) fn restore_saved() {
    SAVED.lock().unwrap_or_else(|e| e.into_inner()).take();
}

#[cfg(not(unix))]
fn read_pending() -> Vec<char> {
    use crossterm::event::{Event, KeyCode, KeyEventKind, poll, read};
    let mut keys = Vec::new();
    while let Ok(true) = poll(std::time::Duration::ZERO) {
        if let Ok(Event::Key(key)) = read()
            && key.kind == KeyEventKind::Press
            && let KeyCode::Char(c) = key.code
        {
            keys.push(c);
        }
    }
    keys
}
