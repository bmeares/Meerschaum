//! Coordinate the process-wide terminal region, worker output and redraws around prompts and signals.

use super::{LiveStyle, keys, strip_sgr, truncate, visible_width};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use unicode_width::UnicodeWidthStr;

/// Where the region is drawn.
#[derive(Clone)]
pub enum RegionSink {
    /// The process's stdout (where `Runtime::print` writes on a terminal).
    Stdout,
    /// A test writer and a fixed terminal size.
    Custom {
        /// Receives the bytes.
        write: Arc<dyn Fn(&str) + Send + Sync>,
        /// `(columns, rows)`.
        size: Arc<dyn Fn() -> (usize, usize) + Send + Sync>,
    },
}

impl RegionSink {
    fn write(&self, text: &str) {
        use std::io::Write as _;
        match self {
            RegionSink::Stdout => {
                let mut out = std::io::stdout().lock();
                let _ = out.write_all(text.as_bytes());
                let _ = out.flush();
            }
            RegionSink::Custom { write, .. } => write(text),
        }
    }

    fn size(&self) -> (usize, usize) {
        match self {
            RegionSink::Stdout => terminal_size::terminal_size_of(std::io::stdout())
                .map(|(w, h)| (w.0 as usize, h.0 as usize))
                .filter(|(w, h)| *w > 0 && *h > 0)
                .unwrap_or((80, 24)),
            RegionSink::Custom { size, .. } => size(),
        }
    }
}

struct Painter {
    sink: RegionSink,
    /// The lines that should be on screen.
    lines: Vec<String>,
    /// The visible widths of the lines on screen (empty: nothing drawn).
    drawn: Vec<usize>,
    /// Writers between [`suspend`] and [`resume`] (the main thread's prints and the worker
    /// output forwarder may overlap): the region is drawn only at zero.
    depth: usize,
    /// The last output ended without a newline: do not draw until one is written.
    partial: bool,
    /// The cursor was hidden.
    cursor_hidden: bool,
    /// The unit tests of this crate run in parallel threads of one process, and every
    /// `Runtime::print` calls the hooks: there only the thread that started the region sees it.
    #[cfg(test)]
    owner: std::thread::ThreadId,
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static PAINTER: Mutex<Option<Painter>> = Mutex::new(None);

fn painter() -> MutexGuard<'static, Option<Painter>> {
    PAINTER.lock().unwrap_or_else(|e| e.into_inner())
}

/// Whether the hooks may touch `painter` from this thread (always, outside the unit tests).
fn owned(painter: &Painter) -> bool {
    #[cfg(test)]
    {
        painter.owner == std::thread::current().id()
    }
    #[cfg(not(test))]
    {
        let _ = painter;
        true
    }
}

/// The bytes that erase `drawn` lines (cursor at the end of the last one) on a terminal of
/// `cols` columns, leaving the cursor at column 0 of the first.
pub fn erase_sequence(drawn: &[usize], cols: usize) -> String {
    if drawn.is_empty() {
        return String::new();
    }
    let cols = cols.max(1);
    // A narrower terminal reflows each line onto ceil(width / cols) rows.
    let rows: usize = drawn.iter().map(|w| w.div_ceil(cols).max(1)).sum();
    let mut out = String::from("\r");
    if rows > 1 {
        out.push_str(&format!("\x1b[{}A", rows - 1));
    }
    out.push_str("\x1b[J");
    out
}

impl Painter {
    fn erase_text(&mut self) -> String {
        let (cols, _) = self.sink.size();
        let text = erase_sequence(&self.drawn, cols);
        self.drawn.clear();
        text
    }

    fn erase(&mut self) {
        let text = self.erase_text();
        if !text.is_empty() {
            self.sink.write(&text);
        }
    }

    fn draw(&mut self) {
        if self.depth > 0 || self.partial || PROMPT.load(Ordering::SeqCst) {
            return;
        }
        let (cols, _) = self.sink.size();
        let budget = cols.saturating_sub(1).max(1);
        let mut text = self.erase_text();
        if !self.lines.is_empty() && !self.cursor_hidden {
            text.push_str("\x1b[?25l");
            self.cursor_hidden = true;
        }
        let mut widths = Vec::with_capacity(self.lines.len());
        for (i, line) in self.lines.iter().enumerate() {
            if i > 0 {
                text.push('\n');
            }
            let w = visible_width(line);
            if w > budget {
                // Never let a line wrap (the erase counts lines): drop the styling and cut it.
                let plain = strip_sgr(line);
                let cut = truncate(
                    &plain,
                    budget,
                    LiveStyle {
                        unicode: true,
                        color: false,
                    },
                );
                widths.push(UnicodeWidthStr::width(cut.as_str()));
                text.push_str(&cut);
            } else {
                widths.push(w);
                text.push_str(line);
            }
        }
        if self.lines.is_empty() && self.cursor_hidden {
            text.push_str("\x1b[?25h");
            self.cursor_hidden = false;
        }
        self.drawn = widths;
        if !text.is_empty() {
            self.sink.write(&text);
        }
    }

    fn close(&mut self) {
        let mut text = self.erase_text();
        if self.cursor_hidden {
            text.push_str("\x1b[?25h");
            self.cursor_hidden = false;
        }
        if !text.is_empty() {
            self.sink.write(&text);
        }
    }
}

/// The live region on the terminal; dropping it erases it.
pub struct Region {
    _private: (),
}

impl Region {
    /// Start the region on `sink` (one per process; a second one replaces the first).
    pub fn start(sink: RegionSink) -> Region {
        let mut p = painter();
        if let Some(old) = p.as_mut() {
            old.close();
        }
        *p = Some(Painter {
            sink,
            lines: Vec::new(),
            drawn: Vec::new(),
            depth: 0,
            partial: false,
            cursor_hidden: false,
            #[cfg(test)]
            owner: std::thread::current().id(),
        });
        #[cfg(unix)]
        if matches!(p.as_ref().map(|p| &p.sink), Some(RegionSink::Stdout)) {
            stop_signal::install();
        }
        PROMPT.store(false, Ordering::SeqCst);
        ACTIVE.store(true, Ordering::SeqCst);
        Region { _private: () }
    }

    /// Replace the lines and redraw them now (unless output is being written).
    pub fn show(&self, lines: Vec<String>) {
        if let Some(p) = painter().as_mut() {
            p.lines = lines;
            p.draw();
        }
    }

    /// Replace the lines without drawing: the next redraw (after a print) shows them.
    pub fn set(&self, lines: Vec<String>) {
        if let Some(p) = painter().as_mut() {
            p.lines = lines;
        }
    }

    /// Erase the region and show the cursor (before a full-screen view takes the terminal).
    pub fn hide(&self) {
        if let Some(p) = painter().as_mut() {
            p.lines.clear();
            p.close();
        }
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        let mut p = painter();
        if let Some(mut painter) = p.take() {
            painter.close();
        }
        ACTIVE.store(false, Ordering::SeqCst);
        PROMPT.store(false, Ordering::SeqCst);
    }
}

/// Erase the region and keep it off while other output is written (`Runtime::print` / `eprint`,
/// prompts, worker output). Pair with [`resume`].
pub fn suspend() {
    if !ACTIVE.load(Ordering::SeqCst) {
        return;
    }
    if let Some(p) = painter().as_mut().filter(|p| owned(p)) {
        p.erase();
        p.depth += 1;
    }
}

/// Let the region come back after output was written: it is redrawn once every writer that
/// suspended it is done, when the cursor is at the start of a line (else once a newline is
/// written).
pub fn resume(ended_with_newline: bool) {
    if !ACTIVE.load(Ordering::SeqCst) {
        return;
    }
    if let Some(p) = painter().as_mut().filter(|p| owned(p)) {
        p.depth = p.depth.saturating_sub(1);
        p.partial = !ended_with_newline;
        p.draw();
    }
}

/// A Python worker is waiting for input (its output ended without a newline, like `input()`'s
/// prompt) or wrote a full line again. While it waits, the region stays erased and the terminal
/// has its own modes back (canonical input and echo), so the answer is typed into the worker,
/// not read as keys. Call it before the prompt is written. No-op without a region.
pub(crate) fn worker_prompt(waiting: bool) {
    if !ACTIVE.load(Ordering::SeqCst) {
        return;
    }
    PROMPT.store(waiting, Ordering::SeqCst);
    if waiting {
        keys::restore_saved();
    }
}

/// Whether a Python worker is waiting for input (its last output ended without a newline).
pub fn worker_prompting() -> bool {
    PROMPT.load(Ordering::SeqCst)
}

static PROMPT: AtomicBool = AtomicBool::new(false);

// Worker output held while a full-screen view owns the terminal.

/// How much worker output is held while the run monitor is open (the oldest is dropped beyond).
const HELD_BYTES: usize = 1 << 20;

struct HeldOutput {
    chunks: std::collections::VecDeque<(bool, Vec<u8>)>,
    bytes: usize,
    dropped: usize,
}

static HELD: Mutex<Option<HeldOutput>> = Mutex::new(None);

fn held() -> MutexGuard<'static, Option<HeldOutput>> {
    HELD.lock().unwrap_or_else(|e| e.into_inner())
}

/// Hold Python worker output from now on (the run monitor is about to take the terminal), until
/// [`release_worker_output`].
pub fn hold_worker_output() {
    held().get_or_insert(HeldOutput {
        chunks: std::collections::VecDeque::new(),
        bytes: 0,
        dropped: 0,
    });
}

/// Keep `bytes` for later when output is held; `false` means write it now.
pub(crate) fn hold_or_pass(stderr: bool, bytes: &[u8]) -> bool {
    let mut held = held();
    let Some(held) = held.as_mut() else {
        return false;
    };
    held.chunks.push_back((stderr, bytes.to_vec()));
    held.bytes += bytes.len();
    while held.bytes > HELD_BYTES
        && let Some((_, old)) = held.chunks.pop_front()
    {
        held.bytes -= old.len();
        held.dropped += old.len();
    }
    true
}

/// Stop holding worker output and hand what was held to `write` (`stderr`, bytes) in order,
/// preceded by a note on stderr when the oldest was dropped. Output that arrives meanwhile is
/// written after it.
pub fn release_worker_output(write: impl Fn(bool, &[u8])) {
    loop {
        let (chunks, dropped) = {
            let mut guard = held();
            let Some(held) = guard.as_mut() else {
                return;
            };
            if held.chunks.is_empty() {
                *guard = None;
                return;
            }
            held.bytes = 0;
            (
                std::mem::take(&mut held.chunks),
                std::mem::take(&mut held.dropped),
            )
        };
        if dropped > 0 {
            write(
                true,
                format!("[{dropped} bytes of plugin output were dropped while the run monitor was open]\n")
                    .as_bytes(),
            );
        }
        for (stderr, bytes) in chunks {
            write(stderr, &bytes);
        }
    }
}

/// The size of the terminal on stdout as `(columns, rows)` (80 × 24 when unknown).
pub fn stdout_size() -> (usize, usize) {
    RegionSink::Stdout.size()
}

/// Whether a region is active (for tests).
pub fn is_active() -> bool {
    ACTIVE.load(Ordering::SeqCst)
}

/// A signal is about to end the process (or cancel the action): erase the region, show the
/// cursor and give the terminal its input modes back. Safe from any thread.
pub(crate) fn clear_for_signal() {
    if ACTIVE.load(Ordering::SeqCst)
        && let Ok(mut p) = PAINTER.try_lock()
        && let Some(painter) = p.as_mut().filter(|p| owned(p))
    {
        painter.lines.clear();
        painter.close();
    }
    keys::restore_saved();
}

/// Ctrl-Z while the region is shown: erase it, show the cursor and give the terminal its modes
/// back before the process stops (the shell gets a clean terminal), then let the next redraw and
/// [`Keys::pressed`] take it again once the process continues.
#[cfg(unix)]
mod stop_signal {
    use std::sync::Once;

    static INSTALLED: Once = Once::new();

    /// Watch SIGTSTP (once per process). The handler then stops the process as the default
    /// action would, so Ctrl-Z behaves as before everywhere else.
    pub(super) fn install() {
        INSTALLED.call_once(|| {
            use signal_hook::consts::SIGTSTP;
            let Ok(mut signals) = signal_hook::iterator::Signals::new([SIGTSTP]) else {
                return;
            };
            let _ = std::thread::Builder::new()
                .name("mrsm-live-tstp".into())
                .spawn(move || {
                    for signal in signals.forever() {
                        if super::ACTIVE.load(std::sync::atomic::Ordering::SeqCst)
                            && let Some(painter) = super::painter().as_mut()
                        {
                            // Keep the lines: the next redraw after `fg` shows them again.
                            painter.close();
                        }
                        super::keys::restore_saved();
                        let _ = signal_hook::low_level::emulate_default_handler(signal);
                    }
                });
        });
    }
}

#[cfg(test)]
mod tests {
    use super::super::Keys;
    use super::*;
    use std::sync::Mutex as StdMutex;

    /// The painter is process-wide: tests that start a [`Region`] take this lock.
    static SERIAL: StdMutex<()> = StdMutex::new(());

    #[test]
    fn erase_counts_reflowed_rows_after_a_resize() {
        assert_eq!(erase_sequence(&[], 80), "");
        assert_eq!(erase_sequence(&[10], 80), "\r\x1b[J");
        assert_eq!(erase_sequence(&[10, 70, 79], 80), "\r\x1b[2A\x1b[J");
        // The terminal went from 80 to 40 columns: the 79-column line now takes two rows.
        assert_eq!(erase_sequence(&[10, 70, 79], 40), "\r\x1b[4A\x1b[J");
    }

    fn capture(cols: usize) -> (RegionSink, Arc<StdMutex<String>>, Arc<StdMutex<usize>>) {
        let out = Arc::new(StdMutex::new(String::new()));
        let width = Arc::new(StdMutex::new(cols));
        let sink = {
            let out = out.clone();
            let width = width.clone();
            RegionSink::Custom {
                write: Arc::new(move |s: &str| out.lock().unwrap().push_str(s)),
                size: Arc::new(move || (*width.lock().unwrap(), 24)),
            }
        };
        (sink, out, width)
    }

    #[test]
    fn the_region_is_erased_around_output_and_redrawn_after_it() {
        let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let (sink, out, width) = capture(80);
        let region = Region::start(sink);
        assert!(is_active());
        region.show(vec!["header".into(), "  row one".into()]);
        assert_eq!(*out.lock().unwrap(), "\x1b[?25lheader\n  row one");
        out.lock().unwrap().clear();

        // A print: erased first, drawn again once the line is complete.
        suspend();
        assert_eq!(*out.lock().unwrap(), "\r\x1b[1A\x1b[J");
        out.lock().unwrap().clear();
        resume(false);
        assert_eq!(*out.lock().unwrap(), "", "held after a partial line");
        resume(true);
        assert_eq!(*out.lock().unwrap(), "header\n  row one");
        out.lock().unwrap().clear();

        // `set` changes what the next redraw shows without drawing.
        region.set(vec!["only".into()]);
        assert_eq!(*out.lock().unwrap(), "");
        suspend();
        resume(true);
        assert_eq!(*out.lock().unwrap(), "\r\x1b[1A\x1b[Jonly");
        out.lock().unwrap().clear();

        // Lines wider than the terminal are cut (never wrapped).
        *width.lock().unwrap() = 10;
        region.show(vec!["\x1b[2mabcdefghijklmnop\x1b[0m".into()]);
        assert_eq!(*out.lock().unwrap(), "\r\x1b[Jabcdefgh…");
        out.lock().unwrap().clear();

        drop(region);
        assert!(!is_active());
        assert_eq!(*out.lock().unwrap(), "\r\x1b[J\x1b[?25h");
        out.lock().unwrap().clear();
        // Inactive: the hooks write nothing.
        suspend();
        resume(true);
        assert_eq!(*out.lock().unwrap(), "");
    }

    #[test]
    fn hide_and_signal_clear_give_the_cursor_back() {
        let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let (sink, out, _) = capture(80);
        let region = Region::start(sink);
        region.show(vec!["a".into(), "b".into(), "c".into()]);
        out.lock().unwrap().clear();
        region.hide();
        assert_eq!(*out.lock().unwrap(), "\r\x1b[2A\x1b[J\x1b[?25h");
        region.show(vec!["a".into()]);
        out.lock().unwrap().clear();
        clear_for_signal();
        assert_eq!(*out.lock().unwrap(), "\r\x1b[J\x1b[?25h");
        drop(region);
    }

    #[test]
    fn inert_keys_read_nothing() {
        let mut keys = Keys::inert();
        assert!(!keys.is_on());
        assert!(keys.pressed().is_empty());
        keys.pause();
        drop(keys);
    }

    #[test]
    fn overlapping_writers_redraw_only_when_the_last_one_is_done() {
        let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let (sink, out, _) = capture(80);
        let region = Region::start(sink);
        region.show(vec!["header".into()]);
        out.lock().unwrap().clear();
        // The main thread's print and a worker's output overlap.
        suspend();
        suspend();
        resume(true);
        assert_eq!(
            *out.lock().unwrap(),
            "\r\x1b[J",
            "not drawn under the other writer"
        );
        resume(true);
        assert_eq!(*out.lock().unwrap(), "\r\x1b[Jheader");
        drop(region);
    }

    #[test]
    fn a_worker_prompt_keeps_the_region_off_until_a_full_line() {
        let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let (sink, out, _) = capture(80);
        let region = Region::start(sink);
        region.show(vec!["header".into()]);
        out.lock().unwrap().clear();
        suspend();
        worker_prompt(true);
        resume(false);
        assert!(worker_prompting());
        // Other output and redraws while the worker waits draw nothing.
        suspend();
        resume(true);
        region.show(vec!["header".into()]);
        assert_eq!(*out.lock().unwrap(), "\r\x1b[J");
        let mut keys = Keys::inert();
        assert!(keys.pressed().is_empty());
        // The worker wrote a full line: back.
        suspend();
        worker_prompt(false);
        resume(true);
        assert!(!worker_prompting());
        assert!(
            out.lock().unwrap().ends_with("header"),
            "{:?}",
            out.lock().unwrap()
        );
        // A region dropped while a worker waits leaves no prompt state behind.
        worker_prompt(true);
        drop(region);
        assert!(!worker_prompting());
    }

    #[test]
    fn worker_output_held_for_the_monitor_comes_back_in_order() {
        let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        assert!(!hold_or_pass(false, b"now\n"), "not held by default");
        hold_worker_output();
        assert!(hold_or_pass(false, b"one\n"));
        assert!(hold_or_pass(true, b"two\n"));
        let written = StdMutex::new(Vec::new());
        release_worker_output(|stderr, bytes| {
            written
                .lock()
                .unwrap()
                .push((stderr, String::from_utf8_lossy(bytes).into_owned()))
        });
        assert_eq!(
            *written.lock().unwrap(),
            vec![(false, "one\n".to_string()), (true, "two\n".to_string())]
        );
        assert!(!hold_or_pass(false, b"later\n"));
        // Beyond the bound the oldest output is dropped, with a note.
        hold_worker_output();
        let big = vec![b'x'; HELD_BYTES / 2 + 1];
        for _ in 0..3 {
            hold_or_pass(false, &big);
        }
        written.lock().unwrap().clear();
        release_worker_output(|stderr, bytes| {
            written
                .lock()
                .unwrap()
                .push((stderr, String::from_utf8_lossy(bytes).into_owned()))
        });
        let written = written.into_inner().unwrap();
        assert_eq!(written.len(), 2, "a note and the newest chunk");
        assert!(written[0].0 && written[0].1.contains("bytes of plugin output were dropped"));
    }
}
