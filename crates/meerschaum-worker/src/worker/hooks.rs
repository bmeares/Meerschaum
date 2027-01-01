//! Process-wide spawn and output hooks and the guard against recursive plugin imports.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

static IN_WORKER: AtomicBool = AtomicBool::new(false);
static PLUGIN_IMPORTS: AtomicUsize = AtomicUsize::new(0);

/// Mark this process as a Python worker's own interpreter (the worker program does it at
/// startup, through the extension).
pub fn set_in_worker(in_worker: bool) {
    IN_WORKER.store(in_worker, Ordering::SeqCst);
}

/// A plugin module starts importing in this process (the code that imports plugins calls this,
/// and [`plugin_import_end`] when done; imports nest and overlap, hence a counter).
pub fn plugin_import_begin() {
    PLUGIN_IMPORTS.fetch_add(1, Ordering::SeqCst);
}

/// A plugin import started with [`plugin_import_begin`] ended.
pub fn plugin_import_end() {
    let mut current = PLUGIN_IMPORTS.load(Ordering::SeqCst);
    while current > 0 {
        match PLUGIN_IMPORTS.compare_exchange_weak(
            current,
            current - 1,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => break,
            Err(actual) => current = actual,
        }
    }
}

pub(super) static SPAWN_HOOK: std::sync::OnceLock<fn()> = std::sync::OnceLock::new();
pub(super) static OUTPUT_HOOK: std::sync::OnceLock<fn(bool, &[u8])> = std::sync::OnceLock::new();

/// Forward non-quiet worker output through a host writer. The boolean selects stderr.
/// Install before spawning workers. Interactive shells use this to clear live progress before
/// writing worker bytes and resume it only after a complete line.
pub fn set_output_hook(hook: fn(bool, &[u8])) {
    let _ = OUTPUT_HOOK.set(hook);
}

pub(super) async fn forward_output(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    stderr: bool,
    hook: fn(bool, &[u8]),
) {
    use tokio::io::AsyncReadExt;
    let mut buffer = [0u8; 8192];
    loop {
        match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(count) => hook(stderr, &buffer[..count]),
        }
    }
}

/// Register a function that runs just before every non-quiet worker starts (once per process;
/// later calls are ignored). A worker's output goes straight to the inherited terminal, so the
/// CLI uses this to stop its spinner from redrawing over it.
pub fn set_spawn_hook(hook: fn()) {
    let _ = SPAWN_HOOK.set(hook);
}

/// Whether starting a worker is refused: in a worker's own interpreter, while a plugin is being
/// imported. A plugin whose import syncs a `plugin:` pipe (or calls `mrsm.entry()`) would
/// otherwise start workers without end, each importing the plugin again. Nothing else is
/// refused: a plugin action may run other plugins' actions and sync plugin pipes, and the
/// processes that are not workers start workers freely.
pub fn spawn_refused() -> bool {
    IN_WORKER.load(Ordering::SeqCst) && PLUGIN_IMPORTS.load(Ordering::SeqCst) > 0
}
