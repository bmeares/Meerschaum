//! Choose the default job executor from configuration, systemd and the installation type.

use super::JobsContext;
use std::sync::atomic::Ordering;

/// `is_systemd_available()`: `/run/systemd/system` is a directory.
pub fn is_systemd_available() -> bool {
    std::path::Path::new("/run/systemd/system").is_dir()
}

/// The default root directory for a context (`DEFAULT_ROOT_DIR_PATH`: `<dot config>/meerschaum`),
/// derived from the systemd user directory (`<dot config>/systemd/user`).
pub fn default_root_dir(ctx: &JobsContext) -> Option<std::path::PathBuf> {
    let dot_config = ctx.paths.systemd_user_dir.parent()?.parent()?;
    Some(dot_config.join(if cfg!(windows) {
        "Meerschaum"
    } else {
        "meerschaum"
    }))
}

/// The rule of `get_executor_keys_from_context()` without its inputs: the configured executor,
/// else `systemd` when systemd is available and this is not a development install, else `local`.
///
/// Every root uses `systemd` (v4 and 5.0 before rc15: only the default root), so the jobs of a
/// Compose project with its own root come back after a reboot; each root's units have their own
/// names (see [`crate::systemd::SystemdExecutor::get_service_name`]).
pub fn choose_executor_keys(
    configured: Option<&str>,
    systemd_available: bool,
    development: bool,
) -> String {
    if let Some(configured) = configured {
        return configured.to_string();
    }
    if systemd_available && !development {
        "systemd".to_string()
    } else {
        "local".to_string()
    }
}

/// `get_executor_keys_from_context()`: the configured `meerschaum.executor`; else `systemd` on a
/// systemd host; else `local`.
///
/// PARITY: v4 also requires `is_installed('meerschaum', venv=None, allow_outside_venv=False)`
/// (`jobs/__init__.py:430`) so that a source checkout never installs units pointing at itself.
/// The counterpart here is [`is_development_install`]: a debug build, a binary under a Cargo
/// target directory, or (set by the Python extension) a package imported from a source checkout
/// keeps its jobs `local`, so the test suites never create units on a developer's or a CI host's
/// systemd. An explicit `-e systemd` (or `meerschaum.executor: systemd`) still works there.
pub fn get_executor_keys_from_context(ctx: &JobsContext) -> String {
    choose_executor_keys(
        ctx.config.executor.as_deref(),
        is_systemd_available(),
        is_development_install(),
    )
}

/// 0: not decided yet, 1: an installed copy, 2: a development install.
static DEVELOPMENT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Whether this process runs Meerschaum from a source checkout: a debug build, a binary under a
/// Cargo target directory, or a host that said so with [`set_development_install`] (the Python
/// extension, for a package imported from the repository). Such a process never chooses the
/// `systemd` executor on its own (see [`get_executor_keys_from_context`]).
pub fn is_development_install() -> bool {
    match DEVELOPMENT.load(Ordering::SeqCst) {
        1 => false,
        2 => true,
        _ => {
            let development = cfg!(debug_assertions)
                || meerschaum_core::self_exe::self_command()
                    .first()
                    .is_some_and(|program| in_cargo_target(std::path::Path::new(program)));
            DEVELOPMENT.store(if development { 2 } else { 1 }, Ordering::SeqCst);
            development
        }
    }
}

/// Declare whether this process runs from a source checkout (see [`is_development_install`]).
pub fn set_development_install(development: bool) {
    DEVELOPMENT.store(if development { 2 } else { 1 }, Ordering::SeqCst);
}

/// Whether `path` is under a Cargo target directory (an ancestor holding the `CACHEDIR.TAG` Cargo
/// writes, or a Cargo profile directory: one with a `.cargo-lock`), whatever its name or profile.
/// Cargo writes the tag only when it creates the target directory itself, so a target directory that
/// already existed (a symlink to another disk, a CI runner's cache) has none.
pub fn in_cargo_target(path: &std::path::Path) -> bool {
    let text = path.to_string_lossy();
    // A binary rebuilt while it runs reads back as `<path> (deleted)` on Linux.
    let path = std::path::Path::new(text.strip_suffix(" (deleted)").unwrap_or(&text));
    let resolved = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    resolved.ancestors().any(|a| {
        std::fs::read_to_string(a.join("CACHEDIR.TAG"))
            .is_ok_and(|tag| tag.contains("created by cargo"))
            || a.join(".cargo-lock").is_file()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn executor_selection_rule() {
        assert_eq!(choose_executor_keys(Some("api:x"), true, false), "api:x");
        assert_eq!(
            choose_executor_keys(Some("systemd"), false, true),
            "systemd"
        );
        // Any root uses systemd on a systemd host...
        assert_eq!(choose_executor_keys(None, true, false), "systemd");
        assert_eq!(choose_executor_keys(None, false, false), "local");
        // ...except from a source checkout (a test run, a development binary).
        assert_eq!(choose_executor_keys(None, true, true), "local");
        let dir = tempfile::tempdir().unwrap();
        let mut ctx = JobsContext::for_root(dir.path().join("root"));
        ctx.paths.systemd_user_dir = dir.path().join("home/.config/systemd/user");
        assert_eq!(
            default_root_dir(&ctx).unwrap(),
            dir.path().join("home/.config/meerschaum")
        );
        // The tests are a debug build: never systemd by themselves, whatever the host runs.
        assert!(is_development_install());
        assert_eq!(get_executor_keys_from_context(&ctx), "local");
        ctx.paths.root = dir.path().join("home/.config/meerschaum");
        assert_eq!(get_executor_keys_from_context(&ctx), "local");
        ctx.config.executor = Some("api:other".into());
        assert_eq!(get_executor_keys_from_context(&ctx), "api:other");
        // A Cargo target directory is a source checkout, whatever the profile is called.
        let target = dir.path().join("target");
        std::fs::create_dir_all(target.join("custom/deps")).unwrap();
        std::fs::write(
            target.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n# This file is a cache directory tag created by cargo.\n",
        )
        .unwrap();
        assert!(in_cargo_target(&target.join("custom/deps/mrsm")));
        assert!(!in_cargo_target(&dir.path().join("bin/mrsm")));
        // A target directory that existed before Cargo ran has no tag: its profile layout counts.
        let untagged = dir.path().join("runner1-target").join("release");
        std::fs::create_dir_all(untagged.join("deps")).unwrap();
        std::fs::write(untagged.join("mrsm"), "binary").unwrap();
        assert!(!in_cargo_target(&untagged.join("mrsm")));
        std::fs::write(untagged.join(".cargo-lock"), "").unwrap();
        assert!(in_cargo_target(&untagged.join("mrsm")));
    }
}
