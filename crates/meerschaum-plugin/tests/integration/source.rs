//! Source plugins (Cargo crates built by Meerschaum): discovery, the build stamp, rebuild on a
//! source change, skip messages and the manifest entry. The tests run a stand-in `cargo`
//! script that installs the prebuilt `native_demo` example where Cargo would put it, so they
//! stay fast; `crates/meerschaum-cli/tests/native_plugins_suite/native_source_plugin.rs` runs the real `cargo`.

use crate::examples::{self, library};
use meerschaum_plugin::discovery::{self, Discovery};
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

struct Fixture {
    root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Fixture {
        Fixture {
            root: tempfile::tempdir().unwrap(),
        }
    }

    fn plugins(&self) -> PathBuf {
        self.root.path().join("plugins")
    }

    fn build_dir(&self) -> PathBuf {
        self.root.path().join("cache/native_build")
    }

    fn cache(&self) -> PathBuf {
        self.root.path().join("cache/native_plugins_manifest.json")
    }

    /// A source crate `<plugins>/<dir>` with the given `[package] name`.
    fn crate_dir(&self, dir: &str, package: &str, cdylib: bool) -> PathBuf {
        let path = self.plugins().join(dir);
        std::fs::create_dir_all(path.join("src")).unwrap();
        std::fs::write(
            path.join("plugin.toml"),
            "name = \"native_demo\"\nversion = \"1.0.0\"\n",
        )
        .unwrap();
        let lib = if cdylib {
            "[lib]\ncrate-type = [\"cdylib\"]\n"
        } else {
            ""
        };
        std::fs::write(
            path.join("Cargo.toml"),
            format!("[package]\nname = \"{package}\"\nversion = \"1.0.0\"\n{lib}"),
        )
        .unwrap();
        std::fs::write(path.join("src/lib.rs"), "// v1\n").unwrap();
        path
    }

    /// A stand-in cargo that logs its arguments and installs the demo library (or fails).
    fn fake_cargo(&self, fail: bool) -> PathBuf {
        let script = self
            .root
            .path()
            .join(if fail { "cargo-fail" } else { "cargo-ok" });
        let log = self.root.path().join("cargo.log");
        let body = if fail {
            "echo 'Compiling native_demo'; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64 65 66 67 68 69 70 71 72 73 74 75 76 77 78 79 80 81 82 83 84 85 86 87 88 89 90 91 92 93 94 95 96 97 98 99 100; do echo \"noise $i\" >&2; done; echo 'error[E0425]: cannot find value `boom`' >&2; exit 101".to_owned()
        } else {
            format!(
                "td=''\nwhile [ $# -gt 0 ]; do if [ \"$1\" = --target-dir ]; then td=\"$2\"; fi; if [ \"$1\" = --manifest-path ]; then mp=\"$2\"; fi; shift; done\n# Like cargo, resolve and write Cargo.lock next to the manifest.\necho '# resolved' > \"$(dirname \"$mp\")/Cargo.lock\"\nmkdir -p \"$td/release\"\ncp '{}' \"$td/release/libnative_demo.so\"\n",
                library("native_demo").display()
            )
        };
        let text = format!(
            "#!/bin/sh\necho \"$CARGO_INCREMENTAL $@\" >> '{}'\n{body}\n",
            log.display()
        );
        std::fs::write(&script, text).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        script
    }

    fn builds(&self) -> usize {
        std::fs::read_to_string(self.root.path().join("cargo.log"))
            .map(|log| log.lines().count())
            .unwrap_or(0)
    }

    fn scan(&self, cargo: Option<&Path>) -> Discovery {
        let mut found = discovery::discover_report_in(&[self.plugins()], &self.build_dir());
        if let (Some(cargo), Some(candidate)) = (cargo, found.candidates.first_mut())
            && let Some(build) = candidate.build.as_mut()
        {
            build.cargo = cargo.to_path_buf();
        }
        found
    }
}

#[test]
fn source_plugin_builds_once_and_rebuilds_when_the_sources_change() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let cargo = fx.fake_cargo(false);

    let mut first = fx.scan(Some(&cargo));
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    let candidate = &first.candidates[0];
    assert!(candidate.source_crate);
    let spec = candidate.build.as_ref().expect("needs a build");
    assert_eq!(spec.manifest_path, dir.join("Cargo.toml"));
    assert_eq!(spec.target_dir, fx.build_dir().join("native_demo"));
    assert!(
        candidate
            .library
            .starts_with(fx.build_dir().join("native_demo/release"))
    );
    assert!(!candidate.library.exists());
    first.build_pending();
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    let library = first.candidates[0].library.clone();
    assert!(library.is_file());
    assert!(!dir.join(discovery::library_name("native_demo")).exists());
    assert_eq!(fx.builds(), 1);
    let log = std::fs::read_to_string(fx.root.path().join("cargo.log")).unwrap();
    assert!(log.contains("0 build --release --manifest-path"), "{log}");
    assert!(log.contains("--target-dir"), "{log}");

    // Current: no build is scheduled and cargo is not run again.
    let mut second = fx.scan(Some(&cargo));
    assert!(second.candidates[0].build.is_none());
    second.build_pending();
    assert_eq!(fx.builds(), 1);
    // The lock cargo wrote during the build is part of the stamped fingerprint: no rebuild.
    assert!(dir.join("Cargo.lock").is_file());
    assert_eq!(
        second.candidates[0].fingerprint,
        first.candidates[0].fingerprint
    );

    // The manifest records the built library path and keys on the source fingerprint.
    // SAFETY: the library is a copy of the trusted SDK example.
    let (manifest, skipped) =
        unsafe { discovery::cached_manifest_report(&[fx.plugins()], &fx.cache()) }.unwrap();
    assert!(skipped.is_empty(), "{skipped:?}");
    assert_eq!(fx.builds(), 1, "a current build must not run cargo");
    assert_eq!(
        manifest["plugins"]["native_demo"]["library"],
        library.to_string_lossy().as_ref()
    );
    assert_eq!(
        manifest["plugins"]["native_demo"]["path"],
        dir.to_string_lossy().as_ref()
    );

    // Touching a file without changing it is not a source change.
    let src = dir.join("src/lib.rs");
    std::fs::write(&src, "// v1\n").unwrap();
    assert!(fx.scan(Some(&cargo)).candidates[0].build.is_none());

    // A file outside src/ (an include_str! asset, a build.rs input) is part of the fingerprint.
    std::fs::create_dir_all(dir.join("assets")).unwrap();
    std::fs::write(dir.join("assets/data.txt"), "1").unwrap();
    let mut asset = fx.scan(Some(&cargo));
    assert!(asset.candidates[0].build.is_some());
    asset.build_pending();
    assert_eq!(fx.builds(), 2);
    std::fs::write(dir.join("assets/data.txt"), "2").unwrap();
    let mut asset = fx.scan(Some(&cargo));
    assert!(asset.candidates[0].build.is_some());
    asset.build_pending();
    assert_eq!(fx.builds(), 3);
    assert!(fx.scan(Some(&cargo)).candidates[0].build.is_none());

    // Editing src/ changes the fingerprint and schedules a rebuild.
    std::fs::write(&src, "// v2\n").unwrap();
    let mut third = fx.scan(Some(&cargo));
    assert!(third.candidates[0].build.is_some());
    assert_ne!(
        third.candidates[0].fingerprint,
        first.candidates[0].fingerprint
    );
    third.build_pending();
    assert_eq!(fx.builds(), 4);
    assert!(fx.scan(Some(&cargo)).candidates[0].build.is_none());

    // A deleted build directory is rebuilt even though the sources are unchanged.
    std::fs::remove_dir_all(fx.build_dir()).unwrap();
    assert!(fx.scan(Some(&cargo)).candidates[0].build.is_some());
}

#[test]
fn mismatched_crate_name_and_non_cdylib_are_skipped() {
    let fx = Fixture::new();
    fx.crate_dir("a_wrong_name", "something_else", true);
    fx.crate_dir("b_rlib", "native_demo", false);
    let found = fx.scan(None);
    assert!(found.candidates.is_empty());
    assert_eq!(found.skipped.len(), 2);
    let first = found.skipped[0].message();
    assert!(
        first.starts_with("Skipping invalid native plugin at ")
            && first.contains("package name 'something_else' does not match"),
        "{first}"
    );
    assert!(
        found.skipped[1].reason.contains("cdylib"),
        "{:?}",
        found.skipped[1]
    );
    assert_eq!(fx.builds(), 0);
}

#[test]
fn failed_build_prints_the_cargo_tail_and_leaves_other_plugins_loading() {
    let fx = Fixture::new();
    fx.crate_dir("a_broken", "native_demo", true);
    // A prebuilt plugin of another name after the broken source crate.
    let good = fx.plugins().join("z_prebuilt");
    std::fs::create_dir_all(&good).unwrap();
    std::fs::write(
        good.join("plugin.toml"),
        "name = \"prebuilt\"\nversion = \"1.0.0\"\n",
    )
    .unwrap();
    let mut found = fx.scan(Some(&fx.fake_cargo(true)));
    assert_eq!(found.candidates.len(), 1);
    found.build_pending();
    assert!(found.candidates.is_empty());
    // The prebuilt plugin has no library, so it is invalid too; the broken one is a source skip.
    let broken = found
        .skipped
        .iter()
        .find(|s| s.directory.ends_with("a_broken"))
        .expect("broken skipped");
    assert!(broken.source_crate);
    let message = broken.message();
    assert!(
        message.starts_with("Skipping native plugin at "),
        "{message}"
    );
    assert!(
        message.contains("error[E0425]: cannot find value `boom`"),
        "{message}"
    );
    assert!(
        !message.contains("noise 100"),
        "lines before the first error are dropped: {message}"
    );
}

#[test]
fn shipped_library_wins_unless_the_sources_are_newer() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let library = dir.join(discovery::library_name("native_demo"));
    std::fs::copy(examples::library("native_demo"), &library).unwrap();
    // Library newer than every source file: prebuilt, no build.
    let future = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(&library)
        .unwrap()
        .set_modified(future)
        .unwrap();
    let found = fx.scan(None);
    assert_eq!(found.candidates[0].library, library);
    assert!(!found.candidates[0].source_crate && found.candidates[0].build.is_none());
    // A source file newer than the shipped library: build it.
    let past = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(&library)
        .unwrap()
        .set_modified(past)
        .unwrap();
    let found = fx.scan(Some(&fx.fake_cargo(false)));
    assert!(found.candidates[0].source_crate);
    assert!(found.candidates[0].build.is_some());
}

#[test]
fn a_failed_build_is_remembered_until_the_sources_change_or_the_build_dir_is_removed() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let failing = fx.fake_cargo(true);
    let working = fx.fake_cargo(false);

    let mut first = fx.scan(Some(&failing));
    first.build_pending();
    assert!(first.candidates.is_empty());
    assert_eq!(fx.builds(), 1);

    // The next run repeats the saved compiler diagnostic without invoking cargo.
    let mut second = fx.scan(Some(&working));
    assert!(second.candidates.is_empty());
    second.build_pending();
    assert_eq!(fx.builds(), 1, "a known-broken source must not rebuild");
    let message = second.skipped[0].message();
    assert!(
        message.starts_with("Skipping native plugin at ")
            && message.contains("the last build failed; edit the sources, run `mrsm verify plugins native_demo` or delete '")
            && message.contains("to retry")
            && message.contains("error[E0425]"),
        "{message}"
    );
    assert!(message.contains(&fx.build_dir().join("native_demo").display().to_string()));

    // Editing the sources retries (and a working cargo builds them).
    std::fs::write(dir.join("src/lib.rs"), "// fixed\n").unwrap();
    let mut third = fx.scan(Some(&working));
    assert!(third.skipped.is_empty(), "{:?}", third.skipped);
    third.build_pending();
    assert_eq!(fx.builds(), 2);
    assert!(third.candidates[0].library.is_file());

    // Removing the build directory also clears a remembered failure.
    std::fs::write(dir.join("src/lib.rs"), "// broken again\n").unwrap();
    let mut fourth = fx.scan(Some(&failing));
    fourth.build_pending();
    assert_eq!(fx.builds(), 3);
    let previous = fx.scan(Some(&working));
    assert!(previous.skipped.is_empty());
    assert!(
        previous.candidates[0]
            .warning
            .as_ref()
            .unwrap()
            .contains("failed/")
    );
    assert!(previous.candidates[0].build.is_none());
    std::fs::remove_dir_all(fx.build_dir()).unwrap();
    let retry = fx.scan(Some(&working));
    assert!(retry.skipped.is_empty() && retry.candidates[0].build.is_some());
}

#[test]
fn shipped_record_lock_and_failed_rebuild_keep_a_working_library() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let shipped = dir.join(discovery::library_name("native_demo"));
    std::fs::copy(library("native_demo"), &shipped).unwrap();
    meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&shipped)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let original = fx.scan(None);
    assert!(original.candidates[0].build.is_none());
    let descriptor = dir.join("plugin.toml");
    let saved = std::fs::read(&descriptor).unwrap();
    std::fs::write(&descriptor, "version = ").unwrap();
    let broken = fx.scan(None);
    assert_eq!(broken.candidates[0].library, shipped);
    assert!(broken.candidates[0].warning.is_some());
    std::fs::write(&descriptor, saved).unwrap();
    std::fs::write(dir.join("src/lib.rs"), "// changed").unwrap();
    let mut changed = fx.scan(Some(&fx.fake_cargo(true)));
    assert_ne!(
        discovery::manifest_cache_key(&original.candidates),
        discovery::manifest_cache_key(&changed.candidates)
    );
    changed.build_pending();
    assert_eq!(changed.candidates[0].library, shipped);
    assert!(changed.candidates[0].warning.is_some());
    std::fs::write(dir.join("src/lib.rs"), "// good").unwrap();
    let mut built = fx.scan(Some(&fx.fake_cargo(false)));
    built.build_pending();
    let output = meerschaum_plugin::source::built_library(
        &fx.build_dir().join("native_demo"),
        "native_demo",
    );
    std::fs::write(output, "damaged by next build").unwrap();
    std::fs::write(dir.join("src/lib.rs"), "// later").unwrap();
    let lock = std::fs::File::open(fx.build_dir().join("native_demo/mrsm-build.lock")).unwrap();
    lock.lock().unwrap();
    let mut busy = fx.scan(Some(&fx.fake_cargo(true)));
    busy.build_pending();
    assert!(
        busy.candidates[0]
            .warning
            .as_deref()
            .unwrap()
            .contains("running")
    );
    assert_eq!(fx.builds(), 2);
    drop(lock);
    let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
    failed.build_pending();
    let previous = &failed.candidates[0];
    assert_ne!(previous.library, shipped);
    assert_eq!(
        std::fs::read(&previous.library).unwrap(),
        std::fs::read(&shipped).unwrap()
    );
}

#[test]
fn overlapping_requests_build_the_latest_edit_only_once() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let cargo = fx.fake_cargo(false);
    let mut first = fx.scan(Some(&cargo));
    std::fs::write(dir.join("src/lib.rs"), "// second save").unwrap();
    let mut second = fx.scan(Some(&cargo));
    std::thread::scope(|scope| {
        scope.spawn(|| first.build_pending());
        second.build_pending();
    });
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    assert!(second.skipped.is_empty(), "{:?}", second.skipped);
    assert_eq!(fx.builds(), 1);
    let latest = fx.scan(Some(&cargo));
    assert!(latest.candidates[0].build.is_none());
    assert_eq!(
        first.candidates[0].fingerprint,
        latest.candidates[0].fingerprint
    );
    assert_eq!(
        second.candidates[0].fingerprint,
        latest.candidates[0].fingerprint
    );
}

#[test]
fn unchanged_single_file_scans_do_not_block_or_warn_when_lock_is_held() {
    let fx = Fixture::new();
    std::fs::create_dir_all(fx.plugins()).unwrap();
    let plugin = fx.plugins().join("native_demo.rs");
    std::fs::write(
        &plugin,
        "const VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    let cargo = fx.fake_cargo(false);
    let mut first = fx.scan(Some(&cargo));
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    first.build_pending();
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    assert_eq!(fx.builds(), 1);

    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open(fx.build_dir().join("native_demo/mrsm-build.lock"))
        .unwrap();
    lock.lock().unwrap();

    let scan = fx.scan(Some(&cargo));
    assert!(scan.skipped.is_empty(), "{:?}", scan.skipped);
    assert_eq!(scan.candidates.len(), 1);
    assert!(scan.candidates[0].build.is_none());
    assert!(
        scan.candidates[0].warning.is_none(),
        "current build should not warn when lock is held: {:?}",
        scan.candidates[0].warning
    );
    drop(lock);
}

#[test]
fn read_only_cache_still_loads_current_single_file_build() {
    struct RestoreMode(Vec<(PathBuf, u32)>);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            for (path, mode) in self.0.iter().rev() {
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(*mode));
            }
        }
    }

    let fx = Fixture::new();
    std::fs::create_dir_all(fx.plugins()).unwrap();
    let plugin = fx.plugins().join("native_demo.rs");
    std::fs::write(
        &plugin,
        "const VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    let cargo = fx.fake_cargo(false);
    let mut first = fx.scan(Some(&cargo));
    first.build_pending();
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);

    let target = fx.build_dir().join("native_demo");
    let lock = target.join("mrsm-build.lock");
    let source = target.join("source");
    let _restore = RestoreMode(vec![
        (fx.build_dir(), 0o755),
        (target.clone(), 0o755),
        (source.clone(), 0o755),
        (lock.clone(), 0o644),
    ]);
    std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o555)).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o555)).unwrap();
    std::fs::set_permissions(fx.build_dir(), std::fs::Permissions::from_mode(0o555)).unwrap();

    let scan = fx.scan(Some(&cargo));
    assert!(scan.skipped.is_empty(), "{:?}", scan.skipped);
    assert_eq!(scan.candidates.len(), 1);
    assert!(scan.candidates[0].build.is_none());
    assert!(scan.candidates[0].warning.is_none());
}

#[test]
fn unloadable_build_keeps_last_good_and_does_not_rebuild_on_every_start() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let cargo = fx.fake_cargo(false);

    let mut first = fx.scan(Some(&cargo));
    first.build_pending();
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    assert_eq!(fx.builds(), 1);

    // Edit plugin.toml version while Cargo still exports 1.0.0: compiles, then fails load check.
    std::fs::write(
        dir.join("plugin.toml"),
        "name = \"native_demo\"\nversion = \"2.0.0\"\n",
    )
    .unwrap();
    let mut second = fx.scan(Some(&cargo));
    assert!(second.candidates[0].build.is_some());
    second.build_pending();
    assert!(second.skipped.is_empty(), "{:?}", second.skipped);
    assert_eq!(second.candidates.len(), 1);
    assert_eq!(second.candidates[0].version, "1.0.0");
    assert!(second.candidates[0].warning.is_some());
    assert_eq!(fx.builds(), 2);

    let failed_dir = fx.build_dir().join("native_demo/failed");
    let log = std::fs::read_dir(&failed_dir)
        .unwrap()
        .flatten()
        .find_map(|e| std::fs::read_to_string(e.path()).ok())
        .unwrap_or_default();
    assert!(
        log.contains("descriptor and exported metadata differ"),
        "{log}"
    );

    // Next ordinary start must reuse the remembered failure and not run cargo again.
    let mut third = fx.scan(Some(&cargo));
    third.build_pending();
    assert_eq!(fx.builds(), 2, "known-unloadable source must not rebuild");
    assert_eq!(third.candidates.len(), 1);
    assert_eq!(third.candidates[0].version, "1.0.0");
    assert!(third.candidates[0].warning.is_some());

    // verify_source ignores the remembered failure, rebuilds, and returns the direct error.
    let err = discovery::verify_source(
        &dir,
        "native_demo",
        &fx.build_dir(),
        &meerschaum_plugin::source::compiler::CompilerPolicy::Ambient,
    )
    .expect_err("verify_source must fail on the unloadable stub");
    assert!(!err.contains("the last build failed"), "{err}");
}

#[test]
fn best_effort_preserve_keeps_finished_build_with_one_warning() {
    let fx = Fixture::new();
    fx.crate_dir("native_demo", "native_demo", true);
    let cargo = fx.fake_cargo(false);
    let target = fx.build_dir().join("native_demo");
    std::fs::create_dir_all(&target).unwrap();
    // Block `good` directory creation with a regular file.
    std::fs::write(target.join("good"), "not a directory").unwrap();

    let mut found = fx.scan(Some(&cargo));
    found.build_pending();
    assert!(found.skipped.is_empty(), "{:?}", found.skipped);
    assert_eq!(found.candidates.len(), 1);
    assert!(found.candidates[0].library.is_file());
    assert!(
        found.candidates[0]
            .warning
            .as_deref()
            .is_some_and(|w| w.contains("Could not save a recovery copy")),
        "{:?}",
        found.candidates[0].warning
    );
}

#[test]
fn fingerprint_copies_keep_previous_build_live_for_lazy_load() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let cargo = fx.fake_cargo(false);

    let mut first = fx.scan(Some(&cargo));
    first.build_pending();
    let copy1 = first.candidates[0].library.clone();
    assert!(copy1.starts_with(fx.build_dir().join("native_demo/good")));
    assert!(copy1.is_file());

    // Open lazily while copy1 is current (library not loaded yet).
    let natives = meerschaum_plugin::NativePlugins::open(&[fx.plugins()], &fx.cache()).unwrap();

    // Edit & rebuild: copy2 becomes current while copy1 stays live for lazy loads.
    std::fs::write(dir.join("src/lib.rs"), "// v2\n").unwrap();
    let mut second = fx.scan(Some(&cargo));
    second.build_pending();
    let copy2 = second.candidates[0].library.clone();
    assert_ne!(copy1, copy2);
    assert!(
        copy1.is_file(),
        "replaced copy must remain live in the same step"
    );
    assert!(copy2.is_file());

    // Lazy load through the already-opened registry still loads copy1 cleanly.
    let loaded = natives.plugin("native_demo").unwrap();
    assert_eq!(loaded.name, "native_demo");
}

#[test]
fn skipped_job_message_hides_only_compiler_output() {
    let fx = Fixture::new();
    fx.crate_dir("native_demo", "native_demo", true);
    let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
    failed.build_pending();
    let item = &failed.skipped[0];
    assert!(item.message().contains("error[E0425]"));
    let job = item.job_message();
    assert!(!job.contains("error[E0425]"), "{job}");
    assert!(job.contains("the current build failed"), "{job}");
    assert!(job.contains("failed/"), "{job}");

    // Non-build skip reasons stay visible in job logs, while malformed manifests hide file text.
    let fx3 = Fixture::new();
    fx3.crate_dir("native_demo", "native_demo", false);
    let non_cdylib = fx3.scan(None);
    assert_eq!(
        non_cdylib.skipped[0].job_message(),
        non_cdylib.skipped[0].message()
    );

    let fx4 = Fixture::new();
    let bad_toml = fx4.crate_dir("native_demo", "native_demo", true);
    std::fs::write(
        bad_toml.join("Cargo.toml"),
        "secret_line_xyz = [unterminated\n",
    )
    .unwrap();
    let bad_cargo = fx4.scan(None);
    assert!(
        !bad_cargo.skipped[0]
            .job_message()
            .contains("secret_line_xyz")
    );
    assert!(bad_cargo.skipped[0].job_message().contains("Cargo.toml"));

    std::fs::write(
        bad_toml.join("plugin.toml"),
        "secret_plugin_xyz = [unterminated\n",
    )
    .unwrap();
    let bad_plugin = fx4.scan(None);
    assert!(
        !bad_plugin.skipped[0]
            .job_message()
            .contains("secret_plugin_xyz")
    );
    assert!(bad_plugin.skipped[0].job_message().contains("plugin.toml"));
}

#[test]
fn confined_read_only_cache_loads_current_single_file_without_locking() {
    use meerschaum_plugin::source::compiler::{CompileRequest, CompilerPolicy, SourceCompiler};
    use std::sync::Arc;

    #[derive(Debug)]
    struct StubCompiler {
        identity: String,
        cargo: PathBuf,
    }
    impl SourceCompiler for StubCompiler {
        fn identity(&self) -> &str {
            &self.identity
        }
        fn cargo(&self) -> &Path {
            &self.cargo
        }
        fn lockfile(&self, name: &str) -> std::result::Result<String, String> {
            Ok(format!(
                "version = 4\n[[package]]\nname = {name:?}\nversion = \"0.0.0\"\n"
            ))
        }
        fn compile(
            &self,
            _: &CompileRequest<'_>,
        ) -> std::result::Result<std::process::Output, String> {
            panic!("current confined build must not compile")
        }
    }

    struct RestoreMode(Vec<(PathBuf, u32)>);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            for (path, mode) in self.0.iter().rev() {
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(*mode));
            }
        }
    }

    let fx = Fixture::new();
    std::fs::create_dir_all(fx.plugins()).unwrap();
    std::fs::write(
        fx.plugins().join("native_demo.rs"),
        "const VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    let policy = CompilerPolicy::Confined(Some(Arc::new(StubCompiler {
        identity: "a".repeat(64),
        cargo: fx.root.path().join("host-cargo"),
    })));
    let first =
        discovery::discover_report_in_with_policy(&[fx.plugins()], &fx.build_dir(), &policy);
    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    let cand = &first.candidates[0];
    let spec = cand.build.as_ref().unwrap();
    std::fs::create_dir_all(cand.library.parent().unwrap()).unwrap();
    std::fs::copy(library("native_demo"), &cand.library).unwrap();
    std::fs::write(
        spec.target_dir.join("mrsm-source-fingerprint"),
        &cand.fingerprint,
    )
    .unwrap();

    let owned = fx.build_dir().join(format!("owned-{}", "a".repeat(64)));
    let target = owned.join("native_demo");
    let _restore = RestoreMode(vec![
        (fx.build_dir(), 0o755),
        (owned.clone(), 0o755),
        (target.clone(), 0o755),
    ]);
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o555)).unwrap();
    std::fs::set_permissions(&owned, std::fs::Permissions::from_mode(0o555)).unwrap();
    std::fs::set_permissions(fx.build_dir(), std::fs::Permissions::from_mode(0o555)).unwrap();

    let second =
        discovery::discover_report_in_with_policy(&[fx.plugins()], &fx.build_dir(), &policy);
    assert!(second.skipped.is_empty(), "{:?}", second.skipped);
    assert_eq!(second.candidates.len(), 1);
    assert!(second.candidates[0].build.is_none());
}

#[test]
fn last_good_matches_real_path_across_relative_or_symlinked_plugin_dirs() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let cargo = fx.fake_cargo(false);

    let mut built = fx.scan(Some(&cargo));
    built.build_pending();
    assert!(built.skipped.is_empty(), "{:?}", built.skipped);

    let alias = fx.root.path().join("plugins_alias");
    std::os::unix::fs::symlink(fx.plugins(), &alias).unwrap();

    std::fs::write(dir.join("src/lib.rs"), "// broken\n").unwrap();
    let mut found = discovery::discover_report_in(&[alias], &fx.build_dir());
    found.candidates[0].build.as_mut().unwrap().cargo = fx.fake_cargo(true);
    found.build_pending();
    assert!(found.skipped.is_empty(), "{:?}", found.skipped);
    assert_eq!(found.candidates.len(), 1);
    assert!(found.candidates[0].warning.is_some());
}

#[test]
fn edits_during_a_slow_build_do_not_mark_valid_final_source_failed() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let started = fx.root.path().join("started");
    let release = fx.root.path().join("release");
    let slow_cargo = fx.root.path().join("cargo-slow");
    std::fs::write(
        &slow_cargo,
        format!(
            "#!/bin/sh\n\
             td=''\nwhile [ $# -gt 0 ]; do if [ \"$1\" = --target-dir ]; then td=\"$2\"; fi; shift; done\n\
             if [ ! -f '{started}' ]; then\n\
               : > '{started}'\n\
               while [ ! -f '{release}' ]; do sleep 0.02; done\n\
             fi\n\
             mkdir -p \"$td/release\"\n\
             cp '{lib}' \"$td/release/libnative_demo.so\"\n",
            started = started.display(),
            release = release.display(),
            lib = library("native_demo").display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&slow_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Start on a broken descriptor version (2.0.0) so an un-refreshed candidate would fail verify.
    std::fs::write(
        dir.join("plugin.toml"),
        "name = \"native_demo\"\nversion = \"2.0.0\"\n",
    )
    .unwrap();
    let mut first = fx.scan(Some(&slow_cargo));
    let mut second = fx.scan(Some(&slow_cargo));

    std::thread::scope(|scope| {
        let h1 = scope.spawn(|| first.build_pending());
        while !started.exists() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // Save src/lib.rs, Cargo.toml version, and plugin.toml version while the slow build runs.
        std::fs::write(dir.join("src/lib.rs"), "// updated during slow build\n").unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("plugin.toml"),
            "name = \"native_demo\"\nversion = \"1.0.0\"\n",
        )
        .unwrap();
        let h2 = scope.spawn(|| second.build_pending());
        std::fs::write(&release, "go").unwrap();
        h1.join().unwrap();
        h2.join().unwrap();
    });

    assert!(first.skipped.is_empty(), "{:?}", first.skipped);
    assert!(second.skipped.is_empty(), "{:?}", second.skipped);
    assert_eq!(second.candidates[0].version, "1.0.0");
    let settled = fx.scan(Some(&slow_cargo));
    assert!(settled.skipped.is_empty(), "{:?}", settled.skipped);
    assert!(settled.candidates[0].build.is_none());
    assert_eq!(settled.candidates[0].version, "1.0.0");
}

#[test]
fn switching_plugin_directories_never_adopts_or_overwrites_another_installations_pointer() {
    let fx = Fixture::new();
    let dir_a = fx.root.path().join("plugins_a");
    let dir_b = fx.root.path().join("plugins_b");
    for (root, ver) in [(&dir_a, "1.0.0"), (&dir_b, "2.0.0")] {
        let p = root.join("native_demo");
        std::fs::create_dir_all(p.join("src")).unwrap();
        std::fs::write(
            p.join("plugin.toml"),
            format!("name = \"native_demo\"\nversion = \"{ver}\"\n"),
        )
        .unwrap();
        std::fs::write(
            p.join("Cargo.toml"),
            format!("[package]\nname = \"native_demo\"\nversion = \"{ver}\"\n[lib]\ncrate-type = [\"cdylib\"]\n"),
        )
        .unwrap();
        std::fs::write(p.join("src/lib.rs"), format!("// {ver}\n")).unwrap();
    }

    let ok_cargo = fx.fake_cargo(false);
    let fail_cargo = fx.fake_cargo(true);
    let mut built_a = discovery::discover_report_in(std::slice::from_ref(&dir_a), &fx.build_dir());
    built_a.candidates[0].build.as_mut().unwrap().cargo = ok_cargo;
    built_a.build_pending();
    assert!(built_a.skipped.is_empty(), "{:?}", built_a.skipped);
    let pointer = fx.build_dir().join("native_demo/last-good.json");
    let pointer_a = std::fs::read_to_string(&pointer).unwrap();

    // Folder B fails: must NOT adopt A's library and must NOT alter A's last-good.json.
    let mut failed_b = discovery::discover_report_in(std::slice::from_ref(&dir_b), &fx.build_dir());
    failed_b.candidates[0].build.as_mut().unwrap().cargo = fail_cargo.clone();
    failed_b.build_pending();
    assert!(failed_b.candidates.is_empty());
    assert_eq!(failed_b.skipped.len(), 1);
    assert_eq!(std::fs::read_to_string(&pointer).unwrap(), pointer_a);

    // Folder A still falls back to its own copy if broken later.
    std::fs::write(dir_a.join("native_demo/src/lib.rs"), "// broken a\n").unwrap();
    let mut broken_a = discovery::discover_report_in(std::slice::from_ref(&dir_a), &fx.build_dir());
    broken_a.candidates[0].build.as_mut().unwrap().cargo = fail_cargo;
    broken_a.build_pending();
    assert!(broken_a.skipped.is_empty(), "{:?}", broken_a.skipped);
    assert_eq!(broken_a.candidates[0].version, "1.0.0");
}

#[test]
fn verify_retries_remembered_failure_parse_error_preserves_log_and_revert_reuses_copy() {
    use std::os::unix::fs::MetadataExt;

    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let ok = fx.fake_cargo(false);
    let fail = fx.fake_cargo(true);

    // Build v1 cleanly.
    let mut v1 = fx.scan(Some(&ok));
    v1.build_pending();
    let copy_v1 = v1.candidates[0].library.clone();
    let ino_v1 = std::fs::metadata(&copy_v1).unwrap().ino();

    // Edit to v2, fail compile -> records failed/<fp_v2>.txt.
    std::fs::write(dir.join("src/lib.rs"), "// v2\n").unwrap();
    let mut v2_fail = fx.scan(Some(&fail));
    let fp_v2 = v2_fail.candidates[0].fingerprint.clone();
    v2_fail.build_pending();
    let log_v2 = fx
        .build_dir()
        .join("native_demo/failed")
        .join(format!("{fp_v2}.txt"));
    assert!(log_v2.is_file());
    let log_text = std::fs::read_to_string(&log_v2).unwrap();

    // A parse error does not overwrite v2's compile failure log.
    let saved_desc = std::fs::read(dir.join("plugin.toml")).unwrap();
    std::fs::write(dir.join("plugin.toml"), "invalid = ").unwrap();
    let _ = fx.scan(Some(&ok));
    assert_eq!(std::fs::read_to_string(&log_v2).unwrap(), log_text);
    std::fs::write(dir.join("plugin.toml"), saved_desc).unwrap();

    // Ordinary scan remembers failure and falls back to v1 without running cargo.
    let mut remembered = fx.scan(Some(&ok));
    assert!(remembered.candidates[0].build.is_none());
    remembered.build_pending();
    assert_eq!(remembered.candidates[0].library, copy_v1);

    // Reverting to v1 reuses the existing good/<fp_v1>.<ext> file without replacing it (Windows).
    std::fs::write(dir.join("src/lib.rs"), "// v1\n").unwrap();
    let revert = fx.scan(Some(&ok));
    assert!(revert.candidates[0].build.is_none());
    assert_eq!(revert.candidates[0].library, copy_v1);
    assert_eq!(std::fs::metadata(&copy_v1).unwrap().ino(), ino_v1);
}

#[test]
fn single_file_scan_writes_nothing_and_packaged_single_file_uses_descriptor_version() {
    let fx = Fixture::new();
    let pkg = fx.plugins().join("native_demo");
    std::fs::create_dir_all(&pkg).unwrap();
    std::fs::write(
        pkg.join("plugin.toml"),
        "name = \"native_demo\"\nversion = \"2.3.4\"\n",
    )
    .unwrap();
    std::fs::write(
        pkg.join("native_demo.rs"),
        "fn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    meerschaum_plugin::source::record_shipped_source(&pkg).unwrap();
    // Edit source without const VERSION so it needs building.
    std::fs::write(
        pkg.join("native_demo.rs"),
        "fn fetch() -> Vec<Value> { vec![json!({\"x\": 1})] }\n",
    )
    .unwrap();
    let scan = fx.scan(Some(&fx.fake_cargo(false)));
    assert!(scan.skipped.is_empty(), "{:?}", scan.skipped);
    assert_eq!(scan.candidates[0].version, "2.3.4");
    assert!(
        !fx.build_dir().exists(),
        "scanning a single-file plugin must not create or write build_dir"
    );
}

fn write_tagged_cargo(script: &Path, log: &Path, hook: &str) {
    let text = format!(
        "#!/bin/sh\n\
         echo \"$CARGO_INCREMENTAL $@\" >> '{log}'\n\
         td=''; mp=''\n\
         while [ $# -gt 0 ]; do\n\
           if [ \"$1\" = --target-dir ]; then td=\"$2\"; fi\n\
           if [ \"$1\" = --manifest-path ]; then mp=\"$2\"; fi\n\
           shift\n\
         done\n\
         mdir=\"$(dirname \"$mp\")\"\n\
         src=\"$mdir/src/lib.rs\"; [ -f \"$src\" ] || src=\"$mdir/user.rs\"\n\
         tag=$(sed -n 's|.*// TAG:\\([^ ]*\\).*|\\1|p' \"$src\" | head -n 1)\n\
         lock_tag='none'\n\
         if [ -f \"$mdir/Cargo.lock\" ]; then lock_tag=$(head -n 1 \"$mdir/Cargo.lock\"); fi\n\
         {hook}\n\
         mkdir -p \"$td/release\"\n\
         cp '{lib}' \"$td/release/libnative_demo.so\"\n\
         printf '\\nMRSM_TAG:%s:%s\\n' \"$tag\" \"$lock_tag\" >> \"$td/release/libnative_demo.so\"\n",
        log = log.display(),
        lib = library("native_demo").display(),
    );
    std::fs::write(script, text).unwrap();
    std::fs::set_permissions(script, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn library_tag(path: &Path) -> String {
    let bytes = std::fs::read(path).unwrap();
    let needle = b"MRSM_TAG:";
    let pos = bytes
        .windows(needle.len())
        .rposition(|w| w == needle)
        .expect("library should carry MRSM_TAG");
    let rest = &bytes[pos + needle.len()..];
    let end = rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len());
    String::from_utf8_lossy(&rest[..end]).into_owned()
}

#[test]
fn legacy_stamp_is_migrated_and_removed_before_building_so_undo_never_runs_wrong_library() {
    use meerschaum_plugin::source::compiler::{CompileRequest, CompilerPolicy, SourceCompiler};
    use std::sync::Arc;

    // 1a. 5.3.1 built S1; this version builds S2, S3, S4 over release/lib; undo to S1 must run S1, never S4.
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let tagged = fx.root.path().join("cargo-tagged");
    write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");

    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    let mut s1 = fx.scan(Some(&tagged));
    s1.build_pending();
    let fp_s1 = s1.candidates[0].fingerprint.clone();
    assert_eq!(library_tag(&s1.candidates[0].library), "S1:none");

    // Simulate a 5.3.1 cache: only mrsm-source-fingerprint + release/lib (no good/ or last-good.json).
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), &fp_s1).unwrap();

    for label in ["S2", "S3", "S4"] {
        std::fs::write(dir.join("src/lib.rs"), format!("// TAG:{label}\n")).unwrap();
        let mut build = fx.scan(Some(&tagged));
        build.build_pending();
        assert!(build.skipped.is_empty(), "{:?}", build.skipped);
        assert_eq!(
            library_tag(&build.candidates[0].library),
            format!("{label}:none")
        );
    }
    assert!(
        !target.join("mrsm-source-fingerprint").exists(),
        "legacy stamp must be removed before Cargo runs"
    );

    // Undo back to S1: must rebuild S1, never serve S4.
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    let mut undo = fx.scan(Some(&tagged));
    undo.build_pending();
    assert!(undo.skipped.is_empty(), "{:?}", undo.skipped);
    assert_eq!(library_tag(&undo.candidates[0].library), "S1:none");

    // 1c. Confined build also removes legacy stamp before running Cargo.
    #[derive(Debug)]
    struct ConfinedStub {
        identity: String,
        cargo: PathBuf,
    }
    impl SourceCompiler for ConfinedStub {
        fn identity(&self) -> &str {
            &self.identity
        }
        fn cargo(&self) -> &Path {
            &self.cargo
        }
        fn lockfile(&self, name: &str) -> std::result::Result<String, String> {
            Ok(format!(
                "version = 4\n[[package]]\nname = {name:?}\nversion = \"0.0.0\"\n"
            ))
        }
        fn compile(
            &self,
            req: &CompileRequest<'_>,
        ) -> std::result::Result<std::process::Output, String> {
            let out = req.target.join("release").join("libnative_demo.so");
            std::fs::create_dir_all(out.parent().unwrap()).unwrap();
            let mut bytes = std::fs::read(library("native_demo")).unwrap();
            let src = std::fs::read_to_string(req.manifest.with_file_name("user.rs")).unwrap();
            let tag = if src.contains("C2") { "C2" } else { "C1" };
            bytes.extend_from_slice(format!("\nMRSM_TAG:{tag}:none\n").as_bytes());
            std::fs::write(&out, bytes).unwrap();
            Ok(std::process::Command::new("true").output().unwrap())
        }
    }
    let fx_c = Fixture::new();
    std::fs::create_dir_all(fx_c.plugins()).unwrap();
    let sf = fx_c.plugins().join("native_demo.rs");
    std::fs::write(
        &sf,
        "// TAG:C1\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    let policy = CompilerPolicy::Confined(Some(Arc::new(ConfinedStub {
        identity: "b".repeat(64),
        cargo: fx_c.root.path().join("host-cargo"),
    })));
    let scan_c1 =
        discovery::discover_report_in_with_policy(&[fx_c.plugins()], &fx_c.build_dir(), &policy);
    let fp_c1 = scan_c1.candidates[0].fingerprint.clone();
    let c_target = fx_c
        .build_dir()
        .join(format!("owned-{}", "b".repeat(64)))
        .join("native_demo");
    std::fs::create_dir_all(c_target.join("release")).unwrap();
    std::fs::copy(
        library("native_demo"),
        c_target.join("release/libnative_demo.so"),
    )
    .unwrap();
    std::fs::write(c_target.join("mrsm-source-fingerprint"), &fp_c1).unwrap();

    std::fs::write(&sf, "// TAG:C2\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![json!({})] }\n").unwrap();
    let mut build_c2 =
        discovery::discover_report_in_with_policy(&[fx_c.plugins()], &fx_c.build_dir(), &policy);
    build_c2.build_pending();
    assert!(build_c2.skipped.is_empty(), "{:?}", build_c2.skipped);
    assert!(!c_target.join("mrsm-source-fingerprint").exists());
}

#[test]
fn legacy_single_file_migration_never_adopts_another_folders_library() {
    let fx = Fixture::new();
    let dir_a = fx.root.path().join("plugins_a");
    let dir_b = fx.root.path().join("plugins_b");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    let file_a = dir_a.join("native_demo.rs");
    let file_b = dir_b.join("native_demo.rs");
    std::fs::write(
        &file_a,
        "// TAG:A1\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    std::fs::write(
        &file_b,
        "// TAG:B2\nconst VERSION: &str = \"2.0.0\";\nfn fetch() -> Vec<Value> { vec![json!({})] }\n",
    )
    .unwrap();

    let tagged = fx.root.path().join("cargo-tagged");
    write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
    let mut built_a = discovery::discover_report_in(std::slice::from_ref(&dir_a), &fx.build_dir());
    built_a.candidates[0].build.as_mut().unwrap().cargo = tagged;
    built_a.build_pending();
    assert!(built_a.skipped.is_empty(), "{:?}", built_a.skipped);
    let fp_a = built_a.candidates[0].fingerprint.clone();

    // Turn A's build into a legacy 5.3.1 build (stamp + release/lib + source/mrsm-source-path.txt -> A).
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), &fp_a).unwrap();

    // Switch MRSM_PLUGINS_DIR to B with a failing compiler: B must NOT adopt A's library or claim it.
    let mut failed_b = discovery::discover_report_in(std::slice::from_ref(&dir_b), &fx.build_dir());
    failed_b.candidates[0].build.as_mut().unwrap().cargo = fx.fake_cargo(true);
    failed_b.build_pending();
    assert!(
        failed_b.candidates.is_empty(),
        "folder B must not adopt folder A's legacy library: {:?}",
        failed_b.candidates
    );
    assert_eq!(failed_b.skipped.len(), 1);
    assert!(
        !target.join("last-good.json").exists(),
        "no pointer may claim folder B owns folder A's library"
    );
}

#[test]
fn last_good_pointer_follows_reused_good_copies_on_undo_reinstall_and_second_folder() {
    use std::os::unix::fs::MetadataExt;

    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let tagged = fx.root.path().join("cargo-tagged");
    write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");

    // Build S1, then build S2.
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    let mut s1 = fx.scan(Some(&tagged));
    s1.build_pending();
    assert_eq!(library_tag(&s1.candidates[0].library), "S1:none");

    std::fs::write(dir.join("src/lib.rs"), "// TAG:S2\n").unwrap();
    let mut s2 = fx.scan(Some(&tagged));
    s2.build_pending();
    assert_eq!(library_tag(&s2.candidates[0].library), "S2:none");

    // Undo to S1 -> reuses good/<fp(S1)> without rebuilding and updates last-good.json to S1.
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    let mut undo = fx.scan(Some(&tagged));
    assert!(undo.candidates[0].build.is_none());
    undo.build_pending();
    assert_eq!(fx.builds(), 2);

    // Unchanged start writes nothing (last-good.json inode stays identical).
    let pointer = fx.build_dir().join("native_demo/last-good.json");
    let ino_before = std::fs::metadata(&pointer).unwrap().ino();
    let mut unchanged = fx.scan(Some(&tagged));
    unchanged.build_pending();
    assert_eq!(std::fs::metadata(&pointer).unwrap().ino(), ino_before);

    // Broken edit after undo to S1 must fall back to S1, NOT S2.
    std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
    let mut broken = fx.scan(Some(&fx.fake_cargo(true)));
    broken.build_pending();
    assert_eq!(library_tag(&broken.candidates[0].library), "S1:none");

    // Missing pointer with identical S1, then broken edit: reusing good/ restores pointer so S1 stays usable.
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    std::fs::remove_file(&pointer).unwrap();
    assert!(!pointer.exists());
    let mut after_clear = fx.scan(Some(&tagged));
    after_clear.build_pending();
    assert!(
        pointer.is_file(),
        "reusing good/ must restore last-good.json"
    );
    std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN2\n").unwrap();
    let mut broken2 = fx.scan(Some(&fx.fake_cargo(true)));
    broken2.build_pending();
    assert_eq!(library_tag(&broken2.candidates[0].library), "S1:none");

    // Second plugins folder with identical S1 reuses good/<fp(S1)> and updates pointer to folder B.
    let dir_b = fx.root.path().join("plugins_b");
    let pkg_b = dir_b.join("native_demo");
    std::fs::create_dir_all(pkg_b.join("src")).unwrap();
    std::fs::copy(dir.join("plugin.toml"), pkg_b.join("plugin.toml")).unwrap();
    std::fs::copy(dir.join("Cargo.toml"), pkg_b.join("Cargo.toml")).unwrap();
    std::fs::write(pkg_b.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    let mut reuse_b = discovery::discover_report_in(std::slice::from_ref(&dir_b), &fx.build_dir());
    assert!(reuse_b.candidates[0].build.is_none());
    reuse_b.build_pending();
    std::fs::write(pkg_b.join("src/lib.rs"), "// TAG:BROKEN_B\n").unwrap();
    let mut broken_b = discovery::discover_report_in(std::slice::from_ref(&dir_b), &fx.build_dir());
    broken_b.candidates[0].build.as_mut().unwrap().cargo = fx.fake_cargo(true);
    broken_b.build_pending();
    assert_eq!(library_tag(&broken_b.candidates[0].library), "S1:none");
}

#[test]
fn cargo_lock_modified_during_build_does_not_publish_under_new_fingerprint() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    std::fs::write(dir.join("Cargo.lock"), "lock-v1\n").unwrap();

    let started = fx.root.path().join("lock_started");
    let release = fx.root.path().join("lock_release");
    let slow = fx.root.path().join("cargo-slow-lock");
    write_tagged_cargo(
        &slow,
        &fx.root.path().join("cargo.log"),
        &format!(
            "if [ ! -f '{started}' ]; then : > '{started}'; while [ ! -f '{release}' ]; do sleep 0.02; done; fi",
            started = started.display(),
            release = release.display(),
        ),
    );

    let mut run = fx.scan(Some(&slow));
    std::thread::scope(|scope| {
        let handle = scope.spawn(|| run.build_pending());
        while !started.exists() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        std::fs::write(dir.join("Cargo.lock"), "lock-v2\n").unwrap();
        std::fs::write(&release, "go").unwrap();
        handle.join().unwrap();
    });

    assert!(run.skipped.is_empty(), "{:?}", run.skipped);
    assert_eq!(
        library_tag(&run.candidates[0].library),
        "S1:lock-v2",
        "published library must match the settled Cargo.lock, not the stale lock-v1"
    );
    let settled = fx.scan(Some(&slow));
    assert!(settled.candidates[0].build.is_none());
    assert_eq!(library_tag(&settled.candidates[0].library), "S1:lock-v2");
}

#[test]
fn verify_repairs_damaged_good_copy_single_file_ignores_stray_tmp_and_legacy_scan_is_read_only() {
    use meerschaum_plugin::source::compiler::CompilerPolicy;

    // Item 5: verify_source deletes a damaged good/ copy and attempts a rebuild.
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    std::fs::write(dir.join("src/lib.rs"), "// TAG:R1\n").unwrap();
    let mut first = fx.scan(Some(&fx.fake_cargo(false)));
    first.build_pending();
    let good_copy = first.candidates[0].library.clone();
    std::fs::write(&good_copy, b"corrupted-elf").unwrap();
    let _ = discovery::verify_source(
        &dir,
        "native_demo",
        &fx.build_dir(),
        &CompilerPolicy::Ambient,
    );
    assert!(
        !good_copy.is_file() || std::fs::read(&good_copy).unwrap() != b"corrupted-elf",
        "verify_source must remove or replace a damaged good/ copy"
    );

    // Item 6: a leftover user.rs.123.0.tmp in source/ does not cause a single-file rebuild.
    let fx_sf = Fixture::new();
    std::fs::create_dir_all(fx_sf.plugins()).unwrap();
    let sf = fx_sf.plugins().join("native_demo.rs");
    std::fs::write(
        &sf,
        "// TAG:SF1\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    let sf_source = fx_sf.build_dir().join("native_demo/source");
    std::fs::create_dir_all(&sf_source).unwrap();
    std::fs::write(sf_source.join("user.rs.123.0.tmp"), "// leftover\n").unwrap();
    let mut sf_build = fx_sf.scan(Some(&fx_sf.fake_cargo(false)));
    sf_build.build_pending();
    assert!(sf_build.skipped.is_empty(), "{:?}", sf_build.skipped);
    assert_eq!(fx_sf.builds(), 1);
    let sf_again = fx_sf.scan(Some(&fx_sf.fake_cargo(false)));
    assert!(
        sf_again.candidates[0].build.is_none(),
        "stray temp file in source/ must not cause a second build"
    );

    // Item 14: a plain scan on a matching legacy 5.3.1 build is strictly read-only.
    let fx_leg = Fixture::new();
    let leg_dir = fx_leg.crate_dir("native_demo", "native_demo", true);
    let leg_target = fx_leg.build_dir().join("native_demo");
    std::fs::create_dir_all(leg_target.join("release")).unwrap();
    std::fs::copy(
        library("native_demo"),
        leg_target.join("release/libnative_demo.so"),
    )
    .unwrap();
    let leg_fp = meerschaum_plugin::source::source_fingerprint(&leg_dir).unwrap();
    std::fs::write(leg_target.join("mrsm-source-fingerprint"), &leg_fp).unwrap();
    let scan_leg =
        discovery::discover_report_in(std::slice::from_ref(&fx_leg.plugins()), &fx_leg.build_dir());
    assert_eq!(scan_leg.candidates.len(), 1);
    assert_eq!(
        scan_leg.candidates[0].library,
        leg_target.join("release/libnative_demo.so")
    );
    assert!(
        !leg_target.join("good").exists(),
        "scan must not create good/"
    );
    assert!(
        !leg_target.join("last-good.json").exists(),
        "scan must not write last-good.json"
    );
    assert!(
        leg_target.join("mrsm-source-fingerprint").is_file(),
        "scan must not remove legacy stamp"
    );

    // Item 3 & 17: snapshot_last_good neither removes last-good.json nor waits on mrsm-build.lock.
    let lock_file = std::fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(fx_sf.build_dir().join("native_demo/mrsm-build.lock"))
        .unwrap();
    lock_file.lock().unwrap();
    let sf_ptr = fx_sf.build_dir().join("native_demo/last-good.json");
    let before_ptr = std::fs::read_to_string(&sf_ptr).unwrap();
    let snap = meerschaum_plugin::source::snapshot_last_good(
        &fx_sf.build_dir(),
        "native_demo",
        &fx_sf.plugins(),
    );
    assert!(
        sf_ptr.is_file(),
        "snapshot_last_good must not remove last-good.json"
    );
    std::fs::remove_file(&sf_ptr).unwrap();
    snap.restore();
    assert_eq!(std::fs::read_to_string(&sf_ptr).unwrap(), before_ptr);
    drop(lock_file);
}

#[test]
fn r4_forced_prebuilt_over_legacy_build_uses_shipped_new_on_broken_edit() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let tagged = fx.root.path().join("cargo-tagged");
    write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");

    // Simulate a 5.3.1 crate build of OLD (release/lib + legacy stamp, no good/, no last-good.json).
    std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
    let mut old_build = fx.scan(Some(&tagged));
    old_build.build_pending();
    let fp_old = old_build.candidates[0].fingerprint.clone();
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), &fp_old).unwrap();
    assert_eq!(
        library_tag(&target.join("release/libnative_demo.so")),
        "OLD:none"
    );

    // Forced prebuilt install of NEW (with source + .mrsm-shipped-source + shipped NEW library).
    std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
    let mut new_bytes = std::fs::read(library("native_demo")).unwrap();
    new_bytes.extend_from_slice(b"\nMRSM_TAG:NEW:none\n");
    std::fs::write(dir.join("libnative_demo.so"), &new_bytes).unwrap();
    meerschaum_plugin::source::record_shipped_source(&dir).unwrap();

    // Broken edit to NEW source: must fall back to shipped NEW, NEVER 5.3.1 OLD.
    std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
    let mut broken = fx.scan(Some(&fx.fake_cargo(true)));
    broken.build_pending();
    assert_eq!(broken.candidates.len(), 1, "{:?}", broken.skipped);
    assert_eq!(
        library_tag(&broken.candidates[0].library),
        "NEW:none",
        "broken edit after prebuilt install over 5.3.1 must run shipped NEW, not 5.3.1 OLD"
    );
}

#[test]
fn r4_legacy_crate_in_folder_a_never_adopted_by_broken_crate_in_folder_b() {
    let fx = Fixture::new();
    let dir_a = fx.root.path().join("plugins_a");
    let dir_b = fx.root.path().join("plugins_b");
    let pkg_a = dir_a.join("native_demo");
    let pkg_b = dir_b.join("native_demo");
    for (pkg, ver, src) in [
        (&pkg_a, "1.0.0", "// TAG:A1\n"),
        (&pkg_b, "2.0.0", "// TAG:B2\n"),
    ] {
        std::fs::create_dir_all(pkg.join("src")).unwrap();
        std::fs::write(
            pkg.join("plugin.toml"),
            format!("name = \"native_demo\"\nversion = \"{ver}\"\n"),
        )
        .unwrap();
        std::fs::write(
            pkg.join("Cargo.toml"),
            format!(
                "[package]\nname = \"native_demo\"\nversion = \"{ver}\"\n[lib]\ncrate-type = [\"cdylib\"]\n"
            ),
        )
        .unwrap();
        std::fs::write(pkg.join("src/lib.rs"), src).unwrap();
    }

    let tagged = fx.root.path().join("cargo-tagged");
    write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
    let mut built_a = discovery::discover_report_in(std::slice::from_ref(&dir_a), &fx.build_dir());
    built_a.candidates[0].build.as_mut().unwrap().cargo = tagged;
    built_a.build_pending();
    let fp_a = built_a.candidates[0].fingerprint.clone();

    // Turn A's build into a 5.3.1 crate build (stamp + release/lib, no good/, no last-good.json).
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), &fp_a).unwrap();

    // Folder B's broken crate 2.0 must be skipped and no pointer may name B.
    let mut failed_b = discovery::discover_report_in(std::slice::from_ref(&dir_b), &fx.build_dir());
    failed_b.candidates[0].build.as_mut().unwrap().cargo = fx.fake_cargo(true);
    failed_b.build_pending();
    assert!(
        failed_b.candidates.is_empty(),
        "folder B's broken crate must not adopt folder A's 5.3.1 build: {:?}",
        failed_b.candidates
    );
    assert_eq!(failed_b.skipped.len(), 1);
    assert!(!target.join("last-good.json").exists());
}

#[test]
fn r4_downgrade_build_return_run_adopts_legacy_and_syntax_error_points_to_verify() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    let tagged = fx.root.path().join("cargo-tagged");
    write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");

    // Build S1 on new Meerschaum (good/<fp(S1)> + last-good.json = S1).
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    let mut s1 = fx.scan(Some(&tagged));
    s1.build_pending();
    assert_eq!(library_tag(&s1.candidates[0].library), "S1:none");

    // Simulate downgrade to 5.3.1 and building S2 (release/lib = S2 + mrsm-source-fingerprint = fp(S2)).
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S2\n").unwrap();
    let target = fx.build_dir().join("native_demo");
    let fp_s2 = meerschaum_plugin::source::source_fingerprint(&dir).unwrap();
    let mut s2_bytes = std::fs::read(library("native_demo")).unwrap();
    s2_bytes.extend_from_slice(b"\nMRSM_TAG:S2:none\n");
    std::fs::write(target.join("release/libnative_demo.so"), &s2_bytes).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), &fp_s2).unwrap();

    // Plain scan writes nothing.
    let plain = fx.scan(Some(&tagged));
    assert!(plain.candidates[0].build.is_none());
    assert!(target.join("mrsm-source-fingerprint").is_file());
    assert!(!target.join(format!("good/{fp_s2}.so")).is_file());

    // Return to new Meerschaum and run S2: adopts S2 into good/, updates pointer, removes stamp.
    let mut run_s2 = fx.scan(Some(&tagged));
    run_s2.build_pending();
    assert_eq!(library_tag(&run_s2.candidates[0].library), "S2:none");
    assert!(
        target.join(format!("good/{fp_s2}.so")).is_file(),
        "running S2 must adopt legacy build into good/"
    );
    assert!(
        !target.join("mrsm-source-fingerprint").exists(),
        "adopting legacy build must remove mrsm-source-fingerprint"
    );

    // Syntax error (malformed Cargo.toml): falls back to S2 and suggests `mrsm verify plugins`.
    std::fs::write(dir.join("Cargo.toml"), "broken = [\n").unwrap();
    let syntax_err = fx.scan(Some(&tagged));
    assert_eq!(syntax_err.candidates.len(), 1);
    assert_eq!(library_tag(&syntax_err.candidates[0].library), "S2:none");
    let warn = syntax_err.candidates[0].warning.as_deref().unwrap_or("");
    assert!(
        warn.contains("Run `mrsm verify plugins native_demo` to see the error."),
        "syntax-error fallback warning should point to verify: {warn}"
    );
}

#[test]
fn r4_cargo_lock_replaced_on_second_attempt_loops_and_publishes_settled_or_fails() {
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    std::fs::write(dir.join("Cargo.lock"), "lock-v1\n").unwrap();

    // Mutate Cargo.lock during BOTH attempt 1 and attempt 2, settling on lock-v3 for attempt 3.
    let counter = fx.root.path().join("attempt_count");
    let mutating = fx.root.path().join("cargo-mutating-lock");
    write_tagged_cargo(
        &mutating,
        &fx.root.path().join("cargo.log"),
        &format!(
            "n=$(cat '{counter}' 2>/dev/null || echo 0); n=$((n+1)); echo \"$n\" > '{counter}'; \
             if [ \"$n\" -eq 1 ]; then printf 'lock-v2\\n' > '{lock}'; \
             elif [ \"$n\" -eq 2 ]; then printf 'lock-v3\\n' > '{lock}'; fi",
            counter = counter.display(),
            lock = dir.join("Cargo.lock").display(),
        ),
    );
    let mut run = fx.scan(Some(&mutating));
    run.build_pending();
    assert!(run.skipped.is_empty(), "{:?}", run.skipped);
    assert_eq!(
        library_tag(&run.candidates[0].library),
        "S1:lock-v3",
        "second-attempt lock mutation must loop again and publish lock-v3"
    );

    // If Cargo.lock changes on EVERY attempt (all 3), publish nothing and report source changed.
    let fx2 = Fixture::new();
    let dir2 = fx2.crate_dir("native_demo", "native_demo", true);
    std::fs::write(dir2.join("src/lib.rs"), "// TAG:S1\n").unwrap();
    std::fs::write(dir2.join("Cargo.lock"), "lock-0\n").unwrap();
    let counter2 = fx2.root.path().join("attempt_count2");
    let endless = fx2.root.path().join("cargo-endless-lock");
    write_tagged_cargo(
        &endless,
        &fx2.root.path().join("cargo.log"),
        &format!(
            "n=$(cat '{counter}' 2>/dev/null || echo 0); n=$((n+1)); echo \"$n\" > '{counter}'; \
             printf 'lock-%s\\n' \"$n\" > '{lock}'",
            counter = counter2.display(),
            lock = dir2.join("Cargo.lock").display(),
        ),
    );
    let mut run2 = fx2.scan(Some(&endless));
    run2.build_pending();
    assert!(run2.candidates.is_empty(), "{:?}", run2.candidates);
    assert_eq!(run2.skipped.len(), 1);
    assert!(
        run2.skipped[0]
            .reason
            .contains("the plugin source changed during the build"),
        "{}",
        run2.skipped[0].reason
    );
    assert!(!fx2.build_dir().join("native_demo/good").exists());
}

#[test]
fn r4_long_compiler_output_starts_at_first_error_and_reports_omitted_lines() {
    let fx = Fixture::new();
    fx.crate_dir("native_demo", "native_demo", true);
    let loud = fx.root.path().join("cargo-loud-err");
    std::fs::write(
        &loud,
        "#!/bin/sh\n\
         echo '   Compiling dep_a v0.1.0' >&2\n\
         echo '   Compiling native_demo v1.0.0' >&2\n\
         echo 'error[E0001]: root_cause_first_error' >&2\n\
         i=1\n\
         while [ $i -le 100 ]; do\n\
           echo \"  follow-up line $i\" >&2\n\
           i=$((i+1))\n\
         done\n\
         exit 101\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&loud, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut failed = fx.scan(Some(&loud));
    failed.build_pending();
    let msg = failed.skipped[0].message();
    assert!(
        msg.contains("error[E0001]: root_cause_first_error"),
        "must preserve the first error line: {msg}"
    );
    assert!(
        !msg.contains("Compiling dep_a"),
        "Compiling lines before the first error should be dropped: {msg}"
    );
    assert!(
        msg.contains("omitted"),
        "must report how many lines were omitted: {msg}"
    );
}
