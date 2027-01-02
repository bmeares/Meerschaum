//! Recovery, pointer, legacy adoption, Cargo.lock race, and v5.3.2 compatibility tests.

use super::source::Fixture;
use crate::examples::{self, library};
use meerschaum_plugin::discovery;
use std::path::{Path, PathBuf};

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
    examples::write_script(script, &text);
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
    assert_eq!(library_tag(&s1.candidates[0].library), "S1:none");

    // Simulate a 5.3.1 cache: only mrsm-source-fingerprint (v5.3.2 constant) + release/lib.
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), V532_TAG_S1).unwrap();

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
    let _leg_dir = fx_leg.crate_dir("native_demo", "native_demo", true);
    let leg_target = fx_leg.build_dir().join("native_demo");
    std::fs::create_dir_all(leg_target.join("release")).unwrap();
    std::fs::copy(
        library("native_demo"),
        leg_target.join("release/libnative_demo.so"),
    )
    .unwrap();
    std::fs::write(leg_target.join("mrsm-source-fingerprint"), V532_PLAIN_V1).unwrap();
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
        &fx_sf.plugins().join("native_demo"),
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

    // Simulate a 5.3.1 crate build of OLD (release/lib + v5.3.2 stamp, no good/, no last-good.json).
    std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
    let mut old_build = fx.scan(Some(&tagged));
    old_build.build_pending();
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), V532_TAG_OLD).unwrap();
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

    // Turn A's build into a 5.3.1 crate build (v5.3.2 stamp + release/lib, no good/, no last-good.json).
    let target = fx.build_dir().join("native_demo");
    std::fs::remove_file(target.join("last-good.json")).unwrap();
    std::fs::remove_dir_all(target.join("good")).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), V532_TAG_A1).unwrap();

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

    // Simulate downgrade to 5.3.1 and building S2 (release/lib = S2 + v5.3.2 stamp).
    std::fs::write(dir.join("src/lib.rs"), "// TAG:S2\n").unwrap();
    let target = fx.build_dir().join("native_demo");
    let mut s2_bytes = std::fs::read(library("native_demo")).unwrap();
    s2_bytes.extend_from_slice(b"\nMRSM_TAG:S2:none\n");
    std::fs::write(target.join("release/libnative_demo.so"), &s2_bytes).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), V532_TAG_S2).unwrap();

    // Plain scan writes nothing.
    let plain = fx.scan(Some(&tagged));
    assert!(plain.candidates[0].build.is_none());
    assert!(target.join("mrsm-source-fingerprint").is_file());
    assert!(!target.join(format!("good/{V532_TAG_S2}.so")).is_file());

    // Return to new Meerschaum and run S2: adopts S2 into good/, updates pointer, removes stamp.
    let mut run_s2 = fx.scan(Some(&tagged));
    run_s2.build_pending();
    assert_eq!(library_tag(&run_s2.candidates[0].library), "S2:none");
    assert!(
        target.join(format!("good/{V532_TAG_S2}.so")).is_file(),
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
    examples::write_script(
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
    );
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

// Fingerprints computed by the released v5.3.2 `source_files` + `hash_sources` code.
const V532_PLAIN_V1: &str = "9288d2a59861eb57a57d40a5e3c2350e8bf73c3cde2de81a0f0a590c23a3a981";
const V532_FOO_MOD: &str = "13074a15b2303c861bdd77f58d6f910df561c6a0f7cdd33622fe3bcb803f75b9";
const V532_DASH_DIRS: &str = "9147cde00e6d5c99e589cf0fa12836bdaf029754a21a2d74ced5e40e047d2fc5";
const V532_PUNCT_NAMES: &str = "e22f558b29ab8506ff94be718d3678cd56d4ebad3102717f12f8519f005bc920";
const V532_TAG_S1: &str = "9a36d7e31576b985b5f9232a038d124bb708d5f0be19e8cd3bf73281ff1f8d36";
const V532_TAG_S2: &str = "65fffa7300fefc9c2245ebb91ff4aba9c044680b1020628a40f85fd630264d4c";
const V532_TAG_OLD: &str = "b79d562a6c2a71769fd59b154fcc0954aa5f5858d8ae071799c57dd15b43c8c6";
const V532_TAG_A1: &str = "973322863e9c628b36ea280af5e7e89d26f8d3f3d6a6eb6dfec81689202a3167";

#[test]
fn r5_v532_fingerprint_compatibility_and_legacy_build_runs_without_cargo() {
    type Case<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)]);
    let cases: &[Case<'_>] = &[
        ("plain", V532_PLAIN_V1, &[]),
        (
            "foo_mod",
            V532_FOO_MOD,
            &[
                ("src/foo.rs", "pub mod bar;\n"),
                ("src/foo/bar.rs", "pub fn x() {}\n"),
            ],
        ),
        (
            "dash_dirs",
            V532_DASH_DIRS,
            &[("a/x.txt", "1\n"), ("a-b/x.txt", "2\n")],
        ),
        (
            "punct_names",
            V532_PUNCT_NAMES,
            &[
                ("src/a.b.rs", "1\n"),
                ("src/a-b.rs", "2\n"),
                ("src/a_b.rs", "3\n"),
                ("src/a/c.rs", "4\n"),
            ],
        ),
    ];
    for (label, expected, extras) in cases {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        for (rel, body) in *extras {
            let p = dir.join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, body).unwrap();
        }
        let actual = meerschaum_plugin::source::source_fingerprint(&dir).unwrap();
        assert_eq!(actual, *expected, "v5.3.2 fingerprint mismatch for {label}");
    }

    // Unchanged v5.3.2 crate with src/foo.rs + src/foo/bar.rs and its legacy build runs with no Cargo.
    let fx = Fixture::new();
    let dir = fx.crate_dir("native_demo", "native_demo", true);
    std::fs::create_dir_all(dir.join("src/foo")).unwrap();
    std::fs::write(dir.join("src/foo.rs"), "pub mod bar;\n").unwrap();
    std::fs::write(dir.join("src/foo/bar.rs"), "pub fn x() {}\n").unwrap();
    let target = fx.build_dir().join("native_demo");
    std::fs::create_dir_all(target.join("release")).unwrap();
    let mut bytes = std::fs::read(library("native_demo")).unwrap();
    bytes.extend_from_slice(b"\nMRSM_TAG:V532:none\n");
    std::fs::write(target.join("release/libnative_demo.so"), &bytes).unwrap();
    std::fs::write(target.join("mrsm-source-fingerprint"), V532_FOO_MOD).unwrap();

    // Scan and run with no Cargo available on build spec (already a good() hit via V532_FOO_MOD).
    let mut found = fx.scan(None);
    assert!(found.skipped.is_empty(), "{:?}", found.skipped);
    assert_eq!(found.candidates.len(), 1);
    assert!(found.candidates[0].build.is_none());
    found.build_pending();
    assert_eq!(library_tag(&found.candidates[0].library), "V532:none");
    assert!(target.join(format!("good/{V532_FOO_MOD}.so")).is_file());
}

#[test]
fn r5_shipped_library_clears_stale_pointer_across_all_transitions() {
    use meerschaum_plugin::source::compiler::CompilerPolicy;

    let write_tagged_lib = |dst: &Path, tag: &str| {
        let mut bytes = std::fs::read(library("native_demo")).unwrap();
        bytes.extend_from_slice(format!("\nMRSM_TAG:{tag}:none\n").as_bytes());
        std::fs::write(dst, bytes).unwrap();
    };
    let future_mtime = |p: &Path| {
        let t = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        std::fs::File::options()
            .write(true)
            .open(p)
            .unwrap()
            .set_modified(t)
            .unwrap();
    };

    // Row 1 & Row 2: build OLD; install prebuilt NEW with source -> (1) broken edit runs NEW;
    // (2) broken upload (replaces folder without library/.mrsm-shipped-source) skips plugin (not OLD).
    for broken_upload in [false, true] {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        assert_eq!(library_tag(&old.candidates[0].library), "OLD:none");

        // Install prebuilt NEW with source + verify_source.
        std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
        discovery::verify_source(
            &dir,
            "native_demo",
            &fx.build_dir(),
            &CompilerPolicy::Ambient,
        )
        .unwrap();

        if broken_upload {
            let _ = std::fs::remove_file(dir.join("libnative_demo.so"));
            let _ = std::fs::remove_file(dir.join(meerschaum_plugin::source::SHIPPED));
            std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN_UPLOAD\n").unwrap();
            let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
            failed.build_pending();
            assert!(
                failed.candidates.is_empty(),
                "row 2: broken upload after prebuilt NEW must not run OLD: {:?}",
                failed.candidates
            );
            assert_eq!(failed.skipped.len(), 1);
            assert!(failed.skipped[0].message().contains("error[E0425]"));
        } else {
            std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN_EDIT\n").unwrap();
            let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
            failed.build_pending();
            assert_eq!(library_tag(&failed.candidates[0].library), "NEW:none");
        }
    }

    // Row 3 & Row 4: build OLD; prebuilt NEW with Cargo.toml + library, NO record ->
    // (3) verified on install or (4) copied by hand and run once; broken edit runs NEW.
    for by_hand in [false, true] {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        assert_eq!(library_tag(&old.candidates[0].library), "OLD:none");

        std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        future_mtime(&dir.join("libnative_demo.so"));
        if by_hand {
            let mut run = fx.scan(Some(&tagged));
            run.build_pending();
            assert_eq!(library_tag(&run.candidates[0].library), "NEW:none");
        } else {
            discovery::verify_source(
                &dir,
                "native_demo",
                &fx.build_dir(),
                &CompilerPolicy::Ambient,
            )
            .unwrap();
        }
        // Make broken edit newer than shipped library so it tries to compile and fails.
        std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
        let newer = std::time::SystemTime::now() + std::time::Duration::from_secs(120);
        std::fs::File::options()
            .write(true)
            .open(dir.join("src/lib.rs"))
            .unwrap()
            .set_modified(newer)
            .unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert_eq!(
            library_tag(&failed.candidates[0].library),
            "NEW:none",
            "by_hand={by_hand}: broken edit must run shipped NEW, not OLD"
        );
    }

    // Row 5: build OLD; install prebuilt NEW without source (verify_source); broken source upload -> not OLD.
    {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();

        std::fs::remove_file(dir.join("Cargo.toml")).unwrap();
        std::fs::remove_dir_all(dir.join("src")).unwrap();
        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        discovery::verify_source(
            &dir,
            "native_demo",
            &fx.build_dir(),
            &CompilerPolicy::Ambient,
        )
        .unwrap();

        // Broken source upload replaces prebuilt.
        std::fs::remove_file(dir.join("libnative_demo.so")).unwrap();
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
        )
        .unwrap();
        std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert!(
            failed.candidates.is_empty(),
            "row 5: broken source upload after prebuilt-no-source must not run OLD: {:?}",
            failed.candidates
        );
    }

    // Row 6, Row 7, Row 9: install prebuilt NEW with source -> edit E1 builds ->
    // (6) broken upload runs E1; (7) undo edit so NEW runs again, then broken edit runs NEW;
    // (9) force-install same prebuilt NEW (verify_source), then broken edit runs NEW.
    for mode in ["row6_upload", "row7_undo", "row9_force"] {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
        discovery::verify_source(
            &dir,
            "native_demo",
            &fx.build_dir(),
            &CompilerPolicy::Ambient,
        )
        .unwrap();

        // Edit E1 builds.
        std::fs::write(dir.join("src/lib.rs"), "// TAG:E1\n").unwrap();
        let mut e1 = fx.scan(Some(&tagged));
        e1.build_pending();
        assert_eq!(library_tag(&e1.candidates[0].library), "E1:none");

        match mode {
            "row6_upload" => {
                std::fs::remove_file(dir.join("libnative_demo.so")).unwrap();
                std::fs::remove_file(dir.join(meerschaum_plugin::source::SHIPPED)).unwrap();
                std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN_UPLOAD\n").unwrap();
                let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
                failed.build_pending();
                assert_eq!(
                    library_tag(&failed.candidates[0].library),
                    "E1:none",
                    "row 6: broken upload after E1 built must fall back to E1"
                );
            }
            "row7_undo" => {
                std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
                let mut undo = fx.scan(Some(&tagged));
                undo.build_pending();
                assert_eq!(library_tag(&undo.candidates[0].library), "NEW:none");
                std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN_AFTER_UNDO\n").unwrap();
                let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
                failed.build_pending();
                assert_eq!(
                    library_tag(&failed.candidates[0].library),
                    "NEW:none",
                    "row 7: undo to NEW then broken edit must run NEW, not E1"
                );
            }
            "row9_force" => {
                // Reinstall identical prebuilt NEW (--force): same .mrsm-shipped-source + verify_source.
                std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
                write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
                meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
                discovery::verify_source(
                    &dir,
                    "native_demo",
                    &fx.build_dir(),
                    &CompilerPolicy::Ambient,
                )
                .unwrap();
                std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN_AFTER_FORCE\n").unwrap();
                let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
                failed.build_pending();
                assert_eq!(
                    library_tag(&failed.candidates[0].library),
                    "NEW:none",
                    "row 9: force reinstall of same prebuilt v1 then broken edit must run v1, not E1"
                );
            }
            _ => unreachable!(),
        }
    }

    // Row 8: build OLD; install of NEW fails -> snapshot restores OLD pointer.
    {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        let snap =
            meerschaum_plugin::source::snapshot_last_good(&fx.build_dir(), "native_demo", &dir);
        // Simulate prebuilt verify clearing pointer, then install failing and rolling back.
        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
        discovery::verify_source(
            &dir,
            "native_demo",
            &fx.build_dir(),
            &CompilerPolicy::Ambient,
        )
        .unwrap();
        std::fs::remove_file(dir.join("libnative_demo.so")).unwrap();
        std::fs::remove_file(dir.join(meerschaum_plugin::source::SHIPPED)).unwrap();
        snap.restore();
        std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert_eq!(library_tag(&failed.candidates[0].library), "OLD:none");
    }

    // Backwards compatibility: an existing last-good.json with legacy `"shipped"` field still loads.
    {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        let fp = old.candidates[0].fingerprint.clone();
        let ptr = fx.build_dir().join("native_demo/last-good.json");
        std::fs::write(
            &ptr,
            serde_json::json!({
                "directory": dir,
                "version": "1.0.0",
                "fingerprint": fp,
                "shipped": "{\"name\":\"native_demo\",\"version\":\"1.0.0\",\"fingerprint\":\"abc\"}"
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert_eq!(library_tag(&failed.candidates[0].library), "OLD:none");
    }
}

#[test]
fn r6_installation_folder_ownership_and_lockless_pointer_clearing() {
    use meerschaum_plugin::source::compiler::CompilerPolicy;

    let write_tagged_lib = |dst: &Path, tag: &str| {
        let mut bytes = std::fs::read(library("native_demo")).unwrap();
        bytes.extend_from_slice(format!("\nMRSM_TAG:{tag}:none\n").as_bytes());
        std::fs::write(dst, bytes).unwrap();
    };

    // T1: x.rs built OLD; prebuilt package x/ NEW installed and run; broken x.rs uploaded -> not OLD.
    {
        let fx = Fixture::new();
        std::fs::create_dir_all(fx.plugins()).unwrap();
        let sf = fx.plugins().join("native_demo.rs");
        std::fs::write(
            &sf,
            "// TAG:OLD\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
        )
        .unwrap();
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        assert_eq!(library_tag(&old.candidates[0].library), "OLD:none");

        // Replace native_demo.rs with prebuilt package native_demo/ NEW and run it.
        std::fs::remove_file(&sf).unwrap();
        let pkg = fx.plugins().join("native_demo");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::write(
            pkg.join("plugin.toml"),
            "name = \"native_demo\"\nversion = \"1.0.0\"\n",
        )
        .unwrap();
        write_tagged_lib(&pkg.join("libnative_demo.so"), "NEW");
        let mut run_new = fx.scan(Some(&tagged));
        run_new.build_pending();
        assert_eq!(library_tag(&run_new.candidates[0].library), "NEW:none");

        // Broken native_demo.rs replaces native_demo/ (console upload): must NOT run OLD.
        std::fs::remove_dir_all(&pkg).unwrap();
        std::fs::write(&sf, "fn broken(").unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert!(
            failed.candidates.is_empty(),
            "T1: broken x.rs after prebuilt x/ must not run OLD: {:?}",
            failed.candidates
        );
        assert_eq!(failed.skipped.len(), 1);
    }

    // T2: crate x/ built OLD; prebuilt x/ NEW; then broken x.rs -> not OLD.
    {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        assert_eq!(library_tag(&old.candidates[0].library), "OLD:none");

        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
        discovery::verify_source(
            &dir,
            "native_demo",
            &fx.build_dir(),
            &CompilerPolicy::Ambient,
        )
        .unwrap();

        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::write(fx.plugins().join("native_demo.rs"), "fn broken(").unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert!(
            failed.candidates.is_empty(),
            "T2: broken x.rs after prebuilt x/ must not run OLD: {:?}",
            failed.candidates
        );
        assert_eq!(failed.skipped.len(), 1);
    }

    // T3: x.rs built OLD; replaced by a broken crate x/ (edit, no prebuilt) -> OLD with warning.
    {
        let fx = Fixture::new();
        std::fs::create_dir_all(fx.plugins()).unwrap();
        let sf = fx.plugins().join("native_demo.rs");
        std::fs::write(
            &sf,
            "// TAG:OLD\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
        )
        .unwrap();
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        assert_eq!(library_tag(&old.candidates[0].library), "OLD:none");

        std::fs::remove_file(&sf).unwrap();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert_eq!(failed.candidates.len(), 1, "{:?}", failed.skipped);
        assert_eq!(library_tag(&failed.candidates[0].library), "OLD:none");
        assert!(
            failed.candidates[0]
                .warning
                .as_deref()
                .is_some_and(|w| w.contains("Using the previous version of 'native_demo'")),
            "{:?}",
            failed.candidates[0].warning
        );
    }

    // T4: build lock held by another process; prebuilt NEW installed and run; broken edit; lock released -> NEW.
    {
        let fx = Fixture::new();
        let dir = fx.crate_dir("native_demo", "native_demo", true);
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        std::fs::write(dir.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
        let mut old = fx.scan(Some(&tagged));
        old.build_pending();
        assert_eq!(library_tag(&old.candidates[0].library), "OLD:none");

        // Hold mrsm-build.lock while prebuilt NEW is installed and runs.
        let lock_file = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(fx.build_dir().join("native_demo/mrsm-build.lock"))
            .unwrap();
        lock_file.lock().unwrap();

        std::fs::write(dir.join("src/lib.rs"), "// TAG:NEW\n").unwrap();
        write_tagged_lib(&dir.join("libnative_demo.so"), "NEW");
        meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
        let mut run_new = fx.scan(Some(&tagged));
        run_new.build_pending();
        assert_eq!(library_tag(&run_new.candidates[0].library), "NEW:none");

        // Source is broken before lock is released, then lock is released and build fails -> must run NEW.
        std::fs::write(dir.join("src/lib.rs"), "// TAG:BROKEN\n").unwrap();
        drop(lock_file);
        let mut failed = fx.scan(Some(&fx.fake_cargo(true)));
        failed.build_pending();
        assert_eq!(
            library_tag(&failed.candidates[0].library),
            "NEW:none",
            "T4: prebuilt NEW run while lock was held must have cleared OLD pointer"
        );
    }

    // T5: same name in two plugins folders; a prebuilt in folder B leaves folder A's pointer untouched.
    {
        let fx = Fixture::new();
        let dir_a = fx.root.path().join("plugins_a");
        let dir_b = fx.root.path().join("plugins_b");
        std::fs::create_dir_all(&dir_a).unwrap();
        let pkg_b = dir_b.join("native_demo");
        std::fs::create_dir_all(&pkg_b).unwrap();
        std::fs::write(
            dir_a.join("native_demo.rs"),
            "// TAG:OLD_A\nconst VERSION: &str = \"1.0.0\";\nfn fetch() -> Vec<Value> { vec![] }\n",
        )
        .unwrap();
        let tagged = fx.root.path().join("cargo-tagged");
        write_tagged_cargo(&tagged, &fx.root.path().join("cargo.log"), "");
        let mut built_a =
            discovery::discover_report_in(std::slice::from_ref(&dir_a), &fx.build_dir());
        built_a.candidates[0].build.as_mut().unwrap().cargo = tagged;
        built_a.build_pending();
        let ptr = fx.build_dir().join("native_demo/last-good.json");
        let ptr_a = std::fs::read_to_string(&ptr).unwrap();

        std::fs::write(
            pkg_b.join("plugin.toml"),
            "name = \"native_demo\"\nversion = \"1.0.0\"\n",
        )
        .unwrap();
        write_tagged_lib(&pkg_b.join("libnative_demo.so"), "PREBUILT_B");
        let mut run_b =
            discovery::discover_report_in(std::slice::from_ref(&dir_b), &fx.build_dir());
        run_b.build_pending();
        assert_eq!(library_tag(&run_b.candidates[0].library), "PREBUILT_B:none");
        assert_eq!(
            std::fs::read_to_string(&ptr).unwrap(),
            ptr_a,
            "T5: prebuilt in folder B must not touch folder A's pointer"
        );
    }
}

#[test]
fn a_slow_build_of_another_plugin_does_not_restore_an_old_fallback() {
    let fx = Fixture::new();
    let demo = fx.crate_dir("native_demo", "native_demo", true);
    std::fs::write(demo.join("src/lib.rs"), "// TAG:OLD\n").unwrap();
    let tagged = fx.root.path().join("cargo-tagged");
    let log = fx.root.path().join("cargo.log");
    write_tagged_cargo(&tagged, &log, "");
    fx.scan(Some(&tagged)).build_pending();
    let pointer = fx.build_dir().join("native_demo/last-good.json");
    let saved = fx.root.path().join("saved.json");
    std::fs::copy(&pointer, &saved).unwrap();

    // `a_slow` sorts first. While it builds, another command changes the pointer of `native_demo`.
    let slow = fx.crate_dir("a_slow", "a_slow", true);
    std::fs::write(
        slow.join("plugin.toml"),
        "name = \"a_slow\"\nversion = \"1.0.0\"\n",
    )
    .unwrap();
    let during_build = |hook: String| {
        // Each build needs another source, and it may fail: only what it does meanwhile counts.
        std::fs::write(slow.join("src/lib.rs"), format!("// {hook}\n")).unwrap();
        let cargo = fx.root.path().join("cargo-slow");
        write_tagged_cargo(&cargo, &log, &hook);
        let builds = fx.builds();
        let mut found = fx.scan(Some(&cargo));
        assert_eq!(found.candidates.len(), 2);
        assert!(found.candidates[1].build.is_none());
        found.build_pending();
        assert!(fx.builds() > builds);
    };

    // It ran a prebuilt version, which cleared the pointer.
    during_build(format!("rm '{}'", pointer.display()));
    assert!(!pointer.exists());

    // This command selected a prebuilt library; the other one built an edit and ran it.
    std::fs::copy(
        library("native_demo"),
        demo.join(discovery::library_name("native_demo")),
    )
    .unwrap();
    meerschaum_plugin::source::record_shipped_source(&demo).unwrap();
    during_build(format!("cp '{}' '{}'", saved.display(), pointer.display()));
    assert!(pointer.is_file());
}
