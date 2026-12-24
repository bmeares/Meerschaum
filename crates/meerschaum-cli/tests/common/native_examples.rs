//! The example plugins of `meerschaum-plugin` (`native_demo`, `native_probe`, `native_api`, `bad_abi`).

use std::{path::PathBuf, process::Command, sync::OnceLock};

/// The library of an example plugin, built in the profile and target directory of this test.
///
/// `cargo nextest run --workspace` has already built the examples, so Cargo only confirms that they
/// are current. Never build them in another profile here: nextest runs each test in its own process,
/// and every test would wait for one optimized build of the whole dependency tree.
pub fn library(name: &str) -> PathBuf {
    static BUILT: OnceLock<()> = OnceLock::new();
    BUILT.get_or_init(|| {
        let root = tempfile::tempdir().unwrap();
        let plugins = tempfile::tempdir().unwrap();
        let status = Command::new(env!("CARGO"))
            .args(["build", "--locked", "-p", "meerschaum-plugin", "--examples"])
            .env("MRSM_ROOT_DIR", root.path())
            .env("MRSM_PLUGINS_DIR", plugins.path())
            .status()
            .unwrap();
        assert!(status.success());
    });
    // The examples land in the shared target directory next to this test's executable.
    let executable = std::env::current_exe().unwrap();
    let profile = executable.parent().unwrap().parent().unwrap();
    profile.join("examples").join(format!(
        "{}{name}.{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_EXTENSION
    ))
}
