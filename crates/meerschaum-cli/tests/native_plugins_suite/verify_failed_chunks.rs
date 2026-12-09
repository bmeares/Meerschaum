//! `verify pipes` reports a chunk that failed to sync as a failure: the summary counts only the
//! chunks that synced, and the batch (and the pipe's result) fails instead of completing.
//!
//! The test runs the built `mrsm-cli` binary against a temporary root, a SQLite instance, a
//! plugin whose `fetch()` always raises, and a `PYTHONPATH` that points the Python worker at
//! this repository.
use std::path::Path;
use std::process::{Command, Output, Stdio};

const PLUGIN: &str = "def register(pipe, **kw):\n    return {'columns': {'datetime': 'dt'}}\n\n\n\
    def fetch(pipe, **kw):\n    raise ValueError('chunk boom')\n";

fn run(root: &Path, plugins: &Path, args: &[&str]) -> Output {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let repo = repo.canonicalize().unwrap_or(repo);
    Command::new(env!("CARGO_BIN_EXE_mrsm-cli"))
        .args(args)
        .args(["-i", "sql:verifyfail"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", root)
        .env("PYTHONPATH", repo)
        .env("MRSM_ROOT_DIR", root)
        .env("MRSM_PLUGINS_DIR", plugins)
        .env(
            "MRSM_SQL_VERIFYFAIL",
            format!("sqlite:///{}", root.join("verifyfail.db").display()),
        )
        // One attempt per chunk: the retries only wait.
        .env(
            "MRSM_CONFIG",
            r#"{"pipes": {"verify": {"max_chunks_syncs": 1}}}"#,
        )
        .env("MRSM_NONINTERACTIVE", "1")
        .env("MRSM_NO_UPDATE_CHECK", "1")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn a_chunk_that_fails_to_sync_fails_the_verification() {
    let dir = tempfile::tempdir().unwrap();
    let (root, plugins) = (dir.path().join("root"), dir.path().join("plugins"));
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&plugins).unwrap();
    std::fs::write(plugins.join("vfail.py"), PLUGIN).unwrap();
    let registered = run(
        &root,
        &plugins,
        &["register", "pipes", "-c", "plugin:vfail", "-m", "demo"],
    );
    assert!(registered.status.success(), "{}", text(&registered));
    let verified = run(
        &root,
        &plugins,
        &[
            "verify",
            "pipes",
            "-c",
            "plugin:vfail",
            "-m",
            "demo",
            "--begin",
            "2024-01-01",
            "--end",
            "2024-01-02",
            "--chunk-minutes",
            "1440",
        ],
    );
    let out = text(&verified);
    assert!(!verified.status.success(), "{out}");
    assert!(out.contains("Failed to sync 1 chunk"), "{out}");
    assert!(!out.contains("Successfully synced 1 chunk"), "{out}");
    assert!(out.contains("Successfully synced 0 chunks"), "{out}");
    assert!(out.contains("(0 succeeded, 1 failed)"), "{out}");
}
