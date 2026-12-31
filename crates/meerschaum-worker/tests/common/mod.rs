//! Shared harness for the end-to-end worker tests: a temporary root directory and a temporary
//! plugins directory populated with the synthetic plugins in `tests/plugins/`. Workers run the
//! repository's SDK and read back the synced rows against frozen v4.1.4 results.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use meerschaum_worker::{PoolConfig, WorkerOptions, WorkerPool};

/// The repository root.
pub fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

/// The interpreter for the tests.
pub fn python() -> PathBuf {
    meerschaum_worker::worker::default_python()
}

/// Whether Python with `pyarrow` and `pandas` is available (tests skip otherwise).
pub fn python_available() -> bool {
    static OK: OnceLock<bool> = OnceLock::new();
    *OK.get_or_init(|| {
        Command::new(python())
            .args(["-c", "import pyarrow, pandas"])
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
    })
}

/// Skip the test when Python is unavailable.
#[macro_export]
macro_rules! require_python {
    () => {
        if !$crate::common::python_available() {
            eprintln!("Skipping: Python with pyarrow and pandas is not available.");
            return;
        }
    };
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap().flatten() {
        let path = entry.path();
        let name = entry.file_name();
        if name == "__pycache__" {
            continue;
        }
        let target = dst.join(&name);
        if path.is_dir() {
            copy_tree(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

/// An isolated Meerschaum environment.
pub struct TestEnv {
    pub root: tempfile::TempDir,
    pub plugins: tempfile::TempDir,
    pub extra_env: Vec<(String, String)>,
}

impl TestEnv {
    /// A fresh root and plugins directory with the test plugins; the root is initialized (config
    /// written, plugins symlinked) before any worker starts so concurrent workers never race.
    pub fn new() -> TestEnv {
        Self::with_env(Vec::new())
    }

    /// The directories without running Python (for tests that never start a worker).
    pub fn without_init() -> TestEnv {
        let root = tempfile::Builder::new()
            .prefix("mrsm-wk-root-")
            .tempdir()
            .unwrap();
        let plugins = tempfile::Builder::new()
            .prefix("mrsm-wk-plugins-")
            .tempdir()
            .unwrap();
        copy_tree(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/plugins"),
            plugins.path(),
        );
        TestEnv {
            root,
            plugins,
            extra_env: Vec::new(),
        }
    }

    /// Like [`TestEnv::new`] with extra environment variables for every Python process.
    pub fn with_env(extra_env: Vec<(String, String)>) -> TestEnv {
        let mut env = Self::without_init();
        env.extra_env = extra_env;
        let out = env
            .python_command(
                "import meerschaum as mrsm\n\
                 from meerschaum.plugins import import_plugins\n\
                 mrsm.get_config('meerschaum')\n\
                 import_plugins()\n",
            )
            .output()
            .expect("python runs");
        assert!(
            out.status.success(),
            "initializing the root failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        env
    }

    /// The environment every Python process gets.
    pub fn env(&self) -> Vec<(String, String)> {
        let mut env = vec![
            (
                "PYTHONPATH".to_string(),
                repo_root().to_string_lossy().into_owned(),
            ),
            (
                "MRSM_ROOT_DIR".to_string(),
                self.root.path().to_string_lossy().into_owned(),
            ),
            (
                "MRSM_PLUGINS_DIR".to_string(),
                self.plugins.path().to_string_lossy().into_owned(),
            ),
            // Fetch-only tests use sql:main as an inert pipe key. Always resolve it to this
            // test's disposable SQLite file.
            (
                "MRSM_SQL_MAIN".to_string(),
                format!(
                    "sqlite:///{}",
                    self.root.path().join("wiring_main.sqlite").display()
                ),
            ),
            (
                "UV_PYTHON".to_string(),
                python().to_string_lossy().into_owned(),
            ),
            ("MRSM_WORKER_ALLOW_CRASH".to_string(), "1".to_string()),
            ("PYTHONDONTWRITEBYTECODE".to_string(), "1".to_string()),
            // The test plugins are v4's (pandas): a fresh root would hand them Polars frames
            // (`meerschaum:dataframe`).
            ("MRSM_DATAFRAME".to_string(), "pandas".to_string()),
        ];
        env.extend(self.extra_env.iter().cloned());
        env
    }

    /// `python -c <code>` in this environment.
    pub fn python_command(&self, code: &str) -> Command {
        let mut cmd = Command::new(python());
        cmd.arg("-c").arg(code).current_dir(repo_root());
        for (k, v) in self.env() {
            cmd.env(k, v);
        }
        cmd
    }

    /// Run a script with the current SDK.
    pub fn run_python(&self, code: &str) -> String {
        let out = self.python_command(code).output().expect("python runs");
        assert!(
            out.status.success(),
            "python failed:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    /// The worker options for this environment.
    pub fn worker_options(&self) -> WorkerOptions {
        WorkerOptions {
            python: python(),
            env: self.env(),
            current_dir: Some(repo_root()),
            startup_timeout: Duration::from_secs(120),
            quiet: std::env::var("MRSM_WORKER_TEST_VERBOSE").is_err(),
            ..WorkerOptions::default()
        }
    }

    /// A pool of `size` workers.
    pub fn pool(&self, size: usize) -> WorkerPool {
        WorkerPool::new(PoolConfig {
            size,
            worker: self.worker_options(),
            backoff_initial: Duration::from_millis(10),
            backoff_max: Duration::from_millis(100),
            ..PoolConfig::default()
        })
    }

    /// The plugins directories.
    pub fn plugins_dirs(&self) -> Vec<PathBuf> {
        vec![self.plugins.path().to_path_buf()]
    }
}

/// Read back the worker's output through the SDK, including dtypes and registered columns.
pub fn assert_recording(env: &TestEnv, case: &str, connector: &str, instance: &str) {
    let mut recordings: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/worker_results.json")).unwrap();
    // The SDK preserves object columns from custom connectors. The v4 pandas
    // reader inferred a string dtype for this plugin's labels.
    if case == "custom" {
        for result in recordings[case].as_object_mut().unwrap().values_mut() {
            assert_eq!(result["dtypes"]["label"], "str");
            result["dtypes"]["label"] = "object".into();
        }
    }
    let expected = &recordings[case];
    let metrics = expected.as_object().unwrap().keys().collect::<Vec<_>>();
    let mut cmd = env.python_command(
        r#"
import json, sys
import meerschaum as mrsm
from meerschaum.utils.dtypes import json_serialize_value
out = {}
for metric in json.loads(sys.argv[1]):
    pipe = mrsm.Pipe(sys.argv[2], metric, instance=sys.argv[3])
    df = pipe.get_data()
    out[metric] = {
        'columns': sorted(df.columns),
        'dtypes': {c: str(t) for c, t in df.dtypes.items()},
        'records': df.to_dict(orient='records'),
        'parameters_columns': dict(pipe.columns),
    }
print('\n@@JSON@@' + json.dumps(out, default=json_serialize_value))
"#,
    );
    let out = cmd
        .arg(serde_json::to_string(&metrics).unwrap())
        .arg(connector)
        .arg(instance)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let actual: serde_json::Value =
        serde_json::from_str(stdout.rsplit("@@JSON@@").next().unwrap()).unwrap();
    for metric in metrics {
        assert_eq!(actual[metric], expected[metric], "{case}: {metric}");
    }
}
