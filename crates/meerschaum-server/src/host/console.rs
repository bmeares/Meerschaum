//! Probe the Python interpreter for Dash console dependencies under a deadline.

use std::path::Path;

/// The Python modules the Dash console needs (the `dash` extra): [`probe_console`] looks for
/// each of them in the interpreter's `sys.path` and in the `mrsm` virtual environment.
pub const CONSOLE_MODULES: &[&str] = &[
    "meerschaum",
    "dash",
    "dash_bootstrap_components",
    "dash_ace",
    "dash_extensions",
    "a2wsgi",
    "fastapi",
    "uvicorn",
    "multipart",
    "jwt",
    "websockets",
    "pandas",
    "pyarrow",
];

/// What [`probe_console`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsoleProbe {
    /// Whether every module of [`CONSOLE_MODULES`] is importable.
    pub available: bool,
    /// The modules that are not (or the reason the probe could not run, as one entry).
    pub missing: Vec<String>,
}

impl ConsoleProbe {
    /// The one-sentence warning for an unavailable console.
    pub fn warning(&self) -> String {
        format!(
            "The web console is not available ({}): it comes with the Python package; install it with `pip install \"meerschaum[dash]\"`. `/dash` shows a pointer page.",
            self.missing.join(", ")
        )
    }
}

const PROBE_SCRIPT: &str = r#"
import importlib.util, json, os, sys
root, mods = sys.argv[1], sys.argv[2].split(',')
venvs = os.environ.get('MRSM_VENVS_DIR') or os.path.join(root, 'venvs')
base = os.path.join(venvs, 'mrsm')
if os.name == 'nt':
    packages = os.path.join(base, 'Lib', 'site-packages')
else:
    packages = os.path.join(base, 'lib', 'python%d.%d' % sys.version_info[:2], 'site-packages')
if os.path.isdir(packages):
    sys.path.append(packages)
missing = []
for module in mods:
    try:
        found = importlib.util.find_spec(module) is not None
    except Exception:
        found = False
    if not found:
        missing.append(module)
print(json.dumps(missing))
"#;

/// How long [`probe_console`] waits for the interpreter before it gives up on the console.
pub const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Ask `python` whether the Dash console's modules ([`CONSOLE_MODULES`]) are importable, without
/// importing them (about 30 ms): they may be in the interpreter's site-packages or in
/// `<root>/venvs/mrsm`. A probe that cannot run (no interpreter) or does not answer within
/// [`PROBE_TIMEOUT`] (a `sitecustomize` that blocks, a stalled network home) answers "not
/// available": the server binds anyway and `/dash` is the pointer page.
pub fn probe_console(python: &Path, root: &Path, env: &[(String, String)]) -> ConsoleProbe {
    probe_console_within(python, root, env, PROBE_TIMEOUT)
}

/// [`probe_console`] with an explicit deadline.
pub fn probe_console_within(
    python: &Path,
    root: &Path,
    env: &[(String, String)],
    timeout: std::time::Duration,
) -> ConsoleProbe {
    use std::io::Read;
    let unavailable = |why: String| ConsoleProbe {
        available: false,
        missing: vec![why],
    };
    let spawned = meerschaum_core::child_env::scrubbed(std::process::Command::new(python))
        .args([
            meerschaum_core::self_exe::PYTHON_SAFE_PATH_FLAG,
            "-c",
            PROBE_SCRIPT,
        ])
        .arg(root)
        .arg(CONSOLE_MODULES.join(","))
        .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(e) => {
            return unavailable(format!("no Python interpreter ({}: {e})", python.display()));
        }
    };
    let mut stdout = child.stdout.take();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        if let Some(out) = stdout.as_mut() {
            let _ = out.read_to_string(&mut text);
        }
        text
    });
    let deadline = std::time::Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                // The reader ends with the pipe; a grandchild holding it open must not hold us.
                drop(reader);
                return unavailable(format!(
                    "the interpreter did not answer within {} seconds ({})",
                    timeout.as_secs_f64().max(0.001),
                    python.display()
                ));
            }
            Ok(None) => std::thread::sleep(std::time::Duration::from_millis(5)),
            Err(e) => return unavailable(format!("the interpreter could not be waited for: {e}")),
        }
    };
    let text = reader.join().unwrap_or_default();
    if !status.success() {
        return unavailable(format!("the interpreter exited with {status}"));
    }
    match serde_json::from_slice::<Vec<String>>(text.trim().as_bytes()) {
        Ok(missing) => ConsoleProbe {
            available: missing.is_empty(),
            missing,
        },
        Err(e) => unavailable(format!("the interpreter's answer was unreadable: {e}")),
    }
}
