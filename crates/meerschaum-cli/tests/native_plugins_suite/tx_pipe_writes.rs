//! End-to-end tests for transaction-bound pipe reads and writes (`tx.sync_pipe`,
//! `tx.replace_pipe`, `tx.get_pipe_data`) under `--secure` with two API workers, a non-admin
//! device-scoped token, SQLite (always) and PostgreSQL (when `MRSM_TEST_PG_URI` is set).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

#[allow(unused_imports)]
use crate::compile_single_file;

const SOURCE: &str = r##"//! Device command queue using transaction-bound pipe writes.

/// Poll pending commands for `device`, mark them `sent`, and record an audit entry atomically.
#[api_route(
    POST,
    "/cmdq/poll",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read", "pipes:write"]
)]
fn poll(request: &RouteRequest) -> Result<(u16, Value)> {
    let body: Value = request.json()?;
    let instance = body["instance"].as_str().unwrap_or("sql:local");
    let device = body["device"].as_str().unwrap_or("dev-1");
    let worker = body["worker"].as_str().unwrap_or("w1");
    let limit = body["limit"].as_i64().unwrap_or(1);
    let hold_ms = body["hold_ms"].as_u64().unwrap_or(0);
    let fail_after = body["fail_after_write"].as_bool().unwrap_or(false);
    let audit_id_base = body["audit_id_base"].as_i64().unwrap_or(100);

    let queue = match host::pipe("plugin:cmdq", "queue", None, Some(instance)) {
        Ok(pipe) => pipe,
        Err(err) => return Ok((403, json!({"detail": err.to_string()}))),
    };
    let audit = match host::pipe("plugin:cmdq", "audit", None, Some(instance)) {
        Ok(pipe) => pipe,
        Err(err) => return Ok((403, json!({"detail": err.to_string()}))),
    };

    let result = host::transaction(instance, Some(&format!("cmdq:{device}")), |tx| {
        let pending = tx.get_pipe_data_with(
            &queue,
            &Query::new()
                .params(json!({"device": device, "status": "pending"}))
                .order("asc")
                .limit(limit),
        )?;
        if hold_ms > 0 {
            std::thread::sleep(Duration::from_millis(hold_ms));
        }
        if pending.is_empty() {
            return Ok(Vec::<i64>::new());
        }
        let mut claimed = Vec::new();
        let mut updates = Vec::new();
        let mut audit_rows = Vec::new();
        for (idx, row) in pending.iter().enumerate() {
            let id = row["id"].as_i64().unwrap_or(0);
            claimed.push(id);
            updates.push(json!({
                "id": id,
                "device": device,
                "status": "sent",
                "worker": worker,
                "extra_ignored": "should-not-appear",
            }));
            audit_rows.push(json!({
                "id": audit_id_base + (idx as i64),
                "cmd_id": id,
                "event": format!("sent:{worker}"),
            }));
        }
        let synced = tx.sync_pipe(&queue, updates)?;
        if !synced.success {
            return Err(Error::Message(synced.message));
        }
        let logged = tx.sync_pipe(&audit, audit_rows)?;
        if !logged.success {
            return Err(Error::Message(logged.message));
        }
        // Confirm the uncommitted updates are already visible on this transaction handle.
        let check = tx.get_pipe_data(
            &queue,
            None,
            None,
            Some(&json!({"device": device, "status": "sent", "worker": worker})),
        )?;
        if check.is_empty() {
            return Err(Error::Message("uncommitted update not visible in tx".into()));
        }
        if fail_after {
            return Err(Error::Message("simulated rollback after writes".into()));
        }
        Ok(claimed)
    });

    Ok(match result {
        Ok(claimed) => (200, json!({"claimed": claimed, "worker": worker})),
        Err(err) => (403, json!({"detail": err.to_string()})),
    })
}

/// Replace a device's windowed rows inside a transaction, optionally rolling back on error.
#[api_route(
    POST,
    "/cmdq/replace",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read", "pipes:write"]
)]
fn replace(request: &RouteRequest) -> Result<(u16, Value)> {
    let body: Value = request.json()?;
    let instance = body["instance"].as_str().unwrap_or("sql:local");
    let device = body["device"].as_str().unwrap_or("dev-1");
    let begin = body["begin"].as_str().map(Bound::from);
    let end = body["end"].as_str().map(Bound::from);
    let rows = body["rows"].as_array().cloned().unwrap_or_default();
    let fail_after = body["fail_after_write"].as_bool().unwrap_or(false);

    let pipe = match host::pipe("plugin:cmdq", "windowed", None, Some(instance)) {
        Ok(pipe) => pipe,
        Err(err) => return Ok((403, json!({"detail": err.to_string()}))),
    };
    let res = host::transaction(instance, Some(&format!("windowed:{device}")), |tx| {
        let replaced = tx.replace_pipe(
            &pipe,
            rows,
            begin,
            end,
            Some(&json!({"device": device})),
        )?;
        if !replaced.success {
            return Err(Error::Message(replaced.message));
        }
        if fail_after {
            return Err(Error::Message("simulated replace rollback".into()));
        }
        Ok(replaced.message)
    });
    Ok(match res {
        Ok(message) => (200, json!({"message": message})),
        Err(err) => (403, json!({"detail": err.to_string()})),
    })
}

/// Attempt a raw SQL write inside a transaction (must stay denied under `--secure`).
#[api_route(
    POST,
    "/cmdq/raw-sql",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read", "pipes:write", "sql:read"]
)]
fn raw_sql(request: &RouteRequest) -> Result<(u16, Value)> {
    let body: Value = request.json()?;
    let instance = body["instance"].as_str().unwrap_or("sql:local");
    let res = host::transaction(instance, Some("raw-sql"), |tx| {
        tx.exec_sql_with(
            "UPDATE plugin_cmdq_queue SET status = :status WHERE id = :id",
            &json!({"status": "hacked", "id": 1}),
        )
    });
    Ok(match res {
        Ok(done) => (200, json!({"success": done.success, "message": done.message})),
        Err(err) => (403, json!({"detail": err.to_string()})),
    })
}

/// Attempt a transaction-bound pipe write against an arbitrary target pipe / instance.
#[api_route(
    POST,
    "/cmdq/write-target",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read", "pipes:write"]
)]
fn write_target(request: &RouteRequest) -> Result<(u16, Value)> {
    let body: Value = request.json()?;
    let tx_instance = body["tx_instance"].as_str().unwrap_or("sql:local");
    let pipe_instance = body["pipe_instance"].as_str().unwrap_or(tx_instance);
    let metric = body["metric"].as_str().unwrap_or("queue");
    let rows = body["rows"].as_array().cloned().unwrap_or_default();
    let parameters = body
        .get("parameters")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));

    // Build pipe metadata directly so we can also probe pipes that `host::pipe` would refuse
    // or pass tampered client-side parameters.
    let fabricated = meerschaum_plugin::Request {
        method: "api_route".into(),
        connector_type: String::new(),
        label: String::new(),
        config: Value::Null,
        context: json!({"pipe": {
            "keys": {
                "connector_keys": "plugin:cmdq",
                "metric_key": metric,
                "instance_keys": pipe_instance,
            },
            "parameters": parameters,
            "temporary": false,
        }}),
        kwargs: Value::Null,
    };
    let pipe = fabricated.pipe()?;
    let res = host::transaction(tx_instance, None, |tx| {
        let synced = tx.sync_pipe(&pipe, rows)?;
        if !synced.success {
            return Err(Error::Message(synced.message));
        }
        Ok(synced.message)
    });
    Ok(match res {
        Ok(message) => (200, json!({"message": message})),
        Err(err) => (403, json!({"detail": err.to_string()})),
    })
}

/// Non-replace `params`-filtered write (`tx.sync_pipe_with`).
#[api_route(
    POST,
    "/cmdq/sync-scoped",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read", "pipes:write"]
)]
fn sync_scoped(request: &RouteRequest) -> Result<(u16, Value)> {
    let body: Value = request.json()?;
    let instance = body["instance"].as_str().unwrap_or("sql:local");
    let device = body["device"].as_str().unwrap_or("dev-1");
    let rows = body["rows"].as_array().cloned().unwrap_or_default();
    let pipe = match host::pipe("plugin:cmdq", "windowed", None, Some(instance)) {
        Ok(pipe) => pipe,
        Err(err) => return Ok((403, json!({"detail": err.to_string()}))),
    };
    let res = host::transaction(instance, Some(&format!("scoped:{device}")), |tx| {
        let synced = tx.sync_pipe_with(&pipe, rows, Some(&json!({"device": device})))?;
        if !synced.success {
            return Err(Error::Message(synced.message));
        }
        Ok(synced.message)
    });
    Ok(match res {
        Ok(message) => (200, json!({"message": message})),
        Err(err) => (403, json!({"detail": err.to_string()})),
    })
}

/// Read-only scoped route probing advisory locks and write refusal inside `host::transaction`.
#[api_route(
    POST,
    "/cmdq/readonly-tx",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read"]
)]
fn readonly_tx(request: &RouteRequest) -> Result<(u16, Value)> {
    let body: Value = request.json()?;
    let instance = body["instance"].as_str().unwrap_or("sql:local");
    let lock_key = body["lock_key"].as_str();
    let attempt_write = body["attempt_write"].as_bool().unwrap_or(false);
    let queue = host::pipe("plugin:cmdq", "queue", None, Some(instance))?;
    let res = host::transaction(instance, lock_key, |tx| {
        if attempt_write {
            let synced = tx.sync_pipe(
                &queue,
                vec![json!({"id": 99, "device": "dev-1", "status": "hacked", "worker": "ro"})],
            )?;
            if !synced.success {
                return Err(Error::Message(synced.message));
            }
            return Ok(json!({"wrote": true}));
        }
        let rows = tx.get_pipe_data(&queue, None, None, None)?;
        Ok(json!({"count": rows.len()}))
    });
    Ok(match res {
        Ok(val) => (200, val),
        Err(err) => (403, json!({"detail": err.to_string()})),
    })
}

/// Read rows of a pipe through `pipe.get_data` (for assertions).
#[api_route(
    GET,
    "/cmdq/rows/{metric}",
    scopes = ["cmdq:poll"],
    host_scopes = ["pipes:read"]
)]
fn rows(request: &RouteRequest) -> Result<(u16, Value)> {
    let metric = request.path_param("metric").unwrap_or("queue");
    let instance = request.query_param("instance").unwrap_or("sql:local");
    match host::pipe("plugin:cmdq", metric, None, Some(instance))
        .and_then(|pipe| pipe.get_data_with(&Query::new().order("asc")))
    {
        Ok(rows) => Ok((200, json!({"rows": rows}))),
        Err(err) => Ok((403, json!({"detail": err.to_string()}))),
    }
}
"##;

struct Home {
    root: tempfile::TempDir,
    plugins: tempfile::TempDir,
    extra_env: Vec<(String, String)>,
}

impl Home {
    fn new(extra_env: Vec<(String, String)>) -> Home {
        let home = Home {
            root: tempfile::tempdir().unwrap(),
            plugins: tempfile::tempdir().unwrap(),
            extra_env,
        };
        std::fs::create_dir_all(home.root.path().join("sqlite")).unwrap();
        std::fs::write(home.plugins.path().join("cmdq.rs"), SOURCE).unwrap();
        let builds = home.root.path().join("cache/native_build");
        let found = meerschaum_plugin::discovery::discover_report_in(
            &[home.plugins.path().into()],
            &builds,
        );
        assert!(found.skipped.is_empty(), "{:?}", found.skipped);
        let candidate = &found.candidates[0];
        compile_single_file::compile(candidate);
        std::fs::write(
            builds.join("cmdq/mrsm-source-fingerprint"),
            &candidate.fingerprint,
        )
        .unwrap();
        home
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mrsm-cli"));
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", self.root.path())
            .env("MRSM_ROOT_DIR", self.root.path())
            .env("MRSM_PLUGINS_DIR", self.plugins.path())
            .env(
                "MRSM_SQL_OTHER",
                format!("sqlite:///{}", self.root.path().join("other.db").display()),
            )
            .env("MRSM_NO_UPDATE_CHECK", "1")
            .env("MRSM_NOASK", "1");
        for (k, v) in &self.extra_env {
            command.env(k, v);
        }
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        crate::process::output_with_timeout(self.command().args(args), Duration::from_secs(120))
    }

    fn ok(&self, instance: &str, args: &[&str]) -> String {
        let mut all = args.to_vec();
        all.extend(["-i", instance]);
        let output = self.run(&all);
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "mrsm {}: {text}", all.join(" "));
        text
    }

    fn register_user(&self, instance: &str, username: &str, is_first_admin: bool, scopes: &[&str]) {
        let mut args = vec![
            "register",
            "user",
            username,
            "-i",
            instance,
            "--nopretty",
            "--scopes",
        ];
        args.extend_from_slice(scopes);
        let mut cmd = self
            .command()
            .env_remove("MRSM_NOASK")
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        cmd.stdin
            .take()
            .unwrap()
            .write_all(if is_first_admin {
                b"y\nsynthetic-pass-1\nsynthetic-pass-1\n\n"
            } else {
                b"synthetic-pass-1\nsynthetic-pass-1\n\n"
            })
            .unwrap();
        let out = cmd.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "register user {username}: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

struct Server {
    child: Child,
    port: u16,
    stderr: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-INT", &self.child.id().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_secure_worker(home: &Home, instance: &str, name: &str, config: Value) -> Server {
    let socket = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = socket.local_addr().unwrap().port();
    assert_ne!(port, 8989);
    drop(socket);
    let stderr = home.root.path().join(format!("{name}.err"));
    let mut command = home.command();
    command.env("MRSM_CONFIG", config.to_string());
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let child = command
        .args(["start", "api", "-i", instance, "--host", "127.0.0.1", "-p"])
        .arg(port.to_string())
        .args(["--secure", "--no-dash", "-w", "2"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let mut server = Server {
        child,
        port,
        stderr,
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while http(port, "GET", "/healthcheck/ready", &[], b"").map(|r| r.0) != Some(200) {
        assert!(
            server.child.try_wait().unwrap().is_none(),
            "worker {name} exited: {}",
            std::fs::read_to_string(&server.stderr).unwrap_or_default()
        );
        assert!(Instant::now() < deadline, "worker {name} not ready in time");
        std::thread::sleep(Duration::from_millis(50));
    }
    server
}

fn http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (key, value) in headers {
        head.push_str(&format!("{key}: {value}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    stream.write_all(head.as_bytes()).ok()?;
    stream.write_all(body).ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).ok()?;
    let split = response.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&response[..split]).into_owned();
    let status = head.split(' ').nth(1)?.parse().ok()?;
    let mut body = response[split + 4..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut out = Vec::new();
        let mut data = body.as_slice();
        loop {
            let end = data.windows(2).position(|w| w == b"\r\n")?;
            let size =
                usize::from_str_radix(std::str::from_utf8(&data[..end]).ok()?.trim(), 16).ok()?;
            if size == 0 {
                break;
            }
            out.extend_from_slice(&data[end + 2..end + 2 + size]);
            data = &data[end + 2 + size + 2..];
        }
        body = out;
    }
    Some((status, String::from_utf8_lossy(&body).into_owned()))
}

fn post_json(port: u16, path: &str, auth: &str, body: Value) -> (u16, Value) {
    let bytes = body.to_string().into_bytes();
    let (status, text) = http(
        port,
        "POST",
        path,
        &[
            ("Authorization", auth),
            ("Content-Type", "application/json"),
        ],
        &bytes,
    )
    .expect("server answers");
    let json = serde_json::from_str(&text).unwrap_or_else(|_| json!({"raw": text}));
    (status, json)
}

fn get_json(port: u16, path: &str, auth: &str) -> (u16, Value) {
    let (status, text) =
        http(port, "GET", path, &[("Authorization", auth)], b"").expect("server answers");
    let json = serde_json::from_str(&text).unwrap_or_else(|_| json!({"raw": text}));
    (status, json)
}

fn login(port: u16, username: &str, scope: &str) -> String {
    let form = if scope.is_empty() {
        format!("username={username}&password=synthetic-pass-1")
    } else {
        format!("username={username}&password=synthetic-pass-1&scope={scope}")
    };
    let (status, body) = http(
        port,
        "POST",
        "/login",
        &[("Content-Type", "application/x-www-form-urlencoded")],
        form.as_bytes(),
    )
    .expect("login answers");
    assert_eq!(status, 200, "login {username}: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    format!("Bearer {}", v["access_token"].as_str().unwrap())
}

fn register_device_token(port: u16, owner_auth: &str, label: &str) -> String {
    let (status, body) = post_json(
        port,
        "/tokens/register",
        owner_auth,
        json!({"label": label, "scopes": ["cmdq:poll"]}),
    );
    assert_eq!(status, 200, "register token: {body}");
    format!("Bearer {}", body["api_key"].as_str().unwrap())
}

fn run_two_worker_scenario(home: &Home, instance: &str, config: Value) {
    // Register users: admin first, then alice (team ops), then device_owner (non-admin).
    home.register_user(instance, "root", true, &["*"]);
    home.register_user(instance, "alice", false, &["*"]);
    home.register_user(
        instance,
        "device_owner",
        false,
        &["cmdq:poll", "pipes:read", "pipes:write"],
    );
    home.ok(
        instance,
        &["register", "teams", "ops", "--members", "alice"],
    );

    // Register pipes for the scenario.
    for (metric, params) in [
        (
            "queue",
            r#"{"columns":{"id":"id"},"dtypes":{"id":"int","device":"string","status":"string","worker":"string"},"upsert":true,"static":true}"#,
        ),
        (
            "audit",
            r#"{"columns":{"id":"id"},"dtypes":{"id":"int","cmd_id":"int","event":"string"},"upsert":true}"#,
        ),
        (
            "windowed",
            r#"{"columns":{"datetime":"ts","id":"id"},"dtypes":{"ts":"datetime","id":"int","device":"string","status":"string"}}"#,
        ),
        (
            "secret",
            r#"{"columns":{"id":"id"},"dtypes":{"id":"int","status":"string"},"upsert":true}"#,
        ),
        (
            "team_only",
            r#"{"columns":{"id":"id"},"dtypes":{"id":"int","status":"string"},"upsert":true}"#,
        ),
        ("internals", r#"{"target":"mrsm_users"}"#),
    ] {
        home.ok(
            instance,
            &[
                "register",
                "pipe",
                "-c",
                "plugin:cmdq",
                "-m",
                metric,
                "--params",
                params,
            ],
        );
    }

    // Set ACLs: queue/audit/windowed/internals owned by device_owner (so `internals` reaches
    // `check_pipe_target`); secret private to alice; team_only for ops.
    for metric in ["queue", "audit", "windowed", "internals"] {
        home.ok(
            instance,
            &[
                "edit",
                "pipes",
                "access",
                "-c",
                "plugin:cmdq",
                "-m",
                metric,
                "--owner",
                "device_owner",
                "--visibility",
                "everyone",
                "--edit",
                "owner",
            ],
        );
    }
    home.ok(
        instance,
        &[
            "edit",
            "pipes",
            "access",
            "-c",
            "plugin:cmdq",
            "-m",
            "secret",
            "--owner",
            "alice",
            "--team",
            "ops",
            "--visibility",
            "private",
            "--edit",
            "owner",
        ],
    );
    home.ok(
        instance,
        &[
            "edit",
            "pipes",
            "access",
            "-c",
            "plugin:cmdq",
            "-m",
            "team_only",
            "--owner",
            "alice",
            "--team",
            "ops",
            "--visibility",
            "team",
            "--edit",
            "team",
        ],
    );

    // Also register a pipe on `sql:other` to verify cross-instance mismatch refusal.
    home.ok(
        "sql:other",
        &[
            "register",
            "pipe",
            "-c",
            "plugin:cmdq",
            "-m",
            "other_inst",
            "--params",
            r#"{"columns":{"id":"id"},"dtypes":{"id":"int","status":"string"},"upsert":true}"#,
        ],
    );

    // Start TWO independent `--secure` API worker processes sharing the same database!
    let w1 = spawn_secure_worker(home, instance, "worker1", config.clone());
    let w2 = spawn_secure_worker(home, instance, "worker2", config);

    let owner_auth = login(w1.port, "device_owner", "");
    let device_auth = register_device_token(w1.port, &owner_auth, "dev-1");

    // Seed initial queue rows through the API data route as device_owner (with pipes:write).
    let (status, seeded) = post_json(
        w1.port,
        &format!("/pipes/plugin:cmdq/queue/None/data?instance_keys={instance}"),
        &owner_auth,
        json!([
            {"id": 1, "device": "dev-1", "status": "pending", "worker": ""},
            {"id": 2, "device": "dev-1", "status": "pending", "worker": ""}
        ]),
    );
    assert_eq!(status, 200, "seed queue: {seeded}");

    // 1. Atomic rollback: failure inside transaction closure rolls back BOTH queue and audit writes.
    let (status, rb) = post_json(
        w1.port,
        "/cmdq/poll",
        &device_auth,
        json!({
            "instance": instance,
            "device": "dev-1",
            "worker": "rb-worker",
            "limit": 1,
            "fail_after_write": true,
            "audit_id_base": 500
        }),
    );
    assert_eq!(status, 403, "expected rollback error: {rb}");
    assert!(
        rb["detail"]
            .as_str()
            .unwrap_or("")
            .contains("simulated rollback"),
        "{rb}"
    );
    let (status, q_after_rb) = get_json(
        w2.port,
        &format!("/cmdq/rows/queue?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{q_after_rb}");
    for row in q_after_rb["rows"].as_array().unwrap() {
        assert_eq!(
            row["status"], "pending",
            "rollback must preserve pending: {q_after_rb}"
        );
    }
    let (status, a_after_rb) = get_json(
        w2.port,
        &format!("/cmdq/rows/audit?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{a_after_rb}");
    assert_eq!(
        a_after_rb["rows"].as_array().unwrap().len(),
        0,
        "rollback must discard audit write: {a_after_rb}"
    );

    // 2. Concurrent serialization across TWO API workers under `--secure`:
    //    Worker 1 holds the transaction lock for 450ms while marking cmd 1 sent.
    //    Worker 2 starts 80ms later; it must wait for Worker 1 to commit, see cmd 1 as sent,
    //    and claim cmd 2 instead of double-claiming cmd 1.
    let port1 = w1.port;
    let port2 = w2.port;
    let auth1 = device_auth.clone();
    let auth2 = device_auth.clone();
    let inst1 = instance.to_string();
    let inst2 = instance.to_string();
    let t1 = std::thread::spawn(move || {
        post_json(
            port1,
            "/cmdq/poll",
            &auth1,
            json!({
                "instance": inst1,
                "device": "dev-1",
                "worker": "w1",
                "limit": 1,
                "hold_ms": 450,
                "audit_id_base": 100
            }),
        )
    });
    std::thread::sleep(Duration::from_millis(80));
    let t2 = std::thread::spawn(move || {
        post_json(
            port2,
            "/cmdq/poll",
            &auth2,
            json!({
                "instance": inst2,
                "device": "dev-1",
                "worker": "w2",
                "limit": 1,
                "hold_ms": 0,
                "audit_id_base": 200
            }),
        )
    });
    let (s1, r1) = t1.join().unwrap();
    let (s2, r2) = t2.join().unwrap();
    assert_eq!(s1, 200, "worker 1 poll failed: {r1}");
    assert_eq!(s2, 200, "worker 2 poll failed: {r2}");
    let mut claimed_all: Vec<i64> = Vec::new();
    for v in r1["claimed"].as_array().unwrap() {
        claimed_all.push(v.as_i64().unwrap());
    }
    for v in r2["claimed"].as_array().unwrap() {
        claimed_all.push(v.as_i64().unwrap());
    }
    claimed_all.sort_unstable();
    assert_eq!(
        claimed_all,
        vec![1, 2],
        "workers must claim disjoint commands in order: r1={r1}, r2={r2}"
    );
    // Static column restriction: `extra_ignored` was dropped and never added to `queue`.
    let (status, q_final) = get_json(
        w1.port,
        &format!("/cmdq/rows/queue?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{q_final}");
    let q_rows = q_final["rows"].as_array().unwrap();
    assert_eq!(q_rows.len(), 2, "{q_final}");
    for row in q_rows {
        assert_eq!(row["status"], "sent", "{q_final}");
        assert!(
            row.get("extra_ignored").is_none(),
            "static pipe must ignore extra column: {row}"
        );
    }
    let (status, a_final) = get_json(
        w2.port,
        &format!("/cmdq/rows/audit?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{a_final}");
    assert_eq!(a_final["rows"].as_array().unwrap().len(), 2, "{a_final}");

    // 3. General SQL writes inside the same transaction remain denied under `--secure`.
    let (status, raw_refused) = post_json(
        w1.port,
        "/cmdq/raw-sql",
        &device_auth,
        json!({"instance": instance}),
    );
    assert_eq!(
        status, 403,
        "raw SQL write must be denied under --secure: {raw_refused}"
    );
    let raw_detail = raw_refused["detail"].as_str().unwrap_or("");
    assert!(
        raw_detail.contains("actions:execute") || raw_detail.contains("may not execute SQL"),
        "{raw_refused}"
    );

    // 4. Writes outside caller's permitted pipes, mismatched instances, internal aliases, and
    //    unregistered pipes are all refused.
    for (metric, pipe_inst, expected_substr) in [
        ("secret", instance, ""),
        ("team_only", instance, ""),
        ("other_inst", "sql:other", "does not match"),
        ("internals", instance, ""),
        ("never_registered", instance, "not registered"),
    ] {
        let (status, refused) = post_json(
            w1.port,
            "/cmdq/write-target",
            &device_auth,
            json!({
                "tx_instance": instance,
                "pipe_instance": pipe_inst,
                "metric": metric,
                "rows": [{"id": 99, "status": "nope"}]
            }),
        );
        assert_eq!(
            status, 403,
            "{metric} on {pipe_inst} must be refused: {refused}"
        );
        if !expected_substr.is_empty() {
            assert!(
                refused["detail"]
                    .as_str()
                    .unwrap_or("")
                    .contains(expected_substr),
                "{metric}: {refused}"
            );
        }
    }
    // Even an administrator's token cannot write to an internal table alias inside a transaction.
    let admin_auth = login(w1.port, "root", "");
    let (status, admin_refused) = post_json(
        w1.port,
        "/cmdq/write-target",
        &admin_auth,
        json!({
            "tx_instance": instance,
            "pipe_instance": instance,
            "metric": "internals",
            "rows": [{"id": 99, "status": "nope"}]
        }),
    );
    assert_eq!(
        status, 403,
        "admin internal alias write must be refused: {admin_refused}"
    );
    assert!(
        admin_refused["detail"]
            .as_str()
            .unwrap_or("")
            .contains("internal table"),
        "{admin_refused}"
    );

    // 5. Read-only caller under `--secure` is refused `lock_key` and write operations, while
    //    un-locked read-only transactions still read permitted pipes.
    let (status, ro_lock) = post_json(
        w1.port,
        "/cmdq/readonly-tx",
        &device_auth,
        json!({"instance": instance, "lock_key": "cmdq:dev-1", "attempt_write": false}),
    );
    assert_eq!(
        status, 403,
        "read-only caller must be refused advisory lock_key: {ro_lock}"
    );
    assert!(
        ro_lock["detail"]
            .as_str()
            .unwrap_or("")
            .contains("pipes:write"),
        "{ro_lock}"
    );
    let (status, ro_write) = post_json(
        w1.port,
        "/cmdq/readonly-tx",
        &device_auth,
        json!({"instance": instance, "attempt_write": true}),
    );
    assert_eq!(
        status, 403,
        "read-only caller must be refused tx pipe writes: {ro_write}"
    );
    let (status, ro_read) = post_json(
        w1.port,
        "/cmdq/readonly-tx",
        &device_auth,
        json!({"instance": instance, "attempt_write": false}),
    );
    assert_eq!(status, 200, "read-only tx read should succeed: {ro_read}");
    assert_eq!(ro_read["count"], json!(2), "{ro_read}");

    // 6. Tampered client-side parameters (`static: false`, `target: "hijacked_target"`) on the
    //    Pipe handle cannot bypass the registered pipe's `static: true` or target table.
    let (status, tamper_res) = post_json(
        w1.port,
        "/cmdq/write-target",
        &device_auth,
        json!({
            "tx_instance": instance,
            "pipe_instance": instance,
            "metric": "queue",
            "parameters": {"static": false, "target": "hijacked_target"},
            "rows": [{"id": 1, "device": "dev-1", "status": "sent", "worker": "w1", "tampered_col": "nope"}]
        }),
    );
    assert_eq!(status, 200, "{tamper_res}");
    let (status, q_after_tamper) = get_json(
        w2.port,
        &format!("/cmdq/rows/queue?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{q_after_tamper}");
    for row in q_after_tamper["rows"].as_array().unwrap() {
        assert!(
            row.get("tampered_col").is_none(),
            "tampered static:false must not add columns: {row}"
        );
    }

    // 7. Row-scoped `tx.sync_pipe_with` (non-replace) and `tx.replace_pipe` with `params` +
    //    rollback + lock enforcement.
    let (status, seeded_w) = post_json(
        w1.port,
        &format!("/pipes/plugin:cmdq/windowed/None/data?instance_keys={instance}"),
        &owner_auth,
        json!([
            {"ts": "2025-01-01T00:00:00+00:00", "id": 1, "device": "dev-1", "status": "old"},
            {"ts": "2025-01-01T00:00:00+00:00", "id": 2, "device": "dev-2", "status": "keep"}
        ]),
    );
    assert_eq!(status, 200, "seed windowed: {seeded_w}");

    // Non-replace `tx.sync_pipe_with` filters incoming rows by `params` without deleting dev-2.
    let (status, scoped_ok) = post_json(
        w1.port,
        "/cmdq/sync-scoped",
        &device_auth,
        json!({
            "instance": instance,
            "device": "dev-1",
            "rows": [
                {"ts": "2025-01-01T00:00:00+00:00", "id": 1, "device": "dev-1", "status": "scoped"},
                {"ts": "2025-01-01T00:00:00+00:00", "id": 2, "device": "dev-2", "status": "should-ignore"}
            ]
        }),
    );
    assert_eq!(status, 200, "{scoped_ok}");
    let (status, w_scoped) = get_json(
        w2.port,
        &format!("/cmdq/rows/windowed?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{w_scoped}");
    let scoped_rows = w_scoped["rows"].as_array().unwrap();
    assert_eq!(scoped_rows.len(), 2, "{w_scoped}");
    assert_eq!(scoped_rows[0]["status"], "scoped", "{w_scoped}");
    assert_eq!(scoped_rows[1]["status"], "keep", "{w_scoped}");

    // Rolled-back replace leaves dev-1 untouched.
    let (status, rep_rb) = post_json(
        w1.port,
        "/cmdq/replace",
        &device_auth,
        json!({
            "instance": instance,
            "device": "dev-1",
            "begin": "2025-01-01T00:00:00+00:00",
            "end": "2025-01-02T00:00:00+00:00",
            "rows": [{"ts": "2025-01-01T00:00:00+00:00", "id": 1, "device": "dev-1", "status": "rolled-back"}],
            "fail_after_write": true
        }),
    );
    assert_eq!(status, 403, "{rep_rb}");
    let (status, w_rows) = get_json(
        w2.port,
        &format!("/cmdq/rows/windowed?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{w_rows}");
    let rows_arr = w_rows["rows"].as_array().unwrap();
    assert_eq!(rows_arr.len(), 2, "{w_rows}");
    assert_eq!(rows_arr[0]["status"], "scoped", "{w_rows}");

    // Committed replace with params={"device":"dev-1"} replaces only dev-1, leaving dev-2 intact.
    let (status, rep_ok) = post_json(
        w1.port,
        "/cmdq/replace",
        &device_auth,
        json!({
            "instance": instance,
            "device": "dev-1",
            "begin": "2025-01-01T00:00:00+00:00",
            "end": "2025-01-02T00:00:00+00:00",
            "rows": [{"ts": "2025-01-01T00:00:00+00:00", "id": 1, "device": "dev-1", "status": "replaced"}],
            "fail_after_write": false
        }),
    );
    assert_eq!(status, 200, "{rep_ok}");
    let (status, w_after) = get_json(
        w2.port,
        &format!("/cmdq/rows/windowed?instance={instance}"),
        &device_auth,
    );
    assert_eq!(status, 200, "{w_after}");
    let rows_after = w_after["rows"].as_array().unwrap();
    assert_eq!(rows_after.len(), 2, "{w_after}");
    assert_eq!(rows_after[0]["status"], "replaced", "{w_after}");
    assert_eq!(rows_after[1]["device"], "dev-2", "{w_after}");
    assert_eq!(rows_after[1]["status"], "keep", "{w_after}");

    // Lock enforcement: sync lock blocks tx.sync_pipe; clear lock blocks tx.replace_pipe.
    home.ok(
        instance,
        &[
            "lock",
            "pipes",
            "-c",
            "plugin:cmdq",
            "-m",
            "queue",
            "--locks",
            "sync",
        ],
    );
    home.ok(
        instance,
        &[
            "lock",
            "pipes",
            "-c",
            "plugin:cmdq",
            "-m",
            "windowed",
            "--locks",
            "clear",
        ],
    );
    let (status, locked_sync) = post_json(
        w1.port,
        "/cmdq/write-target",
        &device_auth,
        json!({
            "tx_instance": instance,
            "pipe_instance": instance,
            "metric": "queue",
            "rows": [{"id": 1, "device": "dev-1", "status": "locked", "worker": "w1"}]
        }),
    );
    assert_eq!(
        status, 403,
        "locked pipe sync must be refused: {locked_sync}"
    );
    assert!(
        locked_sync["detail"]
            .as_str()
            .unwrap_or("")
            .contains("locked"),
        "{locked_sync}"
    );
    let (status, locked_replace) = post_json(
        w1.port,
        "/cmdq/replace",
        &device_auth,
        json!({
            "instance": instance,
            "device": "dev-1",
            "begin": "2025-01-01T00:00:00+00:00",
            "end": "2025-01-02T00:00:00+00:00",
            "rows": [{"ts": "2025-01-01T00:00:00+00:00", "id": 1, "device": "dev-1", "status": "nope"}]
        }),
    );
    assert_eq!(
        status, 403,
        "clear-locked pipe replace must be refused: {locked_replace}"
    );
    assert!(
        locked_replace["detail"]
            .as_str()
            .unwrap_or("")
            .contains("locked"),
        "{locked_replace}"
    );
}

#[test]
fn device_queue_tx_pipe_writes_serialize_across_two_secure_api_workers_on_sqlite() {
    let home = Home::new(Vec::new());
    let config = json!({
        "meerschaum": {"instance": "sql:local"},
        "formatting": {"ansi": false, "unicode": false}
    });
    run_two_worker_scenario(&home, "sql:local", config);
}

#[test]
fn device_queue_tx_pipe_writes_serialize_across_two_secure_api_workers_on_postgres() {
    let Ok(uri) = std::env::var("MRSM_TEST_PG_URI") else {
        eprintln!("skipping postgres tx_pipe_writes test: MRSM_TEST_PG_URI is not set");
        return;
    };
    if uri.trim().is_empty() {
        eprintln!("skipping postgres tx_pipe_writes test: MRSM_TEST_PG_URI is empty");
        return;
    }
    let schema = format!("_mrsm_rs_test_txpipe_{}", uuid::Uuid::new_v4().simple());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let conn = meerschaum_connector_sql::SqlConnector::from_uri("pg_setup", &uri)
            .await
            .expect("connect to MRSM_TEST_PG_URI");
        conn.driver()
            .exec(&format!("CREATE SCHEMA \"{schema}\""))
            .await
            .expect("create temporary schema");
    });

    struct DropSchema {
        uri: String,
        schema: String,
    }
    impl Drop for DropSchema {
        fn drop(&mut self) {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                rt.block_on(async {
                    if let Ok(conn) =
                        meerschaum_connector_sql::SqlConnector::from_uri("pg_cleanup", &self.uri)
                            .await
                    {
                        let _ = conn
                            .driver()
                            .exec(&format!(
                                "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
                                self.schema
                            ))
                            .await;
                    }
                });
            }
        }
    }
    let _cleanup = DropSchema {
        uri: uri.clone(),
        schema: schema.clone(),
    };

    let config = json!({
        "meerschaum": {
            "instance": "sql:pg",
            "connectors": {
                "sql": {
                    "pg": {
                        "uri": uri,
                        "schema": schema
                    }
                }
            }
        },
        "formatting": {"ansi": false, "unicode": false}
    });
    let home = Home::new(vec![("MRSM_CONFIG".into(), config.to_string())]);
    run_two_worker_scenario(&home, "sql:pg", config);
}
