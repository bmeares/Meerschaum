//! The console's plugin actions end to end under the production sandbox mode
//! (`require_sockets`): an isolated member's Install, Reinstall and Uninstall go to the Main API
//! (`POST /execute/plugins/{name}`), which starts them as the member's runs. Install and
//! Reinstall unpack the granted plugin from this server (none of its code runs); Uninstall runs in
//! the team's sandbox. The member's own `install plugins` through `POST /execute` stays team
//! execution and cannot unpack outside the sandbox.
//!
//! The same real `start api` on a throwaway PostgreSQL as `team_execution` (`MRSM_TEST_PG_URI`,
//! Landlock ABI 9, `MRSM_PYTHON`); the test says why it skips otherwise.

use std::io::Write;
use std::time::{Duration, Instant};

use meerschaum_connector_sql::SqlConnector;
use serde_json::{Value, json};

use super::team_execution::{Cleanup, Home, OPERATOR, http, login, send, serve, skip};

/// `gauge`: a plugin whose `setup()` writes a marker if it ever runs.
fn gauge_archive(version: &str, setup_marker: &std::path::Path) -> Vec<u8> {
    let source = format!(
        "__version__ = '{version}'\ndef setup(**kw):\n    open({:?}, 'w').write('ran')\n    \
         return True, 'set up'\n",
        setup_marker.display().to_string(),
    );
    let mut builder = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_size(source.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(&mut header, "gauge/__init__.py", source.as_bytes())
        .unwrap();
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&builder.into_inner().unwrap()).unwrap();
    gzip.finish().unwrap()
}

/// Start the console's plugin `action` as `auth`; the run's job name.
fn start(port: u16, auth: &str, action: &str) -> Result<String, (u16, String)> {
    let (status, body) = send(
        port,
        "POST",
        auth,
        "/execute/plugins/gauge",
        json!({ "action": action }),
    );
    let value: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    match value["job"].as_str() {
        Some(job) if status == 200 => Ok(job.to_string()),
        _ => Err((status, body)),
    }
}

/// Wait for the run `job` to stop; its metadata as `auth` sees it.
fn finished(port: u16, auth: &str, job: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let (status, body) = http(
            port,
            "GET",
            &format!("/jobs/{job}"),
            &[("Authorization", auth)],
            b"",
        )
        .expect("job");
        assert_eq!(status, 200, "{body}");
        let meta: Value = serde_json::from_str(&body).unwrap();
        if meta["status"] == "stopped" {
            return meta;
        }
        assert!(Instant::now() < deadline, "{job} did not finish: {meta}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn logs(port: u16, auth: &str, job: &str) -> String {
    http(
        port,
        "GET",
        &format!("/logs/{job}"),
        &[("Authorization", auth)],
        b"",
    )
    .map(|(_, body)| body)
    .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_members_console_plugin_actions_run_under_require_sockets() {
    let pg_uri = match std::env::var("MRSM_TEST_PG_URI") {
        Ok(uri) if !uri.is_empty() => uri,
        _ => return skip("set MRSM_TEST_PG_URI to a throwaway PostgreSQL"),
    };
    let support = meerschaum_core::team_scope::sandbox::kernel_support();
    if support.abi() < 9 {
        return skip("needs Landlock ABI 9");
    }
    if std::env::var_os("MRSM_PYTHON").is_none() {
        return skip("set MRSM_PYTHON to a Python with this workspace's `meerschaum`");
    }

    let admin_conn = SqlConnector::from_uri("tpr_admin", &pg_uri).await.unwrap();
    let database = format!("tpc_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let created = admin_conn
        .driver()
        .exec(&format!("CREATE DATABASE {database}"))
        .await;
    assert!(created.is_ok(), "{created:?}");
    let admin_uri = pg_uri.clone();
    let pg_uri = format!("{}/{database}", pg_uri.rsplit_once('/').unwrap().0);
    let home = Home::new(&pg_uri).with_sandbox("require_sockets");
    let _cleanup = Cleanup {
        root: home.root.path().to_path_buf(),
        pg_uri: admin_uri,
        database,
    };
    home.register_user("root", true, &[]);
    let mut scopes = OPERATOR.to_vec();
    scopes.push("plugins:read");
    home.register_user("carol", false, &scopes);
    let server = serve(&home);
    let port = server.port;
    let admin = login(port, "root");
    let (status, body) = send(
        port,
        "POST",
        &admin,
        "/teams/Coders/register",
        json!({
            "members": ["carol"],
            "adopt": true,
            "attributes": {
                "isolated": true,
                "plugins_write": true,
                "plugins": ["gauge"],
                "instance": "sql:coders",
            },
        }),
    );
    assert_eq!(status, 200, "{body}");
    let deadline = Instant::now() + Duration::from_secs(30);
    while home.scope_key("Coders").is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(home.scope_key("Coders").is_some(), "{}", server.log());

    // The administrator publishes `gauge`; Coders were granted it.
    let marker = home.mark("setup_ran");
    let publish = |version: &str| {
        let mut multipart = b"--b0und\r\nContent-Disposition: form-data; name=\"archive\"; \
            filename=\"gauge.tar.gz\"\r\nContent-Type: application/gzip\r\n\r\n"
            .to_vec();
        multipart.extend_from_slice(&gauge_archive(version, &marker));
        multipart.extend_from_slice(b"\r\n--b0und--\r\n");
        let published = http(
            port,
            "POST",
            &format!("/plugins/gauge?version={version}"),
            &[
                ("Authorization", &admin),
                ("Content-Type", "multipart/form-data; boundary=b0und"),
            ],
            &multipart,
        )
        .expect("publish");
        assert!(published.1.contains("true"), "{published:?}");
    };
    publish("1.0.0");
    let carol = login(port, "carol");
    let unpacked = home.root.path().join("team_plugins/gauge/__init__.py");

    // Install: the member's run, with no team, unpacks the plugin and runs none of its code.
    let job = start(port, &carol, "install").unwrap_or_else(|e| panic!("{e:?}\n{}", server.log()));
    let meta = finished(port, &carol, &job);
    assert_eq!(
        meta["result"][0],
        json!(true),
        "{meta}\n{}",
        logs(port, &carol, &job)
    );
    let properties = &meta["daemon"]["properties"];
    assert_eq!(properties["owner"], json!("carol"), "{meta}");
    assert!(properties["team"].is_null(), "{meta}");
    assert_eq!(
        properties["mrsm_execution"]["origin"],
        json!("console_plugins")
    );
    assert_eq!(properties["mrsm_execution"]["action"], json!("install"));
    assert!(unpacked.is_file(), "{}", logs(port, &carol, &job));
    assert!(!home.plugins.path().join("gauge").exists());
    assert!(!marker.exists(), "the plugin's setup() ran");
    // Its output is among the member's runs.
    assert!(!logs(port, &carol, &job).is_empty());

    // Reinstall replaces the unpacked files of the same version.
    std::fs::write(&unpacked, "tampered = True\n").unwrap();
    let job = start(port, &carol, "reinstall").unwrap_or_else(|e| panic!("{e:?}"));
    let meta = finished(port, &carol, &job);
    assert_eq!(
        meta["result"][0],
        json!(true),
        "{meta}\n{}",
        logs(port, &carol, &job)
    );
    let source = std::fs::read_to_string(&unpacked).unwrap();
    assert!(source.contains("1.0.0"), "{source}");

    // Update picks up a newer published version.
    publish("1.1.0");
    let job = start(port, &carol, "update").unwrap_or_else(|e| panic!("{e:?}"));
    let meta = finished(port, &carol, &job);
    assert_eq!(
        meta["result"][0],
        json!(true),
        "{meta}\n{}",
        logs(port, &carol, &job)
    );
    let source = std::fs::read_to_string(&unpacked).unwrap();
    assert!(source.contains("1.1.0"), "{source}");
    assert!(!marker.exists(), "the plugin's setup() ran");

    // Uninstall runs as the member's run in their team, never with a launcher error.
    let job =
        start(port, &carol, "uninstall").unwrap_or_else(|e| panic!("{e:?}\n{}", server.log()));
    let meta = finished(port, &carol, &job);
    let output = logs(port, &carol, &job);
    assert_eq!(meta["result"][0], json!(true), "{meta}\n{output}");
    assert_eq!(
        meta["daemon"]["properties"]["team"],
        json!("Coders"),
        "{meta}"
    );
    assert!(!output.contains("sandbox probe"), "{output}");

    // The unpacked copy is shared by the isolated teams granted the plugin (read-only to team
    // code): the team's scope loses it when the console releases the grant.
    let unpacked_at = std::fs::metadata(&unpacked).and_then(|m| m.modified()).ok();

    // `POST /execute` gives the member no way around the server's unpack: their `install plugins`
    // is team execution, in the team's sandbox, where this server's repository does not exist.
    let (status, body) = send(
        port,
        "POST",
        &carol,
        "/execute",
        json!({"sysargs": ["install", "plugins", "gauge", "-r", "api:this_server"]}),
    );
    if status == 200 {
        let value: Value = serde_json::from_str(&body).unwrap();
        let job = value["job"].as_str().unwrap().to_string();
        let meta = finished(port, &carol, &job);
        let properties = &meta["daemon"]["properties"];
        assert_eq!(properties["team"], json!("Coders"), "{meta}");
        assert_eq!(properties["mrsm_team_execution"], json!(true), "{meta}");
        assert_eq!(
            std::fs::metadata(&unpacked).and_then(|m| m.modified()).ok(),
            unpacked_at,
            "{}",
            logs(port, &carol, &job)
        );
        assert!(!marker.exists(), "the plugin's setup() ran");
    }
}
