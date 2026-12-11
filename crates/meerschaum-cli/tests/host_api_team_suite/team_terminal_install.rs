//! Terminal requests end to end (ADR 0015): in an isolated team's web terminal (the `mrsm`
//! shell on the team's tmux server), `install plugins gauge` asks the terminal bridge, which
//! unpacks the granted plugin with a job of the member's; the plugin's `setup()` does not run, and
//! reopening the terminal (no `exit`) starts a fresh shell that has the plugin. There,
//! `register plugins` publishes the member's own plugin from the team's plugins (the server
//! packages it) and is refused another owner's, and `delete plugins` deletes the member's own
//! plugin and is refused another owner's, with the answers of `POST` and `DELETE /plugins/{name}`.
//!
//! The same real `start api` on a throwaway PostgreSQL as `team_execution` (`MRSM_TEST_PG_URI`,
//! Landlock ABI 9, tmux, `MRSM_PYTHON`); the test says why it skips otherwise.

use std::io::Write;
use std::process::Command;
use std::time::{Duration, Instant};

use meerschaum_connector_sql::SqlConnector;
use serde_json::json;

use super::team_execution::{
    Cleanup, Home, Instance, OPERATOR, Term, http, login, send, serve, skip,
};

/// `gauge`: a plugin whose module top-level AND `setup()` would write markers if ever imported
/// unsandboxed on the host.
fn gauge_archive(setup_marker: &std::path::Path, import_marker: &std::path::Path) -> Vec<u8> {
    plugin_archive("gauge", "1.0.0", setup_marker, import_marker)
}

/// A plugin `name` of `version` like `gauge`'s.
fn plugin_archive(
    name: &str,
    version: &str,
    setup_marker: &std::path::Path,
    import_marker: &std::path::Path,
) -> Vec<u8> {
    let source = format!(
        "import os\n\
         __version__ = '{version}'\n\
         if not os.environ.get('MRSM_TEAM_SCOPE'):\n\
             open({:?}, 'w').write('host-imported')\n\
         def setup(**kw):\n\
             open({:?}, 'w').write('ran')\n\
             return True, 'set up'\n",
        import_marker.display().to_string(),
        setup_marker.display().to_string(),
    );
    let mut builder = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_size(source.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(
            &mut header,
            format!("{name}/__init__.py"),
            source.as_bytes(),
        )
        .unwrap();
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&builder.into_inner().unwrap()).unwrap();
    gzip.finish().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_installs_a_granted_plugin_from_their_team_terminal() {
    let pg_uri = match std::env::var("MRSM_TEST_PG_URI") {
        Ok(uri) if !uri.is_empty() => uri,
        _ => return skip("set MRSM_TEST_PG_URI to a throwaway PostgreSQL"),
    };
    if meerschaum_core::team_scope::sandbox::kernel_support().abi() < 9 {
        return skip("needs Landlock ABI 9");
    }
    if !Command::new("tmux")
        .arg("-V")
        .env_remove("TMUX")
        .env_remove("TMUX_PANE")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return skip("no tmux");
    }
    if std::env::var_os("MRSM_PYTHON").is_none() {
        return skip("set MRSM_PYTHON to a Python with this workspace's `meerschaum`");
    }

    let admin_conn = SqlConnector::from_uri("tpr_admin", &pg_uri).await.unwrap();
    let database = format!("tpi_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let created = admin_conn
        .driver()
        .exec(&format!("CREATE DATABASE {database}"))
        .await;
    assert!(created.is_ok(), "{created:?}");
    let admin_uri = pg_uri.clone();
    let pg_uri = format!("{}/{database}", pg_uri.rsplit_once('/').unwrap().0);
    let home = Home::new(&pg_uri);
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

    // The administrator publishes `gauge` on this server; Coders were granted it.
    let marker = home.mark("setup_ran");
    let host_import_marker = home.mark("host_imported");
    let archive = gauge_archive(&marker, &host_import_marker);
    let published = publish(port, &admin, "gauge", &archive);
    assert!(published.contains("true"), "{published}");

    let instance = Instance::open(&home).await;
    let session = instance.session("carol").await;
    let mut term = Term::open(port, &session).await;
    term.ready().await;
    let before = term.out.len();
    let first_request = Instant::now();
    term.line("install plugins gauge").await;
    let answered = term
        .wait_for(
            |out| {
                let out = &out[before.min(out.len())..];
                out.contains("Reopen the terminal") || out.contains("[close")
            },
            Duration::from_secs(180),
        )
        .await;
    let said = term.out[before.min(term.out.len())..].to_string();
    assert!(answered, "{said}\n{}", server.log());
    assert!(said.contains("Installed plugin 'gauge'"), "{said}");
    // The request itself never reaches the browser.
    assert!(!said.contains("7701"), "{said}");
    assert!(
        home.root
            .path()
            .join("team_plugins/gauge/__init__.py")
            .is_file(),
        "{said}"
    );
    assert!(
        !home.plugins.path().join("gauge").exists(),
        "unpacked plugin landed in server's shared plugins dir: {said}"
    );
    assert!(!marker.exists(), "the plugin's setup() ran: {said}");
    assert!(
        !host_import_marker.exists(),
        "the plugin was imported on the host during unpack: {said}"
    );

    // A subsequent unsandboxed host CLI command must NEVER discover or import the unpacked plugin.
    let host_cmd = home
        .command()
        .args(["show", "plugins", "--nopretty"])
        .output()
        .unwrap();
    assert!(
        host_cmd.status.success(),
        "host show plugins failed: {}",
        String::from_utf8_lossy(&host_cmd.stderr)
    );
    assert!(
        !host_import_marker.exists(),
        "subsequent unsandboxed host command imported the unpacked team plugin!"
    );

    // Reopening the terminal (its session is kept, then not reattached) has the plugin.
    drop(term);
    let session = instance.session("carol").await;
    let mut term = Term::open(port, &session).await;
    term.ready().await;
    let before = term.out.len();
    term.line("show plugins").await;
    let listed = term
        .wait_for(
            |out| out[before.min(out.len())..].contains("gauge"),
            Duration::from_secs(120),
        )
        .await;
    assert!(listed, "{}", &term.out[before.min(term.out.len())..]);

    // The member publishes a plugin of theirs over the API (it is recorded for Coders, as
    // version 1.0.0 while its source already says 1.0.1) and installs it in the terminal.
    let carol = login(port, "carol");
    let published = publish(
        port,
        &carol,
        "carols_tool",
        &plugin_archive("carols_tool", "1.0.1", &marker, &host_import_marker),
    );
    assert!(published.contains("true"), "{published}");
    let before = term.out.len();
    term.line("install plugins carols_tool").await;
    let answered = term
        .wait_for(
            |out| out[before.min(out.len())..].contains("Reopen the terminal"),
            Duration::from_secs(180),
        )
        .await;
    assert!(
        answered,
        "{}\n{}",
        &term.out[before.min(term.out.len())..],
        server.log()
    );
    drop(term);
    let session = instance.session("carol").await;
    let mut term = Term::open(port, &session).await;
    term.ready().await;

    // From the reopened terminal: republishing their plugin from the team's plugins works (the
    // server packages it as carol); another owner's plugin is refused with the API's answer.
    for (line, answer) in [
        (
            "register plugins gauge --noask",
            "User 'carol' cannot edit plugin 'gauge'.",
        ),
        (
            "register plugins carols_tool --noask",
            "Published plugin 'carols_tool' to this server.",
        ),
    ] {
        let before = term.out.len();
        term.line(line).await;
        let answered = term
            .wait_for(
                |out| out[before.min(out.len())..].contains(answer),
                Duration::from_secs(120),
            )
            .await;
        let said = term.out[before.min(term.out.len())..].to_string();
        assert!(answered, "{line}: {said}\n{}", server.log());
        assert!(!said.contains("7701"), "{said}");
    }
    // The server read the version from the team's source; another owner's plugin is unchanged.
    for (name, expected) in [("carols_tool", "1.0.1"), ("gauge", "1.0.0")] {
        let path = format!("/plugins/{name}/version");
        let (status, version) = send(port, "GET", &admin, &path, json!(null));
        assert_eq!(status, 200, "{version}");
        assert!(version.contains(expected), "{name}: {version}");
    }
    assert!(!marker.exists(), "a publish ran the plugin's setup()");
    assert!(
        !host_import_marker.exists(),
        "a terminal publish imported the plugin on the host"
    );

    // Then deletes it from the terminal; another owner's plugin stays. Every verb shares the
    // member's limit of five requests a minute: let the first install leave the window.
    let since_first = first_request.elapsed();
    if since_first < Duration::from_secs(61) {
        tokio::time::sleep(Duration::from_secs(61) - since_first).await;
    }
    for (line, answer) in [
        ("delete plugins gauge -y", "cannot delete plugin 'gauge'"),
        (
            "delete plugins carols_tool -y",
            "Deleted plugin 'carols_tool'",
        ),
    ] {
        let before = term.out.len();
        term.line(line).await;
        let answered = term
            .wait_for(
                |out| out[before.min(out.len())..].contains(answer),
                Duration::from_secs(120),
            )
            .await;
        let said = term.out[before.min(term.out.len())..].to_string();
        assert!(answered, "{line}: {said}\n{}", server.log());
        assert!(!said.contains("7701"), "{said}");
    }
    let (status, plugins) = send(port, "GET", &admin, "/plugins", json!(null));
    assert_eq!(status, 200, "{plugins}");
    assert!(plugins.contains("gauge"), "{plugins}");
    assert!(!plugins.contains("carols_tool"), "{plugins}");
}

/// Publish `archive` as plugin `name` with `auth`; the response body.
fn publish(port: u16, auth: &str, name: &str, archive: &[u8]) -> String {
    let mut multipart = format!(
        "--b0und\r\nContent-Disposition: form-data; name=\"archive\"; \
         filename=\"{name}.tar.gz\"\r\nContent-Type: application/gzip\r\n\r\n"
    )
    .into_bytes();
    multipart.extend_from_slice(archive);
    multipart.extend_from_slice(b"\r\n--b0und--\r\n");
    http(
        port,
        "POST",
        &format!("/plugins/{name}?version=1.0.0"),
        &[
            ("Authorization", auth),
            ("Content-Type", "multipart/form-data; boundary=b0und"),
        ],
        &multipart,
    )
    .expect("publish")
    .1
}
