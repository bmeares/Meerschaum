//! Unpack installs (ADR 0015): `install plugins <name> -r api:this_server` with
//! `MRSM_PLUGIN_UNPACK=<name>`, as the server's and the console's install job of an isolated
//! team's member runs it. It only downloads and unpacks the archive: no virtual environment, no
//! packages and no `setup()`; a native plugin is refused. `MRSM_PYTHON` points nowhere, so any
//! attempt to run Python would show.

use crate::plugin_lifecycle_support::{Home, Repo, Run, archive, gzip};

const NO_PYTHON: (&str, &str) = ("MRSM_PYTHON", "/nonexistent/mrsm-test-python");

/// A plugin whose `setup()` and requirements would leave traces if they ran.
fn gauge_archive(marker: &std::path::Path) -> Vec<u8> {
    archive(&[(
        "gauge/__init__.py",
        &format!(
            "__version__ = '1.0.0'\nrequired = ['mrsm_syn_pkg']\n\
             def setup(**kw):\n    open({:?}, 'w').write('ran')\n    return True, 'set up'\n",
            marker.to_string_lossy()
        ),
    )])
}

/// `mrsm <args>` as the unpack job runs it: `api:this_server` with the member's bearer and
/// `MRSM_PLUGIN_UNPACK=<unpack>`.
fn unpack(home: &Home, repo: &Repo, unpack: &str, args: &[&str]) -> Run {
    let (key, value) = repo.api_key_connector("this_server");
    home.run_with(
        args,
        &[
            NO_PYTHON,
            (key.as_str(), value.as_str()),
            ("MRSM_PLUGIN_UNPACK", unpack),
        ],
    )
}

#[test]
fn an_unpack_install_places_the_plugin_and_runs_none_of_its_code() {
    let home = Home::new();
    let repo = Repo::start();
    let marker = home.root.join("setup-ran");
    repo.publish("gauge", gauge_archive(&marker));

    let run = unpack(
        &home,
        &repo,
        "gauge",
        &["install", "plugins", "gauge", "-r", "api:this_server"],
    );
    let text = run.flat();
    assert!(run.success, "{text}");
    assert!(
        text.matches("Successfully installed plugin 'gauge' (unpacked only: its requirements")
            .count()
            == 1,
        "{text}"
    );
    assert!(
        home.root.join("team_plugins/gauge/__init__.py").is_file(),
        "{text}"
    );
    assert!(!home.plugins.join("gauge").exists(), "{text}");
    // No `setup()`, no virtual environment, no packages.
    assert!(!marker.exists(), "{text}");
    assert!(!home.root.join("venvs/gauge").exists(), "{text}");
    assert!(!text.contains("Installing required packages"), "{text}");
    assert!(!text.contains("mrsm-test-python"), "{text}");
}

#[test]
fn an_unpack_install_refuses_a_native_plugin() {
    let home = Home::new();
    let repo = Repo::start();
    repo.publish(
        "gauge",
        archive(&[(
            "gauge.rs",
            "//! ```cargo\n//! [package]\n//! version = \"1.0.0\"\n//! ```\nfn main() {}\n",
        )]),
    );
    let run = unpack(
        &home,
        &repo,
        "gauge",
        &["install", "plugins", "gauge", "-r", "api:this_server"],
    );
    let text = run.flat();
    assert!(!run.success, "{text}");
    assert!(
        text.contains("Plugin 'gauge' is a native plugin, which needs a build"),
        "{text}"
    );
    assert!(!home.plugins.join("gauge.rs").exists(), "{text}");
}

#[test]
fn an_unpack_install_installs_only_the_plugin_it_names_from_this_server() {
    let home = Home::new();
    let repo = Repo::start();
    let marker = home.root.join("setup-ran");
    repo.publish("gauge", gauge_archive(&marker));
    repo.publish("other", gauge_archive(&marker));
    let (key, value) = repo.api_key_connector("elsewhere");
    for (args, extra) in [
        (
            &["install", "plugins", "other", "-r", "api:this_server"][..],
            None,
        ),
        (
            &[
                "install",
                "plugins",
                "gauge",
                "other",
                "-r",
                "api:this_server",
            ][..],
            None,
        ),
        (
            &["install", "plugins", "gauge", "-r", "api:elsewhere"][..],
            Some((key.as_str(), value.as_str())),
        ),
    ] {
        let mut env = vec![NO_PYTHON, ("MRSM_PLUGIN_UNPACK", "gauge")];
        let this_server = repo.api_key_connector("this_server");
        env.push((this_server.0.as_str(), this_server.1.as_str()));
        env.extend(extra);
        let run = home.run_with(args, &env);
        let text = run.flat();
        assert!(!run.success, "{args:?}: {text}");
        assert!(
            text.contains("This install may only unpack plugin 'gauge' from 'api:this_server'."),
            "{args:?}: {text}"
        );
        assert!(!home.plugins.join("gauge").exists());
        assert!(!home.plugins.join("other").exists());
        assert!(!home.root.join("team_plugins/gauge").exists());
    }
    // Blank or whitespace `MRSM_PLUGIN_UNPACK` must fail closed, never fall back to a full install.
    for blank in ["", "   "] {
        let run = unpack(
            &home,
            &repo,
            blank,
            &["install", "plugins", "gauge", "-r", "api:this_server"],
        );
        let text = run.flat();
        assert!(!run.success, "blank={blank:?}: {text}");
        assert!(
            text.contains("This install may only unpack plugin"),
            "blank={blank:?}: {text}"
        );
    }
    assert!(repo.requests().is_empty(), "{:?}", repo.requests());
    assert!(!home.plugins.join("gauge").exists());
    assert!(!home.plugins.join("other").exists());
    assert!(!home.root.join("team_plugins/gauge").exists());
}

#[test]
fn an_unpack_install_refuses_unsafe_archives() {
    let home = Home::new();
    let repo = Repo::start();

    // An absolute path.
    let mut header = tar::Header::new_gnu();
    let path = b"/tmp/gauge-abs.py";
    header.as_old_mut().name[..path.len()].copy_from_slice(path);
    header.set_size(1);
    header.set_mode(0o644);
    header.set_cksum();
    let mut builder = tar::Builder::new(Vec::new());
    builder.append(&header, &b"x"[..]).unwrap();
    repo.publish("gauge", gzip(&builder.into_inner().unwrap()));
    let run = unpack(
        &home,
        &repo,
        "gauge",
        &["install", "plugins", "gauge", "-r", "api:this_server"],
    );
    let text = run.flat();
    assert!(!run.success, "{text}");
    assert!(text.contains("Failed to extract plugin 'gauge'."), "{text}");

    // A symbolic link.
    let mut builder = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Symlink);
    header.set_size(0);
    header.set_mode(0o777);
    builder
        .append_link(&mut header, "gauge/__init__.py", "/etc/passwd")
        .unwrap();
    repo.publish("gauge", gzip(&builder.into_inner().unwrap()));
    let run = unpack(
        &home,
        &repo,
        "gauge",
        &["install", "plugins", "gauge", "-r", "api:this_server"],
    );
    let text = run.flat();
    assert!(!run.success, "{text}");
    assert!(
        text.contains("Links are not allowed in plugin archives"),
        "{text}"
    );

    // Too many members.
    let names: Vec<String> = (0..10_001).map(|i| format!("gauge/f{i}.txt")).collect();
    let entries: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "")).collect();
    repo.publish("gauge", archive(&entries));
    let run = unpack(
        &home,
        &repo,
        "gauge",
        &["install", "plugins", "gauge", "-r", "api:this_server"],
    );
    let text = run.flat();
    assert!(!run.success, "{text}");
    assert!(
        text.contains("Plugin archives may hold at most 10000 members"),
        "{text}"
    );
    assert!(!home.plugins.join("gauge").exists(), "{text}");
}
