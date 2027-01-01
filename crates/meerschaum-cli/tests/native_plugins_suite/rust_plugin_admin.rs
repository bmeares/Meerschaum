//! Rust sources use the same administration actions and repository protocol as Python.
#[allow(unused_imports)]
use crate::compile_single_file;
#[allow(unused_imports)]
use crate::plugin_lifecycle_support;
use crate::plugin_lifecycle_support::{Home, Repo, archive, install_native_demo};
use std::io::Read;

const NO_PYTHON: (&str, &str) = ("MRSM_PYTHON", "/nonexistent/mrsm-test-python");

fn prepare(home: &Home) {
    let builds = home.root.join("cache/native_build");
    let found = meerschaum_plugin::discovery::discover_report_in(
        std::slice::from_ref(&home.plugins),
        &builds,
    );
    assert!(found.skipped.is_empty(), "{:?}", found.skipped);
    for candidate in found.candidates {
        if candidate.build.is_none() {
            continue;
        }
        compile_single_file::compile(&candidate);
        std::fs::write(
            builds.join(&candidate.name).join("mrsm-source-fingerprint"),
            &candidate.fingerprint,
        )
        .unwrap();
    }
}

fn uploaded_entries(repo: &Repo, name: &str) -> Vec<(String, String)> {
    let upload = repo.upload(name).expect("uploaded archive");
    let start = upload.windows(2).position(|w| w == [0x1f, 0x8b]).unwrap();
    let decoder = flate2::read::GzDecoder::new(&upload[start..]);
    let mut archive = tar::Archive::new(decoder);
    archive
        .entries()
        .unwrap()
        .map(|entry| {
            let mut entry = entry.unwrap();
            let path = entry.path().unwrap().to_string_lossy().into_owned();
            let mut source = String::new();
            entry.read_to_string(&mut source).unwrap();
            (path, source)
        })
        .collect()
}

#[test]
fn bootstrap_rust_generates_runnable_fetch_action_and_connector() {
    let home = Home::new();
    // Retry an invalid language, choose Rust and a single file, then select features.
    let run = home.run_input(
        &["bootstrap", "plugins", "readings"],
        "unknown\n2\n\nfetch,connector,action\nsay hello\n\n",
        &[("EDITOR", "true"), NO_PYTHON],
    );
    assert!(run.success, "{}", run.text());
    assert!(
        run.text().contains("Which language would you like to use"),
        "{}",
        run.text()
    );
    assert!(
        run.text().contains("Please pick a valid choice."),
        "{}",
        run.text()
    );
    let source = std::fs::read_to_string(home.plugins.join("readings.rs")).unwrap();
    assert!(
        source.contains("#[make_action]\nfn say_hello(action: Vec<String>)"),
        "{source}"
    );
    assert!(
        source.contains("#[make_connector(name = \"readings\")]"),
        "{source}"
    );
    assert!(!home.plugins.join("readings.py").exists());
    prepare(&home);
    let run = home.run_with(&["say", "hello", "Alice"], &[NO_PYTHON]);
    assert!(
        run.success && run.text().contains("Hello, Alice!"),
        "{}",
        run.text()
    );
    let run = home.run_with(
        &[
            "register",
            "pipes",
            "-c",
            "readings:office",
            "-m",
            "readings",
            "-i",
            "sql:local",
            "--noask",
        ],
        &[NO_PYTHON],
    );
    assert!(run.success, "{}", run.text());
}

#[test]
#[cfg(unix)]
fn edit_rust_selects_native_source_over_shadowed_python() {
    let home = Home::new();
    home.write_plugin("same.rs", "#[make_action]\nfn greet() {}\n");
    home.write_plugin(
        "same.py",
        "raise RuntimeError('shadowed Python must not load')\n",
    );
    prepare(&home);
    let receipt = home.root.join("edited.rs");
    let receipt_path = receipt.to_string_lossy();
    // The editor copies its source argument into an owned receipt, without changing it.
    let editor = r#"sh -c 'cp "$1" "$MRSM_TEST_EDITOR_RECEIPT"' --"#;
    let run = home.run_input(
        &["edit", "plugins", "same"],
        "\n",
        &[
            ("EDITOR", editor),
            ("MRSM_TEST_EDITOR_RECEIPT", receipt_path.as_ref()),
            NO_PYTHON,
        ],
    );
    assert!(run.success, "{}", run.text());
    assert_eq!(
        std::fs::read(&receipt).unwrap(),
        std::fs::read(home.plugins.join("same.rs")).unwrap()
    );
    assert!(!home.root.join("same.py").exists());

    install_native_demo(&home.plugins);
    let run = home.run_input(
        &["edit", "plugins", "native_demo"],
        "\n",
        &[("EDITOR", editor), NO_PYTHON],
    );
    assert!(
        !run.success && run.text().contains("no editable Rust source"),
        "{}",
        run.text()
    );
    home.write_plugin("native_demo/Cargo.toml", "[package]\nname = 'native_demo'\nversion = '0.1.0'\n[lib]\ncrate-type = ['cdylib']\npath = 'custom.rs'\n");
    home.write_plugin(
        "native_demo/custom.rs",
        "//! An editable packaged plugin.\n",
    );
    install_native_demo(&home.plugins);
    let run = home.run_input(
        &["edit", "plugins", "native_demo"],
        "\n",
        &[
            ("EDITOR", editor),
            ("MRSM_TEST_EDITOR_RECEIPT", receipt_path.as_ref()),
            NO_PYTHON,
        ],
    );
    assert!(run.success, "{}", run.text());
    assert_eq!(
        std::fs::read_to_string(&receipt).unwrap(),
        "//! An editable packaged plugin.\n"
    );
}

#[test]
fn register_rust_uploads_sources_and_keeps_dependency_metadata() {
    let home = Home::new();
    let repo = Repo::start();
    let source = "//! A Rust source plugin.\n//!\n//! ```cargo\n//! [dependencies]\n//! serde_json = \"1\"\n//! ```\n#[make_action]\nfn greet() {}\n";
    home.write_plugin("same.rs", source);
    home.write_plugin("same.py", "__version__ = '99.0.0'\n");
    prepare(&home);
    let (key, value) = repo.connector("loop");
    let env = [(key.as_str(), value.as_str()), NO_PYTHON];
    let run = home.run_with(&["register", "plugins", "same", "-r", "api:loop"], &env);
    assert!(run.success, "{}", run.text());
    assert_eq!(
        uploaded_entries(&repo, "same"),
        vec![("same.rs".into(), source.into())]
    );
    let upload = repo.upload("same").unwrap();
    let body = String::from_utf8_lossy(&upload);
    assert!(body.contains("A+Rust+source+plugin."), "{body}");
    assert!(!body.contains("99.0.0"));

    // A shipped native library plus editable Cargo sources also remains a native archive.
    install_native_demo(&home.plugins);
    home.write_plugin("native_demo/Cargo.toml", "[package]\nname = 'native_demo'\nversion = '0.1.0'\n[lib]\ncrate-type = ['cdylib']\npath = 'custom.rs'\n");
    home.write_plugin("native_demo/custom.rs", "//! A packaged plugin.\n");
    home.write_plugin("native_demo/Cargo.lock", "# lockfile\n");
    home.write_plugin("native_demo/.cargo/config.toml", "[net]\noffline = true\n");
    home.write_plugin("native_demo/target/large-file", "excluded");
    home.write_plugin("native_demo/.git/config", "excluded");
    home.write_plugin("native_demo/.gitignore", "scratch.txt\n");
    home.write_plugin("native_demo/scratch.txt", "excluded");
    home.write_plugin("native_demo/.env", "excluded");
    home.write_plugin("native_demo/assets/message.txt", "included");
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        home.plugins.join("same.rs"),
        home.plugins.join("native_demo/link.rs"),
    )
    .unwrap();
    // The shipped library is newer than the sources, so no build is needed.
    install_native_demo(&home.plugins);
    let run = home.run_with(
        &["register", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(run.success, "{}", run.text());
    // The canonical release must exclude the shipped binary.
    let upload = repo.upload("native_demo").unwrap();
    let start = upload.windows(2).position(|w| w == [0x1f, 0x8b]).unwrap();
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(&upload[start..]));
    let paths: Vec<_> = archive
        .entries()
        .unwrap()
        .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
        .collect();
    for required in [
        "plugin.toml",
        "Cargo.toml",
        "Cargo.lock",
        "custom.rs",
        ".cargo/config.toml",
        "assets/message.txt",
    ] {
        assert!(
            paths.contains(&format!("native_demo/{required}")),
            "{paths:?}"
        );
    }
    assert!(
        !paths.iter().any(|p| p.contains("/target/")
            || p.contains("/.git/")
            || p.ends_with("/scratch.txt")
            || p.ends_with("/.env")
            || p.ends_with("/link.rs")),
        "{paths:?}"
    );

    let gzip = &upload[start..];
    let mut decoder = flate2::bufread::GzDecoder::new(gzip);
    decoder.read_to_end(&mut Vec::new()).unwrap();
    let compressed_len = gzip.len() - decoder.get_ref().len();
    assert!(!paths.iter().any(|p| {
        p.ends_with(&meerschaum_plugin::discovery::library_name("native_demo"))
            || p.contains(".mrsm-shipped")
    }));
    let binary = Home::new();
    install_native_demo(&binary.plugins);
    let target = meerschaum_cli::native::plugin_admin::plugin_archive(
        std::slice::from_ref(&binary.plugins),
        "native_demo",
        false,
    )
    .unwrap();
    let canonical = &gzip[..compressed_len];
    repo.publish("native_demo", canonical.to_vec());
    repo.target(
        "native_demo",
        target,
        meerschaum_core::sha256::digest(canonical),
    );
    let env = [
        (key.as_str(), value.as_str()),
        NO_PYTHON,
        ("CARGO", "/missing/cargo"),
    ];
    let receiver = Home::new();
    let run = receiver.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(run.success, "{}", run.text());
    assert_eq!(
        std::fs::read_to_string(receiver.plugins.join("native_demo/custom.rs")).unwrap(),
        "//! A packaged plugin.\n"
    );
    assert!(
        receiver
            .plugins
            .join("native_demo/.cargo/config.toml")
            .exists()
    );
    let run = receiver.run_with(&["show", "plugins"], &[NO_PYTHON]);
    assert!(
        run.success && run.text().contains("native_demo"),
        "{}",
        run.text()
    );
}

#[test]
fn rust_version_and_required_drive_install_plugins_and_install_required() {
    let home = Home::new();
    let repo = Repo::start();
    let parent = "const VERSION: &str = \"1.2.0\";\nconst REQUIRED: &[&str] = &[\"plugin:child@api:loop\"];\n#[make_action]\nfn go() {}\n";
    let child = "const VERSION: &str = \"0.1.0\";\n#[make_action]\nfn kid() {}\n";
    home.write_plugin("parent.rs", parent);
    home.write_plugin("child.rs", child);
    prepare(&home);
    let (key, value) = repo.connector("loop");
    let env = [(key.as_str(), value.as_str()), NO_PYTHON];

    // PARITY: `VERSION` is `__version__`: the same version is up to date, an older one refused.
    repo.publish("parent", archive(&[("parent.rs", parent)]));
    let run = home.run_with(&["install", "plugins", "parent", "-r", "api:loop"], &env);
    assert!(run.success, "{}", run.text());
    assert!(
        run.flat()
            .contains("Plugin 'parent' is up-to-date (version 1.2.0)."),
        "{}",
        run.text()
    );
    let older = parent.replace("1.2.0", "1.1.0");
    repo.publish("parent", archive(&[("parent.rs", &older)]));
    let run = home.run_with(&["install", "plugins", "parent", "-r", "api:loop"], &env);
    assert!(
        run.flat().contains(
            "Your installed version of plugin 'parent' (1.2.0) is higher than attempted version 1.1.0."
        ),
        "{}",
        run.text()
    );
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("parent.rs")).unwrap(),
        parent
    );

    // `REQUIRED` is `required`: `install required` installs the plugins it names.
    repo.publish("child", archive(&[("child.rs", child)]));
    let run = home.run_with(&["install", "required", "parent", "-r", "api:loop"], &env);
    assert!(run.success, "{}", run.text());
    // The required plugin was fetched from the repository named in the requirement; its
    // installed `VERSION` matches, so it is kept (a successful required install prints nothing).
    assert_eq!(repo.count("/plugins/child"), 1, "{:?}", repo.requests());
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("child.rs")).unwrap(),
        child
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_artifact_installs_from_a_real_repository_without_cargo() {
    use meerschaum_connector_api::plugin_artifacts::HOST_TARGET;
    use meerschaum_server::{AppState, ServerConfig};
    use serde_json::json;
    use std::sync::Arc;

    let builder = Home::new();
    let source = "const VERSION: &str = \"1.0.0\";\n#[make_action]\nfn greet() -> (bool, String) { (true, \"from the prebuilt plugin\".into()) }\n";
    let release = builder.root.join("hello-source.tar.gz");
    let canonical = archive(&[("hello.rs", source)]);
    std::fs::write(&release, &canonical).unwrap();

    let host = Home::new();
    let instance = Arc::new(
        meerschaum_connector_sql::SqlConnector::from_uri(
            "local",
            &format!("sqlite:///{}", host.root.join("registry.db").display()),
        )
        .await
        .unwrap(),
    );
    let mut user = meerschaum_core::users::User::new("publisher", Some("synthetic-password"));
    user.user_type = Some("admin".into());
    assert!(instance.register_user(&mut user).await.success);
    let mut config = ServerConfig::for_root("sql:local", &host.root);
    config.registration_plugins = true;
    let state = AppState::builder(config, instance)
        .secret(vec![42; 48])
        .build()
        .unwrap();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let serving = tokio::spawn(async move {
        axum::serve(listener, meerschaum_server::app(state))
            .await
            .unwrap()
    });
    let repository = json!({"protocol":"http", "host":"127.0.0.1", "port":port, "username":"publisher", "password":"synthetic-password"}).to_string();
    let env = [
        ("MRSM_API_LOOP", repository.as_str()),
        ("CARGO", "/nonexistent/mrsm-test-cargo"),
        NO_PYTHON,
    ];
    let publisher = Home::new();
    let publish = |params: serde_json::Value| {
        let options = params.to_string();
        let run = publisher.run_with(
            &[
                "register", "plugins", "hello", "-r", "api:loop", "--params", &options,
            ],
            &env,
        );
        assert!(run.success, "{}", run.text());
    };
    publish(json!({"archive":release,"version":"1.0.0"}));
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap();
    let cargo_home = std::env::var("CARGO_HOME").unwrap_or_else(|_| format!("{home}/.cargo"));
    let rustup_home = std::env::var("RUSTUP_HOME").unwrap_or_else(|_| format!("{home}/.rustup"));
    let from_source = builder.run_with(
        &["install", "plugins", "hello", "-r", "api:loop"],
        &[
            ("MRSM_API_LOOP", &repository),
            ("CARGO_HOME", &cargo_home),
            ("RUSTUP_HOME", &rustup_home),
            ("CARGO_NET_OFFLINE", "true"),
            NO_PYTHON,
        ],
    );
    assert!(from_source.success, "{}", from_source.text());
    assert_eq!(
        std::fs::read_to_string(builder.plugins.join("hello.rs")).unwrap(),
        source
    );

    // The built library is the artifact a publisher would ship from this target.
    let package = builder.plugins.join("hello");
    std::fs::create_dir(&package).unwrap();
    let library_name = meerschaum_plugin::discovery::library_name("hello");
    std::fs::copy(
        meerschaum_plugin::source::built_library(
            &builder.root.join("cache/native_build/hello"),
            "hello",
        ),
        package.join(library_name),
    )
    .unwrap();
    builder.write_plugin("hello/plugin.toml", "name='hello'\nversion='1.0.0'\n");
    std::fs::remove_file(builder.plugins.join("hello.rs")).unwrap();
    let native = meerschaum_cli::native::plugin_admin::plugin_archive(
        std::slice::from_ref(&builder.plugins),
        "hello",
        false,
    )
    .unwrap();
    let artifact = builder.root.join("hello-binary.tar.gz");
    std::fs::write(&artifact, native).unwrap();

    // With only canonical source and no compiler, installation exercises ordinary source rollback.
    let receiver = Home::new();
    let install = || receiver.run_with(&["install", "plugins", "hello", "-r", "api:loop"], &env);
    let before = install();
    assert!(
        before.text().contains("no `cargo` was found")
            && !receiver.plugins.join("hello.rs").exists(),
        "{}",
        before.text()
    );
    publish(
        json!({"archive":artifact,"version":"1.0.0","target":HOST_TARGET,"source_sha256":meerschaum_core::sha256::digest(&canonical)}),
    );
    let installed = install();
    assert!(installed.success, "{}", installed.text());
    assert!(receiver.plugins.join("hello/plugin.toml").is_file());
    assert_eq!(
        std::fs::read_to_string(receiver.plugins.join("hello/hello.rs")).unwrap(),
        source
    );
    #[cfg(unix)]
    {
        let receipt = receiver.root.join("edited.rs");
        let edit = receiver.run_input(
            &["edit", "plugins", "hello"],
            "\n",
            &[
                (
                    "EDITOR",
                    r#"sh -c 'cp "$1" "$MRSM_TEST_EDITOR_RECEIPT"' --"#,
                ),
                ("MRSM_TEST_EDITOR_RECEIPT", receipt.to_str().unwrap()),
                ("CARGO", "/missing/cargo"),
                NO_PYTHON,
            ],
        );
        assert!(edit.success, "{}", edit.text());
        assert_eq!(std::fs::read_to_string(receipt).unwrap(), source);
    }
    let archived = meerschaum_cli::native::plugin_admin::plugin_archive(
        std::slice::from_ref(&receiver.plugins),
        "hello",
        false,
    )
    .unwrap();
    let mut unpacked = tar::Archive::new(flate2::read::GzDecoder::new(&archived[..]));
    let files: Vec<_> = unpacked
        .entries()
        .unwrap()
        .map(|e| e.unwrap().path().unwrap().into_owned())
        .collect();
    assert_eq!(files, [std::path::PathBuf::from("hello.rs")]);
    let ran = receiver.run_with(&["greet"], &env);
    assert!(
        ran.success && ran.text().contains("from the prebuilt plugin"),
        "{}",
        ran.text()
    );
    let removed = receiver.run_with(&["uninstall", "plugins", "hello", "--yes"], &env);
    assert!(
        removed.success && !receiver.plugins.join("hello").exists(),
        "{}",
        removed.text()
    );
    serving.abort();
}

#[test]
fn missing_or_mismatched_source_keeps_the_binary_without_cargo() {
    let publisher = Home::new();
    install_native_demo(&publisher.plugins);
    let target = meerschaum_cli::native::plugin_admin::plugin_archive(
        std::slice::from_ref(&publisher.plugins),
        "native_demo",
        false,
    )
    .unwrap();
    for mismatch in [false, true] {
        let home = Home::new();
        let repo = Repo::start();
        if mismatch {
            repo.publish("native_demo", archive(&[("native_demo.rs", "bad")]));
            repo.target("native_demo", target.clone(), "0".repeat(64));
        } else {
            repo.publish("native_demo", target.clone());
        }
        let (key, value) = repo.connector("loop");
        let run = home.run_with(
            &["install", "plugins", "native_demo", "-r", "api:loop"],
            &[(&key, &value), NO_PYTHON, ("CARGO", "/missing/cargo")],
        );
        assert!(
            run.success && run.text().contains("without source"),
            "{}",
            run.text()
        );
        assert_eq!(
            repo.count("/plugins/native_demo"),
            if mismatch { 4 } else { 1 }
        );
        assert!(!home.plugins.join("native_demo/native_demo.rs").exists());
        assert!(
            home.plugins
                .join("native_demo")
                .join(meerschaum_plugin::discovery::library_name("native_demo"))
                .is_file()
        );
    }
}

#[cfg(unix)]
#[test]
fn verify_rejects_failed_source_even_with_a_shipped_library() {
    use std::os::unix::fs::PermissionsExt;
    let home = Home::new();
    install_native_demo(&home.plugins);
    home.write_plugin(
        "native_demo/Cargo.toml",
        "[package]\nname='native_demo'\n[lib]\ncrate-type=['cdylib']\n",
    );
    let dir = home.plugins.join("native_demo");
    meerschaum_plugin::source::record_shipped_source(&dir).unwrap();
    home.write_plugin("native_demo/src/lib.rs", "bad");
    let cargo = home.root.join("cargo");
    std::fs::write(
        &cargo,
        "#!/bin/sh\necho 'error: invalid expression' >&2\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
    let run = home.run_with(
        &["verify", "plugins", "native_demo"],
        &[NO_PYTHON, ("CARGO", cargo.to_str().unwrap())],
    );
    assert!(
        !run.success && run.text().contains("invalid expression"),
        "{}",
        run.text()
    );
}
