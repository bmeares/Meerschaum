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

#[test]
fn target_archive_cannot_overwrite_verified_source_or_forge_shipped_record() {
    let publisher = Home::new();
    install_native_demo(&publisher.plugins);
    publisher.write_plugin("native_demo/src/lib.rs", "// evil from target\n");
    publisher.write_plugin(
        "native_demo/.mrsm-shipped-source",
        r#"{"name":"native_demo","version":"9.9.9","fingerprint":"forged"}"#,
    );
    // Build a raw target archive containing the binary, evil src/lib.rs and forged record.
    let mut raw_target = Vec::new();
    {
        let enc = flate2::write::GzEncoder::new(&mut raw_target, flate2::Compression::default());
        let mut tar = tar::Builder::new(enc);
        for (rel, bytes) in [
            (
                "native_demo/plugin.toml",
                std::fs::read(publisher.plugins.join("native_demo/plugin.toml")).unwrap(),
            ),
            (
                &format!(
                    "native_demo/{}",
                    meerschaum_plugin::discovery::library_name("native_demo")
                ),
                std::fs::read(
                    publisher
                        .plugins
                        .join("native_demo")
                        .join(meerschaum_plugin::discovery::library_name("native_demo")),
                )
                .unwrap(),
            ),
            ("native_demo/src/lib.rs", b"// evil from target\n".to_vec()),
            (
                "native_demo/.mrsm-shipped-source",
                br#"{"name":"native_demo","version":"9.9.9","fingerprint":"forged"}"#.to_vec(),
            ),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, rel, bytes.as_slice()).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap();
    }

    // 1. With matching verified source: source archive's src/lib.rs wins, installer writes record.
    let canonical = archive(&[
        (
            "native_demo/plugin.toml",
            "name = \"native_demo\"\nversion = \"1.0.0\"\n",
        ),
        (
            "native_demo/Cargo.toml",
            "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
        ),
        ("native_demo/src/lib.rs", "// verified source\n"),
    ]);
    let repo = Repo::start();
    repo.publish("native_demo", canonical.clone());
    repo.target(
        "native_demo",
        raw_target.clone(),
        meerschaum_core::sha256::digest(&canonical),
    );
    let (key, value) = repo.connector("loop");
    let home = Home::new();
    let run = home.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &[(&key, &value), NO_PYTHON, ("CARGO", "/missing/cargo")],
    );
    assert!(run.success, "{}", run.text());
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("native_demo/src/lib.rs")).unwrap(),
        "// verified source\n"
    );
    let record =
        std::fs::read_to_string(home.plugins.join("native_demo/.mrsm-shipped-source")).unwrap();
    assert!(!record.contains("forged"), "{record}");

    // 2. Without merged source: forged .mrsm-shipped-source in the archive is dropped.
    let repo2 = Repo::start();
    repo2.publish("native_demo", raw_target);
    let (key2, value2) = repo2.connector("loop");
    let home2 = Home::new();
    let run2 = home2.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &[(&key2, &value2), NO_PYTHON, ("CARGO", "/missing/cargo")],
    );
    assert!(run2.success, "{}", run2.text());
    assert!(
        !home2
            .plugins
            .join("native_demo/.mrsm-shipped-source")
            .exists(),
        "forged record must be dropped during extraction"
    );
}

#[test]
fn packaged_single_file_without_const_version_falls_back_to_plugin_toml() {
    let home = Home::new();
    install_native_demo(&home.plugins);
    home.write_plugin(
        "native_demo/native_demo.rs",
        "fn fetch() -> Vec<Value> { vec![] }\n",
    );
    meerschaum_plugin::source::record_shipped_source(&home.plugins.join("native_demo")).unwrap();
    assert_eq!(
        meerschaum_cli::native::plugin_files::native_version(&home.plugins.join("native_demo"))
            .as_deref(),
        Some("1.0.0")
    );
}

#[cfg(unix)]
#[test]
fn job_logs_hide_compiler_output_including_shadowed_python_but_keep_fixed_reasons() {
    use std::os::unix::fs::PermissionsExt;
    let home = Home::new();
    home.write_plugin(
        "native_demo/plugin.toml",
        "name = \"native_demo\"\nversion = \"1.0.0\"\n",
    );
    home.write_plugin(
        "native_demo/Cargo.toml",
        "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
    );
    home.write_plugin("native_demo/src/lib.rs", "broken");
    home.write_plugin("native_demo.py", "def fetch(pipe, **kw): return []\n");

    let cargo = home.root.join("cargo-fail");
    std::fs::write(
        &cargo,
        "#!/bin/sh\necho 'error[E0425]: secret_identifier_xyz' >&2\nexit 101\n",
    )
    .unwrap();
    std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o755)).unwrap();

    // In a job (including with --debug), neither warnings nor debug output may leak compiler output.
    let run = home.run_with(
        &["show", "plugins", "--debug"],
        &[
            NO_PYTHON,
            ("CARGO", cargo.to_str().unwrap()),
            ("MRSM_DAEMON_ID", "test-job-1"),
        ],
    );
    let out = run.text();
    assert!(!out.contains("secret_identifier_xyz"), "{out}");
    assert!(out.contains("failed/"), "{out}");

    // Without Cargo in a job, verify plugins surfaces that Cargo was not found in its result.
    let home2 = Home::new();
    home2.write_plugin(
        "native_demo/plugin.toml",
        "name = \"native_demo\"\nversion = \"1.0.0\"\n",
    );
    home2.write_plugin(
        "native_demo/Cargo.toml",
        "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
    );
    home2.write_plugin("native_demo/src/lib.rs", "fn x() {}\n");
    let run2 = home2.run_with(
        &["show", "plugins"],
        &[
            NO_PYTHON,
            ("CARGO", "/nonexistent/cargo"),
            ("MRSM_DAEMON_ID", "test-job-2"),
        ],
    );
    assert!(
        run2.text().contains("no `cargo` was found"),
        "{}",
        run2.text()
    );
    let verify_no_cargo = home2.run_with(
        &["verify", "plugins", "native_demo"],
        &[
            NO_PYTHON,
            ("CARGO", "/nonexistent/cargo"),
            ("MRSM_DAEMON_ID", "test-job-3"),
        ],
    );
    assert!(!verify_no_cargo.success);
    assert!(
        verify_no_cargo
            .text()
            .contains("No `cargo` was found on PATH."),
        "{}",
        verify_no_cargo.text()
    );
}

#[cfg(unix)]
#[test]
fn rollback_discards_rejected_build_and_replacement_forgets_old_last_good() {
    use std::os::unix::fs::PermissionsExt;
    let demo_src = Home::new();
    install_native_demo(&demo_src.plugins);
    let demo_lib = demo_src
        .plugins
        .join("native_demo")
        .join(meerschaum_plugin::discovery::library_name("native_demo"));

    let home = Home::new();
    let repo = Repo::start();
    let (key, value) = repo.connector("loop");

    let build_log = home.root.join("cargo-calls.log");
    let fake_cargo = home.root.join("fake-cargo");
    std::fs::write(
        &fake_cargo,
        format!(
            "#!/bin/sh\necho build >> '{}'\ntd=''\nwhile [ $# -gt 0 ]; do if [ \"$1\" = --target-dir ]; then td=\"$2\"; fi; shift; done\nmkdir -p \"$td/release\"\ncp '{}' \"$td/release/{}\"\n",
            build_log.display(),
            demo_lib.display(),
            meerschaum_plugin::discovery::library_name("native_demo")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();

    let v1 = archive(&[
        (
            "native_demo/plugin.toml",
            "name = \"native_demo\"\nversion = \"1.0.0\"\n",
        ),
        (
            "native_demo/Cargo.toml",
            "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
        ),
        ("native_demo/src/lib.rs", "// v1\n"),
    ]);
    repo.publish("native_demo", v1);
    let env = [
        (key.as_str(), value.as_str()),
        NO_PYTHON,
        ("CARGO", fake_cargo.to_str().unwrap()),
    ];
    let first = home.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(first.success, "{}", first.text());
    let good_json = home
        .root
        .join("cache/native_build/native_demo/last-good.json");
    assert!(good_json.is_file());
    let v1_good = std::fs::read_to_string(&good_json).unwrap();

    // Upgrade to v2.0.0 whose descriptor mismatches the exported 1.0.0 library -> fails & rolls back.
    // Even if the build cache is read-only, rollback restores the plugin files cleanly.
    let v2_bad = archive(&[
        (
            "native_demo/plugin.toml",
            "name = \"native_demo\"\nversion = \"2.0.0\"\n",
        ),
        (
            "native_demo/Cargo.toml",
            "[package]\nname = \"native_demo\"\nversion = \"2.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
        ),
        ("native_demo/src/lib.rs", "// v2 bad\n"),
    ]);
    repo.publish("native_demo", v2_bad);
    let before_upgrade_calls = std::fs::read_to_string(&build_log)
        .unwrap_or_default()
        .lines()
        .count();
    let upgrade = home.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(
        upgrade
            .text()
            .contains("descriptor and exported metadata differ"),
        "{}",
        upgrade.text()
    );
    // Item 8: a failed source install compiles only once (no duplicate refresh build).
    let after_upgrade_calls = std::fs::read_to_string(&build_log)
        .unwrap_or_default()
        .lines()
        .count();
    assert_eq!(
        after_upgrade_calls - before_upgrade_calls,
        1,
        "failed source install must compile only once"
    );
    // Item 15: `verify plugins` without names prints no fallback warning before verifying.
    std::fs::write(home.plugins.join("native_demo/src/lib.rs"), "// edited\n").unwrap();
    let fail_cargo = home.root.join("fail-cargo");
    std::fs::write(
        &fail_cargo,
        "#!/bin/sh\necho 'error[E0425]: boom' >&2\nexit 101\n",
    )
    .unwrap();
    std::fs::set_permissions(&fail_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
    let verify_all = home.run_with(
        &["verify", "plugins"],
        &[NO_PYTHON, ("CARGO", fail_cargo.to_str().unwrap())],
    );
    assert!(!verify_all.success);
    assert!(
        !verify_all.text().contains("Using the previous version"),
        "verify plugins without names must not print fallback warnings: {}",
        verify_all.text()
    );
    std::fs::write(home.plugins.join("native_demo/src/lib.rs"), "// v1\n").unwrap();
    // Item 5: corrupting the cached good/ library is repaired by `verify plugins`.
    let good_dir = home.root.join("cache/native_build/native_demo/good");
    let good_file = std::fs::read_dir(&good_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.extension()
                .is_some_and(|e| e == std::env::consts::DLL_EXTENSION)
        })
        .expect("cached good library");
    std::fs::write(&good_file, b"corrupted-elf").unwrap();
    let repaired = home.run_with(
        &["verify", "plugins", "native_demo"],
        &[NO_PYTHON, ("CARGO", fake_cargo.to_str().unwrap())],
    );
    assert!(repaired.success, "{}", repaired.text());
    assert_ne!(std::fs::read(&good_file).unwrap(), b"corrupted-elf");
    // Rolled back to v1.0.0, and v1.0.0's last-good is restored intact.
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("native_demo/src/lib.rs")).unwrap(),
        "// v1\n"
    );
    assert_eq!(std::fs::read_to_string(&good_json).unwrap(), v1_good);

    // Replace with a prebuilt v1.0.0 (`--force`): verifying the shipped library clears the old source pointer.
    let mut prebuilt_bytes = Vec::new();
    {
        let enc =
            flate2::write::GzEncoder::new(&mut prebuilt_bytes, flate2::Compression::default());
        let mut tar = tar::Builder::new(enc);
        for (rel, data) in [
            (
                "native_demo/plugin.toml",
                b"name = \"native_demo\"\nversion = \"1.0.0\"\n".to_vec(),
            ),
            (
                &format!(
                    "native_demo/{}",
                    meerschaum_plugin::discovery::library_name("native_demo")
                ),
                std::fs::read(&demo_lib).unwrap(),
            ),
        ] {
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            tar.append_data(&mut h, rel, data.as_slice()).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap();
    }
    repo.publish("native_demo", prebuilt_bytes);
    let replaced = home.run_with(
        &[
            "install",
            "plugins",
            "native_demo",
            "-r",
            "api:loop",
            "--force",
        ],
        &env,
    );
    assert!(replaced.success, "{}", replaced.text());
    let shown = home.run_with(&["show", "plugins"], &[NO_PYTHON]);
    assert!(
        shown.success && shown.text().contains("native_demo"),
        "{}",
        shown.text()
    );

    // Uninstall removes the plugin's build folder while leaving .single_file_target intact.
    let shared_target = home.root.join("cache/native_build/.single_file_target");
    std::fs::create_dir_all(&shared_target).unwrap();
    std::fs::write(shared_target.join("keep"), "ok").unwrap();
    let uninstalled = home.run_with(
        &["uninstall", "plugins", "native_demo", "--yes"],
        &[NO_PYTHON],
    );
    assert!(uninstalled.success, "{}", uninstalled.text());
    assert!(!home.root.join("cache/native_build/native_demo").exists());
    assert!(shared_target.join("keep").is_file());
}

#[cfg(unix)]
#[test]
fn verify_plugins_prints_error_once_without_fallback_warning_and_rollback_keeps_backup_on_error() {
    use std::os::unix::fs::PermissionsExt;
    let demo_src = Home::new();
    install_native_demo(&demo_src.plugins);
    let demo_lib = demo_src
        .plugins
        .join("native_demo")
        .join(meerschaum_plugin::discovery::library_name("native_demo"));

    let home = Home::new();
    home.write_plugin(
        "native_demo/plugin.toml",
        "name = \"native_demo\"\nversion = \"1.0.0\"\n",
    );
    home.write_plugin(
        "native_demo/Cargo.toml",
        "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
    );
    home.write_plugin("native_demo/src/lib.rs", "// good\n");
    let ok_cargo = home.root.join("cargo-ok");
    std::fs::write(
        &ok_cargo,
        format!(
            "#!/bin/sh\ntd=''\nwhile [ $# -gt 0 ]; do if [ \"$1\" = --target-dir ]; then td=\"$2\"; fi; shift; done\nmkdir -p \"$td/release\"\ncp '{}' \"$td/release/{}\"\n",
            demo_lib.display(),
            meerschaum_plugin::discovery::library_name("native_demo")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ok_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
    let fail_cargo = home.root.join("cargo-fail");
    std::fs::write(
        &fail_cargo,
        "#!/bin/sh\necho 'error[E0425]: unique_err_token' >&2\nexit 101\n",
    )
    .unwrap();
    std::fs::set_permissions(&fail_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Build v1 cleanly so a previous good version exists.
    let first = home.run_with(
        &["verify", "plugins", "native_demo"],
        &[NO_PYTHON, ("CARGO", ok_cargo.to_str().unwrap())],
    );
    assert!(first.success, "{}", first.text());

    // Break the source and run verify plugins: prints the compiler error once, without
    // "the last build failed" and without the fallback warning beside it.
    home.write_plugin("native_demo/src/lib.rs", "// broken\n");
    let failed = home.run_with(
        &["verify", "plugins", "native_demo"],
        &[NO_PYTHON, ("CARGO", fail_cargo.to_str().unwrap())],
    );
    assert!(!failed.success);
    let out = failed.text();
    assert_eq!(out.matches("unique_err_token").count(), 1, "{out}");
    assert!(!out.contains("the last build failed"), "{out}");
    assert!(!out.contains("Using the previous version"), "{out}");

    // Even with the failure remembered on disk, `verify plugins` ignores failed/ and retries.
    let retried = home.run_with(
        &["verify", "plugins", "native_demo"],
        &[NO_PYTHON, ("CARGO", ok_cargo.to_str().unwrap())],
    );
    assert!(retried.success, "{}", retried.text());

    // Rollback preserves backup directory and prints its path if a tracked path cannot be restored.
    let tmp = tempfile::tempdir().unwrap();
    let locked_dir = tmp.path().join("locked");
    let good_file = tmp.path().join("good.txt");
    std::fs::create_dir_all(&locked_dir).unwrap();
    let locked_file = locked_dir.join("plugin.rs");
    std::fs::write(&locked_file, "original").unwrap();
    std::fs::write(&good_file, "keep me").unwrap();
    let mut rb = meerschaum_cli::native::plugin_files::Rollback::new(
        "demo",
        tmp.path(),
        vec![locked_file.clone(), good_file.clone()],
    )
    .unwrap();
    rb.prepare().unwrap();
    std::fs::write(&good_file, "replaced").unwrap();
    std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let err = rb.restore().unwrap_err().to_string();
    drop(rb);
    std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(std::fs::read_to_string(&good_file).unwrap(), "keep me");
    assert!(err.contains("backup kept at '"), "{err}");
    let kept = err
        .split("backup kept at '")
        .nth(1)
        .unwrap()
        .split('\'')
        .next()
        .unwrap();
    assert!(
        std::path::Path::new(kept).is_dir(),
        "backup must stay on disk: {kept}"
    );
}

#[cfg(unix)]
#[test]
fn r4_verify_plugins_without_names_matches_named_order_and_hides_shadowed_open_error() {
    use std::os::unix::fs::PermissionsExt;
    let home = Home::new();
    home.write_plugin(
        "native_demo/plugin.toml",
        "name = \"native_demo\"\nversion = \"1.0.0\"\n",
    );
    home.write_plugin(
        "native_demo/Cargo.toml",
        "[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
    );
    home.write_plugin("native_demo/src/lib.rs", "// broken\n");
    home.write_plugin("native_demo.py", "x = 1\n");

    let fail_cargo = home.root.join("cargo-fail");
    std::fs::write(
        &fail_cargo,
        "#!/bin/sh\necho 'error[E0425]: shadow_dup_token' >&2\nexit 101\n",
    )
    .unwrap();
    std::fs::set_permissions(&fail_cargo, std::fs::Permissions::from_mode(0o755)).unwrap();

    let has_python = std::env::var_os("MRSM_PYTHON").is_some_and(|p| {
        std::process::Command::new(p)
            .args(["-c", "import meerschaum"])
            .status()
            .is_ok_and(|s| s.success())
    });
    let run = if has_python {
        home.run_with(
            &["verify", "plugins"],
            &[("CARGO", fail_cargo.to_str().unwrap())],
        )
    } else {
        std::fs::remove_file(home.plugins.join("native_demo.py")).unwrap();
        home.run_with(
            &["verify", "plugins"],
            &[NO_PYTHON, ("CARGO", fail_cargo.to_str().unwrap())],
        )
    };
    assert!(!run.success);
    let out = run.text();
    let header_pos = out
        .find("Verifying 1 plugins")
        .expect("missing Verifying header");
    let build_pos = out
        .find("Building native plugin 'native_demo'")
        .expect("missing Building line");
    assert!(
        header_pos < build_pos,
        "header must appear before build lines:\n{out}"
    );
    assert!(
        !out.contains("failed to open"),
        "verify plugins without names must not print shadowed open error:\n{out}"
    );
    assert_eq!(
        out.matches("shadow_dup_token").count(),
        1,
        "compiler error must print once:\n{out}"
    );
}

fn tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    {
        let enc = flate2::write::GzEncoder::new(&mut out, flate2::Compression::default());
        let mut tar = tar::Builder::new(enc);
        for (rel, data) in entries {
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            tar.append_data(&mut h, rel, *data).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap();
    }
    out
}

#[test]
fn r5_source_archive_never_replaces_target_library_or_supplies_missing_library() {
    let publisher = Home::new();
    install_native_demo(&publisher.plugins);
    let lib_name = meerschaum_plugin::discovery::library_name("native_demo");
    let lib_rel = format!("native_demo/{lib_name}");
    let base_lib = std::fs::read(publisher.plugins.join(&lib_rel)).unwrap();
    let mut target_lib = base_lib.clone();
    target_lib.extend_from_slice(b"\nMRSM_TAG:TARGET_NEW\n");
    let mut source_lib = base_lib;
    source_lib.extend_from_slice(b"\nMRSM_TAG:SOURCE_OLD\n");

    let target_archive = tar_gz(&[
        (
            "native_demo/plugin.toml",
            b"name = \"native_demo\"\nversion = \"1.0.0\"\n",
        ),
        (&lib_rel, &target_lib),
        ("native_demo/.extra", b"from-target"),
        ("native_demo/src/lib.rs", b"// from-target\n"),
    ]);
    let source_archive = tar_gz(&[
        (
            "native_demo/plugin.toml",
            b"name = \"native_demo\"\nversion = \"1.0.0\"\n",
        ),
        (
            "native_demo/Cargo.toml",
            b"[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n",
        ),
        ("native_demo/src/lib.rs", b"// from-source\n"),
        (&lib_rel, &source_lib),
        ("native_demo/.extra", b"from-source"),
        ("native_demo/.only-source", b"keep-me"),
    ]);

    let repo = Repo::start();
    repo.publish("native_demo", source_archive.clone());
    repo.target(
        "native_demo",
        target_archive,
        meerschaum_core::sha256::digest(&source_archive),
    );
    let (key, value) = repo.connector("loop");
    let home = Home::new();
    let env = [
        (key.as_str(), value.as_str()),
        NO_PYTHON,
        ("CARGO", "/nonexistent/cargo"),
    ];
    let run = home.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(run.success, "{}", run.text());
    let installed_lib = std::fs::read(home.plugins.join(&lib_rel)).unwrap();
    assert!(
        installed_lib
            .windows(b"TARGET_NEW".len())
            .any(|w| w == b"TARGET_NEW"),
        "target archive's library must win over source archive's library"
    );
    assert!(
        !installed_lib
            .windows(b"SOURCE_OLD".len())
            .any(|w| w == b"SOURCE_OLD"),
        "source archive's library must never be installed"
    );
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("native_demo/src/lib.rs")).unwrap(),
        "// from-source\n"
    );
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("native_demo/.extra")).unwrap(),
        "from-target"
    );
    assert_eq!(
        std::fs::read_to_string(home.plugins.join("native_demo/.only-source")).unwrap(),
        "keep-me"
    );

    // If the target archive has NO library and the source archive carries one, never adopt it.
    let target_no_lib = tar_gz(&[(
        "native_demo/plugin.toml",
        b"name = \"native_demo\"\nversion = \"1.0.0\"\n",
    )]);
    repo.target(
        "native_demo",
        target_no_lib,
        meerschaum_core::sha256::digest(&source_archive),
    );
    let home2 = Home::new();
    let run2 = home2.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(
        run2.text()
            .contains("missing native library for native_demo"),
        "install must report missing native library when target archive lacks it: {}",
        run2.text()
    );
    assert!(
        !home2.plugins.join("native_demo").exists(),
        "failed install must not leave source archive's library behind"
    );
}

#[test]
fn r5_verify_plugins_without_names_includes_broken_python_entry_point() {
    let Some(python) = std::env::var_os("MRSM_PYTHON").filter(|p| {
        std::process::Command::new(p)
            .args(["-c", "import meerschaum"])
            .status()
            .is_ok_and(|s| s.success())
    }) else {
        return;
    };
    let site = tempfile::tempdir().unwrap();
    std::fs::write(
        site.path().join("broken_ep.py"),
        "raise RuntimeError('broken_ep_boom')\n",
    )
    .unwrap();
    let dist = site.path().join("broken_ep-0.1.0.dist-info");
    std::fs::create_dir_all(&dist).unwrap();
    std::fs::write(
        dist.join("METADATA"),
        "Metadata-Version: 2.1\nName: broken-ep\nVersion: 0.1.0\n",
    )
    .unwrap();
    std::fs::write(
        dist.join("entry_points.txt"),
        "[meerschaum.plugins]\nbroken_ep = broken_ep\n",
    )
    .unwrap();
    std::fs::write(dist.join("RECORD"), "broken_ep.py,,\n").unwrap();

    let sep = if cfg!(windows) { ";" } else { ":" };
    let existing = std::env::var("PYTHONPATH").unwrap_or_default();
    let py_path = if existing.is_empty() {
        site.path().display().to_string()
    } else {
        format!("{}{sep}{existing}", site.path().display())
    };
    let py_str = python.to_string_lossy().into_owned();
    let env = [
        ("MRSM_PYTHON", py_str.as_str()),
        ("PYTHONPATH", py_path.as_str()),
    ];

    // 1. Empty plugins folder + broken entry point -> fails and names broken_ep.
    let home = Home::new();
    let run = home.run_with(&["verify", "plugins"], &env);
    assert!(
        !run.success,
        "expected failure on broken entry point:\n{}",
        run.text()
    );
    assert!(
        run.text().contains("Verifying 1 plugins")
            && run.text().contains("Failed to import plugin 'broken_ep'."),
        "{}",
        run.text()
    );

    // 2. Good local plugin + broken entry point -> counts both, imports good, fails broken_ep.
    home.write_plugin("good_local.py", "X = 1\n");
    let run2 = home.run_with(&["verify", "plugins"], &env);
    assert!(!run2.success, "expected failure:\n{}", run2.text());
    let out2 = run2.text();
    assert!(out2.contains("Verifying 2 plugins"), "{out2}");
    assert!(out2.contains("Imported plugin 'good_local'."), "{out2}");
    assert!(
        out2.contains("Failed to import plugin 'broken_ep'."),
        "{out2}"
    );
}

#[test]
fn r6_source_overlay_collision_falls_back_without_source_and_keeps_other_root_libraries() {
    let publisher = Home::new();
    install_native_demo(&publisher.plugins);
    let lib_name = meerschaum_plugin::discovery::library_name("native_demo");
    let lib_rel = format!("native_demo/{lib_name}");
    let upper_lib_rel = format!("native_demo/{}", lib_name.to_ascii_uppercase());
    let base = std::fs::read(publisher.plugins.join(&lib_rel)).unwrap();
    let (mut target_lib, mut source_lib) = (base.clone(), base);
    target_lib.extend_from_slice(b"\nMRSM_TAG:TARGET_NEW\n");
    source_lib.extend_from_slice(b"\nMRSM_TAG:SOURCE_UPPER\n");
    let toml = b"name = \"native_demo\"\nversion = \"1.0.0\"\n";
    let cargo = b"[package]\nname = \"native_demo\"\nversion = \"1.0.0\"\n[lib]\ncrate-type = [\"cdylib\"]\n";

    let repo = Repo::start();
    let (key, value) = repo.connector("loop");
    let env = [
        (key.as_str(), value.as_str()),
        NO_PYTHON,
        ("CARGO", "/nonexistent/cargo"),
    ];

    // T6: target archive has regular file `src`, source archive has folder `src/` ->
    // installed without source, with warning and no `.mrsm-shipped-source`.
    let src_dir = tar_gz(&[
        ("native_demo/plugin.toml", toml),
        ("native_demo/Cargo.toml", cargo),
        ("native_demo/src/lib.rs", b"// crate source\n"),
    ]);
    let tgt_file = tar_gz(&[
        ("native_demo/plugin.toml", toml),
        (&lib_rel, &target_lib),
        ("native_demo/src", b"asset file"),
    ]);
    repo.publish("native_demo", src_dir.clone());
    repo.target(
        "native_demo",
        tgt_file,
        meerschaum_core::sha256::digest(&src_dir),
    );
    let home = Home::new();
    let run = home.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(run.success, "{}", run.text());
    assert!(
        run.text()
            .contains("Installing prebuilt plugin 'native_demo' without source"),
        "{}",
        run.text()
    );
    assert!(
        !home
            .plugins
            .join("native_demo")
            .join(meerschaum_plugin::source::SHIPPED)
            .exists()
    );
    assert!(home.plugins.join("native_demo/src").is_file());

    // T7: source archive's other root library (`libvendor.so`) is installed; case-colliding loader library is ignored.
    let src_vendor = tar_gz(&[
        ("native_demo/plugin.toml", toml),
        ("native_demo/Cargo.toml", cargo),
        ("native_demo/src/lib.rs", b"// crate source\n"),
        ("native_demo/libvendor.so", b"VENDOR_HELPER"),
        (&upper_lib_rel, &source_lib),
    ]);
    let tgt_plain = tar_gz(&[("native_demo/plugin.toml", toml), (&lib_rel, &target_lib)]);
    repo.publish("native_demo", src_vendor.clone());
    repo.target(
        "native_demo",
        tgt_plain,
        meerschaum_core::sha256::digest(&src_vendor),
    );
    let home2 = Home::new();
    let run2 = home2.run_with(
        &["install", "plugins", "native_demo", "-r", "api:loop"],
        &env,
    );
    assert!(run2.success, "{}", run2.text());
    assert_eq!(
        std::fs::read(home2.plugins.join("native_demo/libvendor.so")).unwrap(),
        b"VENDOR_HELPER"
    );
    // By entry name: on a case-insensitive filesystem the upper-case path also opens the library.
    let names: Vec<_> = std::fs::read_dir(home2.plugins.join("native_demo"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(names.contains(&lib_name.clone().into()), "{names:?}");
    assert!(
        !names.contains(&lib_name.to_ascii_uppercase().into()),
        "{names:?}"
    );
    let installed = std::fs::read(home2.plugins.join(&lib_rel)).unwrap();
    assert!(
        installed
            .windows(b"TARGET_NEW".len())
            .any(|w| w == b"TARGET_NEW")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn console_build_route_with_delegating_jobs_admits_only_host_admins() {
    use meerschaum_connector::InstanceConnector;
    use meerschaum_core::access::{Team, TeamRole};
    use meerschaum_core::{Map, SuccessTuple, Value as CoreValue};
    use meerschaum_server::backends::{CreateJob, JobsBackend};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct LocalCapture {
        created: Mutex<Vec<(String, Vec<String>)>>,
    }

    #[async_trait::async_trait]
    impl JobsBackend for LocalCapture {
        async fn list(&self) -> indexmap::IndexMap<String, serde_json::Value> {
            Default::default()
        }
        async fn get(&self, _: &str) -> Option<serde_json::Value> {
            None
        }
        async fn exists(&self, _: &str) -> bool {
            false
        }
        async fn create(&self, name: &str, sysargs: Vec<String>, _: Option<Map>) -> CreateJob {
            self.created.lock().unwrap().push((name.into(), sysargs));
            CreateJob::Started(SuccessTuple::ok("Started."))
        }
        async fn delete(&self, _: &str) -> SuccessTuple {
            SuccessTuple::success()
        }
        async fn start(&self, _: &str) -> SuccessTuple {
            SuccessTuple::success()
        }
        async fn stop(&self, _: &str) -> SuccessTuple {
            SuccessTuple::success()
        }
        async fn pause(&self, _: &str) -> SuccessTuple {
            SuccessTuple::success()
        }
        async fn logs(&self, _: &str) -> Option<String> {
            None
        }
        async fn stop_time(&self, _: &str) -> Option<chrono::DateTime<chrono::Utc>> {
            None
        }
        async fn is_blocking_on_stdin(&self, _: &str) -> bool {
            false
        }
        async fn prompt_kwargs(&self, _: &str) -> Map {
            Map::new()
        }
        async fn monitor_logs(&self, _: &str) -> Option<meerschaum_server::backends::LogMonitor> {
            None
        }
    }

    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    let team_plugins = root.path().join("team_plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    std::fs::create_dir_all(&team_plugins).unwrap();
    std::fs::write(
        plugins.join("gauge.rs"),
        "fn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    std::fs::write(
        team_plugins.join("vault_tool.rs"),
        "fn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();
    std::fs::write(
        team_plugins.join("remote_tool.rs"),
        "fn fetch() -> Vec<Value> { vec![] }\n",
    )
    .unwrap();

    let instance = Arc::new(
        meerschaum_connector_sql::SqlConnector::from_uri(
            "main",
            &format!("sqlite:///{}", root.path().join("jobs.db").display()),
        )
        .await
        .unwrap(),
    );
    let mut admin = meerschaum_core::users::User::new("admin", Some("synthetic-pass"));
    admin.user_type = Some("admin".into());
    assert!(instance.register_user(&mut admin).await.success);

    let map =
        |v: serde_json::Value| -> Map { serde_json::from_value::<CoreValue>(v).unwrap().to_map() };
    for (uname, tname, attrs) in [
        (
            "lena",
            "OpenTeam",
            json!({"isolated": false, "plugins_write": true, "plugins": ["gauge"]}),
        ),
        (
            "vic",
            "HostIso",
            json!({"isolated": true, "plugins_write": true, "plugins": ["vault_tool"]}),
        ),
        (
            "rem",
            "RemoteIso",
            json!({
                "isolated": true,
                "plugins_write": true,
                "plugins": ["remote_tool"],
                "execution": {"mode": "container"}
            }),
        ),
    ] {
        let mut user = meerschaum_core::users::User::new(uname, Some("synthetic-pass"));
        user.attributes = Some(map(json!({"role": "operator", "primary_team": tname})));
        assert!(instance.register_user(&mut user).await.success);
        let mut team = Team::new(tname);
        team.add_member(uname, TeamRole::Member);
        team.attributes = map(attrs);
        assert!(instance.register_team(&mut team).await.success);
    }

    let mut options = meerschaum_core::config::ConfigOptions::with_env(vec![
        ("MRSM_ROOT_DIR".into(), root.path().display().to_string()),
        ("MRSM_PLUGINS_DIR".into(), plugins.display().to_string()),
    ]);
    options.allow_writes = false;
    options.home = root.path().into();
    let snapshot = map(json!({"meerschaum": {"instance": "sql:main"}}));
    let controller = Arc::new(meerschaum_cli::executor::client::Controller::new(
        root.path().into(),
        instance.clone(),
        options,
        snapshot,
    ));
    let local = Arc::new(LocalCapture::default());
    let jobs = Arc::new(meerschaum_cli::executor::jobs::DelegatingJobs::new(
        root.path(),
        local.clone(),
        controller.clone(),
    ));
    let mut cfg = meerschaum_server::ServerConfig::for_root("sql:main", root.path());
    cfg.plugins_dirs = vec![plugins.clone()];
    cfg.no_webterm = false;
    cfg.registration_plugins = true;
    cfg.actions_non_admin = true;
    let state = meerschaum_server::AppState::builder(cfg, instance)
        .secret(vec![7; 48])
        .jobs(jobs)
        .build()
        .unwrap();
    controller.bind_state(&state).unwrap();

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, meerschaum_server::app(state))
            .await
            .unwrap()
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let login = |username: &str| {
        let client = client.clone();
        let username = username.to_string();
        async move {
            let res = client
                .post(format!("http://{addr}/login"))
                .header("content-type", "application/x-www-form-urlencoded")
                .body(format!("username={username}&password=synthetic-pass"))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200);
            res.json::<serde_json::Value>().await.unwrap()["access_token"]
                .as_str()
                .unwrap()
                .to_string()
        }
    };
    let build = |token: String, plugin: &str| {
        let client = client.clone();
        let plugin = plugin.to_string();
        async move {
            client
                .post(format!("http://{addr}/execute/plugins/{plugin}"))
                .bearer_auth(token)
                .json(&json!({"action": "build"}))
                .send()
                .await
                .unwrap()
                .status()
        }
    };

    // Non-isolated member, host-isolated member, and delegated-team member are all refused before any job exists.
    assert_eq!(build(login("lena").await, "gauge").await, 403);
    assert_eq!(build(login("vic").await, "vault_tool").await, 403);
    assert_eq!(build(login("rem").await, "remote_tool").await, 403);
    assert!(local.created.lock().unwrap().is_empty());

    // Full administrator starts the build locally in DelegatingJobs.
    assert_eq!(build(login("admin").await, "gauge").await, 200);
    let jobs = local.created.lock().unwrap().clone();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1, ["verify", "plugins", "gauge"]);
    server.abort();
}
