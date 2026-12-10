use super::*;
use crate::config::ConfigOptions;

#[test]
fn host_execution_respects_remote_selection_and_the_administrator_requirement() {
    let root = tempfile::tempdir().unwrap();
    let config = Config::new(ConfigOptions::with_env(vec![(
        "MRSM_ROOT_DIR".into(),
        root.path().display().to_string(),
    )]))
    .unwrap();
    let mut scope = TeamScope {
        team: "Wetlands".into(),
        plugins_write: Some(true),
        ..Default::default()
    };
    assert!(scope.check_host_execution(&config).is_ok());
    config.set_config(
        Value::from_json_str(r#"{"api":{"execution":{"require_team_executor":true}}}"#)
            .unwrap()
            .to_map(),
    );
    assert!(scope.check_host_execution(&config).is_err());
    scope.plugins_write = Some(false);
    assert!(scope.check_host_execution(&config).is_ok());
    scope.executor = Some("api:team".into());
    assert!(scope.check_host_execution(&config).is_err());
    scope.executor = None;
    config.set_config(
        Value::from_json_str(r#"{"api":{"execution":{"require_team_executor":"false"}}}"#)
            .unwrap()
            .to_map(),
    );
    assert!(scope.check_host_execution(&config).is_err());
}

struct Root {
    root: tempfile::TempDir,
    _plugins: tempfile::TempDir,
    config: Config,
}

/// A root whose config holds two teams' connectors (one password in a file), the server's own
/// `sql:main`, Grafana's administrator and a stack compose file with a password.
fn root_with(extra_env: &[(&str, &str)]) -> Root {
    let root = tempfile::tempdir().unwrap();
    let plugins = tempfile::tempdir().unwrap();
    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::write(root.path().join("wet_secret"), "wet-pw-from-file\n").unwrap();
    std::fs::write(root.path().join("dry_secret"), "dry-pw-from-file\n").unwrap();
    std::fs::write(
        config_dir.join("meerschaum.yaml"),
        r#"
instance: sql:main
connectors:
  sql:
    main:
      flavor: postgresql
      host: db
      username: server
      password: server-main-pw
      database: meerschaum
    wetlands:
      flavor: postgresql
      host: db
      username: mrsm_wetlands
      password: MRSM{file:wet_secret}
      database: wetlands
      teams: [wetlands]
    drylands:
      flavor: postgresql
      host: db
      username: mrsm_drylands
      password: MRSM{file:dry_secret}
      database: drylands
      teams: [drylands]
    shared:
      flavor: sqlite
      database: /tmp/shared.db
  api:
    partner:
      host: partner.example
      username: bot
      password: partner-pw
"#,
    )
    .unwrap();
    std::fs::write(
        config_dir.join("api.yaml"),
        r#"
grafana:
  enabled: true
  admin_password: grafana-admin-pw
permissions:
  default_role: editor
secret_key_note: MRSM{file:wet_secret}
"#,
    )
    .unwrap();
    std::fs::write(
        config_dir.join("stack.yaml"),
        "docker-compose.yaml:\n  services:\n    db:\n      environment:\n        POSTGRES_PASSWORD: stack-pw\n",
    )
    .unwrap();
    std::fs::write(
        config_dir.join("plugins.yaml"),
        "noaa:\n  api_key: noaa-key\nprivate_plugin:\n  api_key: other-key\n",
    )
    .unwrap();
    std::fs::write(
        config_dir.join("custom.yaml"),
        "token_for_something: custom-secret\n",
    )
    .unwrap();
    let mut env = vec![
        (
            "MRSM_ROOT_DIR".to_string(),
            root.path().display().to_string(),
        ),
        (
            "MRSM_PLUGINS_DIR".to_string(),
            plugins.path().display().to_string(),
        ),
    ];
    env.extend(
        extra_env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string())),
    );
    let config = Config::new(ConfigOptions::with_env(env)).unwrap();
    Root {
        root,
        _plugins: plugins,
        config,
    }
}

fn team(name: &str, isolated: bool, connectors: &[&str], plugins: &[&str]) -> Team {
    let mut team = Team::new(name);
    team.id = Some(format!("id-{name}"));
    team.attributes
        .insert("isolated".into(), Value::Bool(isolated));
    team.set_names(
        "connectors",
        &connectors.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    );
    team.set_names(
        "plugins",
        &plugins.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    );
    team
}

/// The value at `path` in `map` (`Null` when missing).
fn at(map: &Map, path: &[&str]) -> Value {
    let mut current = Value::Map(map.clone());
    for key in path {
        current = current
            .as_map()
            .and_then(|m| m.get(*key))
            .cloned()
            .unwrap_or(Value::Null);
    }
    current
}

fn connectors_of(config: &Config) -> Map {
    config.get(&["meerschaum", "connectors"]).unwrap().to_map()
}

#[test]
fn a_removed_connector_or_plugin_revokes_and_an_added_one_does_not() {
    let r = root_with(&[]);
    let connectors = connectors_of(&r.config);
    let scope = |c: &[&str], p: &[&str]| TeamScope::of(&team("wetlands", true, c, p), &connectors);
    let before = scope(&["sql:shared"], &["noaa"]);
    assert!(!before.revokes(&before));
    assert!(!before.revokes(&scope(&["sql:shared", "sql:extra"], &["noaa", "usgs"])));
    assert!(before.revokes(&scope(&["sql:shared"], &[])));
    assert!(before.revokes(&scope(&[], &["noaa"])));
    assert!(before.revokes(&TeamScope::deleted("wetlands", Some("id-wetlands"))));
}

#[test]
fn a_scope_holds_reserved_and_granted_connectors() {
    let r = root_with(&[]);
    let wet = team("wetlands", true, &["sql:shared"], &["noaa"]);
    let scope = TeamScope::of(&wet, &connectors_of(&r.config));
    assert_eq!(
        scope.connectors.iter().cloned().collect::<Vec<_>>(),
        vec!["sql:shared".to_string(), "sql:wetlands".to_string()]
    );
    assert_eq!(scope.instance.as_deref(), Some("sql:wetlands"));
    assert!(scope.allows("sql:wetlands"));
    assert!(!scope.allows("sql:drylands"));
    assert!(!scope.allows("sql"));
    assert!(scope.may_name("plugin:noaa", false));
    assert!(!scope.may_name("plugin:other", false));
    assert!(scope.may_name("manual:gauge", false));
    assert!(!scope.may_name("sql:main", true));
    assert_eq!(scope.key(), "id-wetlands");
    let deleted = TeamScope::deleted("wetlands", Some("id-wetlands"));
    assert!(!deleted.allows("sql:wetlands"));
    assert!(!deleted.may_name("manual:gauge", false));
}

#[test]
fn the_team_config_holds_only_the_teams_connectors() {
    let r = root_with(&[("MRSM_SQL_ENVDB", "postgresql://envuser:env-pw@db:5432/env")]);
    let wet = team("wetlands", true, &["sql:shared"], &["noaa"]);
    let scope = TeamScope::of(&wet, &connectors_of(&r.config));
    let config = team_config(&r.config, &scope);
    let text = Value::Map(config.clone()).to_json_string();
    // The team's own password is resolved from its file; nobody else's credentials are present,
    // nor the reference to another team's file.
    assert!(text.contains("wet-pw-from-file"), "{text}");
    for secret in [
        "dry-pw-from-file",
        "dry_secret",
        "server-main-pw",
        "partner-pw",
        "env-pw",
        "grafana-admin-pw",
        "stack-pw",
        "other-key",
        "custom-secret",
        "wet_secret",
    ] {
        assert!(!text.contains(secret), "{secret} leaked: {text}");
    }
    let sql = at(&config, &["meerschaum", "connectors", "sql"]).to_map();
    assert!(sql["main"].is_null());
    assert!(sql["drylands"].is_null());
    assert!(sql["envdb"].is_null());
    assert!(sql["local"].is_null(), "defaults are withheld too");
    assert_eq!(
        at(&sql, &["shared", "database"]).as_str(),
        Some("/tmp/shared.db")
    );
    assert_eq!(
        at(&sql, &["wetlands", "username"]).as_str(),
        Some("mrsm_wetlands")
    );
    assert!(at(&config, &["meerschaum", "connectors", "api", "partner"]).is_null());
    assert!(at(&config, &["meerschaum", "connectors", "valkey", "main"]).is_null());
    assert_eq!(
        at(&config, &["meerschaum", "instance"]).as_str(),
        Some("sql:wetlands")
    );
    // Withheld sections and keys.
    assert!(!config.contains_key("stack"));
    assert!(!config.contains_key("custom"));
    let api = at(&config, &["api"]).to_map();
    assert!(!api.contains_key("grafana"));
    assert!(!api.contains_key("secret_key_note"));
    assert_eq!(
        at(&api, &["permissions", "default_role"]).as_str(),
        Some("editor")
    );
    // Only the team's plugins' settings.
    let plugins = at(&config, &["plugins"]).to_map();
    assert_eq!(
        at(&plugins, &["noaa", "api_key"]).as_str(),
        Some("noaa-key")
    );
    assert!(!plugins.contains_key("private_plugin"));
    // Ordinary settings pass through.
    assert!(config.contains_key("system"));
    assert!(config.contains_key("formatting"));
}

#[test]
fn a_team_process_sees_only_its_connectors() {
    let r = root_with(&[("MRSM_SQL_ENVDB", "postgresql://u:env-pw@db/env")]);
    let wet = team("wetlands", true, &[], &[]);
    let scope = TeamScope::of(&wet, &connectors_of(&r.config));
    let config = team_config(&r.config, &scope);
    let files = write_scope_files(&scope_dir(r.root.path(), &scope.key()), &config).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&files.config_file), 0o600);
        assert_eq!(mode(&files.config_dir), 0o700);
        assert_eq!(mode(&files.dir), 0o700);
    }
    let launching: Vec<(String, String)> = vec![
        ("MRSM_ROOT_DIR".into(), r.root.path().display().to_string()),
        (
            "MRSM_SQL_ENVDB".into(),
            "postgresql://u:env-pw@db/env".into(),
        ),
        ("MRSM_CONFIG".into(), "{\"x\": 1}".into()),
        ("MRSM_WORKER_EXPECT_VERSION".into(), "5.1.0".into()),
        ("PATH".into(), "/usr/bin".into()),
        ("TPR_SENTINEL_SECRET".into(), "cloud-key".into()),
        ("TPR_PASSED".into(), "passed".into()),
        (
            "MRSM_SQL_LISTED".into(),
            "postgresql://u:listed-pw@db/x".into(),
        ),
        ("MRSM_DAEMON_ID".into(), "the-servers-own-job".into()),
        ("LC_TIME".into(), "C".into()),
    ];
    let passthrough = Passthrough::new(
        [
            "TPR_PASSED",
            "MRSM_SQL_LISTED",
            "MRSM_CONFIG",
            "MRSM_PATCH_FILE",
        ]
        .map(String::from),
    );
    assert_eq!(passthrough.names, vec!["TPR_PASSED".to_string()]);
    assert_eq!(passthrough.refused.len(), 3);
    let env = team_env(&launching, &[], &files, &scope, "fp", &passthrough);
    let names: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
    for absent in [
        "MRSM_SQL_ENVDB",
        "MRSM_CONFIG",
        "TPR_SENTINEL_SECRET",
        "MRSM_SQL_LISTED",
        // The launching process's own job context never reaches a team process.
        "MRSM_DAEMON_ID",
    ] {
        assert!(!names.contains(&absent), "{absent}: {names:?}");
    }
    for present in [
        "MRSM_WORKER_EXPECT_VERSION",
        "PATH",
        "TPR_PASSED",
        "LC_TIME",
        "MRSM_ROOT_DIR",
        TEAM_SCOPE_VAR,
    ] {
        assert!(names.contains(&present), "{present}: {names:?}");
    }
    // A job's own context comes from its settings (applied over the launching environment).
    let job = team_env(
        &launching,
        &[
            ("MRSM_DAEMON_ID".into(), "team-job".into()),
            ("TPR_SENTINEL_SECRET".into(), "recorded".into()),
        ],
        &files,
        &scope,
        "fp",
        &passthrough,
    );
    assert!(job.contains(&("MRSM_DAEMON_ID".into(), "team-job".into())));
    assert!(!job.iter().any(|(k, _)| k == "TPR_SENTINEL_SECRET"));
    // The process built from that environment: the team's connector and nothing else.
    let team_process = Config::new(ConfigOptions::with_env(env)).unwrap();
    let wet_attrs = team_process
        .get(&["meerschaum", "connectors", "sql", "wetlands"])
        .unwrap();
    assert_eq!(
        at(&wet_attrs.to_map(), &["password"]).as_str(),
        Some("wet-pw-from-file")
    );
    for label in ["main", "drylands", "envdb", "local"] {
        assert!(
            team_process
                .get(&["meerschaum", "connectors", "sql", label])
                .is_none_or(|v| v.is_null()),
            "{label}"
        );
    }
    assert!(
        team_process
            .get(&["api", "grafana"])
            .is_none_or(|v| at(&v.to_map(), &["admin_password"]).is_null()),
    );
    assert_eq!(
        team_process
            .get(&["meerschaum", "instance"])
            .unwrap()
            .as_str(),
        Some("sql:wetlands")
    );
}

#[test]
fn the_fingerprint_follows_grants_and_passwords() {
    let r = root_with(&[]);
    let mut wet = team("wetlands", true, &[], &[]);
    let connectors = connectors_of(&r.config);
    let scope = TeamScope::of(&wet, &connectors);
    let first = fingerprint(&scope, &team_config(&r.config, &scope));
    // Whatever was looked up in between (defaults merged into memory), the same configuration.
    let _ = r.config.get(&["meerschaum"]);
    let _ = r.config.get(&["system"]);
    assert_eq!(first, fingerprint(&scope, &team_config(&r.config, &scope)));
    wet.set_names("connectors", &["sql:shared".to_string()]);
    let granted = TeamScope::of(&wet, &connectors);
    let second = fingerprint(&granted, &team_config(&r.config, &granted));
    assert_ne!(first, second);
    // A rotated password (the file a reference reads) changes it too.
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(r.root.path().join("wet_secret"), "rotated-password\n").unwrap();
    let rotated = fingerprint(&granted, &team_config(&r.config, &granted));
    assert_ne!(second, rotated);
}

#[test]
fn scope_records_survive_renames_and_deletions() {
    let root = tempfile::tempdir().unwrap();
    let scope = TeamScope {
        team: "Wetlands".into(),
        team_id: Some("abc-123".into()),
        connectors: ["sql:wetlands".to_string()].into_iter().collect(),
        ..TeamScope::default()
    };
    write_scope_record(root.path(), &scope).unwrap();
    assert_eq!(
        scope_key_of(root.path(), "wetlands").as_deref(),
        Some("abc-123")
    );
    assert_eq!(read_scope_record(root.path(), "abc-123").unwrap(), scope);
    let renamed = TeamScope {
        team: "Marshes".into(),
        ..scope.clone()
    };
    write_scope_record(root.path(), &renamed).unwrap();
    assert_eq!(scope_key_of(root.path(), "wetlands"), None);
    assert_eq!(
        scope_key_of(root.path(), "MARSHES").as_deref(),
        Some("abc-123")
    );
    write_scope_record(root.path(), &TeamScope::deleted("Marshes", Some("abc-123"))).unwrap();
    assert_eq!(scope_key_of(root.path(), "marshes"), None);
    let record = read_scope_record(root.path(), "abc-123").unwrap();
    assert!(record.deleted && record.connectors.is_empty());
}

#[test]
fn the_acting_team_is_never_a_union() {
    let wet = team("wetlands", true, &[], &[]);
    let dry = team("drylands", true, &[], &[]);
    let open = team("open", false, &[], &[]);
    let records = vec![wet.clone(), dry.clone(), open.clone()];
    let member = |names: &[&str]| -> Vec<(String, TeamRole)> {
        let mut out = vec![("Everyone".to_string(), TeamRole::Member)];
        out.extend(names.iter().map(|n| (n.to_string(), TeamRole::Member)));
        out
    };
    // Administrators and the open side: no team.
    assert_eq!(
        acting_team(true, &member(&["wetlands"]), &records, None, None),
        None
    );
    assert_eq!(acting_team(false, &member(&[]), &records, None, None), None);
    assert_eq!(
        acting_team(false, &member(&["wetlands", "open"]), &records, None, None),
        None
    );
    // One isolated team.
    assert_eq!(
        acting_team(false, &member(&["wetlands"]), &records, None, None).map(|t| t.name),
        Some("wetlands".into())
    );
    // Several: the object's team when they are in it, else their primary team.
    let both = member(&["wetlands", "drylands"]);
    assert_eq!(
        acting_team(false, &both, &records, Some("wetlands"), Some("drylands")).map(|t| t.name),
        Some("drylands".into())
    );
    assert_eq!(
        acting_team(false, &both, &records, Some("drylands"), Some("open")).map(|t| t.name),
        Some("drylands".into())
    );
    assert_eq!(
        acting_team(false, &both, &records, None, None).map(|t| t.name),
        Some("wetlands".into())
    );
}

#[test]
fn a_team_process_skips_the_roots_patch_directories() {
    let r = root_with(&[]);
    let patch = r.root.path().join("patch_config");
    std::fs::create_dir_all(&patch).unwrap();
    std::fs::write(
        patch.join("meerschaum.yaml"),
        "connectors:\n  sql:\n    leaked:\n      flavor: sqlite\n      database: /tmp/leak.db\n",
    )
    .unwrap();
    let env = vec![
        (
            "MRSM_ROOT_DIR".to_string(),
            r.root.path().display().to_string(),
        ),
        (TEAM_SCOPE_VAR.to_string(), "wetlands".to_string()),
    ];
    let config = Config::new(ConfigOptions::with_env(env)).unwrap();
    assert!(
        config
            .get(&["meerschaum", "connectors", "sql", "leaked"])
            .is_none_or(|v| v.is_null())
    );
    assert!(
        patch.exists(),
        "a team process never consumes the directory"
    );
}

#[test]
fn passthrough_names_never_include_meerschaums_secrets() {
    for refused in [
        "MRSM_CONFIG",
        "MRSM_PATCH",
        "MRSM_CONFIG_FILE",
        "MRSM_PATCH_FILE",
        "MRSM_CONFIG_DIR",
        "MRSM_TEAM_SCOPE",
        "MRSM__COMPOSE_CONFIG",
        "MRSM_SQL_MAIN",
        "MRSM_VALKEY_CACHE",
        "mrsm_sql_main",
        "MRSM_MYTYPE_LABEL",
        "",
        "A=B",
    ] {
        assert!(is_refused(refused), "{refused}");
    }
    for passed in [
        "AWS_PROFILE",
        "MRSM_ROOT_DIR",
        "MRSM_DAEMON_ID",
        "PGSSLMODE",
    ] {
        assert!(!is_refused(passed), "{passed}");
    }
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("config")).unwrap();
    std::fs::write(
        root.path().join("config/system.yaml"),
        "engine:\n  python_team_env_passthrough: [AWS_PROFILE, MRSM_SQL_MAIN, AWS_PROFILE]\n",
    )
    .unwrap();
    let config = Config::new(ConfigOptions::with_env(vec![(
        "MRSM_ROOT_DIR".into(),
        root.path().display().to_string(),
    )]))
    .unwrap();
    let passthrough = Passthrough::from_config(&config);
    assert_eq!(passthrough.names, vec!["AWS_PROFILE".to_string()]);
    assert_eq!(passthrough.refused, vec!["MRSM_SQL_MAIN".to_string()]);
    // Unset: nothing more.
    let empty = Config::new(ConfigOptions::with_env(vec![(
        "MRSM_ROOT_DIR".into(),
        tempfile::tempdir().unwrap().path().display().to_string(),
    )]))
    .unwrap();
    assert_eq!(Passthrough::from_config(&empty), Passthrough::default());
}

/// A team process's Python never reads the server account's user site (outside the team's
/// sandbox: pip fails walking it; and never the team's to import), yet keeps the user site
/// feature on: some distributions (Fedora, the official image) add `/usr/local`'s site-packages,
/// where `meerschaum` is installed, only while it is on. Neither the launching process nor a job's
/// own settings choose the user base.
#[test]
fn a_team_process_keeps_the_user_site_on_but_never_the_servers() {
    let r = root_with(&[]);
    let wet = team("wetlands", true, &[], &[]);
    let scope = TeamScope::of(&wet, &connectors_of(&r.config));
    let config = team_config(&r.config, &scope);
    let files = write_scope_files(&scope_dir(r.root.path(), &scope.key()), &config).unwrap();
    // The server account's home, with a user base of its own.
    let home = tempfile::tempdir().unwrap();
    let host_base = home.path().join(".local");
    let launching = vec![
        ("MRSM_ROOT_DIR".into(), r.root.path().display().to_string()),
        ("HOME".into(), home.path().display().to_string()),
        ("PATH".into(), std::env::var("PATH").unwrap_or_default()),
        ("PYTHONUSERBASE".into(), host_base.display().to_string()),
        ("PYTHONNOUSERSITE".into(), String::new()),
    ];
    let job = vec![("PYTHONUSERBASE".into(), host_base.display().to_string())];
    let env = team_env(
        &launching,
        &job,
        &files,
        &scope,
        "fp",
        &Passthrough::default(),
    );
    let get = |name: &str| -> Vec<&str> {
        env.iter()
            .filter(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .collect()
    };
    assert!(get("PYTHONNOUSERSITE").is_empty(), "{env:?}");
    let base = get(USER_BASE_VAR);
    assert_eq!(base.len(), 1, "{env:?}");
    let base = std::path::Path::new(base[0]);
    assert!(
        base.is_absolute() && base.starts_with(&files.dir),
        "{env:?}"
    );
    assert!(!base.exists());

    // An interpreter started with it: the feature is on, the server's user site is not on
    // `sys.path` (even when it exists).
    let Ok(probe) = std::process::Command::new("python3")
        .args([
            "-c",
            "import site, sys; print(site.ENABLE_USER_SITE); print(site.USER_SITE)",
        ])
        .output()
    else {
        return;
    };
    let host_site = String::from_utf8_lossy(&probe.stdout)
        .lines()
        .nth(1)
        .map(|line| line.replace(&*home.path().to_string_lossy(), ""))
        .unwrap_or_default();
    if !probe.status.success() || host_site.is_empty() {
        return;
    }
    let host_site = home.path().join(host_site.trim_start_matches('/'));
    std::fs::create_dir_all(&host_site).unwrap();
    let output = std::process::Command::new("python3")
        .args([
            "-c",
            "import site, sys; print(site.ENABLE_USER_SITE); print('\\n'.join(sys.path))",
        ])
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)))
        .current_dir(home.path())
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{text}");
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("True"), "{text}");
    assert!(
        lines.all(|path| !std::path::Path::new(path).starts_with(home.path())),
        "{text}"
    );
}

/// 5.1: in a team-scoped process, a key path below a connector the team was not given (`null` in
/// its configuration) is withheld: no default stands in for it (the default `sql:main`'s
/// attributes never come back) and nothing is merged into the configuration. Elsewhere an explicit
/// `null` keeps v4's fallback to the defaults.
#[test]
fn a_withheld_connector_has_no_default_attributes_in_a_team_process() {
    let r = root_with(&[]);
    let wet = team("wetlands", true, &[], &[]);
    let scope = TeamScope::of(&wet, &connectors_of(&r.config));
    let config = team_config(&r.config, &scope);
    let files = write_scope_files(&scope_dir(r.root.path(), &scope.key()), &config).unwrap();
    let launching = vec![("MRSM_ROOT_DIR".into(), r.root.path().display().to_string())];
    let env = team_env(
        &launching,
        &[],
        &files,
        &scope,
        "fp",
        &Passthrough::default(),
    );
    let team_process = Config::new(ConfigOptions::with_env(env)).unwrap();
    assert_eq!(
        team_process.get(&["meerschaum", "connectors", "sql", "main", "port"]),
        None
    );
    assert!(
        team_process
            .get(&["meerschaum", "connectors", "sql", "main"])
            .is_none_or(|v| v.is_null())
    );
    // An absent key still falls back to the defaults (and nothing resurrects `sql:main`).
    assert!(
        team_process
            .get(&["system", "engine", "python_workers"])
            .is_some()
    );
    let _ = team_process.get(&["system", "engine", "tpr_absent"]);
    assert!(
        team_process
            .get(&["meerschaum", "connectors", "sql", "main"])
            .is_none_or(|v| v.is_null())
    );
    // `set_config` is seen at once (nothing is cached).
    let mut snapshot = team_process.snapshot();
    if let Some(Value::Map(m)) = snapshot.get_mut("meerschaum")
        && let Some(Value::Map(c)) = m.get_mut("connectors")
        && let Some(Value::Map(sql)) = c.get_mut("sql")
    {
        sql.insert(
            "wetlands".into(),
            Value::from_json_str(r#"{"flavor": "sqlite", "database": "/tmp/changed.db"}"#).unwrap(),
        );
    }
    team_process.set_config(snapshot);
    assert_eq!(
        team_process
            .get(&["meerschaum", "connectors", "sql", "wetlands", "database"])
            .and_then(|v| v.as_str().map(str::to_string))
            .as_deref(),
        Some("/tmp/changed.db")
    );

    // Not a team process: an explicit `null` keeps v4's fallback to the default attributes.
    let shared = Config::new(ConfigOptions::with_env(vec![(
        "MRSM_ROOT_DIR".into(),
        r.root.path().display().to_string(),
    )]))
    .unwrap();
    let mut snapshot = shared.snapshot();
    if let Some(Value::Map(m)) = snapshot.get_mut("meerschaum")
        && let Some(Value::Map(c)) = m.get_mut("connectors")
        && let Some(Value::Map(sql)) = c.get_mut("sql")
    {
        sql.insert("main".into(), Value::Null);
    }
    shared.set_config(snapshot);
    assert!(
        shared
            .get(&["meerschaum", "connectors", "sql", "main", "port"])
            .is_some()
    );
}
