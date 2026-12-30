//! The SQL guard and reserved connectors: implicit targets, raw internal pipes and definitions
//! never reach hidden or internal tables; connectors reserved for teams.

use super::*;

#[tokio::test]
async fn implicit_targets_cannot_alias_hidden_or_internal_tables() {
    let f = fixture().await;
    let otto = token(&f, "otto").await;
    for keys in [
        ("plugin", "data_temperature"),
        ("mrsm", "users"),
        ("mrsm", "tokens"),
    ] {
        let r = call(&f, "POST", &otto, &url(keys, "/register"), Some(json!({}))).await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{keys:?}: {}", r.text());
    }
    let r = call(
        &f,
        "POST",
        &otto,
        &url(("plugin:ops", "aliased"), "/register"),
        Some(json!({"target": "{{ self.parameters['destination'] }}", "destination": "plugin_data_temperature"})),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
}

#[tokio::test]
async fn raw_internal_pipes_cannot_bypass_their_filtered_routes() {
    let f = fixture().await;
    register(
        &f.instance,
        ("plugin:shared", "raw_engine"),
        json!({"target": "mrsm_engine_nodes"}),
    )
    .await;
    register(
        &f.instance,
        ("plugin:shared", "raw_teams"),
        json!({"target": "mrsm_teams"}),
    )
    .await;
    let (ed, admin) = (token(&f, "ed").await, token(&f, "admin").await);
    for keys in [
        ("plugin:shared", "raw_engine"),
        ("plugin:shared", "raw_teams"),
    ] {
        for suffix in ["/attributes", "/data", "/docs", "/csv", "/rowcount"] {
            let r = get(&f, &ed, &url(keys, suffix)).await;
            assert_eq!(
                r.status,
                StatusCode::NOT_FOUND,
                "{keys:?}{suffix}: {}",
                r.text()
            );
        }
    }
    let r = get(&f, &ed, "/pipes/keys").await;
    assert!(
        !r.text().contains("raw_engine") && !r.text().contains("raw_teams"),
        "{}",
        r.text()
    );
    let r = get(&f, &ed, "/pipes").await;
    assert!(
        !r.text().contains("raw_engine") && !r.text().contains("raw_teams"),
        "{}",
        r.text()
    );
    assert_eq!(
        get(
            &f,
            &admin,
            &url(("plugin:shared", "raw_engine"), "/attributes")
        )
        .await
        .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn definitions_never_reach_hidden_or_internal_tables() {
    let f = fixture_with(|cfg| {
        cfg.allow_multiple_instances = true;
        cfg.allowed_instance_keys = vec![INSTANCE.into(), "sql:main".into()];
    })
    .await;
    let otto = token(&f, "otto").await;
    let mut n = 0;
    let mut try_definition = async |auth: &str, definition: &str| {
        n += 1;
        call(
            &f,
            "POST",
            auth,
            &url(("sql:main", &format!("peek{n}")), "/register"),
            Some(json!({"fetch": {"definition": definition}})),
        )
        .await
    };
    for definition in [
        "SELECT * FROM plugin_data_temperature",
        "SELECT * FROM \"plugin_data_temperature\"",
        "SELECT * FROM [dbo].[plugin_data_temperature]",
        "SELECT * FROM public.Plugin_Data_Temperature",
        "SELECT * FROM `plugin_data_temperature` -- a comment",
        "SELECT * FROM {{ Pipe('plugin:data', 'temperature', instance='sql:fixture') }}",
        "SELECT * FROM mrsm_users",
        "SELECT * FROM \"mrsm_tokens\"",
        "SELECT table_name FROM information_schema.tables",
        "SELECT 'MRSM{meerschaum:connectors:sql:main:database}' AS x",
    ] {
        let r = try_definition(&otto, definition).await;
        assert_eq!(
            r.status,
            StatusCode::FORBIDDEN,
            "{definition}: {}",
            r.text()
        );
    }
    let r = try_definition(&otto, "SELECT * FROM plugin_ops_pressure").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    // A team member reads their team's table.
    let ed = token(&f, "ed").await;
    let r = try_definition(&ed, "SELECT * FROM plugin_data_temperature").await;
    assert!(tuple_of(&r).0, "{}", r.text());
    // A target never names a hidden or internal table.
    for target in ["plugin_data_temperature", "mrsm_users"] {
        let r = call(
            &f,
            "POST",
            &otto,
            &url(("plugin:ops", target), "/register"),
            Some(json!({"target": target})),
        )
        .await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{target}: {}", r.text());
    }
    // Setting a definition needs `pipes:define_sql` (a list naming the 5.0 permissions is taken
    // as written; `pipes:write` alone, as written before 5.0, still grants it).
    let key = key_for(&f, "otto", &["pipes:read", "pipes:register", "pipes:write"]).await;
    let r = try_definition(&key, "SELECT 1 AS one").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(message(&r).contains("pipes:define_sql"), "{}", r.text());
    let r = call(
        &f,
        "POST",
        &key,
        &url(("plugin:ops", "plain"), "/register"),
        Some(json!({})),
    )
    .await;
    assert!(tuple_of(&r).0, "{}", r.text());
    // An edit is checked like a registration.
    let r = call(
        &f,
        "PATCH",
        &otto,
        &url(PRESSURE, "/edit?patch=true"),
        Some(json!({"sql": "SELECT * FROM \"plugin_data_secret\""})),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
}

/// The template keeps its text while the parameter it inserts changes.
#[tokio::test]
async fn an_edit_of_a_parameter_that_a_definition_inserts_is_checked() {
    let f = fixture_with(|cfg| {
        cfg.allow_multiple_instances = true;
        cfg.allowed_instance_keys = vec![INSTANCE.into(), "sql:main".into()];
    })
    .await;
    let otto = token(&f, "otto").await;
    let keys = ("sql:main", "swapped");
    let register = async |keys, parameters| {
        call(&f, "POST", &otto, &url(keys, "/register"), Some(parameters)).await
    };
    let edit = async |auth: &str, parameters| {
        let path = url(keys, "/edit?patch=true");
        call(&f, "PATCH", auth, &path, Some(parameters)).await
    };
    let r = register(
        keys,
        json!({"sql": "{{ self.parameters['q'] }}", "q": "SELECT 1 AS x"}),
    )
    .await;
    assert!(tuple_of(&r).0, "{}", r.text());
    for q in [
        "SELECT * FROM mrsm_users",
        "SELECT * FROM plugin_data_temperature",
        "{{ Pipe('plugin:ops', 'pressure').parameters['q'] }}",
    ] {
        let r = edit(&otto, json!({"q": q})).await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{q}: {}", r.text());
    }
    // It is a change to the definition, so it needs the same permission.
    let key = key_for(&f, "otto", &["pipes:read", "pipes:register", "pipes:write"]).await;
    let r = edit(&key, json!({"q": "SELECT 2 AS x"})).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(message(&r).contains("pipes:define_sql"), "{}", r.text());
    let r = edit(&otto, json!({"q": "SELECT 2 AS x"})).await;
    assert!(tuple_of(&r).0, "{}", r.text());
    // Another pipe's parameters can change without this check.
    for parameters in [
        json!({"sql": "{{ Pipe('plugin:ops', 'pressure').parameters['q'] }}"}),
        json!({"reference": "{{ Pipe('sql:main', 'swapped', instance='sql:fixture') }}"}),
    ] {
        let r = register(("sql:main", "borrowed"), parameters.clone()).await;
        assert_eq!(
            r.status,
            StatusCode::FORBIDDEN,
            "{parameters}: {}",
            r.text()
        );
    }
}

#[tokio::test]
async fn a_target_cannot_change_through_another_pipe() {
    let f = fixture().await;
    let (otto, admin) = (token(&f, "otto").await, token(&f, "admin").await);
    let named = "{{ Pipe('plugin:ops', 'pressure', instance='sql:fixture').target }}";
    let taken = "{{ Pipe('plugin:ops', 'pressure', instance='sql:fixture').parameters['t'] }}";
    let joined = "{{ Pipe('plugin:ops', 'pressure').target }}_users";
    let elsewhere = "{{ Pipe('plugin:ops', 'pressure', instance='sql:other').target }}";
    for (metric, target, saved) in [
        ("named", named, true),
        ("taken", taken, false),
        ("joined", joined, false),
        ("elsewhere", elsewhere, false),
    ] {
        let path = url(("plugin:ops", metric), "/register");
        let r = call(&f, "POST", &otto, &path, Some(json!({"target": target}))).await;
        assert_eq!(r.status == StatusCode::OK, saved, "{metric}: {}", r.text());
    }
    // An administrator may save one. For others it is hidden: it may name any table.
    register(
        &f.instance,
        ("plugin:shared", "taken"),
        json!({"target": taken}),
    )
    .await;
    let path = url(("plugin:shared", "taken"), "/attributes");
    assert_eq!(get(&f, &admin, &path).await.status, StatusCode::OK);
    assert_eq!(get(&f, &otto, &path).await.status, StatusCode::NOT_FOUND);
    let path = url(("plugin:shared", "taken"), "/data");
    let r = call(&f, "POST", &otto, &path, Some(json!([{"id": 1}]))).await;
    assert!(!r.status.is_success(), "{}", r.text());
    // Pipes that share the table of another are visible only as long as that one is.
    let path = url(("plugin:ops", "kid"), "/register");
    let kid = json!({"reference": "Pipe('plugin:ops', 'named')"});
    let r = call(&f, "POST", &otto, &path, Some(kid)).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    // A pipe that only takes settings from it has a table of its own.
    let path = url(("plugin:ops", "settings"), "/register");
    let settings = json!({"reference": "Pipe('plugin:ops', 'pressure')"});
    let r = call(&f, "POST", &otto, &path, Some(settings)).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    for status in [StatusCode::OK, StatusCode::NOT_FOUND] {
        let r = get(&f, &otto, &url(("plugin:ops", "settings"), "/attributes")).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.text());
        for metric in ["named", "kid"] {
            let r = get(&f, &otto, &url(("plugin:ops", metric), "/attributes")).await;
            assert_eq!(r.status, status, "{metric}: {}", r.text());
        }
        let path = url(("plugin:ops", "pressure"), "/edit?patch=true");
        let access = json!({"access": {"owner": "ed", "team": "Data", "visibility": "private"}});
        let r = call(&f, "PATCH", &admin, &path, Some(access)).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    }
}

/// A name that this pipe does not use (its `target` wins), or a `schema`, reaches other pipes
/// through a `reference` or a template.
#[tokio::test]
async fn every_name_of_a_pipe_is_checked() {
    let f = fixture().await;
    let otto = token(&f, "otto").await;
    let plain = "Pipe('plugin:ops', 'pressure')";
    let inline = "Pipe('plugin:ops', 'pressure', parameters={'target': 'mrsm_users'})";
    for (metric, parameters, saved) in [
        ("plain", json!({"reference": plain}), true),
        ("inline", json!({"reference": inline}), false),
        (
            "shadowed",
            json!({"target": "a", "target_name": "{{ self.parameters['b'] }}", "b": "mrsm_users"}),
            false,
        ),
        (
            "schema",
            json!({"schema": "{{ self.parameters['b'] }}", "b": "*/ UNION SELECT 1 /*"}),
            false,
        ),
        (
            "config",
            json!({"target": "{{ self.parameters['b'] }}{{ self.parameters['c'] }}",
            "b": "MRSM", "c": "{meerschaum:instance}", "d": "MRSM{meerschaum:instance}"}),
            false,
        ),
    ] {
        let path = url(("plugin:ops", metric), "/register");
        let r = call(&f, "POST", &otto, &path, Some(parameters)).await;
        assert_eq!(r.status == StatusCode::OK, saved, "{metric}: {}", r.text());
    }
}

#[tokio::test]
async fn a_definition_cannot_become_other_sql_later() {
    let f = fixture_with(|cfg| {
        cfg.allow_multiple_instances = true;
        cfg.allowed_instance_keys = vec![INSTANCE.into(), "sql:main".into()];
    })
    .await;
    let otto = token(&f, "otto").await;
    let table = "{{ Pipe('plugin:ops', 'pressure', instance='sql:main') }}";
    for (metric, parameters, refusal) in [
        (
            "table",
            json!({"sql": format!("SELECT * FROM {table}")}),
            "",
        ),
        (
            "quoted",
            json!({"sql": format!("SELECT 1 AS \"{table}\"")}),
            "inside a quoted name",
        ),
        ("open", json!({"sql": "SELECT 1 AS \"a"}), "ends inside"),
        (
            "config",
            json!({"sql": "SELECT '{{ self.parameters['b'] }}{{ self.parameters['c'] }}'",
            "b": "MRSM", "c": "{meerschaum:instance}", "d": "MRSM{meerschaum:instance}"}),
            "config reference",
        ),
        (
            "nested",
            json!({"sql": "SELECT {{ self.parameters['b'] }}", "b": "{{ self.parameters['c'] }}", "c": 1}),
            "does not resolve",
        ),
        (
            "empty",
            json!({"fetch": {"definition": "{{ self.parameters['b'] }}"}, "b": "",
            "reference": "Pipe('plugin:ops', 'pressure')"}),
            "of its own",
        ),
    ] {
        let path = url(("sql:main", metric), "/register");
        let r = call(&f, "POST", &otto, &path, Some(parameters)).await;
        assert_eq!(
            r.status == StatusCode::OK,
            refusal.is_empty(),
            "{metric}: {}",
            r.text()
        );
        assert!(r.text().contains(refusal), "{metric}: {}", r.text());
    }
}

#[tokio::test]
async fn definitions_use_the_sources_visibility_byte_limit_and_instance_policy() {
    let mut f = fixture_with(|cfg| {
        cfg.allow_multiple_instances = true;
        cfg.allowed_instance_keys = vec![INSTANCE.into(), "sql:other".into()];
    })
    .await;
    let other = Arc::new(MemoryInstance::new("other").with_identifier_byte_limit(63));
    register(
        &other,
        LEGACY,
        json!({"access": {"owner": "ed", "visibility": "private"}}),
    )
    .await;
    register(&other, PUBLIC, json!({})).await;
    let unicode = "界".repeat(21);
    register(
        &other,
        ("plugin:source", "unicode"),
        json!({"target": unicode, "access": {"owner": "ed", "visibility": "private"}}),
    )
    .await;
    let resolver = Arc::new(Instances(vec![("sql:other".into(), other)]));
    f.state = AppState::builder((*f.state.config).clone(), f.instance.clone())
        .secret(SECRET.to_vec())
        .resolver(resolver.clone())
        .build()
        .unwrap();
    f.app = meerschaum_server::app(f.state.clone());
    f.mcp = McpServer::for_state(&f.state).with_backend(Arc::new(Mcp::default()));
    let otto = token(&f, "otto").await;
    // The same table on the destination is public, including as a visible template reference.
    for (metric, definition) in [
        ("raw", "SELECT * FROM plugin_shared_legacy".to_string()),
        (
            "resolved",
            "SELECT * FROM {{ Pipe('plugin:shared', 'legacy', instance='sql:fixture') }}"
                .to_string(),
        ),
        (
            "unicode",
            format!("SELECT * FROM \"public\".\"{unicode}different_suffix\""),
        ),
    ] {
        let r = call(
            &f,
            "POST",
            &otto,
            &url(("sql:other", metric), "/register"),
            Some(json!({"fetch": {"definition": definition}})),
        )
        .await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{metric}: {}", r.text());
        assert!(message(&r).contains("cannot see"), "{metric}: {}", r.text());
    }
    let r = call(
        &f,
        "POST",
        &otto,
        &url(("sql:other", "allowed"), "/register"),
        Some(json!({"fetch": {"definition": "SELECT * FROM plugin_ops_public"}})),
    )
    .await;
    assert!(tuple_of(&r).0, "{}", r.text());
    // A destination target is checked against the destination, even if it is private only at source.
    let r = call(
        &f,
        "POST",
        &otto,
        &url(("sql:other", "destination_target"), "/register"),
        Some(json!({"target": "plugin_shared_legacy", "fetch": {"definition": "SELECT * FROM plugin_ops_public"}})),
    )
    .await;
    assert!(tuple_of(&r).0, "{}", r.text());
    // MCP registration shares the same source guard.
    let r = register_mcp_pipe(
        &f,
        &otto,
        json!({"connector_keys": "sql:other", "metric_key": "mcp_source", "parameters": {
            "fetch": {"definition": "SELECT * FROM plugin_shared_legacy"}
        }}),
    )
    .await;
    assert!(r.as_ref().is_err_and(|e| e.contains("cannot see")), "{r:?}");
    let narrow_admin = key_for(
        &f,
        "admin",
        &["pipes:read", "pipes:write", "pipes:register"],
    )
    .await;
    let r = call(
        &f,
        "POST",
        &narrow_admin,
        &url(("sql:other", "narrow_admin"), "/register"),
        Some(json!({"fetch": {"definition": "SELECT 1"}})),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(message(&r).contains("pipes:define_sql"), "{}", r.text());
    let mut cfg = (*f.state.config).clone();
    cfg.allowed_instance_keys = vec![INSTANCE.into()];
    f.state = AppState::builder(cfg, f.instance.clone())
        .secret(SECRET.to_vec())
        .resolver(resolver)
        .build()
        .unwrap();
    f.app = meerschaum_server::app(f.state.clone());
    let admin = token(&f, "admin").await;
    for auth in [&otto, &admin] {
        let r = call(
            &f,
            "POST",
            auth,
            &url(("sql:other", "unserved_source"), "/register"),
            Some(json!({"fetch": {"definition": "SELECT 1"}})),
        )
        .await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
        assert!(
            message(&r).contains("allowed instances patterns"),
            "{}",
            r.text()
        );
    }
}

#[tokio::test]
async fn a_connector_reserved_for_teams_serves_only_their_pipes() {
    let f = fixture().await;
    let (ed, otto, admin) = (
        token(&f, "ed").await,
        token(&f, "otto").await,
        token(&f, "admin").await,
    );
    let sql_labels = |r: Resp| -> Vec<String> {
        r.json()["sql"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(sql_labels(get(&f, &otto, "/connectors").await), ["main"]);
    assert_eq!(
        sql_labels(get(&f, &ed, "/connectors").await),
        ["main", "secure"]
    );
    let r = call(
        &f,
        "POST",
        &otto,
        &url(("sql:secure", "x"), "/register"),
        Some(json!({})),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(message(&r).contains("reserved"), "{}", r.text());
    let r = call(
        &f,
        "POST",
        &ed,
        &url(("sql:secure", "y"), "/register"),
        Some(json!({})),
    )
    .await;
    assert!(tuple_of(&r).0, "{}", r.text());
    assert_eq!(stored_access(&f, ("sql:secure", "y"))["team"], "Data");
    // Its pipes stay with the team.
    let r = call(
        &f,
        "PATCH",
        &ed,
        &url(("sql:secure", "y"), "/access"),
        Some(json!({"team": null})),
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text());
    assert!(message(&r).contains("'Data'"), "{}", r.text());
    let r = call(
        &f,
        "PATCH",
        &admin,
        &url(("sql:secure", "y"), "/access"),
        Some(json!({"team": null})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
}
