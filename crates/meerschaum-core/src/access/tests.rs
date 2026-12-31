//! Every rule of the access model.

use super::*;

#[test]
fn execution_team_boundary_precedes_ownership_membership_and_administration() {
    let mut caller = Principal::new(
        "alice",
        false,
        all_permissions(),
        vec![
            ("Harbor".into(), TeamRole::Member),
            ("Forest".into(), TeamRole::Manager),
            (EVERYONE.into(), TeamRole::Manager),
        ],
    )
    .within_team("harbor");
    let local = PipeAccess::parse(
        &map(r#"{"owner":"alice","team":"Harbor","visibility":"private"}"#).into(),
    )
    .unwrap();
    let mut foreign = local.clone();
    foreign.team = Some("Forest".into());
    assert!(can_see(&caller, &local, &[]));
    assert!(can_edit(&caller, &local, &[]));
    assert!(!can_see(&caller, &foreign, &[]));
    assert!(!can_edit(&caller, &foreign, &[]));
    assert!(!can_manage_access(&caller, &foreign, &[]));
    assert!(!can_lock(&caller, &foreign, &[]));
    assert!(check_access_change(&caller, &local, &foreign, &[]).is_err());
    assert!(!caller.is_member(Some("Forest")));
    assert!(!caller.is_member(None));
    let job = crate::job_access::JobAccess {
        owner: Some("alice".into()),
        team: Some("Forest".into()),
        private: true,
    };
    assert!(!crate::job_access::can_see_job(&caller, &job));
    // Even a mismatched raw administrator flag cannot bypass the object boundary.
    caller.is_admin = true;
    assert!(!can_see(&caller, &foreign, &[]));
    assert!(!crate::job_access::can_see_job(&caller, &job));
    assert!(!can_manage_team(&caller, "Forest"));
    assert!(!can_administer_teams(&caller));
    assert!(check_access_change(&caller, &local, &foreign, &[]).is_err());
    assert!(!can_use_connector(&caller, Some(&["Forest".into()])));
    let scoped_admin = Principal::admin("admin").within_team("Harbor");
    assert!(!scoped_admin.is_admin);
    let everyone = Principal::new(
        "alice",
        false,
        Default::default(),
        vec![(EVERYONE.into(), TeamRole::Member)],
    )
    .within_team(EVERYONE);
    assert!(everyone.is_member(None));
    assert!(!everyone.is_member(Some("Harbor")));
}

fn set(names: &[&str]) -> Permissions {
    names.iter().map(|n| n.to_string()).collect()
}

fn map(json: &str) -> Map {
    Value::from_json_str(json).unwrap().to_map()
}

fn teams(items: &[(&str, TeamRole)]) -> Vec<(String, TeamRole)> {
    items.iter().map(|(n, r)| (n.to_string(), *r)).collect()
}

fn user(name: &str, permissions: &[&str], items: &[(&str, TeamRole)]) -> Principal {
    Principal::new(name, false, set(permissions), teams(items))
}

fn pipe(ck: &str, mk: &str, lk: Option<&str>) -> Pipe {
    Pipe::builder(ck, mk)
        .location(lk)
        .instance("sql:main")
        .build()
        .unwrap()
}

#[test]
fn permissions_match_the_static_scopes() {
    assert_eq!(
        static_config().scope_names(),
        ALL_PERMISSIONS
            .iter()
            .map(|p| p.to_string())
            .collect::<Vec<_>>()
    );
    for p in ALL_PERMISSIONS {
        assert!(permission_description(p).is_some(), "{p}");
    }
    assert_eq!(all_permissions().len(), 26);
    assert_eq!(Permission::WEBTERM_USE, "webterm:use");
    assert_eq!(Permission::PIPES_REGISTER, "pipes:register");
    assert_eq!(Permission::PIPES_DEFINE_SQL, "pipes:define_sql");
}

#[test]
fn role_presets() {
    let viewer = Role::Viewer.permissions();
    let editor = Role::Editor.permissions();
    let operator = Role::Operator.permissions();
    // Each preset contains the one before it.
    assert!(viewer.is_subset(&editor));
    assert!(editor.is_subset(&operator));
    assert!(operator.is_subset(&Role::Admin.permissions()));
    assert_eq!(Role::Admin.permissions(), all_permissions());
    assert!(Role::Custom.permissions().is_empty());

    // Viewer: reads pipes, jobs, logs, plugins, connectors; its own account.
    for p in [
        "pipes:read",
        "jobs:read",
        "logs:read",
        "plugins:read",
        "connectors:read",
        "users:read",
        "users:write",
    ] {
        assert!(viewer.contains(p), "{p}");
    }
    for p in ["pipes:write", "sql:read", "actions:execute", "webterm:use"] {
        assert!(!viewer.contains(p), "{p}");
    }
    // Editor: registers, edits and syncs pipes (SQL included), starts jobs, reads SQL.
    for p in [
        "pipes:write",
        "pipes:register",
        "pipes:define_sql",
        "jobs:execute",
        "sql:read",
    ] {
        assert!(editor.contains(p), "{p}");
    }
    for p in [
        "actions:execute",
        "webterm:use",
        "jobs:write",
        "jobs:stop",
        "pipes:drop",
        "pipes:delete",
        "users:register",
    ] {
        assert!(!editor.contains(p), "{p}");
    }
    // Operator: actions, the web terminal, every job control.
    for p in [
        "actions:execute",
        "webterm:use",
        "jobs:write",
        "jobs:stop",
        "jobs:pause",
        "jobs:delete",
    ] {
        assert!(operator.contains(p), "{p}");
    }
    for p in [
        "users:register",
        "users:delete",
        "instance:chain",
        "pipes:drop",
    ] {
        assert!(!operator.contains(p), "{p}");
    }
    assert_eq!(Role::parse(" Editor "), Some(Role::Editor));
    assert_eq!(Role::parse("nope"), None);
    assert_eq!(Role::matching(&editor), Some(Role::Editor));
    assert_eq!(Role::matching(&all_permissions()), None);
}

#[test]
fn default_role_resolution() {
    assert_eq!(resolve_default_role(None, None), Role::Editor);
    assert_eq!(resolve_default_role(Some("viewer"), None), Role::Viewer);
    assert_eq!(
        resolve_default_role(Some("Operator"), Some(false)),
        Role::Operator
    );
    // v4's key set explicitly to true: actions for everyone, so `operator`.
    assert_eq!(resolve_default_role(None, Some(true)), Role::Operator);
    assert_eq!(resolve_default_role(None, Some(false)), Role::Editor);
    // An explicit default role wins over the v4 key.
    assert_eq!(
        resolve_default_role(Some("viewer"), Some(true)),
        Role::Viewer
    );
    // A value naming no default role gives the least permissions.
    assert_eq!(resolve_default_role(Some("admin"), None), Role::Viewer);
    assert_eq!(resolve_default_role(Some("editer"), None), Role::Viewer);
    assert_eq!(resolve_default_role(Some("  "), None), Role::Editor);
}

#[test]
fn effective_permissions_rules() {
    let none: Option<&[String]> = None;
    // Administrators hold everything.
    assert_eq!(
        effective_permissions(
            Some("admin"),
            Some(&["pipes:read".to_string()]),
            Role::Viewer
        ),
        all_permissions()
    );
    // No explicit scopes: the default role.
    assert_eq!(
        effective_permissions(None, none, Role::Viewer),
        Role::Viewer.permissions()
    );
    assert_eq!(
        effective_permissions(Some("user"), none, Role::Editor),
        Role::Editor.permissions()
    );
    // Explicit scopes as listed (a list naming a 5.0 permission is taken as written).
    let explicit = vec!["pipes:read".to_string(), "webterm:use".to_string()];
    assert_eq!(
        effective_permissions(None, Some(&explicit), Role::Operator),
        set(&["pipes:read", "webterm:use"])
    );
    // `*` is every permission.
    assert_eq!(
        effective_permissions(None, Some(&["*".to_string()]), Role::Viewer),
        all_permissions()
    );
    // An explicit empty list revokes every permission, regardless of the default role.
    let empty: Vec<String> = vec![];
    assert_eq!(
        effective_permissions(None, Some(&empty), Role::Operator),
        Permissions::new()
    );
}

#[test]
fn legacy_scope_lists_keep_what_they_allowed() {
    let v4 = ["pipes:read", "pipes:write", "actions:execute"];
    let expanded = expand_legacy_scopes(&v4);
    for p in [
        "pipes:read",
        "pipes:write",
        "pipes:register",
        "pipes:define_sql",
        "actions:execute",
        "webterm:use",
    ] {
        assert!(expanded.contains(p), "{p}");
    }
    // A 5.0 list is exact: `pipes:write` without `pipes:register` cannot register.
    let new = ["pipes:write", "webterm:use"];
    assert_eq!(expand_legacy_scopes(&new), set(&new));
    assert!(expand_legacy_scopes(&["pipes:read"]).len() == 1);
}

#[test]
fn stored_user_records() {
    // New permission grids are exact even when they name no new permissions. Old v4
    // scopes-only records retain their aliases; adding a role marks a current grid.
    for scope in [Permission::PIPES_WRITE, Permission::ACTIONS_EXECUTE] {
        let attrs = attributes_with_permissions(&Map::new(), &[scope]);
        assert_eq!(
            user_permissions(None, Some(&attrs), Role::Operator),
            set(&[scope])
        );
        assert_eq!(user_role(None, Some(&attrs), Role::Operator), Role::Custom);
    }
    for json in [
        r#"{"scopes": []}"#,
        r#"{"role": "operator", "scopes": "[]"}"#,
    ] {
        let attrs = map(json);
        assert!(user_permissions(None, Some(&attrs), Role::Operator).is_empty());
        assert_eq!(user_role(None, Some(&attrs), Role::Operator), Role::Custom);
    }
    // No attributes: the default role.
    assert_eq!(
        user_permissions(None, None, Role::Editor),
        Role::Editor.permissions()
    );
    assert_eq!(user_role(None, None, Role::Editor), Role::Editor);
    // A stored role.
    let attrs = map(r#"{"role": "viewer"}"#);
    assert_eq!(user_role(None, Some(&attrs), Role::Operator), Role::Viewer);
    assert_eq!(
        user_permissions(None, Some(&attrs), Role::Operator),
        Role::Viewer.permissions()
    );
    // A stored `admin` role is not the admin type.
    let attrs = map(r#"{"role": "admin"}"#);
    assert_eq!(user_role(None, Some(&attrs), Role::Viewer), Role::Viewer);
    assert_eq!(user_role(Some("admin"), None, Role::Viewer), Role::Admin);
    // Explicit scopes win, and name their preset when they equal one.
    let attrs = attributes_with_permissions(
        &Map::new(),
        &ordered_permissions(&Role::Operator.permissions()),
    );
    assert_eq!(user_role(None, Some(&attrs), Role::Viewer), Role::Operator);
    let attrs = map(r#"{"scopes": ["pipes:read", "sql:read"]}"#);
    assert_eq!(user_role(None, Some(&attrs), Role::Viewer), Role::Custom);
    assert_eq!(
        user_permissions(None, Some(&attrs), Role::Operator),
        set(&["pipes:read", "sql:read"])
    );
    // Scopes stored as JSON text (an instance that returns the column as text).
    let attrs = map(r#"{"scopes": "[\"pipes:read\"]"}"#);
    assert_eq!(
        user_permissions(None, Some(&attrs), Role::Operator),
        set(&["pipes:read"])
    );
    // Choosing a preset drops explicit scopes.
    let with_role =
        attributes_with_role(&map(r#"{"scopes": ["pipes:read"], "x": 1}"#), Role::Editor);
    assert_eq!(with_role.get("role"), Some(&Value::Str("editor".into())));
    assert!(!with_role.contains_key("scopes"));
    assert_eq!(with_role.get("x"), Some(&Value::Int(1)));
    let custom =
        attributes_with_permissions(&Map::new(), &["sql:read", "pipes:read", "zzz:plugin"]);
    assert_eq!(
        custom.get("scopes"),
        Some(&Value::from_json_str(r#"["pipes:read", "sql:read", "zzz:plugin"]"#).unwrap())
    );
    assert_eq!(custom.get("role"), Some(&Value::Str("custom".into())));
}

#[test]
fn tokens_never_exceed_their_user() {
    let user = Role::Editor.permissions();
    // A token with every scope holds only its user's.
    assert_eq!(token_permissions(&ALL_PERMISSIONS, &user), user);
    assert_eq!(token_permissions(&["*"], &user), user);
    // A narrower token stays narrow.
    assert_eq!(
        token_permissions(&["pipes:read"], &user),
        set(&["pipes:read"])
    );
    // A pre-5.0 token with `pipes:write` may still register for an Editor.
    assert!(token_permissions(&["pipes:write"], &user).contains("pipes:register"));
    // But not for a Viewer.
    assert!(token_permissions(&["pipes:write"], &Role::Viewer.permissions()).is_empty());
}

#[test]
fn team_names_and_records() {
    assert!(valid_team_name("data-eng").success);
    assert!(valid_team_name("ops.team@x").success);
    assert!(!valid_team_name("").success);
    assert!(!valid_team_name(&"x".repeat(61)).success);
    assert!(!valid_team_name("has space").success);
    let everyone = valid_team_name("everyone");
    assert!(!everyone.success);
    assert!(everyone.message.contains("built-in"));

    assert!(is_everyone(None));
    assert!(is_everyone(Some(" EVERYONE ")));
    assert!(!is_everyone(Some("ops")));
    assert!(same_team(Some("Ops"), Some("ops")));
    assert!(same_team(None, Some("Everyone")));
    assert!(!same_team(None, Some("ops")));
    assert_eq!(normalize_team(Some("Everyone")), None);
    assert_eq!(normalize_team(Some(" ops ")), Some("ops".into()));

    let mut team = Team::new("ops");
    team.add_member("alice", TeamRole::Manager);
    team.add_member("bob", TeamRole::Member);
    assert_eq!(team.managers(), vec!["alice".to_string()]);
    assert_eq!(
        team.member_names(),
        vec!["alice".to_string(), "bob".to_string()]
    );
    assert_eq!(team.role_of("bob"), Some(TeamRole::Member));
    assert_eq!(team.role_of("carol"), None);
    let round = Team::from_value(&team.to_value()).unwrap();
    assert_eq!(round, team);
    assert!(team.remove_member("bob"));
    assert!(!team.remove_member("bob"));

    // Everyone: every user is a member.
    let everyone = Team::everyone();
    assert!(everyone.is_everyone());
    assert_eq!(everyone.role_of("anyone"), Some(TeamRole::Member));

    // Members stored as a list, as `{username, role}` maps, or as JSON text.
    let listed = parse_members(Some(
        &Value::from_json_str(r#"["a", {"username": "b", "role": "manager"}]"#).unwrap(),
    ));
    assert_eq!(listed.get("a"), Some(&TeamRole::Member));
    assert_eq!(listed.get("b"), Some(&TeamRole::Manager));
    let text = parse_members(Some(&Value::Str(r#"{"c": "manager"}"#.into())));
    assert_eq!(text.get("c"), Some(&TeamRole::Manager));
    let from_row = Team::from_value(
        &Value::from_json_str(
            r#"{"team_id": "x", "name": "t1", "members": "{\"d\": \"member\"}"}"#,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(from_row.id.as_deref(), Some("x"));
    assert_eq!(from_row.role_of("d"), Some(TeamRole::Member));
    assert!(Team::from_value(&Value::from_json_str(r#"{"name": " "}"#).unwrap()).is_none());
}

#[test]
fn primary_teams() {
    let mine = teams(&[
        ("Everyone", TeamRole::Member),
        ("ops", TeamRole::Member),
        ("data", TeamRole::Manager),
    ]);
    // Default: the first team other than Everyone.
    assert_eq!(primary_team(None, &mine), "ops");
    // A stored team the user is in.
    assert_eq!(
        primary_team(Some(&map(r#"{"primary_team": "DATA"}"#)), &mine),
        "data"
    );
    // A stored team the user left falls back.
    assert_eq!(
        primary_team(Some(&map(r#"{"primary_team": "gone"}"#)), &mine),
        "ops"
    );
    assert_eq!(
        primary_team(Some(&map(r#"{"primary_team": "Everyone"}"#)), &mine),
        "Everyone"
    );
    // Only Everyone.
    assert_eq!(
        primary_team(None, &teams(&[("Everyone", TeamRole::Member)])),
        "Everyone"
    );
    assert_eq!(primary_team(None, &[]), "Everyone");
}

#[test]
fn pipe_access_parsing() {
    // No key: the default (Everyone, team, team).
    let default = PipeAccess::from_parameters(&Map::new());
    assert!(default.is_default());
    assert_eq!(default.team_name(), "Everyone");
    let access = PipeAccess::from_parameters(&map(
        r#"{"access": {"owner": "alice", "team": "ops", "visibility": "private", "edit": "owner"}}"#,
    ));
    assert_eq!(access.owner.as_deref(), Some("alice"));
    assert_eq!(access.team.as_deref(), Some("ops"));
    assert_eq!(access.visibility, Visibility::Private);
    assert_eq!(access.edit, EditMode::Owner);
    assert_eq!(PipeAccess::from_value(Some(&access.to_value())), access);
    // `Everyone` is stored as null.
    let everyone = PipeAccess::from_value(Some(&map(r#"{"team": "Everyone"}"#).into_value()));
    assert_eq!(everyone.team, None);
    assert_eq!(
        PipeAccess {
            team: Some("Everyone".into()),
            ..Default::default()
        }
        .to_value()
        .get("team"),
        Some(&Value::Null)
    );
    // A typo never opens a pipe wider than intended.
    let typo = PipeAccess::from_value(Some(
        &map(r#"{"visibility": "privat", "edit": "onwer"}"#).into_value(),
    ));
    assert_eq!(typo.visibility, Visibility::Private);
    assert_eq!(typo.edit, EditMode::Owner);
    // Writers are strict.
    assert!(PipeAccess::parse(&map(r#"{"visibility": "privat"}"#).into_value()).is_err());
    assert!(PipeAccess::parse(&map(r#"{"edit": "nobody"}"#).into_value()).is_err());
    assert!(PipeAccess::parse(&map(r#"{"colour": "red"}"#).into_value()).is_err());
    assert!(PipeAccess::parse(&Value::Str("team".into())).is_err());
    assert_eq!(
        PipeAccess::parse(&map(r#"{"visibility": "everyone"}"#).into_value())
            .unwrap()
            .visibility,
        Visibility::Everyone
    );
    assert_eq!(
        PipeAccess::parse(&Value::Null).unwrap(),
        PipeAccess::default()
    );
    let params = parameters_with_access(&map(r#"{"columns": {}}"#), Some(&access));
    assert_eq!(PipeAccess::from_parameters(&params), access);
    assert!(!parameters_with_access(&params, None).contains_key("access"));
}

trait IntoValue {
    fn into_value(self) -> Value;
}

impl IntoValue for Map {
    fn into_value(self) -> Value {
        Value::Map(self)
    }
}

#[test]
fn locks_parsing_and_changes() {
    let none = Locks::from_parameters(&Map::new());
    assert!(none.is_empty());
    let locks = Locks::from_parameters(&map(r#"{"locks": ["sync", "DROP", "nope"]}"#));
    assert!(locks.contains(Lock::Sync));
    assert!(locks.contains(Lock::Drop));
    assert!(!locks.contains(Lock::Clear));
    assert_eq!(locks.unknown(), &["nope".to_string()]);
    assert_eq!(locks.names(), vec!["sync", "drop"]);
    // `all` covers every kind.
    let all = Locks::from_parameters(&map(r#"{"locks": ["all"]}"#));
    for kind in Lock::KINDS {
        assert!(all.contains(kind));
    }
    assert_eq!(Locks::from_value(Some(&Value::Bool(true))), Locks::all());
    assert!(Locks::from_value(Some(&Value::Bool(false))).is_empty());
    assert_eq!(
        Locks::from_value(Some(&Value::Str("sync, clear".into()))).names(),
        vec!["sync", "clear"]
    );
    assert_eq!(
        Locks::from_value(Some(&Value::Str(r#"["delete"]"#.into()))).names(),
        vec!["delete"]
    );
    // Typed lists are strict; empty is `all`.
    assert_eq!(
        Locks::parse_list("drop,sync").unwrap().names(),
        vec!["sync", "drop"]
    );
    assert_eq!(Locks::parse_list("").unwrap(), Locks::all());
    let err = Locks::parse_list("drop,syn").unwrap_err();
    assert!(err.contains("'syn'"), "{err}");
    // Adding and removing.
    let sync = Locks::of(&[Lock::Sync]);
    assert_eq!(
        sync.with(&Locks::of(&[Lock::Drop])).names(),
        vec!["sync", "drop"]
    );
    assert_eq!(sync.with(&Locks::all()), Locks::all());
    assert_eq!(
        all.without(&sync).names(),
        vec!["parameters", "clear", "drop", "delete"]
    );
    assert!(all.without(&Locks::all()).is_empty());
    assert_eq!(all.without(&Locks::new()), Locks::all());
    assert!(sync.without(&sync).is_empty());
    let params = parameters_with_locks(&Map::new(), &sync);
    assert_eq!(
        params.get("locks"),
        Some(&Value::from_json_str(r#"["sync"]"#).unwrap())
    );
    assert!(!parameters_with_locks(&params, &Locks::new()).contains_key("locks"));
}

#[test]
fn every_write_is_refused_by_its_locks() {
    let cases: [(LockOp, &[Lock]); 10] = [
        (LockOp::EditParameters, &[Lock::Parameters]),
        (LockOp::Sync, &[Lock::Sync]),
        (LockOp::Replace, &[Lock::Sync, Lock::Clear]),
        (LockOp::Deduplicate, &[Lock::Sync]),
        (LockOp::Clear, &[Lock::Clear]),
        (LockOp::Drop, &[Lock::Drop]),
        (LockOp::Flush, &[Lock::Sync, Lock::Clear, Lock::Drop]),
        (LockOp::Schema, &[Lock::Drop]),
        (LockOp::Delete, &[Lock::Delete]),
        (LockOp::DeleteAndDrop, &[Lock::Drop, Lock::Delete]),
    ];
    for (op, refusing) in cases {
        assert!(check_lock(&Locks::new(), op).is_ok(), "{op}");
        assert!(check_lock(&Locks::all(), op).is_err(), "{op}");
        for kind in Lock::KINDS {
            let result = check_lock(&Locks::of(&[kind]), op);
            assert_eq!(
                result.is_err(),
                refusing.contains(&kind),
                "{op} under {kind}"
            );
        }
    }
    // A lock kind converts to the write it refuses.
    assert!(check_lock(&Locks::of(&[Lock::Sync]), Lock::Sync).is_err());
    assert!(check_lock(&Locks::of(&[Lock::Sync]), Lock::Clear).is_ok());
    assert_eq!(
        check_lock(&Locks::of(&[Lock::Sync, Lock::Clear]), LockOp::Replace).unwrap_err(),
        "it is locked (sync, clear)"
    );
    assert_eq!(
        check_lock(&Locks::all(), LockOp::Sync).unwrap_err(),
        "it is locked (all)"
    );
    assert_eq!(LockOp::parse("verify"), Some(LockOp::Sync));
    assert_eq!(LockOp::parse("schema"), Some(LockOp::Schema));
}

#[test]
fn refusal_messages_name_the_pipe_the_lock_and_the_unlock() {
    let p = pipe("sql:main", "weather", None);
    let msg = lock_refusal(&p, &Locks::of(&[Lock::Sync]), LockOp::Sync).unwrap();
    assert!(
        msg.starts_with("Cannot sync Pipe('sql:main', 'weather'"),
        "{msg}"
    );
    assert!(msg.contains("it is locked (sync)"), "{msg}");
    assert!(
        msg.contains("`mrsm unlock pipes -c sql:main -m weather"),
        "{msg}"
    );
    assert!(msg.contains("--locks sync`"), "{msg}");
    assert!(msg.contains("Manage > Locks"), "{msg}");
    assert!(is_lock_refusal(&msg));
    assert!(!is_lock_refusal("Failed to sync."));
    // Under `all`, the command unlocks what this write needs.
    let p = pipe("plugin:noaa", "temp", Some("atl"));
    let msg = lock_refusal(&p, &Locks::all(), LockOp::Replace).unwrap();
    assert!(msg.contains("it is locked (all)"), "{msg}");
    assert!(msg.contains("-l atl"), "{msg}");
    assert!(msg.contains("--locks sync,clear`"), "{msg}");
    assert!(lock_refusal(&p, &Locks::of(&[Lock::Delete]), LockOp::Sync).is_none());
    let cmd = unlock_command(&pipe("a", "b", None), &[]);
    assert_eq!(cmd, "mrsm unlock pipes -c a -m b");
}

#[test]
fn parameter_lock_allows_lock_changes_only() {
    let old = map(r#"{"columns": {"datetime": "ts"}, "locks": ["parameters"]}"#);
    let locked = Locks::from_parameters(&old);
    // Changing `locks` itself.
    let unlock = map(r#"{"columns": {"datetime": "ts"}, "locks": []}"#);
    assert!(parameters_edit_allowed(&old, &unlock, &locked, false));
    // Any other change.
    let edit = map(r#"{"columns": {"datetime": "dt"}, "locks": ["parameters"]}"#);
    assert!(!parameters_edit_allowed(&old, &edit, &locked, false));
    let access =
        map(r#"{"columns": {"datetime": "ts"}, "locks": ["parameters"], "access": {"team": "x"}}"#);
    assert!(!parameters_edit_allowed(&old, &access, &locked, false));
    // Team and user maintenance may move `access`.
    assert!(parameters_edit_allowed(&old, &access, &locked, true));
    // Removing a key is a change.
    let removed = map(r#"{"locks": ["parameters"]}"#);
    assert!(!parameters_edit_allowed(&old, &removed, &locked, false));
    // Without the lock anything goes.
    assert!(parameters_edit_allowed(
        &old,
        &edit,
        &Locks::of(&[Lock::Sync]),
        false
    ));
    assert_eq!(
        changed_parameter_keys(&old, &removed, &[]),
        vec!["columns".to_string()]
    );
    assert_eq!(
        changed_parameter_keys(&old, &edit, &[]),
        vec!["columns".to_string()]
    );
}

#[test]
fn visibility_and_edit_rules() {
    let admin = Principal::admin("root");
    let alice = user(
        "alice",
        &["pipes:read", "pipes:write"],
        &[("Everyone", TeamRole::Member), ("ops", TeamRole::Member)],
    );
    let manager = user("mia", &["pipes:read"], &[("ops", TeamRole::Manager)]);
    let other = user("otto", &["pipes:read"], &[("data", TeamRole::Member)]);
    let owner = user("olga", &["pipes:read"], &[]);

    // The default: everyone sees and edits.
    let open = PipeAccess::default();
    for p in [&admin, &alice, &manager, &other, &owner] {
        assert!(can_see(p, &open, &[]), "{}", p.username);
        assert!(can_edit(p, &open, &[]), "{}", p.username);
    }
    // Only Everyone's managers and admins manage the default pipe's access.
    assert!(can_manage_access(&admin, &open, &[]));
    assert!(!can_manage_access(&alice, &open, &[]));
    let everyone_manager = user("eve", &[], &[("Everyone", TeamRole::Manager)]);
    assert!(can_manage_access(&everyone_manager, &open, &[]));

    // Team visibility: the team's members and the owner.
    let team = PipeAccess {
        owner: Some("olga".into()),
        team: Some("OPS".into()),
        ..Default::default()
    };
    assert!(can_see(&alice, &team, &[]));
    assert!(can_see(&manager, &team, &[]));
    assert!(can_see(&owner, &team, &[]));
    assert!(can_see(&admin, &team, &[]));
    assert!(!can_see(&other, &team, &[]));
    assert!(can_edit(&alice, &team, &[]));
    assert!(!can_edit(&other, &team, &[]));

    // Private: the owner, the team's managers and admins.
    let private = PipeAccess {
        visibility: Visibility::Private,
        ..team.clone()
    };
    assert!(!can_see(&alice, &private, &[]));
    assert!(can_see(&manager, &private, &[]));
    assert!(can_see(&owner, &private, &[]));
    assert!(can_see(&admin, &private, &[]));
    assert!(!can_see(&other, &private, &[]));

    // Everyone: every user sees it; edit `team` lets anyone who sees it change it.
    let public = PipeAccess {
        visibility: Visibility::Everyone,
        ..team.clone()
    };
    assert!(can_see(&other, &public, &[]));
    assert!(can_edit(&other, &public, &[]));

    // Edit `owner`: the owner, the team's managers and admins.
    let owner_only = PipeAccess {
        edit: EditMode::Owner,
        ..public.clone()
    };
    assert!(can_see(&other, &owner_only, &[]));
    assert!(!can_edit(&other, &owner_only, &[]));
    assert!(!can_edit(&alice, &owner_only, &[]));
    assert!(can_edit(&manager, &owner_only, &[]));
    assert!(can_edit(&owner, &owner_only, &[]));
    assert!(can_edit(&admin, &owner_only, &[]));

    // Managing access and locks: owner, team managers, admins.
    for (p, expected) in [
        (&admin, true),
        (&owner, true),
        (&manager, true),
        (&alice, false),
        (&other, false),
    ] {
        assert_eq!(can_manage_access(p, &team, &[]), expected, "{}", p.username);
        assert_eq!(can_lock(p, &team, &[]), expected, "{}", p.username);
    }
    // An anonymous caller owns nothing.
    let anonymous = user("", &[], &[]);
    assert!(!can_manage_access(&anonymous, &PipeAccess::default(), &[]));
}

#[test]
fn principal_permissions_and_teams() {
    let p = user(
        "alice",
        &["pipes:read"],
        &[("ops", TeamRole::Member), ("Ops", TeamRole::Manager)],
    );
    assert!(p.has("pipes:read"));
    assert!(!p.has("pipes:write"));
    assert!(Principal::admin("root").has("anything:at:all"));
    assert!(user("x", &["*"], &[]).has("pipes:drop"));
    // The highest role listed for a team counts.
    assert_eq!(p.team_role(Some("ops")), Some(TeamRole::Manager));
    assert!(p.is_member(None));
    assert!(p.is_member(Some("Everyone")));
    assert!(!p.is_manager(None));
    assert_eq!(
        p.team_names(),
        vec!["Everyone".to_string(), "ops".to_string()]
    );
    let admin = Principal::new("root", true, Permissions::new(), vec![]);
    assert_eq!(admin.permissions, all_permissions());
}

#[test]
fn email_privacy() {
    let target = teams(&[("Everyone", TeamRole::Member), ("ops", TeamRole::Member)]);
    assert!(can_see_email(&Principal::admin("root"), &target));
    assert!(can_see_email(
        &user("mia", &[], &[("ops", TeamRole::Manager)]),
        &target
    ));
    assert!(!can_see_email(
        &user("max", &[], &[("ops", TeamRole::Member)]),
        &target
    ));
    assert!(!can_see_email(
        &user("dan", &[], &[("data", TeamRole::Manager)]),
        &target
    ));
    // Everyone's managers manage every user.
    assert!(can_see_email(
        &user("eve", &[], &[("Everyone", TeamRole::Manager)]),
        &[]
    ));
    // One's own address.
    assert!(can_see_email_of(&user("max", &[], &[]), "max", &target));
    assert!(!can_see_email_of(&user("max", &[], &[]), "bob", &target));
    assert!(!can_see_email_of(&user("", &[], &[]), "", &[]));
}

#[test]
fn team_management_rules() {
    let manager = user("mia", &[], &[("ops", TeamRole::Manager)]);
    let member = user("max", &[], &[("ops", TeamRole::Member)]);
    assert!(can_manage_team(&manager, "OPS"));
    assert!(!can_manage_team(&manager, "data"));
    assert!(!can_manage_team(&member, "ops"));
    assert!(can_manage_team(&Principal::admin("root"), "anything"));
    assert!(!can_administer_teams(&manager));
    assert!(can_administer_teams(&Principal::admin("root")));
}

#[test]
fn new_pipes_belong_to_their_creator() {
    let alice = user("alice", &[], &[("ops", TeamRole::Member)]);
    let access = access_for_new_pipe(&alice, None, "ops");
    assert_eq!(access.owner.as_deref(), Some("alice"));
    assert_eq!(access.team.as_deref(), Some("ops"));
    // Someone else's name is replaced by the caller's.
    let requested = PipeAccess {
        owner: Some("mallory".into()),
        team: Some("data".into()),
        visibility: Visibility::Private,
        ..Default::default()
    };
    let access = access_for_new_pipe(&alice, Some(&requested), "ops");
    assert_eq!(access.owner.as_deref(), Some("alice"));
    assert_eq!(access.team.as_deref(), Some("data"));
    assert_eq!(access.visibility, Visibility::Private);
    // Administrators may name another owner.
    let access = access_for_new_pipe(&Principal::admin("root"), Some(&requested), "Everyone");
    assert_eq!(access.owner.as_deref(), Some("mallory"));
    let access = access_for_new_pipe(&Principal::admin("root"), None, "Everyone");
    assert_eq!(access.owner.as_deref(), Some("root"));
    assert_eq!(access.team, None);
}

#[test]
fn access_changes() {
    let manager = user(
        "mia",
        &[],
        &[("ops", TeamRole::Manager), ("data", TeamRole::Member)],
    );
    let owner = user("olga", &[], &[("ops", TeamRole::Member)]);
    let stranger = user("sam", &[], &[("ops", TeamRole::Member)]);
    let old = PipeAccess {
        owner: Some("olga".into()),
        team: Some("ops".into()),
        ..Default::default()
    };
    let private = PipeAccess {
        visibility: Visibility::Private,
        ..old.clone()
    };
    assert!(check_access_change(&owner, &old, &private, &[]).is_ok());
    assert!(check_access_change(&stranger, &old, &private, &[]).is_err());
    // To a team the caller is not in.
    let to_data = PipeAccess {
        team: Some("data".into()),
        ..old.clone()
    };
    assert!(check_access_change(&owner, &old, &to_data, &[]).is_err());
    assert!(check_access_change(&manager, &old, &to_data, &[]).is_ok());
    // Another owner: team managers only; the owner may give it up.
    let to_sam = PipeAccess {
        owner: Some("sam".into()),
        ..old.clone()
    };
    assert!(check_access_change(&owner, &old, &to_sam, &[]).is_err());
    assert!(check_access_change(&manager, &old, &to_sam, &[]).is_ok());
    let nobody = PipeAccess {
        owner: None,
        ..old.clone()
    };
    assert!(check_access_change(&owner, &old, &nobody, &[]).is_ok());
    assert!(check_access_change(&Principal::admin("root"), &old, &to_sam, &[]).is_ok());
}

#[test]
fn sql_definitions() {
    let old =
        map(r#"{"fetch": {"definition": "SELECT 1", "backtrack_minutes": 5}, "columns": {}}"#);
    let same = old.clone();
    assert!(!sql_definition_changed("sql:main", &old, &same));
    let mut definition = old.clone();
    definition.insert(
        "fetch".into(),
        Value::from_json_str(r#"{"definition": "SELECT 2", "backtrack_minutes": 5}"#).unwrap(),
    );
    assert!(sql_definition_changed("sql:main", &old, &definition));
    assert!(sql_definition_changed("plugin:x", &old, &definition));
    // Other fetch parameters count for `sql:` connectors only.
    let mut backtrack = old.clone();
    backtrack.insert(
        "fetch".into(),
        Value::from_json_str(r#"{"definition": "SELECT 1", "backtrack_minutes": 10}"#).unwrap(),
    );
    assert!(sql_definition_changed("sql:main", &old, &backtrack));
    assert!(!sql_definition_changed("plugin:x", &old, &backtrack));
    let mut sql = old.clone();
    sql.insert("sql".into(), Value::Str("SELECT 3".into()));
    assert!(sql_definition_changed("plugin:x", &old, &sql));
    let mut columns = old.clone();
    columns.insert(
        "columns".into(),
        Value::from_json_str(r#"{"datetime": "ts"}"#).unwrap(),
    );
    assert!(!sql_definition_changed("sql:main", &old, &columns));
}

/// A definition changes with the parameters it inserts, and only an edit of the pipe may change it.
#[test]
fn sql_definitions_include_what_their_templates_insert() {
    let templated = |definition: &str| {
        let mut out = map(r#"{"q": "{{ self.parameters['r'] }}", "r": "a", "tags": ["x"]}"#);
        let fetch = [("definition".to_string(), Value::Str(definition.into()))];
        out.insert("fetch".into(), Value::Map(fetch.into_iter().collect()));
        out
    };
    let set = |old: &Map, key: &str| {
        let mut new = old.clone();
        new.insert(key.into(), Value::Str("b".into()));
        sql_definition_changed("sql:main", old, &new)
    };
    let refused = |parameters: &Map| definition_sources("sql:main", parameters).refusal.is_some();
    let old = templated("{{ self.parameters['q'] }}");
    assert!(set(&old, "q") && set(&old, "r") && !set(&old, "tags"));
    assert!(set(&templated("SELECT {{ self.target }}"), "target_name"));
    for definition in [
        "{{ self.parameters['q'] }}",
        "SELECT {{ self.columns['id'] }} FROM {{ self }} JOIN {{ Pipe('sql:main', 'a') }}",
    ] {
        assert!(!refused(&templated(definition)), "{definition}");
    }
    for definition in [
        "{{ Pipe('sql:main', 'a').parameters['q'] }}",
        "SELECT * FROM {{ Pipe('sql:main', 'a').target }}",
        "SELECT '{{ self.dtypes }}'",
        "SELECT '{{ self.parameters['access']['owner'] }}'",
        "SELECT '{{ self.parameters['locks'] }}'",
        "SELECT '{{ self.parameters['valkey']['dtypes'] }}'",
        "SELECT '{{ self.parameters }}'",
        "SELECT * FROM {{ Pipe('sql:main', 'a', target='b') }}",
        "SELECT * FROM {{ Pipe('sql:main', 'a', parameters={'target': 'b'}) }}",
        r"SELECT * FROM {{ Pipe('sql:main', '\x7b\x7b self.metric }}') }}",
    ] {
        assert!(refused(&templated(definition)), "{definition}");
    }
    let mut indirect = templated("{{ self.parameters['q'] }}");
    indirect.insert(
        "r".into(),
        Value::Str("{{ Pipe('sql:main', 'a').parameters['q'] }}".into()),
    );
    assert!(refused(&indirect));
    let inherited = map(r#"{"reference": "Pipe('sql:main', 'a')"}"#);
    assert!(refused(&inherited));
    assert!(definition_sources("plugin:x", &inherited).refusal.is_none());
    // A definition that may turn out empty is inherited after all.
    for (definition, inherits) in [("{{ self.parameters['q'] }} ", true), ("SELECT 1", false)] {
        let mut parameters = templated(definition);
        parameters.insert("reference".into(), inherited["reference"].clone());
        assert_eq!(refused(&parameters), inherits, "{definition}");
    }
}

#[test]
fn targets_take_no_text_that_another_pipe_can_change() {
    let refused = |parameters: &str| target_sources(&map(parameters)).refusal.is_some();
    for target in [
        "table",
        "{{ self.parameters['t'] }}",
        "{{ self.parameters['n']['t'] }}",
        "{{ self.metric }}_{{ Pipe('sql:main', 'a').metric_key }}",
        "{{ Pipe('sql:main', 'a') }}",
        "{{ Pipe('sql:main', 'a').target }}",
        "{{ Pipe('sql:main', 'a').parameters['target'] }}",
    ] {
        let parameters = format!(
            r#"{{"target": "{target}", "t": "a", "n": {{"t": "b", "u": "{{{{ Pipe('a', 'b').tags }}}}"}}}}"#
        );
        assert!(!refused(&parameters), "{target}");
        assert!(!refused(&format!(
            r#"{{"reference": "a", "tags": "{target}"}}"#
        )));
    }
    for parameters in [
        r#"{"target": "{{ Pipe('sql:main', 'a').parameters['t'] }}"}"#,
        r#"{"target_name": "{{ Pipe('sql:main', 'a').columns['t'] }}"}"#,
        r#"{"target": "{{ self.parameters['t'] }}", "t": "{{ Pipe('sql:main', 'a').tags[0] }}"}"#,
        r#"{"target": "{{ self.columns['t'] }}", "reference": "{{ Pipe('sql:main', 'a') }}"}"#,
        r#"{"target": "{{ self.columns['t'] }}_b", "columns": {"t": "{{ Pipe('sql:main', 'a').target }}"}}"#,
        r#"{"schema": "{{ self.tags[0] }}_b", "tags": ["{{ Pipe('sql:main', 'a') }}"]}"#,
        r#"{"target": "{{ self.parameters['access']['owner'] }}"}"#,
        r#"{"target": "{{ Pipe('sql:main', 'a').target }}_users"}"#,
        r#"{"target": "{{ Pipe('sql:main', 'a') }}_users"}"#,
        r#"{"target": "{{ Pipe('sql:main', 'a').parameters['target_name'] }}"}"#,
        r#"{"target": "{{ Pipe('sql:main', 'a', parameters={'target': 'b'}).target }}"}"#,
        r#"{"target": "{{ Pipe('sql:main', 'a', target='b') }}"}"#,
        r#"{"schema": "{{ Pipe('sql:main', 'a').parameters['t'] }}"}"#,
        r#"{"reference": "Pipe('sql:main', 'a', target='b')"}"#,
        r#"{"references": [{"connector": "a", "metric": "b", "parameters": {"target": "c"}}]}"#,
    ] {
        assert!(refused(parameters), "{parameters}");
    }
    // The instances of the pipes that set the target, and whether a new reference is a change.
    let instances = |parameters: &str| -> Vec<String> {
        let sources = target_sources(&map(parameters));
        sources.instances("sql:main").map(Into::into).collect()
    };
    let reference = r#"{"reference": "Pipe('a', 'b', instance='sql:c')"}"#;
    assert_eq!(instances(reference), ["sql:c"]);
    for reference in ["Pipe('a', 'b')", "{{ Pipe('a', 'b') }}"] {
        let reference = format!(r#"{{"reference": "{reference}"}}"#);
        assert_eq!(instances(&reference), ["sql:main"]);
    }
    // A key is not a table: the pipe is not hidden along with the other one.
    let key = r#"{"target": "x_{{ Pipe('a', 'b', instance='sql:c').metric_key }}"}"#;
    assert!(instances(key).is_empty());
    let own = r#"{"target": "t", "reference": "{{ Pipe('a', 'b', instance='sql:c') }}"}"#;
    assert!(instances(own).is_empty());
    assert_ne!(
        target_sources(&map(reference)).values,
        target_sources(&map("{}")).values
    );
}

#[test]
fn parameters_reach_no_configuration_or_pipe_unchecked() {
    let adds = |old: &str, new: &str, resolved: &str| {
        reach_refusal(Some(&map(old)), &map(new), &map(resolved)).is_some()
    };
    let stored = r#"{"tags": ["MRSM{a}"], "columns": {"id": "id"}}"#;
    let edited = r#"{"tags": ["MRSM{a}"], "columns": {"id": "b"}}"#;
    assert!(!adds(stored, edited, edited));
    for new in [
        r#"{"columns": {"datetime": "MRSM{a}"}}"#,
        r#"{"tags": ["MRSM{a}", "MRSM{b}"]}"#,
        r#"{"access": {"owner": "MRSM{a}"}}"#,
    ] {
        assert!(adds(stored, new, new), "{new}");
    }
    let templated = r#"{"columns": {"id": "{{ self.metric }}"}}"#;
    assert!(adds("{}", templated, r#"{"columns": {"id": "MRSM{a}"}}"#));
    assert!(!adds("{}", templated, r#"{"columns": {"id": "a"}}"#));
    for (refused, new) in [
        (
            true,
            r#"{"note": "{{ Pipe('a', 'b', target='c').target }}"}"#,
        ),
        (
            true,
            r#"{"note": ["{{ Pipe('a', 'b', parameters={'c': 1}).parameters['c'] }}"]}"#,
        ),
        (true, r#"{"parents": ["Pipe('a', 'b', target='c')"]}"#),
        (
            true,
            r#"{"child": {"connector": "a", "metric": "b", "tags": ["c"]}}"#,
        ),
        (
            true,
            r#"{"parents": ["{{ self.tags[0] }}"], "tags": ["a"]}"#,
        ),
        (
            true,
            r#"{"parent": {"connector": "a", "metric": "{{ self.metric }}"}}"#,
        ),
        (
            false,
            r#"{"note": "{{ Pipe('a', 'b').columns['c'] }} {{ self.tags }}"}"#,
        ),
        (
            false,
            r#"{"parents": [{"connector": "a", "metric": "b", "lookback_days": 1}]}"#,
        ),
        (
            false,
            r#"{"reference": "Pipe('a', 'b')", "child": "Pipe('a', 'c')"}"#,
        ),
    ] {
        assert_eq!(adds("{}", new, new), refused, "{new}");
        assert!(!adds(new, new, new), "{new}");
    }
}

/// The last check, whoever saved the pipe.
#[test]
fn only_a_written_target_names_an_internal_table() {
    let target = |parameters: &str| {
        let pipe = crate::Pipe::builder("plugin:x", "p").parameters(map(parameters));
        pipe.build().unwrap().checked_target(None)
    };
    for parameters in [
        r#"{"target": "mrsm_users"}"#,
        r#"{"target_name": "mrsm_users"}"#,
        r#"{"target": "{{ self.parameters['t'] }}", "t": "users"}"#,
    ] {
        assert!(target(parameters).is_ok(), "{parameters}");
    }
    for parameters in [
        r#"{"target": "{{ self.parameters['t'] }}", "t": "mrsm_users"}"#,
        r#"{"target": "{{ self.parameters['t'] }}_users", "t": "public.\"MRSM"}"#,
        r#"{"reference": "Pipe('plugin:x', 'a', target='mrsm_users')"}"#,
    ] {
        assert!(target(parameters).is_err(), "{parameters}");
    }
    let internal = crate::Pipe::builder("mrsm", "users").build().unwrap();
    assert_eq!(internal.checked_target(None).unwrap(), "mrsm_users");
}

#[test]
fn serde_names() {
    assert_eq!(
        serde_json::to_string(&Role::Operator).unwrap(),
        "\"operator\""
    );
    assert_eq!(
        serde_json::to_string(&TeamRole::Manager).unwrap(),
        "\"manager\""
    );
    assert_eq!(
        serde_json::to_string(&Visibility::Private).unwrap(),
        "\"private\""
    );
    assert_eq!(
        serde_json::to_string(&EditMode::Owner).unwrap(),
        "\"owner\""
    );
    assert_eq!(
        serde_json::to_string(&Lock::Parameters).unwrap(),
        "\"parameters\""
    );
    assert_eq!(
        serde_json::to_string(&LockOp::DeleteAndDrop).unwrap(),
        "\"delete_and_drop\""
    );
    let p = user("a", &["pipes:read"], &[("ops", TeamRole::Member)]);
    let back: Principal = serde_json::from_str(&serde_json::to_string(&p).unwrap()).unwrap();
    assert_eq!(back, p);
}

#[test]
fn credentials_are_capped_by_their_owners_current_permissions() {
    let viewer =
        credential_owner_permissions(None, Some(&map(r#"{"role": "viewer"}"#)), Role::Editor);
    assert!(!viewer.contains(ALL_SCOPE));
    // A demoted administrator's `*` credential holds only the new role's permissions.
    assert_eq!(credential_permissions(&viewer, &["*"]), viewer);
    assert!(!credential_permissions(&viewer, &["*"]).contains("pipes:write"));
    // A key listing more than its owner holds keeps only what the owner holds.
    assert_eq!(
        credential_permissions(&viewer, &["pipes:read", "pipes:write"]),
        set(&["pipes:read"])
    );
    // An administrator lends every listed scope, a plugin's own included.
    let admin = credential_owner_permissions(Some("admin"), None, Role::Editor);
    assert!(admin.contains(ALL_SCOPE));
    assert!(credential_permissions(&admin, &["myplugin:read"]).contains("myplugin:read"));
    assert!(credential_permissions(&admin, &["*"]).contains(ALL_SCOPE));
    // Legacy spellings grant the current scope.
    let operator =
        credential_owner_permissions(None, Some(&map(r#"{"role": "operator"}"#)), Role::Editor);
    assert!(credential_permissions(&operator, &["josb:stop"]).contains("jobs:stop"));
}

#[test]
fn a_token_jwt_keeps_no_more_than_its_token_holds_now() {
    let narrowed = narrow_to_token_scopes(&["pipes:read", "pipes:write"], &["pipes:read"]);
    assert_eq!(narrowed, vec!["pipes:read".to_string()]);
    assert_eq!(
        narrow_to_token_scopes(&["*"], &["pipes:read"]),
        vec!["pipes:read".to_string()]
    );
    assert_eq!(
        narrow_to_token_scopes(&["pipes:read"], &["*"]),
        vec!["pipes:read".to_string()]
    );
    assert!(narrow_to_token_scopes(&["pipes:write"], &Vec::<String>::new()).is_empty());
}

fn team_with(name: &str, attributes: &str) -> Team {
    let mut team = Team::new(name);
    team.attributes = map(attributes);
    team
}

fn walled(name: &str, records: &[Team]) -> Principal {
    let own: Vec<(String, TeamRole)> = std::iter::once((EVERYONE.to_string(), TeamRole::Member))
        .chain(records.iter().map(|t| (t.name.clone(), TeamRole::Member)))
        .collect();
    let primary = primary_team(None, &own);
    let grants = TeamGrants::of(&own, records, Some(&primary));
    Principal::new(name, false, Role::Editor.permissions(), own).with_grants(grants)
}

#[test]
fn team_settings_are_read_from_attributes() {
    let team = team_with(
        "Wetlands",
        r#"{"isolated": true, "instance": "sql:wetlands", "connectors": ["sql:wetlands", "plugin:noaa"],
            "plugins": "noaa, usgs", "plugins_write": "yes"}"#,
    );
    assert!(team.is_isolated());
    assert_eq!(team.default_instance().as_deref(), Some("sql:wetlands"));
    assert_eq!(team.granted_connectors(), ["sql:wetlands", "plugin:noaa"]);
    assert_eq!(team.granted_plugins(), ["noaa", "usgs"]);
    assert!(team.may_write_plugins());
    // The default instance is always granted; Everyone is never isolated.
    let only_instance = team_with("Rivers", r#"{"instance": "sql:rivers"}"#);
    assert_eq!(only_instance.granted_connectors(), ["sql:rivers"]);
    assert!(!only_instance.is_isolated() && !only_instance.may_write_plugins());
    assert!(!team_with(EVERYONE, r#"{"isolated": true}"#).is_isolated());
    let mut edited = team.clone();
    edited.set_names(TEAM_PLUGINS_ATTRIBUTE, &[]);
    assert!(edited.granted_plugins().is_empty());
    assert!(!edited.attributes.contains_key(TEAM_PLUGINS_ATTRIBUTE));
}

#[test]
fn a_user_is_walled_off_only_when_all_their_teams_are_isolated() {
    let wetlands = team_with(
        "Wetlands",
        r#"{"isolated": true, "instance": "sql:wetlands"}"#,
    );
    let open = team_with(
        "Data",
        r#"{"instance": "sql:data", "connectors": ["sql:shared"]}"#,
    );
    assert!(walled("ann", std::slice::from_ref(&wetlands)).is_isolated());
    assert!(!walled("ann", &[]).is_isolated());
    let mixed = walled("ann", &[wetlands.clone(), open.clone()]);
    assert!(!mixed.is_isolated());
    assert!(mixed.grants.connectors.contains("sql:shared"));
    // The primary team's instance wins (the first team other than Everyone by default).
    assert_eq!(mixed.grants.instance.as_deref(), Some("sql:wetlands"));
    let own = teams(&[("Wetlands", TeamRole::Member), ("Data", TeamRole::Member)]);
    assert_eq!(
        TeamGrants::of(&own, &[wetlands.clone(), open], Some("data"))
            .instance
            .as_deref(),
        Some("sql:data")
    );
    // Administrators are never walled off; teams the user is not in grant nothing.
    let admin = Principal::admin("root").with_grants(TeamGrants {
        isolated: true,
        ..Default::default()
    });
    assert!(!admin.is_isolated());
    assert_eq!(
        TeamGrants::of(&teams(&[]), &[wetlands], None),
        TeamGrants::default()
    );
}

#[test]
fn walled_off_principals_do_not_see_everyone() {
    let wetlands = team_with(
        "Wetlands",
        r#"{"isolated": true, "instance": "sql:wetlands", "plugins": ["noaa"]}"#,
    );
    let ann = walled("ann", &[wetlands]);
    let bob = user("bob", &["pipes:read"], &[]);
    assert!(!ann.is_member(None) && !ann.is_member(Some(EVERYONE)));
    assert!(ann.is_member(Some("wetlands")));
    assert_eq!(ann.team_names(), ["Wetlands"]);
    assert_eq!(bob.team_names(), [EVERYONE]);

    // Pipes: legacy pipes (no access), Everyone's, and "everyone"-visible pipes of other teams.
    let legacy = PipeAccess::default();
    let public_other = PipeAccess::parse(&Value::Map(map(
        r#"{"team": "Data", "visibility": "everyone"}"#,
    )))
    .unwrap();
    let own = PipeAccess::parse(&Value::Map(map(r#"{"team": "Wetlands"}"#))).unwrap();
    let own_public = PipeAccess::parse(&Value::Map(map(
        r#"{"team": "Wetlands", "visibility": "everyone"}"#,
    )))
    .unwrap();
    let mine_in_everyone = PipeAccess::parse(&Value::Map(map(r#"{"owner": "ann"}"#))).unwrap();
    assert!(!can_see(&ann, &legacy, &[]) && !can_edit(&ann, &legacy, &[]));
    assert!(!can_see(&ann, &public_other, &[]));
    assert!(
        can_see(&ann, &own, &[]) && can_edit(&ann, &own, &[]) && can_see(&ann, &own_public, &[])
    );
    assert!(can_see(&ann, &mine_in_everyone, &[]));
    assert!(
        can_see(&bob, &legacy, &[])
            && can_see(&bob, &public_other, &[])
            && can_see(&bob, &own_public, &[])
    );
    assert!(!can_see(&bob, &own, &[]));

    // Jobs.
    let everyone_job = crate::job_access::JobAccess::from_properties("sync", &Map::new());
    assert!(!crate::job_access::can_see_job(&ann, &everyone_job));
    assert!(crate::job_access::can_see_job(&bob, &everyone_job));

    // Connectors: an unrestricted one needs a grant; a restricted one needs membership.
    let wetlands_only = vec!["Wetlands".to_string()];
    let data_only = vec!["Data".to_string()];
    assert!(!can_use_connector(&ann, None));
    assert!(can_use_connector(&bob, None));
    assert!(can_use_connector_keys(&ann, "sql:wetlands", None));
    assert!(!can_use_connector_keys(&ann, "sql:main", None));
    assert!(can_use_connector_keys(&ann, "sql:w2", Some(&wetlands_only)));
    assert!(!can_use_connector_keys(&ann, "sql:data", Some(&data_only)));
    assert!(can_use_connector_keys(
        &Principal::admin("root"),
        "sql:data",
        Some(&data_only)
    ));

    // A pipe's source connector: a granted plugin, a label of nothing, never the server's own.
    assert!(can_name_connector(&ann, "plugin:noaa", None, false));
    assert!(!can_name_connector(&ann, "plugin:usgs", None, false));
    assert!(can_name_connector(&ann, "manual:gauge", None, false));
    assert!(!can_name_connector(&ann, "sql:main", None, true));
    assert!(can_name_connector(&ann, "sql:wetlands", None, true));
    assert!(!can_name_connector(
        &ann,
        "sql:data",
        Some(&data_only),
        true
    ));
    assert!(can_name_connector(&bob, "plugin:usgs", None, false));
    assert!(can_name_connector(&bob, "sql:main", None, true));

    // Plugins, teams and users.
    assert!(can_use_plugin(&ann, "noaa") && !can_use_plugin(&ann, "usgs"));
    assert!(can_use_plugin(&bob, "usgs"));
    assert!(!can_write_plugins(&ann) && !can_write_plugins(&bob));
    assert!(can_write_plugins(&Principal::admin("root")));
    assert!(can_see_team(&ann, "Wetlands") && !can_see_team(&ann, "Data"));
    assert!(!can_see_team(&ann, EVERYONE) && can_see_team(&bob, "Data"));
    let cal = teams(&[(EVERYONE, TeamRole::Member), ("Wetlands", TeamRole::Member)]);
    let dee = teams(&[(EVERYONE, TeamRole::Member), ("Data", TeamRole::Member)]);
    assert!(can_see_user(&ann, "cal", &cal) && can_see_user(&ann, "ann", &[]));
    assert!(!can_see_user(&ann, "dee", &dee));
    assert!(can_see_user(&bob, "dee", &dee));
}

#[test]
fn a_team_may_let_its_members_write_plugins() {
    let makers = team_with("Makers", r#"{"plugins_write": true}"#);
    assert!(can_write_plugins(&walled("ann", &[makers])));
}

#[test]
fn principals_without_grants_deserialize_as_before() {
    let principal: Principal = serde_json::from_str(
        r#"{"username": "ann", "is_admin": false, "permissions": [], "teams": []}"#,
    )
    .unwrap();
    assert_eq!(principal.grants, TeamGrants::default());
    assert!(principal.is_member(None));
}

#[test]
fn walled_off_principals_never_run_actions_or_terminals() {
    let wetlands = team_with("Wetlands", r#"{"isolated": true}"#);
    let own = teams(&[("Wetlands", TeamRole::Manager)]);
    let grants = TeamGrants::of(&own, &[wetlands], None);
    let operator = Principal::new("ann", false, Role::Operator.permissions(), own.clone())
        .with_grants(grants.clone());
    for permission in ISOLATED_WITHHELD {
        assert!(!operator.has(permission), "{permission}");
    }
    assert!(operator.has(Permission::PIPES_WRITE) && operator.has(Permission::JOBS_READ));
    // `*` is every permission but those.
    let star = Principal::new("ann", false, set(&["*"]), own.clone()).with_grants(grants.clone());
    assert!(!star.has(Permission::WEBTERM_USE) && star.has(Permission::PIPES_DROP));
    // Administrators and members of open teams keep them.
    let admin = Principal::admin("root").with_grants(grants);
    assert!(admin.has(Permission::ACTIONS_EXECUTE));
    let open = Principal::new("bob", false, Role::Operator.permissions(), own)
        .with_grants(TeamGrants::default());
    assert!(open.has(Permission::ACTIONS_EXECUTE));
}

#[test]
fn everyone_pipes_use_the_highest_role_on_the_reserved_instance() {
    use TeamRole::{Manager, Member};

    let isolated = |name, memberships: &[(&str, TeamRole)]| {
        user(name, &[], memberships).with_grants(TeamGrants {
            isolated: true,
            ..TeamGrants::default()
        })
    };
    let retired = retired_reservation("Harbor", Some("retired"));
    let instances = [
        ("unreserved", vec![]),
        ("empty", vec![]),
        ("everyone", vec![EVERYONE.into()]),
        ("harbor", vec!["harbor".into()]),
        ("shared", vec!["harbor".into(), "forest".into()]),
        ("retired", vec![retired]),
    ];
    let cases = [
        (Principal::admin("admin"), [Some(Manager); 6]),
        (
            user("open_member", &[], &[("Harbor", Member)]),
            [Some(Member); 6],
        ),
        (
            user("open_manager", &[], &[("Harbor", Manager)]),
            [
                Some(Member),
                Some(Member),
                Some(Member),
                Some(Manager),
                Some(Manager),
                Some(Member),
            ],
        ),
        (
            isolated("isolated_member", &[("Harbor", Member)]),
            [None, None, None, Some(Member), Some(Member), None],
        ),
        (
            isolated(
                "isolated_manager",
                &[("Harbor", Member), ("Forest", Manager)],
            ),
            [None, None, None, Some(Member), Some(Manager), None],
        ),
        (
            isolated(
                "everyone_manager",
                &[(EVERYONE, Manager), ("Harbor", Member)],
            ),
            [Some(Manager); 6],
        ),
        (
            isolated("bound_member", &[("Harbor", Member), ("Forest", Manager)])
                .within_team("Harbor"),
            [None, None, None, Some(Member), Some(Member), None],
        ),
        (
            isolated("bound_manager", &[("Forest", Manager)]).within_team("Forest"),
            [None, None, None, None, Some(Manager), None],
        ),
        (isolated("unrelated", &[("Field", Manager)]), [None; 6]),
    ];
    for (principal, expected) in cases {
        for ((instance, reservation), role) in instances.iter().zip(expected) {
            let context = format!("{} on {instance}", principal.username);
            for (visibility, visible) in [
                (Visibility::Everyone, role.is_some()),
                (Visibility::Team, role.is_some()),
                (Visibility::Private, role == Some(Manager)),
            ] {
                let access = PipeAccess {
                    visibility,
                    ..PipeAccess::default()
                };
                assert_eq!(
                    can_see(&principal, &access, reservation),
                    visible,
                    "{context}"
                );
                assert_eq!(
                    can_edit(&principal, &access, reservation),
                    visible,
                    "{context}"
                );
                assert_eq!(
                    can_manage_access(&principal, &access, reservation),
                    role == Some(Manager),
                    "{context}"
                );
                assert_eq!(
                    can_lock(&principal, &access, reservation),
                    role == Some(Manager),
                    "{context}"
                );
                let owner_only = PipeAccess {
                    edit: EditMode::Owner,
                    ..access
                };
                assert_eq!(
                    can_edit(&principal, &owner_only, reservation),
                    role == Some(Manager),
                    "{context}"
                );
            }
        }
    }
}

#[test]
fn a_reserved_instance_extends_everyone_visibility_and_allows_giving_pipes_to_everyone() {
    let manager = user("manager", &[], &[("Harbor", TeamRole::Manager)]).with_grants(TeamGrants {
        isolated: true,
        ..TeamGrants::default()
    });
    let reservation = ["Harbor".into(), "Forest".into()];
    let harbor = PipeAccess {
        team: Some("Harbor".into()),
        ..PipeAccess::default()
    };
    let open = PipeAccess::default();
    assert!(check_access_change(&manager, &harbor, &open, &[]).is_err());
    assert!(check_access_change(&manager, &harbor, &open, &reservation).is_ok());

    let untagged = PipeAccess {
        owner: Some("manager".into()),
        visibility: Visibility::Private,
        ..PipeAccess::default()
    };
    assert!(can_edit(&manager, &untagged, &[]));
    assert!(can_edit(&manager, &untagged, &reservation));
    let new_owner = PipeAccess {
        owner: Some("new-owner".into()),
        ..untagged.clone()
    };
    assert!(check_access_change(&manager, &untagged, &new_owner, &[]).is_err());
    assert!(check_access_change(&manager, &untagged, &new_owner, &reservation).is_ok());

    let foreign = PipeAccess {
        team: Some("Forest".into()),
        visibility: Visibility::Everyone,
        ..PipeAccess::default()
    };
    assert!(!can_see(&manager, &foreign, &[]));
    assert!(can_see(&manager, &foreign, &reservation));
    assert!(!can_manage_access(&manager, &foreign, &reservation));
    let bound = manager.within_team("Harbor");
    assert!(check_access_change(&bound, &harbor, &open, &reservation).is_ok());
    assert!(!can_see(&bound, &foreign, &reservation));
    assert!(!can_see(&bound, &untagged, &["Forest".into()]));
}
