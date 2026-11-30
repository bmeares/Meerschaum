//! Integration tests for atomic SQL Pipe rename (`SqlConnector::rename_pipe`).

#[allow(unused_imports)]
use crate::common;
use crate::common::*;
use chrono::Utc;
use meerschaum_connector::pipe_ops::{
    REMOTE_STATE_HASH_PREFIX, RenameAlias, parse_rename_aliases, remote_state_key, rename_alias_key,
};
use meerschaum_connector::sync_status::{SyncOutcome, SyncSource};
use meerschaum_connector::{
    ConnectorError, DataQuery, InstanceConnector, RenamePipeRequest, RenameReference, SyncOptions,
};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::enforce::{PipeDtypesContext, PipeInput, pipe_enforce_dtypes};
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};
use std::time::Duration;

fn upsert_params() -> &'static str {
    r#"{"columns": {"datetime": "ts", "id": "id"}, "upsert": true}"#
}

fn sample_rows(ids: &[i64], base_hour: u32) -> Vec<Doc> {
    ids.iter()
        .map(|&id| {
            [
                (
                    "ts".to_string(),
                    KValue::Datetime(DateTimeValue::utc(naive(
                        2026, 1, 1, base_hour, id as u32, 0,
                    ))),
                ),
                ("id".to_string(), KValue::Int(id)),
                ("val".to_string(), KValue::Int(id * 10)),
            ]
            .into_iter()
            .collect()
        })
        .collect()
}

fn static_engine_ctx(pipe: &Pipe) -> PipeDtypesContext {
    let dtypes: indexmap::IndexMap<String, String> = match pipe.parameters().get("dtypes") {
        Some(Value::Map(m)) => m
            .iter()
            .map(|(k, v)| (k.clone(), meerschaum_core::pyfmt::py_str(v)))
            .collect(),
        _ => indexmap::IndexMap::new(),
    };
    PipeDtypesContext {
        explicit_dtypes: dtypes.clone(),
        dtypes,
        enforce: true,
        tz_aware: true,
        mixed_numerics: true,
    }
}

async fn write_engine_rows(c: &Ctx, metric: &str, docs: Vec<Doc>) {
    let state_pipe = c
        .conn
        .engine_state_pipe(&c.conn.keys(), metric)
        .expect("engine state pipe");
    let frame = pipe_enforce_dtypes(PipeInput::Docs(docs), &static_engine_ctx(&state_pipe))
        .expect("valid engine rows");
    let mut extra = Map::new();
    extra.insert("enforce".into(), Value::Bool(false));
    extra.insert("_check_temporary_tables".into(), Value::Bool(false));
    let res = c
        .conn
        .sync_pipe(
            &state_pipe,
            frame,
            &SyncOptions {
                check_existing: state_pipe.upsert(),
                extra,
                ..Default::default()
            },
        )
        .await;
    assert!(res.success, "write_engine_rows({metric}): {}", res.message);
}

async fn read_engine_rows(c: &Ctx, metric: &str) -> Vec<Doc> {
    let state_pipe = c
        .conn
        .engine_state_pipe(&c.conn.keys(), metric)
        .expect("engine state pipe");
    c.conn
        .get_pipe_docs(&state_pipe, &DataQuery::default())
        .await
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_moves_registration_operational_state_and_allows_incremental_sync() {
    let c = ctx("sqlite", "rename_full").await.unwrap();
    let old_pipe = c.pipe("plugin:src", "orders", Some("us"), upsert_params());
    ok(c.conn.register_pipe(&old_pipe).await);
    let old_id = c.conn.get_pipe_id(&old_pipe).await.unwrap().unwrap();
    ok(c.sync(&old_pipe, sample_rows(&[1, 2, 3], 1)).await);
    let old_ref = old_pipe.pipe_ref();
    let old_target = c.conn.sql_pipe(&old_pipe).unwrap().target;
    let now = DateTimeValue::utc(Utc::now().naive_utc());

    // Populate all operational engine state tables under old_ref.
    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                ("pipe_ref".into(), KValue::Str(old_ref.clone())),
                ("definition_hash".into(), KValue::Str("v3:deadbeef".into())),
                ("updated".into(), KValue::Datetime(now.clone())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    write_engine_rows(
        &c,
        "engine_ledger",
        vec![
            [
                ("created".into(), KValue::Datetime(now.clone())),
                ("pipe_ref".into(), KValue::Str(old_ref.clone())),
                ("seq".into(), KValue::Int(1)),
                (
                    "begin".into(),
                    KValue::json(serde_json::json!({"datetime": "2026-01-01T01:00:00Z"})),
                ),
                (
                    "end".into(),
                    KValue::json(serde_json::json!({"datetime": "2026-01-01T02:00:00Z"})),
                ),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    let upstream_ref = format!("{}|plugin:up|raw|None", c.conn.keys());
    let downstream_ref = format!("{}|plugin:down|agg|None", c.conn.keys());
    write_engine_rows(
        &c,
        "engine_cursors",
        vec![
            [
                ("parent_ref".into(), KValue::Str(old_ref.clone())),
                ("child_ref".into(), KValue::Str(downstream_ref.clone())),
                ("seq".into(), KValue::Int(1)),
                ("parent_watermark_at_cursor".into(), KValue::Null),
                ("role".into(), KValue::Str("data".into())),
            ]
            .into_iter()
            .collect(),
            [
                ("parent_ref".into(), KValue::Str(upstream_ref.clone())),
                ("child_ref".into(), KValue::Str(old_ref.clone())),
                ("seq".into(), KValue::Int(4)),
                ("parent_watermark_at_cursor".into(), KValue::Null),
                ("role".into(), KValue::Str("data".into())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    let outcome = SyncOutcome::new(true, "ok", SyncSource::Engine, None).with_counts(3, 0, 0);
    c.conn
        .record_sync_status(&old_pipe, &[outcome])
        .await
        .unwrap();
    write_engine_rows(
        &c,
        "engine_sync_corrections",
        vec![
            [
                ("checkpoint".into(), KValue::Str("cp-1".into())),
                ("pipe_ref".into(), KValue::Str(old_ref.clone())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    let new_ck = format!("{}plugin:dest", c.prefix);
    let new_target = format!("{}_orders_v2", c.prefix);
    let report = InstanceConnector::rename_pipe(
        &c.conn,
        &old_pipe,
        &RenamePipeRequest {
            connector_keys: Some(new_ck.clone()),
            metric_key: Some("orders_v2".into()),
            location_key: Some(None),
            target: Some(new_target.clone()),
            dry_run: false,
        },
    )
    .await
    .expect("rename succeeds");

    assert!(report.success, "{}", report.message);
    assert!(!report.dry_run);
    assert_eq!(report.pipe_id.as_deref(), Some(old_id.to_string().as_str()));
    assert_eq!(report.old_ref, old_ref);
    assert_eq!(
        report.new_ref,
        format!("{}|{}|orders_v2|None", c.conn.keys(), new_ck)
    );
    assert_eq!(report.old_target, old_target);
    assert_eq!(report.new_target, new_target);
    assert_eq!(report.ddl.len(), 1);
    assert!(report.ddl[0].contains("ALTER TABLE"));

    // Old registration is gone; new registration keeps identical pipe_id and rows.
    assert_eq!(c.conn.get_pipe_id(&old_pipe).await.unwrap(), None);
    let new_pipe = Pipe::builder(&new_ck, "orders_v2")
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    assert_eq!(c.conn.get_pipe_id(&new_pipe).await.unwrap(), Some(old_id));
    let new_attrs = c.conn.get_pipe_attributes(&new_pipe).await.unwrap();
    let new_params = new_attrs.get("parameters").unwrap().to_map();
    assert_eq!(
        new_params.get("target").and_then(Value::as_str),
        Some(new_target.as_str())
    );
    let loaded_new = Pipe::builder(&new_ck, "orders_v2")
        .instance(&c.conn.keys())
        .parameters(new_params)
        .build()
        .unwrap();
    assert_eq!(c.rowcount(&loaded_new, DataQuery::default()).await, Some(3));
    assert!(!c.conn.table_exists(&old_target, None).await);
    assert!(c.conn.table_exists(&new_target, None).await);

    // Operational state moved completely; zero operational rows remain under old_ref.
    let state_rows = read_engine_rows(&c, "engine_state").await;
    assert!(
        state_rows.iter().any(
            |d| d.get("pipe_ref") == Some(&KValue::Str(report.new_ref.clone()))
                && d.get("definition_hash") == Some(&KValue::Str("v3:deadbeef".into()))
        ),
        "definition_hash missing under new_ref: {state_rows:?}"
    );
    assert!(
        !state_rows
            .iter()
            .any(|d| d.get("pipe_ref") == Some(&KValue::Str(old_ref.clone()))),
        "old state row still present: {state_rows:?}"
    );
    let aliases = parse_rename_aliases(&state_rows);
    assert_eq!(
        aliases.get(&old_ref),
        Some(&RenameAlias {
            to: report.new_ref.clone(),
            pipe_id: Some(old_id.to_string()),
            registration_id: aliases
                .get(&old_ref)
                .and_then(|a| a.registration_id.clone()),
        })
    );
    assert!(
        state_rows
            .iter()
            .any(|d| d.get("pipe_ref") == Some(&KValue::Str(rename_alias_key(&old_ref))))
    );

    let ledger_rows = read_engine_rows(&c, "engine_ledger").await;
    assert_eq!(ledger_rows.len(), 1);
    assert_eq!(
        ledger_rows[0].get("pipe_ref"),
        Some(&KValue::Str(report.new_ref.clone()))
    );

    let cursor_rows = read_engine_rows(&c, "engine_cursors").await;
    assert_eq!(cursor_rows.len(), 2);
    assert!(cursor_rows.iter().any(|d| {
        d.get("parent_ref") == Some(&KValue::Str(report.new_ref.clone()))
            && d.get("child_ref") == Some(&KValue::Str(downstream_ref.clone()))
    }));
    assert!(cursor_rows.iter().any(|d| {
        d.get("parent_ref") == Some(&KValue::Str(upstream_ref.clone()))
            && d.get("child_ref") == Some(&KValue::Str(report.new_ref.clone()))
    }));

    let status_rows = read_engine_rows(&c, "engine_sync_status").await;
    assert_eq!(status_rows.len(), 1);
    assert_eq!(
        status_rows[0].get("pipe_ref"),
        Some(&KValue::Str(report.new_ref.clone()))
    );
    assert_eq!(
        status_rows[0].get("connector_keys"),
        Some(&KValue::Str(new_ck.clone()))
    );
    assert_eq!(
        status_rows[0].get("metric_key"),
        Some(&KValue::Str("orders_v2".into()))
    );

    let corr_rows = read_engine_rows(&c, "engine_sync_corrections").await;
    assert_eq!(corr_rows.len(), 1);
    assert_eq!(
        corr_rows[0].get("pipe_ref"),
        Some(&KValue::Str(report.new_ref.clone()))
    );

    // Subsequent incremental sync on the renamed pipe works seamlessly!
    ok(c.sync(&loaded_new, sample_rows(&[3, 4, 5], 2)).await);
    assert_eq!(c.rowcount(&loaded_new, DataQuery::default()).await, Some(6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_without_target_pins_implicit_target_so_rows_are_never_orphaned() {
    let c = ctx("sqlite", "rename_pin").await.unwrap();
    let old_pipe = c.pipe("plugin:src", "implicit_tbl", None, upsert_params());
    ok(c.conn.register_pipe(&old_pipe).await);
    ok(c.sync(&old_pipe, sample_rows(&[1, 2], 1)).await);
    let old_target = c.conn.sql_pipe(&old_pipe).unwrap().target;
    assert!(old_pipe.raw_parameters().get("target").is_none());

    let report = InstanceConnector::rename_pipe(
        &c.conn,
        &old_pipe,
        &RenamePipeRequest {
            metric_key: Some("renamed_implicit".into()),
            ..Default::default()
        },
    )
    .await
    .expect("rename succeeds");

    assert!(report.success, "{}", report.message);
    assert!(report.ddl.is_empty(), "no DDL when target omitted");
    assert_eq!(report.old_target, old_target);
    assert_eq!(report.new_target, old_target);

    let renamed_bare = Pipe::builder(old_pipe.connector_keys(), "renamed_implicit")
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    let attrs = c.conn.get_pipe_attributes(&renamed_bare).await.unwrap();
    let params = attrs.get("parameters").unwrap().to_map();
    assert_eq!(
        params.get("target").and_then(Value::as_str),
        Some(old_target.as_str()),
        "parameters.target must be pinned to the original table name"
    );
    let loaded = Pipe::builder(old_pipe.connector_keys(), "renamed_implicit")
        .instance(&c.conn.keys())
        .parameters(params)
        .build()
        .unwrap();
    assert_eq!(c.rowcount(&loaded, DataQuery::default()).await, Some(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_refusal_cases_leave_zero_changes() {
    let c = ctx("sqlite", "rename_refuse").await.unwrap();
    let src = c.pipe("plugin:src", "alpha", Some("east"), upsert_params());
    ok(c.conn.register_pipe(&src).await);
    let src_id = c.conn.get_pipe_id(&src).await.unwrap().unwrap();
    ok(c.sync(&src, sample_rows(&[1, 2], 1)).await);
    let src_target = c.conn.sql_pipe(&src).unwrap().target;
    let src_ref = src.pipe_ref();

    let other = c.pipe(
        "plugin:src",
        "beta",
        None,
        &format!(r#"{{"target": "{}_claimed_target"}}"#, c.prefix),
    );
    ok(c.conn.register_pipe(&other).await);

    // 1. Destination keys already exist.
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("beta".into()),
                location_key: Some(None),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(
        res.message.contains("already registered"),
        "{}",
        res.message
    );

    // 2. Destination target claimed by another registered pipe (even without a physical table).
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("gamma".into()),
                target: Some(format!("{}_claimed_target", c.prefix)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(res.message.contains("already claimed"), "{}", res.message);

    // 3. Destination target already exists as a physical table.
    let existing_tbl = format!("{}_phys_taken", c.prefix);
    c.conn
        .driver()
        .exec(&format!("CREATE TABLE \"{existing_tbl}\" (id INTEGER)"))
        .await
        .unwrap();
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("gamma".into()),
                target: Some(existing_tbl),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(res.message.contains("already exists"), "{}", res.message);

    // 4. Live lease on old key, then live lease on new key.
    assert!(
        c.conn
            .acquire_pipe_lease(&src, "holder-1", Duration::from_secs(120))
            .await
            .unwrap()
    );
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("gamma".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(res.message.contains("live lease"), "{}", res.message);
    assert!(c.conn.release_pipe_lease(&src, "holder-1").await.unwrap());

    let dest_for_lease = Pipe::builder(src.connector_keys(), "gamma")
        .location(src.location_key())
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    assert!(
        c.conn
            .acquire_pipe_lease(&dest_for_lease, "holder-2", Duration::from_secs(120))
            .await
            .unwrap()
    );
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("gamma".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(res.message.contains("live lease"), "{}", res.message);
    assert!(
        c.conn
            .release_pipe_lease(&dest_for_lease, "holder-2")
            .await
            .unwrap()
    );

    // 5. Unfinished in-flight engine run referencing the pipe.
    let now = DateTimeValue::utc(Utc::now().naive_utc());
    write_engine_rows(
        &c,
        "engine_runs",
        vec![
            [
                ("run_id".into(), KValue::Str("inflight-run-1".into())),
                ("started".into(), KValue::Datetime(now.clone())),
                ("finished".into(), KValue::Null),
                ("success".into(), KValue::Null),
                ("message".into(), KValue::Null),
                ("targets".into(), KValue::json(serde_json::json!([src_ref]))),
                ("workers".into(), KValue::Int(1)),
                ("num_nodes".into(), KValue::Int(1)),
                ("resumed_from".into(), KValue::Null),
                ("holder".into(), KValue::Str("worker-1".into())),
                ("selection".into(), KValue::Null),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("gamma".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(
        res.message.contains("inflight-run-1"),
        "expected run_id in message: {}",
        res.message
    );
    // Mark run finished so subsequent checks proceed.
    c.conn
        .driver()
        .exec("UPDATE mrsm_engine_runs SET finished = started WHERE run_id = 'inflight-run-1'")
        .await
        .unwrap();

    // 6. Cross-instance remote-state markers in mrsm_engine_state.
    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                (
                    "pipe_ref".into(),
                    KValue::Str(remote_state_key(&src_ref, "sql:remote_child")),
                ),
                (
                    "definition_hash".into(),
                    KValue::Str(format!("{REMOTE_STATE_HASH_PREFIX}sql:remote_child")),
                ),
                ("updated".into(), KValue::Datetime(now.clone())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    let res = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("gamma".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(
        res.message.contains("sql:remote_child"),
        "expected remote instance name in message: {}",
        res.message
    );
    c.conn
        .driver()
        .exec(&format!(
            "DELETE FROM mrsm_engine_state WHERE pipe_ref = '{}'",
            remote_state_key(&src_ref, "sql:remote_child")
        ))
        .await
        .unwrap();

    // 7. Internal `mrsm:*` source and destination keys, temporary pipe, and no-op rename.
    let internal_pipe = Pipe::builder("mrsm", "users")
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    assert!(
        !c.conn
            .rename_pipe(
                &internal_pipe,
                &RenamePipeRequest {
                    metric_key: Some("users2".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .success
    );
    assert!(
        !c.conn
            .rename_pipe(
                &src,
                &RenamePipeRequest {
                    connector_keys: Some("mrsm".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .success
    );
    let mut temp_pipe = src.clone();
    temp_pipe.temporary = true;
    assert!(
        !c.conn
            .rename_pipe(
                &temp_pipe,
                &RenamePipeRequest {
                    metric_key: Some("gamma".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .success
    );
    assert!(
        !c.conn
            .rename_pipe(&src, &RenamePipeRequest::default())
            .await
            .unwrap()
            .success
    );

    // 8. `parameters` (`LockOp::EditParameters`) and `delete` (`LockOp::Delete`) pipe locks.
    for lock_name in ["parameters", "delete"] {
        let locked = c.pipe(
            "plugin:src",
            &format!("locked_{lock_name}"),
            None,
            &format!(r#"{{"locks": ["{lock_name}"]}}"#),
        );
        ok(c.conn.register_pipe(&locked).await);
        let res = c
            .conn
            .rename_pipe(
                &locked,
                &RenamePipeRequest {
                    metric_key: Some(format!("unlocked_{lock_name}")),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(!res.success, "lock '{lock_name}' must block rename");
        assert!(c.conn.get_pipe_id(&locked).await.unwrap().is_some());
    }

    // 9. Protected connector without allowance.
    let prot_path = temp_sqlite_path("rename_protected");
    let prot_uri = format!("sqlite:///{}?protected=true", prot_path.display());
    let prot_conn = SqlConnector::from_uri("rs_test_prot", &prot_uri)
        .await
        .unwrap();
    let prot_pipe = Pipe::builder("plugin:src", "protected_metric")
        .instance(&prot_conn.keys())
        .build()
        .unwrap();
    let res = prot_conn
        .rename_pipe(
            &prot_pipe,
            &RenamePipeRequest {
                metric_key: Some("renamed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!res.success);
    assert!(res.message.contains("protected"), "{}", res.message);
    let _ = std::fs::remove_file(&prot_path);

    // Confirm source pipe and table remain completely untouched after every refusal!
    assert_eq!(c.conn.get_pipe_id(&src).await.unwrap(), Some(src_id));
    assert!(c.conn.table_exists(&src_target, None).await);
    assert_eq!(c.rowcount(&src, DataQuery::default()).await, Some(2));

    // 10. Expired lease on old key does NOT block rename and IS cleaned up during rename.
    assert!(
        c.conn
            .acquire_pipe_lease(&src, "expired-holder", Duration::from_millis(1))
            .await
            .unwrap()
    );
    c.conn
        .driver()
        .exec("UPDATE mrsm_pipe_leases SET expires_us = 1")
        .await
        .unwrap();
    let ok_after_expiry = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("alpha_after_expiry".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(ok_after_expiry.success, "{}", ok_after_expiry.message);
    assert!(
        ok_after_expiry
            .state_tables
            .iter()
            .any(|t| t.table == "mrsm_pipe_leases" && t.rows == 1),
        "expected expired lease cleanup count: {:?}",
        ok_after_expiry.state_tables
    );
    let remaining_leases = c
        .conn
        .driver()
        .value("SELECT COUNT(*) FROM mrsm_pipe_leases")
        .await
        .unwrap()
        .and_then(|v| v.as_i64())
        .unwrap_or(-1);
    assert_eq!(remaining_leases, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_mid_transaction_failure_rolls_back_all_changes_atomically() {
    let c = ctx("sqlite", "rename_rollback").await.unwrap();
    let old_pipe = c.pipe("plugin:src", "atomic_tbl", None, upsert_params());
    ok(c.conn.register_pipe(&old_pipe).await);
    let old_id = c.conn.get_pipe_id(&old_pipe).await.unwrap().unwrap();
    ok(c.sync(&old_pipe, sample_rows(&[1, 2, 3], 1)).await);
    let old_ref = old_pipe.pipe_ref();
    let old_target = c.conn.sql_pipe(&old_pipe).unwrap().target;
    let now = DateTimeValue::utc(Utc::now().naive_utc());

    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                ("pipe_ref".into(), KValue::Str(old_ref.clone())),
                ("definition_hash".into(), KValue::Str("v3:orig".into())),
                ("updated".into(), KValue::Datetime(now.clone())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    write_engine_rows(
        &c,
        "engine_ledger",
        vec![
            [
                ("created".into(), KValue::Datetime(now)),
                ("pipe_ref".into(), KValue::Str(old_ref.clone())),
                ("seq".into(), KValue::Int(7)),
                ("begin".into(), KValue::Null),
                ("end".into(), KValue::Null),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    let new_target = format!("{}_rolled_back_tbl", c.prefix);
    let err = c
        .conn
        .rename_pipe_with_hook(
            &old_pipe,
            &RenamePipeRequest {
                metric_key: Some("atomic_renamed".into()),
                target: Some(new_target.clone()),
                ..Default::default()
            },
            Box::new(|_tx| {
                Box::pin(async {
                    Err(ConnectorError::Backend(
                        "injected mid-transaction failure".into(),
                    ))
                })
            }),
        )
        .await
        .expect_err("injected failure must propagate");
    assert!(err.to_string().contains("injected mid-transaction failure"));

    // Verify zero changes persisted across registration, engine state, ledger, and physical table.
    assert_eq!(c.conn.get_pipe_id(&old_pipe).await.unwrap(), Some(old_id));
    let probe_new = Pipe::builder(old_pipe.connector_keys(), "atomic_renamed")
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    assert_eq!(c.conn.get_pipe_id(&probe_new).await.unwrap(), None);
    assert!(c.conn.table_exists(&old_target, None).await);
    assert!(!c.conn.table_exists(&new_target, None).await);
    assert_eq!(c.rowcount(&old_pipe, DataQuery::default()).await, Some(3));

    let state_rows = read_engine_rows(&c, "engine_state").await;
    assert_eq!(state_rows.len(), 1);
    assert_eq!(
        state_rows[0].get("pipe_ref"),
        Some(&KValue::Str(old_ref.clone()))
    );
    let ledger_rows = read_engine_rows(&c, "engine_ledger").await;
    assert_eq!(ledger_rows.len(), 1);
    assert_eq!(ledger_rows[0].get("pipe_ref"), Some(&KValue::Str(old_ref)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_is_reversible_keeping_newly_synced_rows_and_advanced_cursors() {
    let c = ctx("sqlite", "rename_reverse").await.unwrap();
    let pipe_a = c.pipe("plugin:src", "orig_metric", Some("loc_a"), upsert_params());
    ok(c.conn.register_pipe(&pipe_a).await);
    let id_a = c.conn.get_pipe_id(&pipe_a).await.unwrap().unwrap();
    ok(c.sync(&pipe_a, sample_rows(&[1, 2], 1)).await);
    let ref_a = pipe_a.pipe_ref();
    let target_a = c.conn.sql_pipe(&pipe_a).unwrap().target;
    let target_b = format!("{}_target_b", c.prefix);
    let child_ref = format!("{}|plugin:down|child|None", c.conn.keys());
    let now = DateTimeValue::utc(Utc::now().naive_utc());

    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                ("pipe_ref".into(), KValue::Str(ref_a.clone())),
                ("definition_hash".into(), KValue::Str("v3:rev".into())),
                ("updated".into(), KValue::Datetime(now)),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    write_engine_rows(
        &c,
        "engine_cursors",
        vec![
            [
                ("parent_ref".into(), KValue::Str(ref_a.clone())),
                ("child_ref".into(), KValue::Str(child_ref.clone())),
                ("seq".into(), KValue::Int(1)),
                ("parent_watermark_at_cursor".into(), KValue::Null),
                ("role".into(), KValue::Str("data".into())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    // Forward rename A -> B.
    let fwd = c
        .conn
        .rename_pipe(
            &pipe_a,
            &RenamePipeRequest {
                metric_key: Some("renamed_metric".into()),
                location_key: Some(Some("loc_b".into())),
                target: Some(target_b.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(fwd.success, "{}", fwd.message);
    let ref_b = fwd.new_ref.clone();

    let pipe_b_bare = Pipe::builder(pipe_a.connector_keys(), "renamed_metric")
        .location(Some("loc_b"))
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    let b_params = c
        .conn
        .get_pipe_attributes(&pipe_b_bare)
        .await
        .unwrap()
        .get("parameters")
        .unwrap()
        .to_map();
    let pipe_b = Pipe::builder(pipe_a.connector_keys(), "renamed_metric")
        .location(Some("loc_b"))
        .instance(&c.conn.keys())
        .parameters(b_params)
        .build()
        .unwrap();

    // Sync new rows and advance cursor while named B.
    ok(c.sync(&pipe_b, sample_rows(&[3, 4], 2)).await);
    assert_eq!(c.rowcount(&pipe_b, DataQuery::default()).await, Some(4));
    c.conn
        .driver()
        .exec(&format!(
            "UPDATE mrsm_engine_cursors SET seq = 9 WHERE parent_ref = '{ref_b}'"
        ))
        .await
        .unwrap();

    // Reverse rename B -> A.
    let rev = c
        .conn
        .rename_pipe(
            &pipe_b,
            &RenamePipeRequest {
                metric_key: Some("orig_metric".into()),
                location_key: Some(Some("loc_a".into())),
                target: Some(target_a.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(rev.success, "{}", rev.message);
    assert_eq!(c.conn.get_pipe_id(&pipe_a).await.unwrap(), Some(id_a));
    assert_eq!(c.conn.get_pipe_id(&pipe_b).await.unwrap(), None);
    assert!(c.conn.table_exists(&target_a, None).await);
    assert!(!c.conn.table_exists(&target_b, None).await);
    assert_eq!(c.rowcount(&pipe_a, DataQuery::default()).await, Some(4));

    let cursors = read_engine_rows(&c, "engine_cursors").await;
    assert_eq!(cursors.len(), 1);
    assert_eq!(
        cursors[0].get("parent_ref"),
        Some(&KValue::Str(ref_a.clone()))
    );
    assert_eq!(cursors[0].get("seq"), Some(&KValue::Int(9)));

    // Alias graph must stay acyclic after reverse rename: `ref_a|alias` removed, `ref_b|alias -> ref_a`.
    let state_rows = read_engine_rows(&c, "engine_state").await;
    let aliases = parse_rename_aliases(&state_rows);
    assert!(
        !aliases.contains_key(&ref_a),
        "cycle alias left behind: {aliases:?}"
    );
    assert_eq!(
        aliases.get(&ref_b).map(|a| a.to.as_str()),
        Some(ref_a.as_str())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_dry_run_writes_nothing_and_reports_counts_ddl_and_remaining_references() {
    let c = ctx("sqlite", "rename_dry").await.unwrap();
    let src = c.pipe("plugin:src", "raw_events", Some("east"), upsert_params());
    ok(c.conn.register_pipe(&src).await);
    let src_id = c.conn.get_pipe_id(&src).await.unwrap().unwrap();
    ok(c.sync(&src, sample_rows(&[1, 2], 1)).await);
    let src_ref = src.pipe_ref();
    let src_target = c.conn.sql_pipe(&src).unwrap().target;
    let now = DateTimeValue::utc(Utc::now().naive_utc());

    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                ("pipe_ref".into(), KValue::Str(src_ref.clone())),
                ("definition_hash".into(), KValue::Str("v3:dry".into())),
                ("updated".into(), KValue::Datetime(now.clone())),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;
    write_engine_rows(
        &c,
        "engine_ledger",
        vec![
            [
                ("created".into(), KValue::Datetime(now)),
                ("pipe_ref".into(), KValue::Str(src_ref.clone())),
                ("seq".into(), KValue::Int(1)),
                ("begin".into(), KValue::Null),
                ("end".into(), KValue::Null),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    // Register another Pipe referencing `src` via parents, template, reference, and sql.
    let child_params = serde_json::json!({
        "parents": [{
            "connector": src.connector_keys(),
            "metric": src.metric_key(),
            "location": src.location_key(),
        }],
        "reference": {
            "connector": src.connector_keys(),
            "metric": src.metric_key(),
            "location": src.location_key(),
        },
        "sql": format!(
            "SELECT * FROM {{{{ Pipe('{}', '{}', '{}') }}}} UNION ALL SELECT * FROM \"{src_target}\"",
            src.connector_keys(),
            src.metric_key(),
            src.location_key().unwrap(),
        ),
    })
    .to_string();
    let child = c.pipe("sql:main", "downstream", None, &child_params);
    ok(c.conn.register_pipe(&child).await);

    // Register a saved Pipeline referencing `src` in `targets`.
    let saved_pipeline = Pipe::builder("mrsm", "pipeline")
        .location(Some("nightly_etl"))
        .instance(&c.conn.keys())
        .parameters(params(
            &serde_json::json!({
                "pipeline": {
                    "id": "pipe-ref-test-id",
                    "name": "nightly_etl",
                    "targets": [src_ref],
                    "parents": [],
                    "children": [],
                }
            })
            .to_string(),
        ))
        .build()
        .unwrap();
    ok(c.conn.register_pipe(&saved_pipeline).await);

    let new_target = format!("{}_dry_new_tbl", c.prefix);
    let report = c
        .conn
        .rename_pipe(
            &src,
            &RenamePipeRequest {
                metric_key: Some("events_v2".into()),
                target: Some(new_target.clone()),
                dry_run: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert!(report.success, "{}", report.message);
    assert!(report.dry_run);
    assert_eq!(report.pipe_id.as_deref(), Some(src_id.to_string().as_str()));
    assert_eq!(report.ddl.len(), 1);
    assert!(report.ddl[0].contains(&new_target));

    let count_for = |tbl: &str| {
        report
            .state_tables
            .iter()
            .find(|t| t.table == tbl)
            .map(|t| t.rows)
    };
    assert_eq!(count_for("mrsm_pipes"), Some(1));
    assert_eq!(count_for("mrsm_engine_state"), Some(1));
    assert_eq!(count_for("mrsm_engine_ledger"), Some(1));

    assert_eq!(
        report.references,
        vec![
            RenameReference {
                kind: "pipe".into(),
                reference: child.pipe_ref(),
                fields: vec![
                    "parents".into(),
                    "reference".into(),
                    "sql".into(),
                    "template".into(),
                ],
            },
            RenameReference {
                kind: "pipeline".into(),
                reference: "nightly_etl".into(),
                fields: vec!["targets".into()],
            },
        ]
    );

    // Dry run must write NOTHING.
    assert_eq!(c.conn.get_pipe_id(&src).await.unwrap(), Some(src_id));
    assert!(c.conn.table_exists(&src_target, None).await);
    assert!(!c.conn.table_exists(&new_target, None).await);
    assert_eq!(read_engine_rows(&c, "engine_state").await.len(), 1);
}

flavor_tests!(test_flavor_rename_matrix, |c: Ctx| async move {
    let pipe = c.pipe("plugin:src", "flavor_rename", None, upsert_params());
    ok(c.conn.register_pipe(&pipe).await);
    let old_id = c.conn.get_pipe_id(&pipe).await.unwrap().unwrap();
    ok(c.sync(&pipe, sample_rows(&[1, 2], 1)).await);
    let old_target = c.conn.sql_pipe(&pipe).unwrap().target;
    let new_target = format!("{}_renamed_tbl", c.prefix);

    match c.flavor {
        "mysql" | "mariadb" => {
            // `--target` must be refused cleanly on MySQL/MariaDB.
            let refused = c
                .conn
                .rename_pipe(
                    &pipe,
                    &RenamePipeRequest {
                        metric_key: Some("flavor_renamed".into()),
                        target: Some(new_target.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert!(!refused.success);
            assert!(
                refused.message.to_ascii_lowercase().contains("auto-commit"),
                "{}",
                refused.message
            );
            assert_eq!(c.conn.get_pipe_id(&pipe).await.unwrap(), Some(old_id));

            // Metadata-only rename succeeds atomically and pins target.
            let ok_meta = c
                .conn
                .rename_pipe(
                    &pipe,
                    &RenamePipeRequest {
                        metric_key: Some("flavor_renamed".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert!(ok_meta.success, "{}", ok_meta.message);
            assert!(ok_meta.ddl.is_empty());
            let renamed = Pipe::builder(pipe.connector_keys(), "flavor_renamed")
                .instance(&c.conn.keys())
                .build()
                .unwrap();
            assert_eq!(c.conn.get_pipe_id(&renamed).await.unwrap(), Some(old_id));
            c.delete(&renamed).await;
        }
        "mssql" | "duckdb" | "oracle" => {
            let err = c
                .conn
                .rename_pipe(
                    &pipe,
                    &RenamePipeRequest {
                        metric_key: Some("flavor_renamed".into()),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("unsupported flavor must return Err(NotImplemented)");
            assert!(matches!(err, ConnectorError::NotImplemented(_)), "{err:?}");
            c.delete(&pipe).await;
        }
        _ => {
            // Full transactional DDL flavors (SQLite, PostgreSQL, TimescaleDB, PostGIS, GeoPackage).
            let ok_full = c
                .conn
                .rename_pipe(
                    &pipe,
                    &RenamePipeRequest {
                        metric_key: Some("flavor_renamed".into()),
                        target: Some(new_target.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert!(ok_full.success, "{}", ok_full.message);
            assert_eq!(ok_full.ddl.len(), 1);
            let renamed = Pipe::builder(pipe.connector_keys(), "flavor_renamed")
                .instance(&c.conn.keys())
                .build()
                .unwrap();
            assert_eq!(c.conn.get_pipe_id(&renamed).await.unwrap(), Some(old_id));
            let params = c
                .conn
                .get_pipe_attributes(&renamed)
                .await
                .unwrap()
                .get("parameters")
                .unwrap()
                .to_map();
            let loaded = Pipe::builder(pipe.connector_keys(), "flavor_renamed")
                .instance(&c.conn.keys())
                .parameters(params)
                .build()
                .unwrap();
            assert_eq!(c.rowcount(&loaded, DataQuery::default()).await, Some(2));
            assert!(!c.conn.table_exists(&old_target, c.conn.schema()).await);
            assert!(c.conn.table_exists(&new_target, c.conn.schema()).await);
            c.delete(&loaded).await;
        }
    }
});

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timescaledb_compressed_hypertable_rename_preserves_oid_chunks_policy_and_rows() {
    let Some(c) = ctx("timescaledb", "rename_tsdb").await else {
        return;
    };
    let pipe = c.pipe(
        "plugin:ts",
        "metrics_ht",
        None,
        r#"{
            "columns": {"datetime": "ts", "id": "id"},
            "hypertable": true,
            "verify": {"chunk_minutes": 1440},
            "compress": {"after": "7 days"}
        }"#,
    );
    ok(c.conn.register_pipe(&pipe).await);
    let old_id = c.conn.get_pipe_id(&pipe).await.unwrap().unwrap();

    // Sync rows across multiple historical days so TimescaleDB creates multiple chunks that compress.
    let mut rows = Vec::new();
    for day in 1..=4 {
        for id in 1..=5 {
            rows.push(
                [
                    (
                        "ts".to_string(),
                        KValue::Datetime(DateTimeValue::utc(naive(2024, 1, day, 12, id as u32, 0))),
                    ),
                    ("id".to_string(), KValue::Int(id)),
                    ("val".to_string(), KValue::Int(day as i64 * 100 + id)),
                ]
                .into_iter()
                .collect(),
            );
        }
    }
    ok(c.sync(&pipe, rows).await);
    ok(c.conn.compress_pipe(&pipe, false).await);
    ok(c.conn.apply_compression_policy(&pipe).await);

    let old_target = c.conn.sql_pipe(&pipe).unwrap().target;
    let new_target = format!("{}_ht_renamed", c.prefix);
    let schema = c.conn.schema().unwrap_or("public");

    let query_i64 = |sql: String| {
        let conn = &c.conn;
        async move {
            conn.driver()
                .value(&sql)
                .await
                .unwrap()
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
        }
    };

    let oid_before = query_i64(format!(
        "SELECT c.oid::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{old_target}'"
    ))
    .await;
    assert!(oid_before > 0, "hypertable OID must exist");

    let chunks_before = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{old_target}'"
    ))
    .await;
    let compressed_before = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{old_target}' AND is_compressed"
    ))
    .await;
    assert!(
        chunks_before >= 2,
        "expected multiple chunks, got {chunks_before}"
    );
    assert!(
        compressed_before >= 1,
        "expected compressed chunks before rename, got {compressed_before}"
    );
    let policy_before = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.jobs \
         WHERE proc_name = 'policy_compression' \
           AND hypertable_schema = '{schema}' AND hypertable_name = '{old_target}'"
    ))
    .await;
    assert_eq!(policy_before, 1);

    // Also populate operational ledger rows (including a 30-day-old row) and explicitly compress
    // `mrsm_engine_ledger` chunks before renaming to verify TimescaleDB compressed ledger updates!
    let now = DateTimeValue::utc(Utc::now().naive_utc());
    let old_ts = DateTimeValue::utc((Utc::now() - chrono::Duration::days(30)).naive_utc());
    write_engine_rows(
        &c,
        "engine_ledger",
        vec![
            [
                ("created".into(), KValue::Datetime(old_ts)),
                ("pipe_ref".into(), KValue::Str(pipe.pipe_ref())),
                ("seq".into(), KValue::Int(1)),
                ("begin".into(), KValue::Null),
                ("end".into(), KValue::Null),
            ]
            .into_iter()
            .collect(),
            [
                ("created".into(), KValue::Datetime(now)),
                ("pipe_ref".into(), KValue::Str(pipe.pipe_ref())),
                ("seq".into(), KValue::Int(2)),
                ("begin".into(), KValue::Null),
                ("end".into(), KValue::Null),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    let ledger_pipe = c
        .conn
        .engine_state_pipe(&c.conn.keys(), "engine_ledger")
        .expect("engine_ledger pipe");
    let ledger_sp = c.conn.sql_pipe(&ledger_pipe).unwrap();
    let ledger_schema = c
        .conn
        .get_pipe_schema(&ledger_sp)
        .unwrap_or_else(|| schema.to_string());
    let ledger_table = ledger_sp.target.clone();
    // Explicitly compress `mrsm_engine_ledger` chunks so at least one chunk is compressed before rename.
    let compress_ledger_sql = format!(
        "SELECT compress_chunk(format('%I.%I', chunk_schema, chunk_name)::regclass) \
         FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{ledger_schema}' AND hypertable_name = '{ledger_table}' \
           AND NOT is_compressed"
    );
    let _ = c
        .conn
        .driver()
        .read_frame(&compress_ledger_sql)
        .await
        .unwrap();
    let ledger_compressed_before = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{ledger_schema}' AND hypertable_name = '{ledger_table}' \
           AND is_compressed"
    ))
    .await;
    assert!(
        ledger_compressed_before >= 1,
        "expected at least one compressed mrsm_engine_ledger chunk before rename, got {ledger_compressed_before}"
    );

    let old_pipe_ref = pipe.pipe_ref();
    let report = c
        .conn
        .rename_pipe(
            &pipe,
            &RenamePipeRequest {
                metric_key: Some("metrics_ht_v2".into()),
                target: Some(new_target.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("TimescaleDB compressed hypertable + compressed ledger rename must succeed");
    assert!(report.success, "{}", report.message);
    assert_eq!(report.ddl.len(), 1);

    // Confirm BOTH compressed and uncompressed `mrsm_engine_ledger` rows moved cleanly to new_ref.
    let ledger_after = read_engine_rows(&c, "engine_ledger").await;
    let moved_ledger: Vec<_> = ledger_after
        .iter()
        .filter(|d| d.get("pipe_ref") == Some(&KValue::Str(report.new_ref.clone())))
        .collect();
    let stale_ledger: Vec<_> = ledger_after
        .iter()
        .filter(|d| d.get("pipe_ref") == Some(&KValue::Str(old_pipe_ref.clone())))
        .collect();
    assert_eq!(
        moved_ledger.len(),
        2,
        "expected both ledger rows moved to new_ref: {ledger_after:?}"
    );
    assert!(
        stale_ledger.is_empty(),
        "stale old_ref ledger rows remained: {stale_ledger:?}"
    );

    let oid_after = query_i64(format!(
        "SELECT c.oid::bigint FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{new_target}'"
    ))
    .await;
    assert_eq!(
        oid_after, oid_before,
        "relation OID must be identical after ALTER TABLE RENAME"
    );

    let chunks_after = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{new_target}'"
    ))
    .await;
    let compressed_after = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.chunks \
         WHERE hypertable_schema = '{schema}' AND hypertable_name = '{new_target}' AND is_compressed"
    ))
    .await;
    let policy_after = query_i64(format!(
        "SELECT COUNT(*) FROM timescaledb_information.jobs \
         WHERE proc_name = 'policy_compression' \
           AND hypertable_schema = '{schema}' AND hypertable_name = '{new_target}'"
    ))
    .await;
    assert_eq!(chunks_after, chunks_before);
    assert_eq!(compressed_after, compressed_before);
    assert_eq!(policy_after, 1);

    let renamed = Pipe::builder(pipe.connector_keys(), "metrics_ht_v2")
        .instance(&c.conn.keys())
        .build()
        .unwrap();
    assert_eq!(c.conn.get_pipe_id(&renamed).await.unwrap(), Some(old_id));
    let params = c
        .conn
        .get_pipe_attributes(&renamed)
        .await
        .unwrap()
        .get("parameters")
        .unwrap()
        .to_map();
    let loaded = Pipe::builder(pipe.connector_keys(), "metrics_ht_v2")
        .instance(&c.conn.keys())
        .parameters(params)
        .build()
        .unwrap();
    assert_eq!(c.rowcount(&loaded, DataQuery::default()).await, Some(20));

    c.delete(&loaded).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_refuses_hostile_target_identifier_without_mutation() {
    let c = ctx("sqlite", "rename_sqli").await.unwrap();
    let pipe = c.pipe("plugin:src", "safe_orders", None, upsert_params());
    ok(c.conn.register_pipe(&pipe).await);
    let old_id = c.conn.get_pipe_id(&pipe).await.unwrap().unwrap();
    ok(c.sync(&pipe, sample_rows(&[1, 2], 1)).await);
    let old_target = c.conn.sql_pipe(&pipe).unwrap().target;

    for hostile in [
        "evil\"; DROP TABLE mrsm_pipes; --",
        "public.other_table",
        "bad'name",
        "bad`name",
        "bad[name]",
        "bad;name",
        "bad\nname",
        "bad\0name",
        "   ",
    ] {
        let report = c
            .conn
            .rename_pipe(
                &pipe,
                &RenamePipeRequest {
                    target: Some(hostile.to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            !report.success,
            "hostile target {hostile:?} must be refused, got: {report:?}"
        );
        assert!(report.ddl.is_empty());
    }

    // Confirm mrsm_pipes, pipe registration, target table, and rows are completely untouched.
    assert_eq!(c.conn.get_pipe_id(&pipe).await.unwrap(), Some(old_id));
    assert!(c.conn.table_exists(&old_target, None).await);
    assert_eq!(c.rowcount(&pipe, DataQuery::default()).await, Some(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_onto_another_pipes_old_key_preserves_original_alias() {
    let c = ctx("sqlite", "rename_alias_preserve").await.unwrap();
    let pipe_1 = c.pipe("plugin:src", "key_a", None, upsert_params());
    let pipe_2 = c.pipe("plugin:src", "key_c", None, upsert_params());
    ok(c.conn.register_pipe(&pipe_1).await);
    ok(c.conn.register_pipe(&pipe_2).await);
    let id_1 = c.conn.get_pipe_id(&pipe_1).await.unwrap().unwrap();
    let id_2 = c.conn.get_pipe_id(&pipe_2).await.unwrap().unwrap();
    let ref_a = pipe_1.pipe_ref();
    let ref_c = pipe_2.pipe_ref();
    let now = DateTimeValue::utc(Utc::now().naive_utc());

    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                ("pipe_ref".into(), KValue::Str(ref_a.clone())),
                ("definition_hash".into(), KValue::Str("v3:pipe1".into())),
                ("updated".into(), KValue::Datetime(now.clone())),
            ]
            .into_iter()
            .collect(),
            [
                ("pipe_ref".into(), KValue::Str(ref_c.clone())),
                ("definition_hash".into(), KValue::Str("v3:pipe2".into())),
                ("updated".into(), KValue::Datetime(now)),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    // 1. Rename Pipe 1: A -> B (records `A|alias -> B` owned by pipe_id 1).
    let r1 = c
        .conn
        .rename_pipe(
            &pipe_1,
            &RenamePipeRequest {
                metric_key: Some("key_b".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(r1.success, "{}", r1.message);
    let ref_b = r1.new_ref.clone();

    // 2. Rename Pipe 2: C -> A (must NOT delete Pipe 1's `A|alias -> B`!).
    let r2 = c
        .conn
        .rename_pipe(
            &pipe_2,
            &RenamePipeRequest {
                metric_key: Some("key_a".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(r2.success, "{}", r2.message);
    assert_eq!(r2.new_ref, ref_a);

    let state_rows = read_engine_rows(&c, "engine_state").await;
    let aliases = parse_rename_aliases(&state_rows);
    let alias_a = aliases
        .get(&ref_a)
        .expect("Pipe 1's A|alias -> B must be preserved when Pipe 2 renames C -> A");
    assert_eq!(alias_a.to, ref_b);
    assert_eq!(alias_a.pipe_id.as_deref(), Some(id_1.to_string().as_str()));

    let alias_c = aliases
        .get(&ref_c)
        .expect("Pipe 2's C|alias -> A should also be recorded");
    assert_eq!(alias_c.to, ref_a);
    assert_eq!(alias_c.pipe_id.as_deref(), Some(id_2.to_string().as_str()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_target_only_omits_untouched_engine_state_from_state_tables() {
    let c = ctx("sqlite", "rename_target_only").await.unwrap();
    let pipe = c.pipe("plugin:src", "target_only_m", None, upsert_params());
    ok(c.conn.register_pipe(&pipe).await);
    ok(c.sync(&pipe, sample_rows(&[1, 2], 1)).await);
    let pipe_ref = pipe.pipe_ref();
    let old_target = c.conn.sql_pipe(&pipe).unwrap().target;
    let new_target = format!("{}_target_only_v2", c.prefix);
    let now = DateTimeValue::utc(Utc::now().naive_utc());

    write_engine_rows(
        &c,
        "engine_state",
        vec![
            [
                ("pipe_ref".into(), KValue::Str(pipe_ref.clone())),
                ("definition_hash".into(), KValue::Str("v3:untouched".into())),
                ("updated".into(), KValue::Datetime(now)),
            ]
            .into_iter()
            .collect(),
        ],
    )
    .await;

    let report = c
        .conn
        .rename_pipe(
            &pipe,
            &RenamePipeRequest {
                target: Some(new_target.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(report.success, "{}", report.message);
    assert_eq!(report.old_ref, pipe_ref);
    assert_eq!(report.new_ref, pipe_ref);
    assert_eq!(report.old_target, old_target);
    assert_eq!(report.new_target, new_target);
    assert_eq!(report.ddl.len(), 1);
    assert_eq!(
        report
            .state_tables
            .iter()
            .map(|t| (t.table.as_str(), t.rows))
            .collect::<Vec<_>>(),
        vec![("mrsm_pipes", 1)],
        "target-only rename must not list untouched mrsm_engine_state: {:?}",
        report.state_tables
    );
    assert!(!c.conn.table_exists(&old_target, None).await);
    assert!(c.conn.table_exists(&new_target, None).await);

    // mrsm_engine_state remains completely untouched with no alias marker written.
    let state_rows = read_engine_rows(&c, "engine_state").await;
    assert_eq!(state_rows.len(), 1);
    assert_eq!(state_rows[0].get("pipe_ref"), Some(&KValue::Str(pipe_ref)));
}
