use super::sqlite_storage::dtype_from_storage_classes;
use super::*;

/// Engine calls nest these futures on Tokio's default 2 MiB worker stack. The large
/// in-place state machine must stay boxed rather than embedded in every caller.
#[tokio::test]
async fn inplace_futures_stay_small() {
    let spec = crate::uri::ConnectionSpec::from_attributes(&crate::uri::ConnectorAttributes {
        flavor: Some(Flavor::Sqlite),
        database: Some(":memory:".into()),
        ..Default::default()
    })
    .unwrap();
    let conn = SqlConnector::connect_lazy(
        "future_size",
        spec,
        super::super::InstanceSettings::defaults(Flavor::Sqlite),
    )
    .unwrap();
    let pipe = Pipe::builder("sql:future_size", "inplace").build().unwrap();
    let sizes = [
        (
            "sync_pipe_inplace",
            std::mem::size_of_val(&conn.sync_pipe_inplace(
                &pipe,
                None,
                Bound::None,
                Bound::None,
                true,
            )),
        ),
        (
            "sync_pipe_inplace_replacing",
            std::mem::size_of_val(&conn.sync_pipe_inplace_replacing(
                &pipe,
                None,
                Bound::None,
                Bound::None,
                true,
                true,
                None,
            )),
        ),
        (
            "sync_pipe_inplace_forgetting",
            std::mem::size_of_val(&conn.sync_pipe_inplace_forgetting(
                &pipe,
                None,
                Bound::None,
                Bound::None,
                true,
                false,
                None,
            )),
        ),
    ];
    eprintln!("in-place future sizes: {sizes:?}");
    for (name, size) in sizes {
        assert!(size <= 1024, "{name} future is {size} bytes");
    }
}

#[test]
fn storage_classes_type_untyped_columns() {
    assert_eq!(dtype_from_storage_classes("integer"), Some("int64"));
    assert_eq!(dtype_from_storage_classes("real,integer"), Some("float64"));
    assert_eq!(dtype_from_storage_classes("text"), Some("string"));
    assert_eq!(dtype_from_storage_classes("blob"), Some("bytes"));
    assert_eq!(dtype_from_storage_classes("text,integer"), None);
    assert_eq!(dtype_from_storage_classes(""), None);
}

#[test]
fn repair_queries_bound_the_window() {
    let q = sqlite_repair_window_query("\"t\"", "\"day\"", Some("b".into()), Some("e".into()));
    assert!(
        q.starts_with("UPDATE OR IGNORE \"t\" SET \"day\" = (CASE"),
        "{q}"
    );
    assert!(q.contains("\"day\" >= date(b, '-1 day')"), "{q}");
    assert!(q.contains("\"day\" < date(e, '+2 day')"), "{q}");
    assert!(q.contains("typeof(\"day\") = 'text'"), "{q}");
}

/// `sync_pipe_inplace` with `upsert: true` and `check_existing: false` must actually apply the
/// staged upsert rows and clean up its temporary staging table immediately after commit.
#[tokio::test]
async fn inplace_upsert_without_check_existing_applies_rows_and_cleans_up() {
    let path = std::env::temp_dir().join(format!(
        "_mrsm_rs_inplace_upsert_{}.db",
        uuid::Uuid::new_v4().simple()
    ));
    let conn = SqlConnector::from_uri(
        "rs_inplace_upsert",
        &format!("sqlite:///{}", path.display()),
    )
    .await
    .expect("sqlite connects");
    assert!(conn.ensure_instance_tables(true).await);
    assert!(
        conn.exec("CREATE TABLE src_items (id INTEGER, val INTEGER)")
            .await
            .is_some()
    );
    assert!(
        conn.exec("INSERT INTO src_items (id, val) VALUES (1, 10), (2, 20)")
            .await
            .is_some()
    );
    let pipe_params = Value::from_json_str(
        r#"{
            "columns": {"id": "id"},
            "upsert": true,
            "fetch": {"definition": "SELECT id, val FROM src_items"},
            "target": "dst_upsert_items"
        }"#,
    )
    .unwrap()
    .to_map();
    let pipe = Pipe::builder("sql:rs_inplace_upsert", "upsert_items")
        .instance("sql:rs_inplace_upsert")
        .parameters(pipe_params)
        .build()
        .unwrap();
    assert!(conn.register_pipe(&pipe).await.success);

    // Initial sync creates target table and indices.
    let r1 = conn
        .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, true)
        .await;
    assert!(r1.success, "initial sync failed: {}", r1.message);
    assert_eq!(
        conn.get_pipe_rowcount(&pipe, &DataQuery::default())
            .await
            .unwrap(),
        Some(2)
    );

    // Modify source: update id=1 and add id=3, then sync with `check_existing = false`.
    assert!(
        conn.exec("UPDATE src_items SET val = 100 WHERE id = 1; INSERT INTO src_items (id, val) VALUES (3, 30);")
            .await
            .is_some()
    );
    let r2 = conn
        .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, false)
        .await;
    assert!(
        r2.success,
        "upsert without check_existing failed: {}",
        r2.message
    );

    assert_eq!(
        conn.get_pipe_rowcount(&pipe, &DataQuery::default())
            .await
            .unwrap(),
        Some(3),
        "new row id=3 must be upserted"
    );
    let val1 = conn
        .value("SELECT val FROM dst_upsert_items WHERE id = 1")
        .await
        .and_then(|v| v.as_i64());
    let val3 = conn
        .value("SELECT val FROM dst_upsert_items WHERE id = 3")
        .await
        .and_then(|v| v.as_i64());
    assert_eq!(val1, Some(100), "existing row id=1 must be updated");
    assert_eq!(val3, Some(30), "new row id=3 must have val=30");

    // Temp staging table must be dropped immediately (not leaked for 24h in mrsm_temp_tables).
    let remaining_records = conn
        .value("SELECT COUNT(*) FROM mrsm_temp_tables")
        .await
        .and_then(|v| v.as_i64());
    assert_eq!(
        remaining_records,
        Some(0),
        "mrsm_temp_tables must have 0 leaked entries after successful inplace upsert"
    );
    let leaked_tables = conn
        .value("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name LIKE '_dst_upsert_items_%'")
        .await
        .and_then(|v| v.as_i64());
    assert_eq!(
        leaked_tables,
        Some(0),
        "staged temp tables must be dropped immediately"
    );

    drop(conn);
    let _ = std::fs::remove_file(&path);
}

/// Non-upsert `sync_pipe_inplace(..., check_existing = false)` must drop its staged temp table
/// immediately rather than leaving it tracked with `ready_to_drop = NULL` for 24 hours.
#[tokio::test]
async fn inplace_no_check_existing_drops_temp_table_immediately() {
    let path = std::env::temp_dir().join(format!(
        "_mrsm_rs_inplace_cleanup_{}.db",
        uuid::Uuid::new_v4().simple()
    ));
    let conn = SqlConnector::from_uri(
        "rs_inplace_cleanup",
        &format!("sqlite:///{}", path.display()),
    )
    .await
    .expect("sqlite connects");
    assert!(conn.ensure_instance_tables(true).await);
    assert!(
        conn.exec("CREATE TABLE src_append (id INTEGER, val INTEGER)")
            .await
            .is_some()
    );
    assert!(
        conn.exec("INSERT INTO src_append (id, val) VALUES (1, 10)")
            .await
            .is_some()
    );
    let pipe_params = Value::from_json_str(
        r#"{
            "columns": {"id": "id"},
            "fetch": {"definition": "SELECT id, val FROM src_append"},
            "target": "dst_append_items"
        }"#,
    )
    .unwrap()
    .to_map();
    let pipe = Pipe::builder("sql:rs_inplace_cleanup", "append_items")
        .instance("sql:rs_inplace_cleanup")
        .parameters(pipe_params)
        .build()
        .unwrap();
    assert!(conn.register_pipe(&pipe).await.success);

    let r1 = conn
        .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, true)
        .await;
    assert!(r1.success, "{}", r1.message);
    assert!(
        conn.exec("DELETE FROM src_append; INSERT INTO src_append (id, val) VALUES (2, 20);")
            .await
            .is_some()
    );
    let r2 = conn
        .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, false)
        .await;
    assert!(r2.success, "{}", r2.message);
    assert_eq!(
        conn.get_pipe_rowcount(&pipe, &DataQuery::default())
            .await
            .unwrap(),
        Some(2)
    );
    let remaining_records = conn
        .value("SELECT COUNT(*) FROM mrsm_temp_tables")
        .await
        .and_then(|v| v.as_i64());
    assert_eq!(remaining_records, Some(0));
    let leaked_tables = conn
        .value("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name LIKE '_dst_append_items_%'")
        .await
        .and_then(|v| v.as_i64());
    assert_eq!(leaked_tables, Some(0));

    drop(conn);
    let _ = std::fs::remove_file(&path);
}
