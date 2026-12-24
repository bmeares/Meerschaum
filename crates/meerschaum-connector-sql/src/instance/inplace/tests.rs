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

/// The databases of `MRSM_TEST_*_URI`, a new SQLite file and (when enabled) a DuckDB one, with
/// the files to delete afterwards.
fn databases() -> (Vec<String>, Vec<std::path::PathBuf>) {
    let file = |extension: &str| {
        std::env::temp_dir().join(format!(
            "_mrsm_rs_staged_{}.{extension}",
            uuid::Uuid::new_v4().simple()
        ))
    };
    let mut files = vec![file("db")];
    let mut uris = vec![format!("sqlite:///{}", files[0].display())];
    if std::env::var_os("MRSM_TEST_DUCKDB_PATH").is_some() {
        files.push(file("duckdb"));
        uris.push(format!("duckdb:///{}", files[1].display()));
    }
    for name in ["PG", "MYSQL", "MARIADB", "MSSQL", "ORACLE"] {
        uris.extend(std::env::var(format!("MRSM_TEST_{name}_URI")).ok());
    }
    (uris, files)
}

/// `mrsm_temp_tables` and its column of names, quoted.
fn records_table(conn: &SqlConnector) -> (String, String) {
    let column = match conn.flavor() {
        Flavor::Oracle => "\"table\"".to_string(),
        flavor => sql_item_name("table", flavor, None),
    };
    (conn.instance_table_name("mrsm_temp_tables"), column)
}

/// Make the records of the tables whose name contains `name` this old.
async fn age_records(conn: &SqlConnector, name: &str, age: chrono::Duration) {
    let (table, column) = records_table(conn);
    let query = format!(
        "UPDATE {table} SET date_created = {} WHERE {column} LIKE '%{name}%'",
        crate::driver::params::placeholder(conn.flavor(), 1)
    );
    let old = chrono::Utc::now().naive_utc() - age;
    conn.driver()
        .exec_with(&query, &[conn.timestamp_param(old)])
        .await
        .unwrap();
}

async fn count_records(conn: &SqlConnector, name: &str) -> Option<i64> {
    let (table, column) = records_table(conn);
    let query = format!("SELECT COUNT(*) FROM {table} WHERE {column} LIKE '%{name}%'");
    conn.value(&query).await.and_then(|v| v.as_i64())
}

/// A process that dies right after the merge's commit leaves nothing for ever: what it staged is
/// gone, or a later connector finds its record and drops it once it is stale.
#[tokio::test]
async fn staged_tables_do_not_outlive_a_process_that_dies_after_the_commit() {
    let (uris, files) = databases();
    for uri in uris {
        let dying = SqlConnector::from_uri("rs_staged", &uri).await.unwrap();
        let flavor = dying.flavor();
        assert!(dying.ensure_instance_tables(true).await, "{flavor:?}");
        let schema = dying.internal_schema().map(str::to_string);
        let create = |table: &str| {
            get_create_table_queries(
                &QueryOrDtypes::Dtypes([("id".to_string(), "int".to_string())].into()),
                table,
                flavor,
                &CreateTableOptions {
                    schema: schema.clone(),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let table = format!(
            "_staged_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        let (mut staged, recorded) = (Vec::new(), RecordedTables::default());
        let mut tx = Some(dying.driver().begin_write().await.unwrap());
        dying.stage(&mut tx, &mut staged, &table, &recorded).await;
        for query in &create(&table) {
            session_execute(&dying, &mut tx, query, flavor)
                .await
                .unwrap();
        }
        dying.begin_merge(&mut tx).await.unwrap();
        let left = dying
            .settle_staged(&mut tx, &staged, &recorded)
            .await
            .unwrap();
        tx.take().unwrap().commit().await.unwrap();
        let exists = dying.table_exists(&table, schema.as_deref()).await;
        assert_eq!(exists, !left.is_empty(), "{flavor:?}");
        let records = count_records(&dying, &table).await;
        assert_eq!(records, Some(left.len() as i64), "{flavor:?}");
        drop(dying);

        let next = async || {
            let next = SqlConnector::from_uri("rs_staged", &uri).await.unwrap();
            next.drop_old_temporary_tables(false).await;
            next
        };
        // Its sync may still run.
        let conn = next().await;
        let exists = conn.table_exists(&table, schema.as_deref()).await;
        assert_eq!(exists, !left.is_empty(), "{flavor:?}");
        age_records(&conn, &table, chrono::Duration::days(2)).await;
        let conn = next().await;
        assert!(!conn.table_exists(&table, schema.as_deref()).await);
        assert_eq!(count_records(&conn, &table).await, Some(0), "{flavor:?}");

        // A record that cannot be written (here for its length) stops neither this table nor the
        // next, which is not tried.
        if !left.is_empty() {
            let (mut staged, recorded) = (Vec::new(), RecordedTables::default());
            let mut tx = Some(conn.driver().begin_write().await.unwrap());
            let too_long = "x".repeat(300);
            conn.stage(&mut tx, &mut staged, &too_long, &recorded).await;
            conn.stage(&mut tx, &mut staged, &table, &recorded).await;
            assert_eq!(staged, [too_long, table.clone()]);
            for query in &create(&table) {
                session_execute(&conn, &mut tx, query, flavor)
                    .await
                    .unwrap();
            }
            tx.take().unwrap().commit().await.unwrap();
            assert_eq!(count_records(&conn, &table).await, Some(0), "{flavor:?}");
            assert!(conn.drop_temporary_table(&table).await.0, "{flavor:?}");
        }
    }
    for path in files {
        let _ = std::fs::remove_file(path);
    }
}

/// Runs for long: its records look old, and another process cleans up.
struct LongSync {
    uri: String,
    target: String,
    /// The records it found, for each sync.
    records: std::sync::Mutex<Vec<i64>>,
}

#[async_trait::async_trait]
impl InplaceObserver for LongSync {
    async fn before_merge(&self, _: &meerschaum_kernel::Frame) -> Result<(), String> {
        let mut other = SqlConnector::from_uri("rs_long", &self.uri).await.unwrap();
        // Ten minutes are too old for this process, but not for those of tests that share the
        // database: they may look before the first renewal.
        other.settings.stale_temporary_tables_minutes = 0;
        let records = count_records(&other, &self.target).await.unwrap();
        self.records.lock().unwrap().push(records);
        age_records(&other, &self.target, chrono::Duration::minutes(10)).await;
        // The sync renews them ten times a second under `cfg(test)`.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        other.drop_old_temporary_tables(false).await;
        assert_eq!(
            count_records(&other, &self.target).await,
            Some(records),
            "{}",
            other.flavor()
        );
        Ok(())
    }
}

/// However long a sync runs, no other process drops the tables it staged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_sync_keeps_its_staged_tables() {
    let (uris, files) = databases();
    // DuckDB gives its file to one connector at a time.
    for uri in uris.iter().filter(|uri| !uri.starts_with("duckdb")) {
        let conn = SqlConnector::from_uri("rs_long", uri).await.unwrap();
        let flavor = conn.flavor();
        assert!(conn.ensure_instance_tables(true).await, "{flavor:?}");
        let id = uuid::Uuid::new_v4().simple().to_string()[..8].to_string();
        let (source, target) = (format!("src_{id}"), format!("dst_{id}"));
        let exec = async |query: String| {
            assert!(conn.exec(&query).await.is_some(), "{flavor:?}: {query}");
        };
        exec(format!("CREATE TABLE {source} (id INTEGER, val INTEGER)")).await;
        exec(format!("INSERT INTO {source} (id, val) VALUES (1, 10)")).await;
        let parameters = serde_json::json!({
            "columns": {"id": "id"},
            "fetch": {"definition": format!("SELECT id, val FROM {source}")},
            "target": target,
        });
        let pipe = Pipe::builder("sql:rs_long", &id)
            .instance("sql:rs_long")
            .parameters(
                Value::from_json_str(&parameters.to_string())
                    .unwrap()
                    .to_map(),
            )
            .build()
            .unwrap();
        assert!(conn.register_pipe(&pipe).await.success);
        let observer = LongSync {
            uri: uri.clone(),
            target: id.clone(),
            records: Default::default(),
        };
        // The first sync, then one that updates and inserts.
        for _ in 0..2 {
            let result = conn
                .sync_pipe_inplace_observed(&pipe, None, Bound::None, Bound::None, true, &observer)
                .await;
            assert!(result.success, "{flavor:?}: {}", result.message);
            assert_eq!(count_records(&conn, &id).await, Some(0), "{flavor:?}");
            exec(format!("UPDATE {source} SET val = 11")).await;
            exec(format!("INSERT INTO {source} (id, val) VALUES (2, 20)")).await;
        }
        let records = observer.records.lock().unwrap().clone();
        let in_transaction = matches!(
            flavor.driver_family(),
            DriverFamily::Postgres | DriverFamily::Mssql
        );
        assert_eq!(records[0], 1, "{flavor:?}");
        assert_eq!(records[1] == 0, in_transaction, "{flavor:?}: {records:?}");
        let rows = conn.get_pipe_rowcount(&pipe, &DataQuery::default()).await;
        assert_eq!(rows.unwrap(), Some(2), "{flavor:?}");
        let _ = conn.drop_pipe(&pipe).await;
        let _ = conn.delete_pipe(&pipe).await;
        exec(format!("DROP TABLE {source}")).await;
    }
    for path in files {
        let _ = std::fs::remove_file(path);
    }
}

/// A name that a running sync uses is not dropped for the old record of another table.
#[tokio::test]
async fn a_reused_name_is_as_old_as_its_newest_record() {
    let (uris, files) = databases();
    let conn = SqlConnector::from_uri("rs_reused", &uris[0]).await.unwrap();
    assert!(conn.ensure_instance_tables(true).await);
    assert!(
        conn.exec("CREATE TABLE _reused (a INTEGER)")
            .await
            .is_some()
    );
    let table = ["_reused".to_string()];
    for ready in [false, true] {
        assert!(
            conn.log_temporary_tables_creation(&table, ready, true)
                .await
                .0
        );
    }
    age_records(&conn, "_reused", chrono::Duration::days(2)).await;
    let ready =
        "UPDATE mrsm_temp_tables SET ready_to_drop = date_created WHERE ready_to_drop IS NOT NULL";
    assert!(conn.exec(ready).await.is_some());
    assert!(
        conn.log_temporary_tables_creation(&table, false, true)
            .await
            .0
    );

    for (aged, exists) in [(false, true), (true, false)] {
        if aged {
            age_records(&conn, "_reused", chrono::Duration::days(2)).await;
        }
        let next = SqlConnector::from_uri("rs_reused", &uris[0]).await.unwrap();
        assert!(next.drop_old_temporary_tables(false).await.0);
        assert_eq!(next.table_exists("_reused", None).await, exists);
    }
    for path in files {
        let _ = std::fs::remove_file(path);
    }
}

/// Nor for the old record of a table whose name differs only past the flavor's limit.
#[tokio::test]
async fn a_shortened_name_that_a_running_sync_uses_is_not_dropped() {
    let (uris, files) = databases();
    for uri in uris {
        let conn = SqlConnector::from_uri("rs_shortened", &uri).await.unwrap();
        assert!(conn.ensure_instance_tables(true).await);
        let tag = uuid::Uuid::new_v4().simple().to_string();
        // Names that a flavor with a short limit makes the same.
        let name = |end: &str| format!("mrsm_{}{}{end}", &tag[..12], "x".repeat(110));
        let (old, live) = (name("a"), name("b"));
        let schema = conn.internal_schema().map(str::to_string);
        let table = |name: &str| sql_item_name(name, conn.flavor(), schema.as_deref());
        let shared = table(&old) == table(&live);
        let create = format!("CREATE TABLE {} (a INTEGER)", table(&live));
        assert!(conn.exec(&create).await.is_some(), "{create}");
        assert!(
            conn.log_temporary_tables_creation(std::slice::from_ref(&old), false, true)
                .await
                .0
        );
        age_records(&conn, &old, chrono::Duration::days(2)).await;
        assert!(
            conn.log_temporary_tables_creation(std::slice::from_ref(&live), false, true)
                .await
                .0
        );

        for running in [true, false] {
            if !running {
                age_records(&conn, &live, chrono::Duration::days(2)).await;
            }
            let next = SqlConnector::from_uri("rs_shortened", &uri).await.unwrap();
            assert!(next.drop_old_temporary_tables(false).await.0);
            assert_eq!(
                conn.value(&format!("SELECT COUNT(*) FROM {}", table(&live)))
                    .await
                    .is_some(),
                running,
                "{}",
                conn.flavor()
            );
            // The old record waits for the other one's end where they share a name.
            let records = count_records(&conn, &tag[..12]).await;
            let expected = if !running {
                0
            } else if shared {
                2
            } else {
                1
            };
            assert_eq!(records, Some(expected), "{}", conn.flavor());
        }
    }
    for path in files {
        let _ = std::fs::remove_file(path);
    }
}
