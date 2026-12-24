//! The staged tables of an in-place sync and the transaction which merges them.
#[allow(unused_imports)]
use crate::common;
use crate::common::*;
use meerschaum_connector_sql::queries::metadef::Bound;

/// A `sql:` pipe over the table of `source`.
fn derived(c: &Ctx, source: &meerschaum_core::Pipe, more: &str) -> meerschaum_core::Pipe {
    let table = c.conn.pipe_table_name(&c.conn.sql_pipe(source).unwrap());
    let mut parameters = params(more);
    let fetch = params(
        &serde_json::json!({"definition": format!("SELECT ts, id, v FROM {table}")}).to_string(),
    );
    parameters.insert("fetch".into(), meerschaum_core::Value::Map(fetch));
    let parameters = meerschaum_core::Value::Map(parameters).json_dumps();
    c.pipe(&c.conn.keys(), "staged", None, &parameters)
}

fn row(day: u32, v: i64) -> Doc {
    doc(vec![
        ("ts", ndt(2024, 1, day, 0, 0)),
        ("id", i(day as i64)),
        ("v", i(v)),
    ])
}

async fn values(c: &Ctx, pipe: &meerschaum_core::Pipe) -> Vec<i64> {
    let docs = c.docs(pipe).await;
    let mut values: Vec<i64> = docs.iter().filter_map(|d| as_int(&d["v"])).collect();
    values.sort();
    values
}

// Whatever a sync staged, neither a table nor its record is left when it ends.
flavor_tests!(nothing_staged_outlives_the_sync, |c: Ctx| async move {
    let source = c.pipe(
        "st",
        "source",
        None,
        r#"{"columns": {"datetime": "ts", "id": "id"}}"#,
    );
    ok(c.sync(&source, vec![row(1, 1), row(2, 2)]).await);
    let pipe = derived(
        &c,
        &source,
        r#"{"columns": {"datetime": "ts", "id": "id"}}"#,
    );
    assert!(c.conn.register_pipe(&pipe).await.success);
    let target = c.conn.sql_pipe(&pipe).unwrap().target;
    let records = async || {
        let column = meerschaum_connector_sql::ident::sql_item_name("table", c.conn.flavor(), None);
        let column = if c.is_oracle() { "\"table\"" } else { &column };
        let table = c.conn.instance_table_name("mrsm_temp_tables");
        let count = format!("SELECT COUNT(*) FROM {table} WHERE {column} LIKE '%{target}%'");
        c.conn.value(&count).await.and_then(|v| v.as_i64())
    };
    for (day, check_existing) in [(3, true), (4, true), (5, false)] {
        ok(c.conn
            .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, check_existing)
            .await);
        assert_eq!(records().await, Some(0), "{}", c.flavor);
        ok(
            c.sync(&source, vec![row(day, day as i64), row(1, 10 + day as i64)])
                .await,
        );
    }
    c.delete(&pipe).await;
    c.delete(&source).await;
});

// The insert fails after the delete of the window: the old rows come back.
flavor_tests!(
    a_failed_replacement_keeps_the_old_rows,
    |c: Ctx| async move {
        // A unique index of a hypertable needs its datetime.
        if c.flavor.starts_with("timescaledb") {
            return;
        }
        let source = c.pipe(
            "st",
            "replaced",
            None,
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#,
        );
        ok(c.sync(&source, vec![row(1, 1), row(2, 2)]).await);
        let pipe = derived(
            &c,
            &source,
            r#"{"columns": {"datetime": "ts", "id": "id"}, "hypertable": false}"#,
        );
        assert!(c.conn.register_pipe(&pipe).await.success);
        let replace = async || {
            c.conn
                .sync_pipe_inplace_replacing(
                    &pipe,
                    None,
                    Bound::None,
                    Bound::None,
                    true,
                    true,
                    None,
                )
                .await
        };
        ok(replace().await);
        assert_eq!(values(&c, &pipe).await, [1, 2], "{}", c.flavor);

        let table = c.conn.pipe_table_name(&c.conn.sql_pipe(&pipe).unwrap());
        let flavor = c.conn.flavor();
        let quoted =
            |name: &str| meerschaum_connector_sql::ident::sql_item_name(name, flavor, None);
        let index = format!(
            "CREATE UNIQUE INDEX {} ON {table} ({})",
            quoted(&format!("ux_{}", c.prefix)),
            quoted("v")
        );
        assert!(c.conn.exec(&index).await.is_some(), "{index}");
        ok(c.sync(&source, vec![row(3, 7), row(4, 7)]).await);
        let failed = replace().await;
        assert!(!failed.success, "{}: {}", c.flavor, failed.message);
        assert_eq!(values(&c, &pipe).await, [1, 2], "{}", c.flavor);
        c.delete(&pipe).await;
        c.delete(&source).await;
    }
);

/// Says that the sync reached it, and never returns.
#[derive(Default)]
struct Stopped(tokio::sync::Notify);

#[async_trait::async_trait]
impl meerschaum_connector_sql::instance::inplace::InplaceObserver for Stopped {
    async fn before_merge(&self, _: &meerschaum_kernel::Frame) -> Result<(), String> {
        self.0.notify_one();
        std::future::pending().await
    }
}

/// Go on as another process would: with a connector that knows nothing of the staged tables.
/// (The old one is closed first, as DuckDB opens its file once.)
async fn restart(c: &mut Ctx) {
    use meerschaum_connector_sql::SqlConnector;
    let label = format!("rs_test_{}", c.flavor);
    let uri = match c.sqlite_path() {
        Some(path) => format!("{}:///{}", c.flavor, path.display()),
        None => {
            let (_, env) = FLAVOR_ENVS.iter().find(|(f, _)| *f == c.flavor).unwrap();
            std::env::var(env).unwrap()
        }
    };
    c.conn = SqlConnector::from_uri("closed", "sqlite:///:memory:")
        .await
        .unwrap();
    c.conn = SqlConnector::from_uri(&label, &uri).await.unwrap();
}

/// Those of the `staged` tables that exist, as another process sees them.
async fn left(c: &mut Ctx, staged: &[String]) -> Vec<String> {
    restart(c).await;
    let mut left = Vec::new();
    for name in staged {
        if c.conn.table_exists(name, c.conn.internal_schema()).await {
            left.push(name.clone());
        }
    }
    left
}

// A sync that dies before its merge commits leaves no staged table for ever: the database rolls
// it back, or its record lets a later sync drop it once it is stale.
flavor_tests!(
    a_killed_sync_leaves_nothing_for_ever,
    |mut c: Ctx| async move {
        use meerschaum_connector_sql::driver::params::{SqlParam, placeholder};
        let columns = r#"{"columns": {"datetime": "ts", "id": "id"}}"#;
        let source = c.pipe("st", "killed", None, columns);
        ok(c.sync(&source, vec![row(1, 1), row(2, 2)]).await);
        let upsert = r#"{"columns": {"datetime": "ts", "id": "id"}, "upsert": true}"#;
        for (parameters, first) in [
            (columns, true),
            (columns, false),
            (upsert, true),
            (upsert, false),
        ] {
            let pipe = derived(&c, &source, parameters);
            if first {
                ok(c.conn.register_pipe(&pipe).await);
            }
            assert_eq!(c.conn.pipe_exists(&pipe).await.unwrap(), !first);
            c.conn.enable_query_log();
            let stopped = Stopped::default();
            tokio::select! {
                result = c.conn.sync_pipe_inplace_observed(
                    &pipe, None, Bound::None, Bound::None, true, &stopped,
                ) => panic!("{}: {result:?}", c.flavor),
                () = stopped.0.notified() => {}
            }
            let log = c.conn.take_query_log();
            let mut staged: Vec<String> = log
                .iter()
                .flat_map(|query| query.split(['"', '`', '[', ']', '\'']))
                .filter(|name| name.starts_with("_w"))
                .map(str::to_string)
                .collect();
            staged.sort();
            staged.dedup();
            assert!(!staged.is_empty(), "{log:?}");

            let committed =
                first || c.is_duckdb() || c.is_sqlite() || c.is_mysql() || c.is_oracle();
            // The server may roll back in the background.
            for _ in 0..100 {
                if committed || left(&mut c, &staged).await.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            // Its sync may still run.
            restart(&mut c).await;
            assert!(c.conn.drop_old_temporary_tables(false).await.0);
            let still = left(&mut c, &staged).await;
            assert_eq!(!still.is_empty(), committed, "{}: {still:?}", c.flavor);

            // A record holds the whole name, which the database may shorten.
            let column = match c.is_oracle() {
                true => "\"table\"".to_string(),
                false => {
                    meerschaum_connector_sql::ident::sql_item_name("table", c.conn.flavor(), None)
                }
            };
            let recorded = format!(
                "({column} LIKE '%{}%' OR {column} IN ('{}'))",
                &c.prefix[6..if c.is_oracle() { 10 } else { 14 }],
                staged.join("', '")
            );
            let table = c.conn.instance_table_name("mrsm_temp_tables");
            let old = chrono::Utc::now().naive_utc() - chrono::Duration::days(2);
            let old = match c.is_sqlite() {
                true => SqlParam::Text(old.format("%Y-%m-%d %H:%M:%S%.6f").to_string()),
                false => SqlParam::Timestamp(old),
            };
            let age = format!(
                "UPDATE {table} SET date_created = {} WHERE {recorded}",
                placeholder(c.conn.flavor(), 1)
            );
            c.conn.driver().exec_with(&age, &[old]).await.unwrap();
            restart(&mut c).await;
            assert!(c.conn.drop_old_temporary_tables(false).await.0);
            let still = left(&mut c, &staged).await;
            assert!(still.is_empty(), "{}: {still:?}", c.flavor);
            let count = format!("SELECT COUNT(*) FROM {table} WHERE {recorded}");
            let count = c.conn.value(&count).await.and_then(|v| v.as_i64());
            assert_eq!(count, Some(0), "{}", c.flavor);

            // The pipe syncs as if nothing had happened.
            ok(c.conn
                .sync_pipe_inplace(&pipe, None, Bound::None, Bound::None, true)
                .await);
            assert_eq!(values(&c, &pipe).await, [1, 2], "{}", c.flavor);
            if !first {
                c.delete(&pipe).await;
            }
        }
        c.delete(&source).await;
    }
);

struct Agrees;
#[async_trait::async_trait]
impl meerschaum_connector_sql::instance::inplace::InplaceObserver for Agrees {
    async fn before_merge(&self, _: &meerschaum_kernel::Frame) -> Result<(), String> {
        Ok(())
    }
}

// The staged table of a first sync is dropped before the indices are created and the rows counted.
flavor_tests!(
    a_first_sync_cleans_up_before_its_indices,
    |c: Ctx| async move {
        let columns = r#"{"columns": {"datetime": "ts", "id": "id"}}"#;
        let source = c.pipe("st", "first", None, columns);
        ok(c.sync(&source, vec![row(1, 1), row(2, 2)]).await);
        let pipe = derived(&c, &source, columns);
        ok(c.conn.register_pipe(&pipe).await);
        c.conn.enable_query_log();
        ok(c.conn
            .sync_pipe_inplace_observed(&pipe, None, Bound::None, Bound::None, true, &Agrees)
            .await);
        let log = c.conn.take_query_log();
        let position = |words: [&str; 2]| {
            log.iter()
                .position(|query| words.iter().all(|word| query.contains(word)))
        };
        let dropped = position(["DROP TABLE", "_w"]).unwrap_or_else(|| panic!("{log:?}"));
        // DuckDB's tables have no indices: the rows are counted next.
        let indexed = position(["CREATE", " INDEX "])
            .or_else(|| position(["SELECT COUNT(*)", "src"]))
            .unwrap_or_else(|| panic!("{log:?}"));
        assert!(dropped < indexed, "{}: {log:?}", c.flavor);
        assert_eq!(values(&c, &pipe).await, [1, 2], "{}", c.flavor);
        c.delete(&pipe).await;
        c.delete(&source).await;
    }
);

// An instance without `mrsm_temp_tables` syncs all the same. (The databases of the other flavors
// are shared: there, `inplace::tests` refuses a record by its length.)
flavor_tests!(
    a_sync_needs_no_table_of_staged_tables,
    |c: Ctx| async move {
        if c.sqlite_path().is_none() {
            return;
        }
        let columns = r#"{"columns": {"datetime": "ts", "id": "id"}}"#;
        let source = c.pipe("st", "unrecorded", None, columns);
        ok(c.sync(&source, vec![row(1, 1), row(2, 2)]).await);
        let pipe = derived(&c, &source, columns);
        ok(c.conn.register_pipe(&pipe).await);
        assert!(c.conn.exec("DROP TABLE mrsm_temp_tables").await.is_some());
        for expected in [vec![1, 2], vec![2, 3, 10]] {
            ok(c.conn
                .sync_pipe_inplace_observed(&pipe, None, Bound::None, Bound::None, true, &Agrees)
                .await);
            assert_eq!(values(&c, &pipe).await, expected, "{}", c.flavor);
            let left = "SELECT COUNT(*) FROM information_schema.tables WHERE table_name LIKE '#_%' ESCAPE '#'";
            let left = match c.is_duckdb() {
                true => left.to_string(),
                false => left
                    .replace("information_schema.tables", "sqlite_master")
                    .replace("table_name", "type = 'table' AND name"),
            };
            let left = c.conn.value(&left).await.and_then(|v| v.as_i64());
            assert_eq!(left, Some(0), "{}", c.flavor);
            ok(c.sync(&source, vec![row(1, 10), row(3, 3)]).await);
        }
    }
);
