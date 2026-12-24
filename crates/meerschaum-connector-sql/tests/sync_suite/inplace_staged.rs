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
