//! Native fetch and in-place sync preserve a declared parent's bounded window.

#[allow(unused_imports)]
use crate::common;
use crate::common::*;
use meerschaum_connector::pipe_ops::frame_to_docs;
use meerschaum_connector::{InstanceConnector, InstanceProvider};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_connector_sql::instance::fetch::FetchArgs;
use meerschaum_connector_sql::queries::metadef::{Bound, ParentSpec};
use meerschaum_core::Pipe;
use std::sync::Arc;

async fn bounded_window(flavor: &'static str, inplace: bool, schema: Option<&str>) {
    let context = match schema {
        Some(schema) => common::ctx_in_schema(flavor, "parent_window", schema).await,
        None => common::ctx(flavor, "parent_window").await,
    };
    let Some(c) = context else {
        return;
    };
    let parent = c.pipe(
        "source",
        "readings",
        None,
        r#"{"columns":{"datetime":"ts"},"dtypes":{"ts":"int","value":"int"},"precision":"second"}"#,
    );
    assert!(c.conn.register_pipe(&parent).await.success);
    ok(c.sync(
        &parent,
        (1..=4)
            .map(|ts| doc(vec![("ts", i(ts)), ("value", i(ts * 10))]))
            .collect(),
    )
    .await);
    let reference = format!(
        "Pipe('{}', '{}', instance='{}')",
        parent.connector_keys(),
        parent.metric_key(),
        c.conn.keys()
    );
    let table = c.conn.pipe_table_name(&c.conn.sql_pipe(&parent).unwrap());
    let child = c.pipe(
        "source",
        "lag",
        None,
        &serde_json::json!({
            "columns":{"datetime":"ts"},
            "dtypes":{"ts":"int","previous":"int"},
            "precision":"second", "fetch":{"backtrack_minutes":0},
            "parent": reference,
            "sql": format!("SELECT ts, LAG(value) OVER (ORDER BY ts) AS previous FROM {table}"),
        })
        .to_string(),
    );
    let docs = if inplace {
        let result = c
            .conn
            .sync_pipe_inplace(&child, None, Bound::Int(2), Bound::Int(4), true)
            .await;
        assert!(result.success, "{}", result.message);
        c.docs(&child).await
    } else {
        frame_to_docs(
            &c.conn
                .fetch(
                    &child,
                    &FetchArgs {
                        begin: Bound::Int(2),
                        end: Bound::Int(4),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .unwrap(),
        )
    };
    assert_eq!(docs.len(), 2, "{docs:?}");
    let first = docs
        .iter()
        .find(|row| as_int(&row["ts"]) == Some(2))
        .unwrap();
    assert!(
        first["previous"].is_na(),
        "The first row must not see data outside the parent's window: {docs:?}"
    );
    let next = docs
        .iter()
        .find(|row| as_int(&row["ts"]) == Some(3))
        .unwrap();
    assert_eq!(as_int(&next["previous"]), Some(20));
    assert_eq!(c.docs(&parent).await.len(), 4);
    if !inplace {
        let unbounded = c
            .conn
            .fetch(
                &child,
                &FetchArgs {
                    begin: Bound::None,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unbounded.height(), 4);
        let overridden = c
            .conn
            .fetch(
                &child,
                &FetchArgs {
                    begin: Bound::Int(2),
                    end: Bound::Int(4),
                    parents: vec![ParentSpec {
                        target: parent.target(None).unwrap(),
                        schema: c.conn.pipe_table_schema(&parent),
                        dt_col: None,
                        dt_typ: None,
                        precision_unit: "second".into(),
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        let rows = frame_to_docs(&overridden);
        let first = rows
            .iter()
            .find(|row| as_int(&row["ts"]) == Some(2))
            .unwrap();
        assert_eq!(as_int(&first["previous"]), Some(10));
    }
    if inplace {
        c.delete(&child).await;
    }
    c.delete(&parent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_fetch_sqlite() {
    bounded_window("sqlite", false, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_inplace_sqlite() {
    bounded_window("sqlite", true, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_fetch_postgresql() {
    bounded_window("postgresql", false, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_inplace_postgresql() {
    bounded_window("postgresql", true, None).await;
}

/// Rows of a parent that could not be bounded itself stay inside the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_that_keeps_its_table_is_bounded_sqlite() {
    let c = common::ctx("sqlite", "two_parents").await.unwrap();
    let mut parents = Vec::new();
    let mut tables = Vec::new();
    for metric in ["events", "readings"] {
        let parameters =
            r#"{"columns":{"datetime":"ts"},"dtypes":{"ts":"int"},"precision":"second"}"#;
        let parent = c.pipe("source", metric, None, parameters);
        ok(
            c.sync(&parent, (0..4).map(|ts| doc(vec![("ts", i(ts))])).collect())
                .await,
        );
        tables.push(c.conn.pipe_table_name(&c.conn.sql_pipe(&parent).unwrap()));
        parents.push(ParentSpec {
            target: parent.target(None).unwrap(),
            schema: None,
            dt_col: Some("ts".into()),
            dt_typ: Some("int".into()),
            precision_unit: "second".into(),
        });
    }
    let [events, readings] = &tables[..] else {
        unreachable!()
    };
    for (alias, name) in [("a", "ambiguous"), (readings.as_str(), "aliased")] {
        let sql = format!("SELECT ts FROM {events} UNION ALL SELECT ts FROM {readings} AS {alias}");
        let parameters = serde_json::json!({
            "columns": {"datetime": "ts"}, "dtypes": {"ts": "int"}, "precision": "second",
            "sql": sql,
        });
        let child = c.pipe("source", name, None, &parameters.to_string());
        let args = FetchArgs {
            begin: Bound::Int(1),
            end: Bound::Int(3),
            parents: parents.clone(),
            ..Default::default()
        };
        let rows = frame_to_docs(&c.conn.fetch(&child, &args).await.unwrap().unwrap());
        let mut found: Vec<_> = rows.iter().filter_map(|row| as_int(&row["ts"])).collect();
        found.sort();
        assert_eq!(found, [1, 1, 2, 2], "{sql}");
    }
}

struct ForeignParent(Arc<SqlConnector>);
impl InstanceProvider for ForeignParent {
    fn instance(&self, keys: &str) -> Option<Arc<dyn InstanceConnector>> {
        (keys == self.0.keys()).then(|| self.0.clone() as Arc<dyn InstanceConnector>)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_parent_metadata_sqlite() {
    let c = common::ctx("sqlite", "foreign_parent").await.unwrap();
    let source = c.pipe(
        "source",
        "readings",
        None,
        r#"{"columns":{"datetime":"ts"},"dtypes":{"ts":"int","value":"int"}}"#,
    );
    ok(c.sync(
        &source,
        vec![
            doc(vec![("ts", i(1)), ("value", i(10))]),
            doc(vec![("ts", i(2)), ("value", i(20))]),
        ],
    )
    .await);
    let foreign = Arc::new(
        SqlConnector::from_uri("parent_metadata", "sqlite:///:memory:")
            .await
            .unwrap(),
    );
    let metadata = Pipe::builder("lookup", "readings")
        .instance(&foreign.keys())
        .parameters(params(
            &serde_json::json!({
                "target": source.target(None).unwrap(), "columns":{"datetime":"ts"},
                "dtypes":{"ts":"int"},"precision":"second",
            })
            .to_string(),
        ))
        .build()
        .unwrap();
    assert!(foreign.register_pipe(&metadata).await.success);
    c.conn
        .set_instance_provider(Arc::new(ForeignParent(foreign.clone())));
    let table = c.conn.pipe_table_name(&c.conn.sql_pipe(&source).unwrap());
    let child = c.pipe(
        "source",
        "bounded",
        None,
        &serde_json::json!({
            "columns":{"datetime":"ts"},"dtypes":{"ts":"int"},"precision":"second",
            "parent":format!("Pipe('lookup', 'readings', instance='{}')",foreign.keys()),
            "sql":format!("SELECT ts, LAG(value) OVER (ORDER BY ts) AS previous FROM {table}"),
        })
        .to_string(),
    );
    let rows = frame_to_docs(
        &c.conn
            .fetch(
                &child,
                &FetchArgs {
                    begin: Bound::Int(2),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(rows.len(), 1);
    assert!(rows[0]["previous"].is_na(), "{rows:?}");
    c.delete(&source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_fetch_postgresql_schema() {
    bounded_window("postgresql", false, Some("parent_pushdown")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_inplace_postgresql_schema() {
    bounded_window("postgresql", true, Some("parent_pushdown")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn union_bounds_each_parent_before_aggregation() {
    let c = common::ctx("sqlite", "union_window").await.unwrap();
    let mut parents = Vec::new();
    let mut branches = Vec::new();
    for (metric, col, scale, unit) in [
        ("a", "ts", 1, "second"),
        ("b", "stamp", 1000, "millisecond"),
    ] {
        let parent = c.pipe(
            "source",
            metric,
            None,
            &serde_json::json!({
                "columns":{"datetime":col}, "dtypes":{(col):"int"}, "precision":unit,
            })
            .to_string(),
        );
        assert!(c.conn.register_pipe(&parent).await.success);
        ok(c.sync(
            &parent,
            (1..=4).map(|ts| doc(vec![(col, i(ts * scale))])).collect(),
        )
        .await);
        parents.push(format!(
            "Pipe('{}', '{metric}', instance='{}')",
            parent.connector_keys(),
            c.conn.keys()
        ));
        let table = c.conn.pipe_table_name(&c.conn.sql_pipe(&parent).unwrap());
        branches.push(format!(
            "SELECT MIN({col}) / {scale} AS ts, COUNT(*) AS n FROM {table}"
        ));
    }
    let child = c.pipe(
        "source",
        "union_window",
        None,
        &serde_json::json!({
            "columns":{"datetime":"ts"}, "dtypes":{"ts":"int"}, "precision":"second",
            "parents":parents, "sql":branches.join(" UNION ALL "),
        })
        .to_string(),
    );
    let frame = c
        .conn
        .fetch(
            &child,
            &FetchArgs {
                begin: Bound::Int(2),
                end: Bound::Int(4),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    let rows = frame_to_docs(&frame);
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(as_int(&row["ts"]), Some(2), "{rows:?}");
        assert_eq!(as_int(&row["n"]), Some(2), "{rows:?}");
    }
}
