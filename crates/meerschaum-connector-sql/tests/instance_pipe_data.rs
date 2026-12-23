//! `tests/test_pipe_data.py` against the SQL instance connector (one test per flavor).

mod common;
use common::*;

use meerschaum_connector::{DataQuery, DateBound, InstanceConnector, SyncOptions};
use meerschaum_core::Value;
use meerschaum_kernel::Frame;
use meerschaum_kernel::value::Value as KValue;

/// `df[col].tolist()`.
fn col(df: &Frame, name: &str) -> Vec<KValue> {
    df.data(name).expect("column").values()
}

fn no_check() -> SyncOptions {
    SyncOptions {
        check_existing: false,
        ..Default::default()
    }
}

/// `datetime_to_int(datetime(2026, 5, day, tzinfo=utc), 'ms')`.
fn epoch_ms(day: u32) -> i64 {
    naive(2026, 5, day, 0, 0, 0).and_utc().timestamp_millis()
}

fn color_docs() -> Vec<Doc> {
    vec![
        doc(vec![("id", i(1)), ("color", s("red"))]),
        doc(vec![("id", i(2)), ("color", s("green"))]),
        doc(vec![("id", i(3)), ("color", s("blue"))]),
    ]
}

flavor_tests!(
    test_selected_columns_do_not_reintroduce_omitted_columns,
    |c: Ctx| async move {
        let pipe = c.pipe(
            "test",
            "select_omit",
            None,
            r#"{"columns": {"id": "id"}, "dtypes": {"id": "int", "color": "str"}}"#,
        );
        ok(c.sync(&pipe, color_docs()).await);
        let df = c
            .get_data(
                &pipe,
                DataQuery {
                    select_columns: Some(vec!["id".into(), "color".into(), "missing".into()]),
                    omit_columns: Some(vec!["color".into(), "missing".into()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(df.height(), 3);
        assert!(df.contains("id"));
        assert!(
            !df.contains("color"),
            "an omitted real column was added back"
        );
        assert!(
            !df.contains("missing"),
            "an omitted missing column was added back"
        );
        let requested = c
            .get_data(
                &pipe,
                DataQuery {
                    select_columns: Some(vec!["id".into(), "missing".into()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(requested.contains("missing"));
        assert_eq!(requested.height(), 3);
        assert!(col(&requested, "missing").iter().all(KValue::is_na));
        c.delete(&pipe).await;
    }
);

flavor_tests!(test_get_backtrack_data_limit, |c: Ctx| async move {
    let pipe = c.pipe(
        "test",
        "get_backtrack_data_limit",
        Some("foo"),
        r#"{"columns": {"datetime": "id"}, "dtypes": {"id": "int"}}"#,
    );
    ok(c.sync_with(&pipe, color_docs(), no_check()).await);
    let df = c
        .conn
        .get_backtrack_data(
            &pipe,
            None,
            &DataQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(df.height(), 1);
    assert_eq!(as_int(&col(&df, "id")[0]), Some(3));
    c.delete(&pipe).await;
});

flavor_tests!(test_get_data_order, |c: Ctx| async move {
    let pipe = c.pipe(
        "test",
        "get_data_order",
        Some("foo"),
        r#"{"columns": {"datetime": "id"}, "dtypes": {"id": "int"}}"#,
    );
    ok(c.sync_with(&pipe, color_docs(), no_check()).await);
    for (order, first) in [("asc", 1), ("desc", 3)] {
        let df = c
            .get_data(
                &pipe,
                DataQuery {
                    limit: Some(2),
                    order: Some(order.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(df.height(), 2, "{order}");
        assert_eq!(as_int(&col(&df, "id")[0]), Some(first), "{order}");
    }
    c.delete(&pipe).await;
});

fn dt_id_val_docs(n: usize) -> Vec<Doc> {
    (1..=n as i64)
        .map(|k| {
            doc(vec![
                ("dt", s(&format!("2024-01-0{k}"))),
                ("id", i(k)),
                ("val", fl(k as f64 * 10.0)),
            ])
        })
        .collect()
}

flavor_tests!(test_get_docs, |c: Ctx| async move {
    let pipe = c.pipe(
        "test",
        "get_docs",
        None,
        r#"{"columns": {"datetime": "dt", "id": "id"}}"#,
    );
    ok(c.sync_with(&pipe, dt_id_val_docs(3), no_check()).await);
    let docs = InstanceConnector::get_pipe_docs(&c.conn, &pipe, &DataQuery::default())
        .await
        .unwrap();
    assert_eq!(docs.len(), 3);
    assert!(docs[0].contains_key("val"));
    let empty = InstanceConnector::get_pipe_docs(
        &c.conn,
        &pipe,
        &DataQuery {
            begin: Some(nbound(2099, 1, 1, 0, 0)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(empty.is_empty());
    c.delete(&pipe).await;
});

flavor_tests!(test_get_docs_as_iterator, |c: Ctx| async move {
    let pipe = c.pipe(
        "test",
        "get_docs_iterator",
        None,
        r#"{"columns": {"datetime": "dt", "id": "id"}}"#,
    );
    ok(c.sync_with(&pipe, dt_id_val_docs(2), no_check()).await);
    let chunks = c
        .conn
        .get_pipe_data_chunks(&pipe, &DataQuery::default(), None)
        .await
        .unwrap();
    let all: usize = chunks
        .iter()
        .map(|f| meerschaum_connector::pipe_ops::frame_to_docs(f).len())
        .sum();
    assert_eq!(all, 2);
    c.delete(&pipe).await;
});

// `test_int_pipe_chunk_interval` exercises `Pipe.get_chunk_interval` / `get_backtrack_interval`
// only (no instance access); covered by `meerschaum-core` and `pipe::tests::chunk_interval`.

flavor_tests!(test_parse_date_bounds_epoch_int_axis, |c: Ctx| async move {
    let pipe = c.pipe(
        "demo",
        "bounds",
        Some("epoch"),
        r#"{"columns": {"datetime": "ts"}, "dtypes": {"ts": "int"}, "precision": "ms"}"#,
    );
    let sp = c.conn.sql_pipe(&pipe).unwrap();
    let dtypes = c.conn.pipe_state(&sp).await.dtypes;
    let parse = |b: Option<DateBound>| c.conn.parse_date_bound(&sp, &dtypes, b);
    let expected = epoch_ms(30);
    assert_eq!(
        parse(DateBound::parse("2026-05-30")).unwrap(),
        Some(DateBound::Int(expected))
    );
    assert_eq!(
        parse(Some(ubound(2026, 5, 30, 0, 0))).unwrap(),
        Some(DateBound::Int(expected))
    );
    assert_eq!(
        parse(Some(DateBound::Int(5))).unwrap(),
        Some(DateBound::Int(5))
    );
    assert_eq!(
        parse(DateBound::parse(&expected.to_string())).unwrap(),
        Some(DateBound::Int(expected))
    );
    assert_eq!(parse(None).unwrap(), None);
    assert_eq!(
        parse(DateBound::parse("2026-05-31")).unwrap(),
        Some(DateBound::Int(epoch_ms(31)))
    );
});

flavor_tests!(
    test_parse_date_bounds_non_epoch_int_axis_raises,
    |c: Ctx| async move {
        let pipe = c.pipe(
            "demo",
            "bounds",
            Some("arbitrary"),
            r#"{"columns": {"datetime": "n"}, "dtypes": {"n": "int"}}"#,
        );
        let sp = c.conn.sql_pipe(&pipe).unwrap();
        let dtypes = c.conn.pipe_state(&sp).await.dtypes;
        assert_eq!(
            c.conn
                .parse_date_bound(&sp, &dtypes, Some(DateBound::Int(5)))
                .unwrap(),
            Some(DateBound::Int(5))
        );
        assert_eq!(
            c.conn
                .parse_date_bound(&sp, &dtypes, DateBound::parse("5"))
                .unwrap(),
            Some(DateBound::Int(5))
        );
        assert!(
            c.conn
                .parse_date_bound(&sp, &dtypes, DateBound::parse("2026-05-30"))
                .is_err()
        );
    }
);

flavor_tests!(
    test_parse_date_bounds_datetime_axis_unchanged,
    |c: Ctx| async move {
        let pipe = c.pipe(
            "demo",
            "bounds",
            Some("dt"),
            r#"{"columns": {"datetime": "ts"}, "dtypes": {"ts": "datetime"}}"#,
        );
        let sp = c.conn.sql_pipe(&pipe).unwrap();
        let dtypes = c.conn.pipe_state(&sp).await.dtypes;
        let b = c
            .conn
            .parse_date_bound(&sp, &dtypes, DateBound::parse("2026-05-30"))
            .unwrap();
        assert!(matches!(b, Some(DateBound::Datetime(_))));
    }
);

flavor_tests!(test_epoch_int_axis_datetime_begin, |c: Ctx| async move {
    let pipe = c.pipe(
        "demo",
        "epoch_begin",
        Some("foo"),
        r#"{"columns": {"datetime": "ts", "id": "id"}, "dtypes": {"ts": "int", "id": "int"}, "precision": "ms"}"#,
    );
    let docs: Vec<Doc> = [28, 29, 30, 31]
        .iter()
        .map(|d| doc(vec![("ts", i(epoch_ms(*d))), ("id", i(*d as i64))]))
        .collect();
    ok(c.sync(&pipe, docs).await);
    let ids = |df: Frame| {
        let mut v: Vec<i64> = col(&df, "id").iter().filter_map(as_int).collect();
        v.sort();
        v
    };
    let filtered = c
        .get_data(
            &pipe,
            DataQuery {
                begin: DateBound::parse("2026-05-30"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ids(filtered), vec![30, 31]);
    ok(c.conn
        .clear_pipe(
            &pipe,
            &DataQuery {
                end: DateBound::parse("2026-05-30"),
                ..Default::default()
            },
        )
        .await);
    let remaining = c.get_data(&pipe, DataQuery::default()).await.unwrap();
    assert_eq!(ids(remaining), vec![30, 31]);
    c.delete(&pipe).await;
});

// The text a document's datetime serializes to (the `/pipes/.../docs` route body, v4's
// `json.dumps(pipe.get_docs(), default=json_serialize_value)`), per flavor, as the released
// v4.1.4 returns it: SQLite keeps its stored text, MySQL-family naive datetimes end in `Z`,
// the PostgreSQL family's aware ones in `+00:00`.
flavor_tests!(test_docs_datetime_text_matches_v4, |c: Ctx| async move {
    let expected = match c.flavor {
        "sqlite" => ["2024-01-02 00:00:00.000000", "2024-01-02 03:04:05.000000"],
        "mysql" | "mariadb" => ["2024-01-02T00:00:00Z", "2024-01-02T03:04:05Z"],
        "postgresql" | "postgis" | "timescaledb" => {
            ["2024-01-02T00:00:00+00:00", "2024-01-02T03:04:05+00:00"]
        }
        _ => return,
    };
    let pipe = c.pipe(
        "test",
        "docs_text",
        None,
        r#"{"columns": {"datetime": "dt", "id": "id"}, "dtypes": {"dt": "datetime"}}"#,
    );
    ok(c.sync(
        &pipe,
        vec![
            doc(vec![("dt", s("2024-01-02 03:04:05")), ("id", i(1))]),
            doc(vec![("dt", s("2024-01-02 00:00:00")), ("id", i(2))]),
        ],
    )
    .await);
    let docs = InstanceConnector::get_pipe_docs(&c.conn, &pipe, &DataQuery::default())
        .await
        .unwrap();
    let text: Vec<String> = docs
        .iter()
        .map(
            |d| match meerschaum_connector::pipe_ops::kernel_to_core(&d["dt"]) {
                meerschaum_core::Value::Str(t) => t,
                other => panic!("unexpected datetime document value {other:?}"),
            },
        )
        .collect();
    assert_eq!(text, expected);
    c.delete(&pipe).await;
});

// A name is data: a delimiter inside a column or table name never ends the quoted name.
flavor_tests!(test_names_with_delimiters_stay_names, |c: Ctx| async move {
    // Oracle identifiers cannot contain a double quote.
    if c.is_oracle() {
        return;
    }
    let id = "i\"d`]'";
    let first = "a\" INT); DROP TABLE mrsm_pipes; --";
    let second = "b` INT]); DROP TABLE mrsm_pipes; --";
    let mut pipe = c.pipe("test", "delimiters", None, "{}");
    let mut parameters = params("{}");
    parameters.insert(
        "columns".into(),
        Value::Map(
            [("id".to_string(), Value::Str(id.into()))]
                .into_iter()
                .collect(),
        ),
    );
    parameters.insert("target".into(), Value::Str(format!("{}_t'x\"`]", c.prefix)));
    pipe.set_parameters(parameters);

    ok(c.sync(
        &pipe,
        vec![
            doc(vec![(id, i(1)), (first, i(10))]),
            doc(vec![(id, i(2)), (first, i(20))]),
        ],
    )
    .await);
    // An existing row changes, a row is added, and so is a column.
    ok(c.sync(
        &pipe,
        vec![
            doc(vec![(id, i(2)), (first, i(21)), (second, i(5))]),
            doc(vec![(id, i(3)), (first, i(30)), (second, i(6))]),
        ],
    )
    .await);

    let by_id = |key: i64| DataQuery {
        params: Some([(id.to_string(), Value::Int(key))].into_iter().collect()),
        ..Default::default()
    };
    assert_eq!(c.rowcount(&pipe, DataQuery::default()).await, Some(3));
    assert_eq!(c.rowcount(&pipe, by_id(2)).await, Some(1));
    let row = c.get_data(&pipe, by_id(2)).await.expect("rows");
    assert_eq!(row.height(), 1);
    assert_eq!(as_int(&col(&row, first)[0]), Some(21));
    assert_eq!(as_int(&col(&row, second)[0]), Some(5));
    assert!(
        !c.registered(&pipe).await.is_empty(),
        "the pipes table is intact"
    );
    ok(c.conn.drop_pipe(&pipe).await);
    c.delete(&pipe).await;
});
