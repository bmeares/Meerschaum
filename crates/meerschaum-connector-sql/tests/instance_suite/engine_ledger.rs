//! The engine ledger on SQL instances: compaction in one statement keeps each parent's newest
//! entry and what consumer cursors still need, a process's first write compacts every parent
//! through its stored cursors, and a ledger kept in a compressed TimescaleDB hypertable is
//! moved to uncompressed rows.
//!
//! SQLite always runs; PostgreSQL and TimescaleDB run when `MRSM_TEST_PG_URI` and
//! `MRSM_TEST_TIMESCALE_URI` are set, each in its own schema dropped at the end.

use chrono::{DateTime, TimeDelta, Utc};
use meerschaum_connector::InstanceConnector;
use meerschaum_connector::pipe_ops::Doc;
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::{Pipe, Value};
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};

use super::instance_rename::{read_engine_rows, write_engine_rows};
use crate::common::*;

fn entry(pipe_ref: &str, seq: i64, created: DateTime<Utc>) -> Doc {
    doc(vec![
        (
            "created",
            KValue::Datetime(DateTimeValue::utc(created.naive_utc())),
        ),
        ("pipe_ref", s(pipe_ref)),
        ("seq", i(seq)),
        ("begin", KValue::Null),
        ("end", KValue::Null),
    ])
}

fn cursor(parent: &str, child: &str, seq: i64) -> Doc {
    doc(vec![
        ("parent_ref", s(parent)),
        ("child_ref", s(child)),
        ("seq", i(seq)),
        ("parent_watermark_at_cursor", KValue::Null),
        ("role", s("data")),
    ])
}

async fn seqs(c: &Ctx, pipe_ref: &str) -> Vec<i64> {
    let mut out: Vec<i64> = read_engine_rows(c, "engine_ledger")
        .await
        .iter()
        .filter(|d| d.get("pipe_ref") == Some(&s(pipe_ref)))
        .filter_map(|d| d.get("seq").and_then(as_int))
        .collect();
    out.sort();
    out
}

/// A fresh connector on the same database: a new process, as far as its caches go.
async fn reopen(c: &Ctx, schema: &str) -> Ctx {
    match c.sqlite_path() {
        Some(path) => {
            let uri = format!("sqlite:///{}", path.display());
            let conn = SqlConnector::from_uri("rs_test_sqlite", &uri)
                .await
                .unwrap();
            let mut fresh = Ctx::with_conn(c.flavor, conn, "ledger_reopen");
            fresh.prefix = c.prefix.clone();
            fresh
        }
        None => {
            let mut fresh = ctx_in_schema(c.flavor, "ledger_reopen", schema)
                .await
                .unwrap();
            fresh.prefix = c.prefix.clone();
            fresh
        }
    }
}

async fn open(flavor: &'static str, test: &str) -> Option<(Ctx, String)> {
    let schema = format!(
        "w5ledger_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    );
    Some((ctx_in_schema(flavor, test, &schema).await?, schema))
}

async fn close(c: &Ctx, schema: &str) {
    if !c.is_pg() {
        return;
    }
    for metric in ["engine_ledger", "engine_cursors"] {
        let pipe = c.conn.engine_state_pipe(&c.conn.keys(), metric).unwrap();
        let sp = c.conn.sql_pipe(&pipe).unwrap();
        let _ = c
            .conn
            .driver()
            .exec(&format!(
                "DROP TABLE IF EXISTS {}",
                c.conn.pipe_table_name(&sp)
            ))
            .await;
    }
    let _ = c
        .conn
        .driver()
        .exec(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .await;
}

async fn compaction(flavor: &'static str) {
    let Some((c, schema)) = open(flavor, "ledger_compact").await else {
        return;
    };
    let keys = c.conn.keys();
    let (a, b) = (format!("{}:a", c.prefix), format!("{}:b", c.prefix));
    let now = Utc::now();
    let old = now - TimeDelta::hours(2);
    let since = now - TimeDelta::hours(1);
    let mut rows: Vec<Doc> = (1..=4).map(|n| entry(&a, n, old)).collect();
    rows.push(entry(&a, 5, now));
    rows.extend((1..=3).map(|n| entry(&b, n, old)));
    write_engine_rows(&c, "engine_ledger", rows).await;

    // Consumed through the lowest cursor; the rest stays.
    let deleted = c
        .conn
        .compact_engine_ledger(&keys, &a, Some(3), since)
        .await;
    assert_eq!(deleted.unwrap(), Some(3));
    assert_eq!(seqs(&c, &a).await, vec![4, 5]);
    // No consumer cursor: entries older than the unread window go, the newest never does.
    let deleted = c.conn.compact_engine_ledger(&keys, &a, None, since).await;
    assert_eq!(deleted.unwrap(), Some(1));
    let deleted = c.conn.compact_engine_ledger(&keys, &a, Some(99), now).await;
    assert_eq!(deleted.unwrap(), Some(0));
    assert_eq!(seqs(&c, &a).await, vec![5]);
    assert_eq!(seqs(&c, &b).await, vec![1, 2, 3]);
    // A stored cursor caps the floor and turns the unread window off.
    write_engine_rows(&c, "engine_cursors", vec![cursor(&b, "child", 1)]).await;
    let deleted = c
        .conn
        .compact_engine_ledger(&keys, &b, Some(99), since)
        .await;
    assert_eq!(deleted.unwrap(), Some(1));
    let deleted = c.conn.compact_engine_ledger(&keys, &b, None, since).await;
    assert_eq!(deleted.unwrap(), Some(0));
    assert_eq!(seqs(&c, &b).await, vec![2, 3]);

    if flavor == "timescaledb" {
        let pipe = c.conn.engine_state_pipe(&keys, "engine_ledger").unwrap();
        let sp = c.conn.sql_pipe(&pipe).unwrap();
        let hypertables = c
            .conn
            .value(&format!(
                "SELECT COUNT(*) FROM timescaledb_information.hypertables \
                 WHERE hypertable_name = '{}'",
                sp.target
            ))
            .await
            .and_then(|v| v.as_i64());
        assert_eq!(hypertables, Some(0), "a new ledger is a plain table");
    }
    close(&c, &schema).await;
}

/// The first ledger write of a process compacts every parent against the stored cursors.
async fn first_write_compacts(flavor: &'static str) {
    let Some((c, schema)) = open(flavor, "ledger_first").await else {
        return;
    };
    let [p, q, r, t] = ["p", "q", "r", "t"].map(|name| format!("{}:{name}", c.prefix));
    let old = Utc::now() - TimeDelta::hours(2);
    let mut rows: Vec<Doc> = (1..=3).map(|n| entry(&p, n, old)).collect();
    rows.extend((1..=3).map(|n| entry(&q, n, old)));
    rows.extend((1..=3).map(|n| entry(&t, n, old)));
    write_engine_rows(&c, "engine_ledger", rows).await;
    let cursors = vec![
        cursor(&q, "child", 1),
        cursor(&q, "other", 2),
        cursor(&t, "child", 9),
    ];
    write_engine_rows(&c, "engine_cursors", cursors).await;

    let next = reopen(&c, &schema).await;
    write_engine_rows(&next, "engine_ledger", vec![entry(&r, 1, Utc::now())]).await;
    assert_eq!(
        seqs(&next, &p).await,
        vec![1, 2, 3],
        "no stored cursor: a consumer's first run may still read them"
    );
    assert_eq!(seqs(&next, &q).await, vec![2, 3], "after the lowest cursor");
    assert_eq!(seqs(&next, &t).await, vec![3], "the newest entry stays");
    assert_eq!(seqs(&next, &r).await, vec![1]);
    close(&c, &schema).await;
}

/// A ledger an earlier release kept in a compressed hypertable is uncompressed, loses its
/// compression policy and gains the `(pipe_ref, seq)` index on a process's first write.
async fn legacy_hypertable_is_uncompressed(c: Ctx, schema: String) {
    let keys = c.conn.keys();
    let current = c.conn.engine_state_pipe(&keys, "engine_ledger").unwrap();
    let mut legacy_params = current.parameters().clone();
    legacy_params.shift_remove("hypertable");
    legacy_params.shift_remove("indices");
    legacy_params.insert(
        "compress".into(),
        Value::from_json_str(r#"{"after": "7 days"}"#).unwrap(),
    );
    let legacy = Pipe::builder("mrsm", "engine_ledger")
        .instance(&keys)
        .parameters(legacy_params)
        .kwarg("temporary", true)
        .kwarg("static", true)
        .kwarg("cache", false)
        .build()
        .unwrap();
    let p = format!("{}:p", c.prefix);
    let rows: Vec<Doc> = (1..=3)
        .map(|n| entry(&p, n, Utc::now() - TimeDelta::days(30 - n)))
        .collect();
    ok(c.sync(&legacy, rows).await);
    ok(c.conn.apply_compression_policy(&legacy).await);
    let sp = c.conn.sql_pipe(&current).unwrap();
    let ledger_schema = c
        .conn
        .get_pipe_schema(&sp)
        .unwrap_or_else(|| schema.clone());
    let chunks = format!(
        "FROM timescaledb_information.chunks WHERE hypertable_schema = '{ledger_schema}' \
         AND hypertable_name = '{}'",
        sp.target
    );
    let count = |sql: String| {
        let conn = &c.conn;
        async move { conn.value(&sql).await.and_then(|v| v.as_i64()).unwrap_or(0) }
    };
    count(format!(
        "SELECT COUNT(public.compress_chunk(format('%I.%I', chunk_schema, chunk_name)::regclass)) \
         {chunks} AND NOT is_compressed"
    ))
    .await;
    let compressed = format!("SELECT COUNT(*) {chunks} AND is_compressed");
    let policies = format!(
        "SELECT COUNT(*) FROM timescaledb_information.jobs WHERE proc_name = \
         'policy_compression' AND hypertable_schema = '{ledger_schema}' AND hypertable_name = '{}'",
        sp.target
    );
    assert!(count(compressed.clone()).await >= 1);
    assert_eq!(count(policies.clone()).await, 1);

    let next = reopen(&c, &schema).await;
    write_engine_rows(&next, "engine_ledger", vec![entry(&p, 4, Utc::now())]).await;
    assert_eq!(count(compressed).await, 0);
    assert_eq!(count(policies).await, 0);
    let index = count(format!(
        "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = '{ledger_schema}' \
         AND tablename = '{}' AND indexdef LIKE '%(pipe_ref, seq)%'",
        sp.target
    ))
    .await;
    assert_eq!(index, 1);
    assert_eq!(seqs(&next, &p).await, vec![1, 2, 3, 4]);
    close(&c, &schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_compaction() {
    compaction("sqlite").await;
    first_write_compacts("sqlite").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgresql_compaction() {
    compaction("postgresql").await;
    first_write_compacts("postgresql").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timescaledb_compaction() {
    compaction("timescaledb").await;
    first_write_compacts("timescaledb").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timescaledb_legacy_ledger_is_uncompressed() {
    let Some((c, schema)) = open("timescaledb", "ledger_legacy").await else {
        return;
    };
    legacy_hypertable_is_uncompressed(c, schema).await;
}
