//! Replay both phases of the SQLite scenario against v4.1.4 sync messages and reads.

use std::path::{Path, PathBuf};

use meerschaum_connector::{DataQuery, SyncOptions};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_core::{Pipe, Value};
use meerschaum_kernel::enforce::PipeInput;
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};
use serde_json::{Value as J, json};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cross_impl")
}

/// Decode the scenario's tagged values (`$dt`, `$date`, `$dec`, `$uuid`, `$bytes`).
fn decode(v: &J) -> KValue {
    match v {
        J::Null => KValue::Null,
        J::Bool(b) => KValue::Bool(*b),
        J::Number(n) => match n.as_i64() {
            Some(i) => KValue::Int(i),
            None => KValue::Float(n.as_f64().unwrap()),
        },
        J::String(s) => KValue::Str(s.clone()),
        J::Object(o) if o.len() == 1 && o.keys().next().unwrap().starts_with('$') => {
            let (tag, val) = o.iter().next().unwrap();
            let s = val.as_str().unwrap();
            match tag.as_str() {
                "$dt" => {
                    let dt = chrono::DateTime::parse_from_rfc3339(s).unwrap();
                    KValue::Datetime(DateTimeValue::utc(dt.naive_utc()))
                }
                "$date" => KValue::Date(chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()),
                "$dec" => KValue::Decimal(meerschaum_kernel::Decimal::parse(s).unwrap()),
                "$uuid" => KValue::Uuid(uuid::Uuid::parse_str(s).unwrap()),
                "$bytes" => KValue::Bytes(
                    (0..s.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                        .collect(),
                ),
                other => panic!("unknown tag {other}"),
            }
        }
        other => KValue::json(other.clone()),
    }
}

fn scenario() -> J {
    let text = std::fs::read_to_string(fixtures().join("scenario.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn spec_pipe(conn: &SqlConnector, spec: &J) -> Pipe {
    let params = Value::from_json_str(&spec["parameters"].to_string())
        .unwrap()
        .to_map();
    Pipe::builder(
        spec["connector_keys"].as_str().unwrap(),
        spec["metric_key"].as_str().unwrap(),
    )
    .location(spec["location_key"].as_str())
    .instance(&conn.keys())
    .parameters(params)
    .build()
    .unwrap()
}

fn spec_key(spec: &J) -> String {
    format!(
        "{}:{}:{}",
        spec["connector_keys"].as_str().unwrap(),
        spec["metric_key"].as_str().unwrap(),
        spec["location_key"].as_str().unwrap_or("None")
    )
}

async fn connect(db: &Path) -> SqlConnector {
    SqlConnector::from_uri("xi_rs", &format!("sqlite:///{}", db.display()))
        .await
        .unwrap()
}

async fn rust_sync(conn: &SqlConnector, sc: &J, phase: usize) -> Vec<(bool, String)> {
    let mut out = Vec::new();
    for spec in sc["pipes"].as_array().unwrap() {
        let pipe = spec_pipe(conn, spec);
        if spec["inplace"].as_bool() == Some(true) {
            // `Pipe.sync()` registers the pipe before syncing in place.
            if conn.get_pipe_id(&pipe).await.unwrap().is_none() {
                let reg = conn.register_pipe(&pipe).await;
                assert!(reg.success, "{}", reg.message);
            }
            let res = conn
                .sync_pipe_inplace(
                    &pipe,
                    None,
                    meerschaum_connector_sql::queries::metadef::Bound::Default,
                    meerschaum_connector_sql::queries::metadef::Bound::None,
                    true,
                )
                .await;
            out.push((res.success, res.message));
            continue;
        }
        let docs = spec["phases"][phase]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| {
                d.as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), decode(v)))
                    .collect()
            })
            .collect();
        let res = conn
            .sync(&pipe, PipeInput::Docs(docs), &SyncOptions::default())
            .await;
        out.push((res.success, res.message));
    }
    out
}

fn normalize(v: &KValue) -> J {
    if v.is_na() {
        J::Null
    } else {
        J::String(v.py_str())
    }
}

async fn rust_read(conn: &SqlConnector, sc: &J) -> J {
    let mut out = serde_json::Map::new();
    for spec in sc["pipes"].as_array().unwrap() {
        let pipe = spec_pipe(conn, spec);
        let key = spec_key(spec);
        let docs = conn
            .get_pipe_data(&pipe, &DataQuery::default())
            .await
            .unwrap()
            .map(|df| {
                J::Array(
                    meerschaum_connector::pipe_ops::frame_to_docs(&df)
                        .iter()
                        .map(|d| {
                            J::Object(d.iter().map(|(k, v)| (k.clone(), normalize(v))).collect())
                        })
                        .collect(),
                )
            })
            .unwrap_or(J::Null);
        out.insert(key.clone(), docs);
        let sp = conn.sql_pipe(&pipe).unwrap();
        let state = conn.pipe_state(&sp).await;
        let st = conn.get_sync_time(&pipe, None, true, false).await.unwrap();
        let st = conn.parse_date_bound(&sp, &state.dtypes, st).unwrap();
        out.insert(
            format!("{key}:sync_time"),
            st.map(|b| J::String(b.py_str())).unwrap_or(J::Null),
        );
        out.insert(
            format!("{key}:rowcount"),
            json!(
                conn.get_pipe_rowcount(&pipe, &DataQuery::default())
                    .await
                    .unwrap()
            ),
        );
        out.insert(
            format!("{key}:columns_types"),
            serde_json::to_value(conn.get_pipe_columns_types(&pipe).await.unwrap()).unwrap(),
        );
    }
    J::Object(out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_sync_and_read_recording() {
    let work = tempfile::tempdir().unwrap();
    let db = work.path().join("scenario.db");
    let mut expected: J =
        serde_json::from_str(include_str!("../fixtures/cross_impl/results.json")).unwrap();
    let sc = scenario();
    for phase in 0..=1 {
        let conn = connect(&db).await;
        let results = rust_sync(&conn, &sc, phase).await;
        conn.driver().close().await;
        assert_eq!(json!(results), expected[phase.to_string()], "phase {phase}");
    }

    // SQLite left the computed column untyped in v4. v5 assigns a type for safe resyncs.
    let conn = connect(&db).await;
    let actual = rust_read(&conn, &sc).await;
    conn.driver().close().await;
    let key = "sql:xi:templated:None:columns_types";
    assert_eq!(expected["read"][key]["val2"], "NULL");
    expected["read"][key]["val2"] = json!("FLOAT");
    assert_eq!(actual, expected["read"]);
}
