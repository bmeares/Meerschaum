//! The `geopackage` flavor: GeoPackage metadata, binary geometry encoding and R-tree spatial
//! indices, plus a round trip of the recorded v4.1.4 geometry scenarios.

#[allow(unused_imports)]
use crate::common;
use std::path::{Path, PathBuf};

use crate::common::*;
use meerschaum_connector::{DataQuery, SyncOptions};
use meerschaum_connector_sql::SqlConnector;
use meerschaum_connector_sql::driver::SqlValue;
use meerschaum_core::{Pipe, Value};
use meerschaum_kernel::Geometry;
use meerschaum_kernel::enforce::PipeInput;
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};
use serde_json::{Value as J, json};

fn geom(wkt: &str) -> KValue {
    KValue::Geometry(Geometry::from_wkt(wkt).unwrap())
}

async fn scalar(conn: &SqlConnector, sql: &str) -> Option<SqlValue> {
    conn.driver().value(sql).await.unwrap()
}

async fn count(conn: &SqlConnector, sql: &str) -> i64 {
    scalar(conn, sql).await.and_then(|v| v.as_i64()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn geopackage_metadata_and_rtree() {
    let path = temp_sqlite_path("gpkg_meta").with_extension("gpkg");
    let conn = SqlConnector::from_uri("rs_gpkg", &format!("geopackage:///{}", path.display()))
        .await
        .unwrap();
    let pipe = Pipe::builder("geo", "parcels")
        .instance(&conn.keys())
        .parameters(params(
            r#"{"columns": {"datetime": "dt", "id": "id"},
                "dtypes": {"geometry": "geometry[MultiPolygon, 2263]"},
                "indices": {"geometry": "geometry"}}"#,
        ))
        .build()
        .unwrap();
    let docs = vec![
        doc(vec![
            ("dt", ndt(2024, 1, 1, 0, 0)),
            ("id", i(1)),
            (
                "geometry",
                geom("MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)))"),
            ),
        ]),
        doc(vec![
            ("dt", ndt(2024, 1, 2, 0, 0)),
            ("id", i(2)),
            (
                "geometry",
                geom("MULTIPOLYGON (((10 10, 12 10, 12 13, 10 13, 10 10)))"),
            ),
        ]),
        doc(vec![("dt", ndt(2024, 1, 3, 0, 0)), ("id", i(3))]),
    ];
    let res = conn
        .sync(&pipe, PipeInput::Docs(docs), &SyncOptions::default())
        .await;
    assert!(res.success, "{}", res.message);

    // GeoPackage header and metadata.
    assert_eq!(
        count(&conn, "PRAGMA application_id").await,
        meerschaum_connector_sql::instance::geopackage::GPKG_APPLICATION_ID
    );
    assert_eq!(
        scalar(
            &conn,
            "SELECT column_name || '|' || geometry_type_name || '|' || srs_id FROM gpkg_geometry_columns WHERE table_name = 'geo_parcels'"
        )
        .await,
        Some(SqlValue::Text("geometry|MULTIPOLYGON|2263".into()))
    );
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM gpkg_contents WHERE table_name = 'geo_parcels' AND data_type = 'features' AND srs_id = 2263"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM gpkg_spatial_ref_sys WHERE srs_id = 2263 AND organization = 'EPSG'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM gpkg_ogr_contents WHERE table_name = 'geo_parcels' AND feature_count IS NULL"
        )
        .await,
        1
    );
    // GeoPackage binary geometry (`GP` magic, srs_id -1 as v4 writes it).
    assert_eq!(
        scalar(
            &conn,
            "SELECT hex(substr(geometry, 1, 8)) FROM geo_parcels WHERE id = 1"
        )
        .await,
        Some(SqlValue::Text("47500001FFFFFFFF".into()))
    );

    // The R-tree holds one box per non-null geometry, maintained by the triggers.
    let rtree = "rtree_geo_parcels_geometry";
    assert_eq!(
        count(&conn, &format!("SELECT COUNT(*) FROM {rtree}")).await,
        2
    );
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM gpkg_extensions WHERE table_name = 'geo_parcels' AND extension_name = 'gpkg_rtree_index'"
        )
        .await,
        1
    );
    let maxy = |id: i64| {
        let conn = &conn;
        async move {
            match scalar(
                conn,
                &format!(
                    "SELECT r.maxy FROM {rtree} r JOIN geo_parcels t ON t.rowid = r.id WHERE t.id = {id}"
                ),
            )
            .await
            {
                Some(SqlValue::Float(f)) => Some(f),
                _ => None,
            }
        }
    };
    assert_eq!(maxy(2).await, Some(13.0));

    // An update moves the box; a new geometry for a null row adds one.
    let res = conn
        .sync(
            &pipe,
            PipeInput::Docs(vec![
                doc(vec![
                    ("dt", ndt(2024, 1, 2, 0, 0)),
                    ("id", i(2)),
                    (
                        "geometry",
                        geom("MULTIPOLYGON (((10 10, 12 10, 12 20, 10 20, 10 10)))"),
                    ),
                ]),
                doc(vec![
                    ("dt", ndt(2024, 1, 3, 0, 0)),
                    ("id", i(3)),
                    (
                        "geometry",
                        geom("MULTIPOLYGON (((5 5, 6 5, 6 6, 5 6, 5 5)))"),
                    ),
                ]),
            ]),
            &SyncOptions::default(),
        )
        .await;
    assert!(res.success, "{}", res.message);
    assert_eq!(maxy(2).await, Some(20.0));
    assert_eq!(maxy(3).await, Some(6.0));
    assert_eq!(
        count(&conn, &format!("SELECT COUNT(*) FROM {rtree}")).await,
        3
    );

    // Spatial query through the index.
    assert_eq!(
        count(
            &conn,
            &format!("SELECT COUNT(*) FROM {rtree} WHERE minx <= 5.5 AND maxx >= 5.5 AND miny <= 5.5 AND maxy >= 5.5")
        )
        .await,
        1
    );

    // Data round-trips.
    let df = conn
        .get_pipe_data(&pipe, &DataQuery::default())
        .await
        .unwrap()
        .unwrap();
    let geoms = df.data("geometry").unwrap().values();
    match &geoms[0] {
        KValue::Geometry(g) => assert_eq!(g.to_wkt(), "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)))"),
        other => panic!("not a geometry: {other:?}"),
    }

    // Deleting rows clears their boxes.
    let res = conn
        .clear_pipe(
            &pipe,
            &DataQuery {
                params: Some(params(r#"{"id": 1}"#)),
                ..Default::default()
            },
        )
        .await;
    assert!(res.success, "{}", res.message);
    assert_eq!(
        count(&conn, &format!("SELECT COUNT(*) FROM {rtree}")).await,
        2
    );

    // Dropping and recreating the index; vacuum rebuilds it.
    let res = conn.drop_pipe_indices(&pipe, None).await;
    assert!(res.success, "{}", res.message);
    assert_eq!(
        count(
            &conn,
            &format!("SELECT COUNT(*) FROM sqlite_master WHERE name = '{rtree}'")
        )
        .await,
        0
    );
    let res = conn.create_pipe_indices(&pipe, None).await;
    assert!(res.success, "{}", res.message);
    assert_eq!(
        count(&conn, &format!("SELECT COUNT(*) FROM {rtree}")).await,
        2
    );
    let res = conn.vacuum_pipe(&pipe, false).await;
    assert!(res.success, "{}", res.message);
    assert_eq!(
        count(&conn, &format!("SELECT COUNT(*) FROM {rtree}")).await,
        2
    );

    // Dropping the pipe removes its metadata.
    let res = conn.drop_pipe(&pipe).await;
    assert!(res.success, "{}", res.message);
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM gpkg_contents WHERE table_name = 'geo_parcels'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT COUNT(*) FROM sqlite_master WHERE name = '{rtree}'")
        )
        .await,
        0
    );

    // A table without geometry is a plain table.
    let plain = Pipe::builder("geo", "plain")
        .instance(&conn.keys())
        .parameters(params(r#"{"columns": {"id": "id"}}"#))
        .build()
        .unwrap();
    let res = conn
        .sync(
            &plain,
            PipeInput::Docs(vec![doc(vec![("id", i(1)), ("v", fl(1.5))])]),
            &SyncOptions::default(),
        )
        .await;
    assert!(res.success, "{}", res.message);
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM gpkg_contents WHERE table_name = 'geo_plain'"
        )
        .await,
        0
    );
    conn.driver().close().await;
    let _ = std::fs::remove_file(&path);
}

// ------------------------------------------------------------------------------------------
// Parity with v4.
// ------------------------------------------------------------------------------------------

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/geopackage")
}

fn scenario() -> J {
    serde_json::from_str(&std::fs::read_to_string(fixtures().join("scenario.json")).unwrap())
        .unwrap()
}

fn decode(v: &J) -> KValue {
    match v {
        J::Null => KValue::Null,
        J::Bool(b) => KValue::Bool(*b),
        J::Number(n) => match n.as_i64() {
            Some(i) => KValue::Int(i),
            None => KValue::Float(n.as_f64().unwrap()),
        },
        J::String(s) => KValue::Str(s.clone()),
        J::Object(o) if o.contains_key("$dt") => {
            let dt = chrono::DateTime::parse_from_rfc3339(o["$dt"].as_str().unwrap()).unwrap();
            KValue::Datetime(DateTimeValue::utc(dt.naive_utc()))
        }
        J::Object(o) if o.contains_key("$wkt") => geom(o["$wkt"].as_str().unwrap()),
        other => KValue::json(other.clone()),
    }
}

fn spec_pipe(conn: &SqlConnector, spec: &J) -> Pipe {
    Pipe::builder(
        spec["connector_keys"].as_str().unwrap(),
        spec["metric_key"].as_str().unwrap(),
    )
    .location(spec["location_key"].as_str())
    .instance(&conn.keys())
    .parameters(
        Value::from_json_str(&spec["parameters"].to_string())
            .unwrap()
            .to_map(),
    )
    .build()
    .unwrap()
}

/// Rust's `get_data` of every scenario pipe: geometries as WKT, other cells as `str()`.
async fn rust_read(db: &Path) -> J {
    let conn = SqlConnector::from_uri("gpkg_parity_rs", &format!("geopackage:///{}", db.display()))
        .await
        .unwrap();
    let mut out = serde_json::Map::new();
    for spec in scenario()["pipes"].as_array().unwrap() {
        let pipe = spec_pipe(&conn, spec);
        let sp = conn.sql_pipe(&pipe).unwrap();
        let df = conn
            .get_pipe_data(&pipe, &DataQuery::default())
            .await
            .unwrap()
            .unwrap();
        let rows: Vec<J> = meerschaum_connector::pipe_ops::frame_to_docs(&df)
            .iter()
            .map(|d| {
                J::Object(
                    d.iter()
                        .map(|(k, v)| {
                            let cell = match v {
                                v if v.is_na() => J::Null,
                                KValue::Geometry(g) => J::String(g.to_wkt()),
                                other => J::String(other.py_str()),
                            };
                            (k.clone(), cell)
                        })
                        .collect(),
                )
            })
            .collect();
        out.insert(sp.target.clone(), json!({ "rows": rows }));
    }
    conn.driver().close().await;
    J::Object(out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn geopackage_v4_parity() {
    let work = tempfile::tempdir().unwrap();
    let rs_db = work.path().join("scenario.gpkg");
    let expected: J =
        serde_json::from_str(include_str!("../fixtures/geopackage/results.json")).unwrap();
    let py_res = &expected["sync"];
    let conn = SqlConnector::from_uri(
        "gpkg_parity_rs",
        &format!("geopackage:///{}", rs_db.display()),
    )
    .await
    .unwrap();
    for (i, spec) in scenario()["pipes"].as_array().unwrap().iter().enumerate() {
        let pipe = spec_pipe(&conn, spec);
        let docs = spec["docs"]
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
        assert!(res.success, "rust sync of pipe {i}: {}", res.message);
        assert_eq!(
            py_res[i][0],
            J::Bool(true),
            "v4 sync of pipe {i}: {}",
            py_res[i]
        );
        assert_eq!(
            py_res[i][1].as_str().unwrap(),
            res.message,
            "message of pipe {i}"
        );
    }
    conn.driver().close().await;

    assert_eq!(rust_read(&rs_db).await, expected["read"]);
}
