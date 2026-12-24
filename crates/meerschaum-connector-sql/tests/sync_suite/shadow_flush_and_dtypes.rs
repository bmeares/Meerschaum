//! Integration tests for targeted in-place `alter_columns` on explicit `pipe.dtypes` changes
//! and atomic shadow-table swaps on [`meerschaum_connector_sql::SqlConnector`].
#[allow(unused_imports)]
use crate::common;
use crate::common::*;

use meerschaum_connector::{InstanceConnector, ShadowFlushSupport, ShadowSwapOutcome};
use meerschaum_connector_sql::ident::sql_item_name;
use meerschaum_core::{Map, Pipe, Value};

fn with_dtypes(pipe: &Pipe, dtypes_json: &str) -> Pipe {
    let mut updated = pipe.clone();
    let dtypes = Value::from_json_str(dtypes_json)
        .expect("valid dtypes JSON")
        .to_map();
    let mut patch = Map::new();
    patch.insert("dtypes".into(), Value::Map(dtypes));
    updated.update_parameters(patch);
    updated
}

flavor_tests!(
    explicit_dtypes_alter_in_place_and_preserve_indexes,
    |c: Ctx| async move {
        if c.is_oracle() {
            return;
        }
        let pipe = c.pipe(
            "sf",
            "dtypes_ok",
            None,
            r#"{"columns": {"datetime": "ts", "id": "id", "value": "v"}}"#,
        );
        let row1 = doc(vec![
            ("ts", ndt(2024, 1, 1, 0, 0)),
            ("id", i(1)),
            ("v", i(10)),
            ("label", s("42")),
        ]);
        ok(c.sync(&pipe, vec![row1]).await);

        let before_types = c.conn.get_pipe_columns_types(&pipe).await.expect("types");
        let before_indices = c
            .conn
            .get_pipe_columns_indices(&pipe)
            .await
            .expect("indices");
        if c.flavor != "duckdb" {
            assert!(
                !before_indices.is_empty(),
                "{}: expected indices on pipe table",
                c.flavor
            );
        }

        // Alter `v` (via role key `value`) from INT -> FLOAT, and `label` from TEXT -> INT.
        let altered = with_dtypes(&pipe, r#"{"value": "float", "label": "int"}"#);
        let row2 = doc(vec![
            ("ts", ndt(2024, 1, 2, 0, 0)),
            ("id", i(2)),
            ("v", fl(20.5)),
            ("label", i(100)),
        ]);
        ok(c.sync(&altered, vec![row2]).await);

        let after_types = c
            .conn
            .get_pipe_columns_types(&altered)
            .await
            .expect("types");
        let v_type = after_types["v"].to_ascii_uppercase();
        let label_type = after_types["label"].to_ascii_uppercase();
        assert!(
            v_type.contains("FLOAT") || v_type.contains("DOUBLE") || v_type.contains("REAL"),
            "{}: expected float type for v (was {}), got {v_type}",
            c.flavor,
            before_types["v"]
        );
        assert!(
            label_type.contains("INT"),
            "{}: expected integer type for label (was {}), got {label_type}",
            c.flavor,
            before_types["label"]
        );

        let docs = c.docs(&altered).await;
        assert_eq!(docs.len(), 2, "{}", c.flavor);
        let labels: Vec<i64> = docs.iter().filter_map(|d| as_int(&d["label"])).collect();
        assert_eq!(labels, vec![42, 100], "{}", c.flavor);

        let after_indices = c
            .conn
            .get_pipe_columns_indices(&altered)
            .await
            .expect("indices");
        if c.flavor != "duckdb" {
            assert!(
                !after_indices.is_empty(),
                "{}: expected indices to be preserved after explicit alter",
                c.flavor
            );
            // The catalog lists a column's indices in no particular order.
            let named = |indices: Option<&Vec<_>>| {
                let mut named: Vec<String> = indices
                    .into_iter()
                    .flatten()
                    .map(|index| format!("{index:?}"))
                    .collect();
                named.sort();
                named
            };
            assert_eq!(
                named(after_indices.get("v")),
                named(before_indices.get("v")),
                "{}",
                c.flavor
            );
        }

        c.delete(&altered).await;
    }
);

// SQL Server cannot index `NVARCHAR(MAX)`: an indexed column declared as text leaves its indices,
// and the sync goes on. A unique index refuses the change and stays as it is.
#[cfg(feature = "mssql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mssql_columns_that_become_text_leave_their_indices() {
    let Some(c) = ctx("mssql", "text_index").await else {
        return;
    };
    let row = |day: u32, v| {
        doc(vec![
            ("ts", ndt(2024, 1, day, 0, 0)),
            ("id", i(day as i64)),
            ("v", v),
        ])
    };
    for (location, dtype, value) in [
        ("text", "str", s("twenty")),
        ("doc", "json", j(r#"{"twenty": 20}"#)),
    ] {
        let pipe = c.pipe(
            "sf",
            "text_index",
            Some(location),
            r#"{"columns": {"datetime": "ts", "id": "id", "value": "v"},
                "indices": {"both": ["id", "v"]}}"#,
        );
        ok(c.sync(&pipe, vec![row(1, i(10))]).await);
        let table = c.conn.pipe_table_name(&c.conn.sql_pipe(&pipe).unwrap());
        let names = async |pipe: &Pipe, column: &str| {
            let indices = c.conn.get_pipe_columns_indices(pipe).await.unwrap();
            let mut names: Vec<String> = indices
                .get(column)
                .into_iter()
                .flatten()
                .filter_map(|index| index.name.clone())
                .collect();
            names.sort();
            names
        };
        let (of_v, of_id) = (names(&pipe, "v").await, names(&pipe, "id").await);
        assert!(of_v.len() >= 2, "{of_v:?}");

        let unique = format!("UX_{}_{location}", c.prefix);
        let created = c
            .conn
            .exec_checked(&format!(
                "CREATE UNIQUE INDEX [{unique}] ON {table} (ts, v)"
            ))
            .await;
        assert!(created.is_ok(), "{created:?}");
        let altered = with_dtypes(&pipe, &format!(r#"{{"v": "{dtype}"}}"#));
        let refused = c.sync(&altered, vec![row(2, value.clone())]).await;
        assert!(!refused.success);
        assert!(refused.message.contains(&unique), "{}", refused.message);
        assert_eq!(names(&pipe, "v").await.len(), of_v.len() + 1);
        assert_eq!(c.docs(&pipe).await.len(), 1);

        let drop_unique = format!("DROP INDEX [{unique}] ON {table}");
        assert!(c.conn.exec(&drop_unique).await.is_some());
        ok(c.sync(&altered, vec![row(2, value.clone())]).await);
        ok(c.sync(&altered, vec![row(3, value)]).await);
        let types = c.conn.get_pipe_columns_types(&altered).await.unwrap();
        assert!(types["v"].to_uppercase().contains("CHAR"), "{types:?}");
        assert_eq!(names(&altered, "v").await, Vec::<String>::new());
        assert_eq!(names(&altered, "id").await, of_id);
        assert_eq!(c.docs(&altered).await.len(), 3);
        c.delete(&altered).await;
    }
}

flavor_tests!(
    explicit_dtypes_uncastable_values_fail_without_text_fallback,
    |c: Ctx| async move {
        if c.is_oracle() {
            return;
        }
        let pipe = c.pipe(
            "sf",
            "dtypes_bad",
            None,
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#,
        );
        let row1 = doc(vec![
            ("ts", ndt(2024, 1, 1, 0, 0)),
            ("id", i(1)),
            ("label", s("not_a_number")),
        ]);
        ok(c.sync(&pipe, vec![row1]).await);

        // Changing `label` to `int` when existing rows contain `"not_a_number"` must fail
        // cleanly without silently corrupting rows to 0 or falling back to TEXT.
        let bad_int = with_dtypes(&pipe, r#"{"label": "int"}"#);
        let row2 = doc(vec![
            ("ts", ndt(2024, 1, 2, 0, 0)),
            ("id", i(2)),
            ("label", i(7)),
        ]);
        let res = c.sync(&bad_int, vec![row2]).await;
        assert!(
            !res.success,
            "{}: expected uncastable TEXT->INT alter to fail, got: {}",
            c.flavor, res.message
        );
        assert!(
            res.message.contains("label") && res.message.contains("int"),
            "{}: error should name column and target dtype, got: {}",
            c.flavor,
            res.message
        );

        // Original row and column type remain completely untouched.
        let types = c.conn.get_pipe_columns_types(&pipe).await.expect("types");
        let label_type = types["label"].to_ascii_uppercase();
        assert!(
            label_type.contains("TEXT")
                || label_type.contains("CHAR")
                || label_type.contains("STRING"),
            "{}: expected label to stay textual after failed alter, got {label_type}",
            c.flavor
        );
        let docs = c.docs(&pipe).await;
        assert_eq!(docs.len(), 1, "{}", c.flavor);
        assert_eq!(docs[0]["label"].py_str(), "not_a_number", "{}", c.flavor);

        // Same for TEXT -> float on SQLite/DuckDB/PG/etc.
        let bad_float = with_dtypes(&pipe, r#"{"label": "float"}"#);
        let row3 = doc(vec![
            ("ts", ndt(2024, 1, 3, 0, 0)),
            ("id", i(3)),
            ("label", fl(1.5)),
        ]);
        let res = c.sync(&bad_float, vec![row3]).await;
        assert!(
            !res.success,
            "{}: expected uncastable TEXT->FLOAT alter to fail, got: {}",
            c.flavor, res.message
        );

        // Same for TEXT -> bool.
        let bad_bool = with_dtypes(&pipe, r#"{"label": "bool"}"#);
        let row4 = doc(vec![
            ("ts", ndt(2024, 1, 4, 0, 0)),
            ("id", i(4)),
            ("label", meerschaum_kernel::value::Value::Bool(true)),
        ]);
        let res = c.sync(&bad_bool, vec![row4]).await;
        assert!(
            !res.success,
            "{}: expected uncastable TEXT->BOOL alter to fail, got: {}",
            c.flavor, res.message
        );

        c.delete(&pipe).await;
    }
);

flavor_tests!(
    explicit_dtypes_alter_in_place_via_sync_pipe_inplace,
    |c: Ctx| async move {
        if c.is_oracle() {
            return;
        }
        let src = c.pipe(
            "sf",
            "inplace_src",
            None,
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#,
        );
        ok(c.sync(
            &src,
            vec![doc(vec![
                ("ts", ndt(2024, 1, 1, 0, 0)),
                ("id", i(1)),
                ("val", s("42")),
            ])],
        )
        .await);
        let src_sp = c.conn.sql_pipe(&src).expect("src_sp");
        let src_table = c.conn.pipe_table_name(&src_sp);

        let dst_params = format!(
            r#"{{"columns": {{"datetime": "ts", "id": "id"}}, "fetch": {{"definition": "SELECT ts, id, val FROM {}"}}}}"#,
            src_table.replace('"', r#"\""#)
        );
        let dst = c.pipe("sf", "inplace_dst", None, &dst_params);
        ok(c.conn
            .sync_pipe_inplace(
                &dst,
                None,
                meerschaum_connector_sql::queries::metadef::Bound::None,
                meerschaum_connector_sql::queries::metadef::Bound::None,
                true,
            )
            .await);

        // Explicit dtypes change on destination alters `val` TEXT -> INT in place.
        let dst_int = with_dtypes(&dst, r#"{"val": "int"}"#);
        ok(c.conn
            .sync_pipe_inplace(
                &dst_int,
                None,
                meerschaum_connector_sql::queries::metadef::Bound::None,
                meerschaum_connector_sql::queries::metadef::Bound::None,
                true,
            )
            .await);
        let types = c
            .conn
            .get_pipe_columns_types(&dst_int)
            .await
            .expect("types");
        assert!(
            types["val"].to_ascii_uppercase().contains("INT"),
            "{}: expected INT after inplace explicit alter, got {}",
            c.flavor,
            types["val"]
        );

        // Uncastable row in destination refuses an explicit TEXT -> INT alter via inplace sync.
        let bad_dst = c.pipe("sf", "inplace_bad", None, &dst_params);
        ok(c.sync(
            &bad_dst,
            vec![doc(vec![
                ("ts", ndt(2024, 1, 1, 0, 0)),
                ("id", i(1)),
                ("val", s("oops")),
            ])],
        )
        .await);
        let bad_dst_int = with_dtypes(&bad_dst, r#"{"val": "int"}"#);
        let res = c
            .conn
            .sync_pipe_inplace(
                &bad_dst_int,
                None,
                meerschaum_connector_sql::queries::metadef::Bound::None,
                meerschaum_connector_sql::queries::metadef::Bound::None,
                true,
            )
            .await;
        assert!(
            !res.success,
            "{}: expected uncastable inplace explicit alter to fail, got {}",
            c.flavor, res.message
        );

        c.delete(&bad_dst).await;
        c.delete(&dst_int).await;
        c.delete(&src).await;
    }
);

flavor_tests!(
    undeclared_columns_retain_v4_automatic_widening,
    |c: Ctx| async move {
        if c.is_oracle() {
            return;
        }
        let pipe = c.pipe(
            "sf",
            "undecl_widen",
            None,
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#,
        );
        ok(c.sync(
            &pipe,
            vec![doc(vec![
                ("ts", ndt(2024, 1, 1, 0, 0)),
                ("id", i(1)),
                ("u", i(10)),
            ])],
        )
        .await);
        // Incoming string into an undeclared int column widens automatically to TEXT as in v4.
        ok(c.sync(
            &pipe,
            vec![doc(vec![
                ("ts", ndt(2024, 1, 2, 0, 0)),
                ("id", i(2)),
                ("u", s("hello")),
            ])],
        )
        .await);

        let types = c.conn.get_pipe_columns_types(&pipe).await.expect("types");
        let u_type = types["u"].to_ascii_uppercase();
        assert!(
            u_type.contains("TEXT") || u_type.contains("CHAR") || u_type.contains("STRING"),
            "{}: expected undeclared column to widen to text, got {u_type}",
            c.flavor
        );
        let docs = c.docs(&pipe).await;
        assert_eq!(docs.len(), 2, "{}", c.flavor);
        c.delete(&pipe).await;
    }
);

flavor_tests!(
    shadow_swap_replaces_live_rows_and_preserves_indexes,
    |c: Ctx| async move {
        let params_json = if c.is_mssql() {
            r#"{"columns": {"datetime": "ts", "id": "id"}, "hypertable": false}"#
        } else {
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#
        };
        let live = c.pipe("sf", "swap_ok", None, params_json);
        if c.conn.shadow_flush_support(&live) != ShadowFlushSupport::Supported {
            return;
        }
        let row = |d: u32, id: i64, v: i64| {
            doc(vec![
                ("ts", ndt(2024, 1, d, 0, 0)),
                ("id", i(id)),
                ("v", i(v)),
            ])
        };
        ok(c.sync(&live, vec![row(1, 1, 10), row(2, 2, 20)]).await);
        let live_id = c.conn.get_pipe_id(&live).await.expect("pipe id");
        assert!(live_id.is_some(), "{}", c.flavor);
        let before_indices = c
            .conn
            .get_pipe_columns_indices(&live)
            .await
            .expect("before indices");
        let mut before_index_names: Vec<String> = before_indices
            .values()
            .flatten()
            .filter_map(|doc| doc.name.clone())
            .collect();
        before_index_names.sort();
        before_index_names.dedup();

        let shadow_target = c
            .conn
            .shadow_target_name(&live, "sw01")
            .expect("shadow target");
        let shadow = live.shadow_clone(&shadow_target);
        ok(c.sync(
            &shadow,
            vec![row(3, 10, 100), row(4, 20, 200), row(5, 30, 300)],
        )
        .await);
        assert!(
            c.conn
                .get_pipe_id(&shadow)
                .await
                .expect("shadow id")
                .is_none(),
            "{}: shadow clone must never register in mrsm_pipes",
            c.flavor
        );

        // Live data is untouched before the swap.
        let before_vals: Vec<i64> = c
            .docs(&live)
            .await
            .iter()
            .filter_map(|d| as_int(&d["v"]))
            .collect();
        assert_eq!(before_vals, vec![10, 20], "{}", c.flavor);

        let outcome = InstanceConnector::swap_shadow_pipe(&c.conn, &live, &shadow)
            .await
            .expect("swap");
        assert_eq!(outcome, ShadowSwapOutcome::Swapped, "{}", c.flavor);

        // Live now has shadow's rows and shadow table is gone.
        let mut after_vals: Vec<i64> = c
            .docs(&live)
            .await
            .iter()
            .filter_map(|d| as_int(&d["v"]))
            .collect();
        after_vals.sort();
        assert_eq!(after_vals, vec![100, 200, 300], "{}", c.flavor);
        assert!(
            !c.conn.pipe_exists(&shadow).await.expect("shadow exists"),
            "{}: shadow table should be gone after swap",
            c.flavor
        );

        let indices = c
            .conn
            .get_pipe_columns_indices(&live)
            .await
            .expect("indices");
        if c.flavor != "duckdb" {
            assert!(
                !indices.is_empty(),
                "{}: swapped table should retain its indexes",
                c.flavor
            );
        }
        if c.is_sqlite() || c.is_pg() || c.is_mysql() || c.is_mssql() {
            let mut after_index_names: Vec<String> = indices
                .values()
                .flatten()
                .filter_map(|doc| doc.name.clone())
                .collect();
            after_index_names.sort();
            after_index_names.dedup();
            assert!(
                !after_index_names.iter().any(|n| n.contains("_mf_")),
                "{}: shadow index names leaked onto live table: {after_index_names:?}",
                c.flavor
            );
            assert_eq!(
                after_index_names, before_index_names,
                "{}: expected canonical live index names to be preserved after shadow swap",
                c.flavor
            );
        }

        // Promoting a shadow table when live has no table yet works too.
        let fresh = c.pipe("sf", "swap_new", None, params_json);
        let fresh_shadow_target = c
            .conn
            .shadow_target_name(&fresh, "sw02")
            .expect("shadow target");
        let fresh_shadow = fresh.shadow_clone(&fresh_shadow_target);
        ok(c.sync(&fresh_shadow, vec![row(1, 7, 77)]).await);
        let outcome = c
            .conn
            .swap_shadow_pipe(&fresh, &fresh_shadow)
            .await
            .expect("swap fresh");
        assert_eq!(outcome, ShadowSwapOutcome::Swapped, "{}", c.flavor);
        let vals: Vec<i64> = c
            .docs(&fresh)
            .await
            .iter()
            .filter_map(|d| as_int(&d["v"]))
            .collect();
        assert_eq!(vals, vec![77], "{}", c.flavor);

        c.delete(&live).await;
        c.delete(&fresh).await;
    }
);

flavor_tests!(
    shadow_cleanup_drops_shadow_without_affecting_live,
    |c: Ctx| async move {
        let params_json = if c.is_mssql() {
            r#"{"columns": {"datetime": "ts", "id": "id"}, "hypertable": false}"#
        } else {
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#
        };
        let live = c.pipe("sf", "cleanup", None, params_json);
        if c.conn.shadow_flush_support(&live) != ShadowFlushSupport::Supported {
            return;
        }
        let row = |d: u32, id: i64| doc(vec![("ts", ndt(2024, 1, d, 0, 0)), ("id", i(id))]);
        ok(c.sync(&live, vec![row(1, 1), row(2, 2)]).await);

        let shadow_target = c
            .conn
            .shadow_target_name(&live, "cln1")
            .expect("shadow target");
        let shadow = live.shadow_clone(&shadow_target);
        ok(c.sync(&shadow, vec![row(3, 99)]).await);
        assert!(c.conn.pipe_exists(&shadow).await.expect("shadow exists"));

        ok(InstanceConnector::cleanup_shadow_pipe(&c.conn, &shadow).await);
        assert!(
            !c.conn.pipe_exists(&shadow).await.expect("shadow gone"),
            "{}",
            c.flavor
        );
        assert!(
            c.conn.pipe_exists(&live).await.expect("live exists"),
            "{}",
            c.flavor
        );
        let live_ids: Vec<i64> = c
            .docs(&live)
            .await
            .iter()
            .filter_map(|d| as_int(&d["id"]))
            .collect();
        assert_eq!(live_ids, vec![1, 2], "{}", c.flavor);

        c.delete(&live).await;
    }
);

flavor_tests!(
    shadow_swap_blocked_by_view_or_foreign_key_leaves_live_intact,
    |c: Ctx| async move {
        let params_json = if c.is_mssql() {
            r#"{"columns": {"datetime": "ts", "id": "id"}, "hypertable": false}"#
        } else {
            r#"{"columns": {"datetime": "ts", "id": "id"}}"#
        };
        let live = c.pipe("sf", "blocked_v", None, params_json);
        if c.conn.shadow_flush_support(&live) != ShadowFlushSupport::Supported {
            return;
        }
        let row = |d: u32, id: i64| doc(vec![("ts", ndt(2024, 1, d, 0, 0)), ("id", i(id))]);
        ok(c.sync(&live, vec![row(1, 1), row(2, 2)]).await);

        let sp = c.conn.sql_pipe(&live).expect("sql_pipe");
        let schema = c.conn.get_pipe_schema(&sp);
        let live_q = c.conn.pipe_table_name(&sp);

        // 1. Dependent view check (SQLite, PostgreSQL family, DuckDB).
        if c.is_sqlite() || c.is_pg() || c.is_duckdb() {
            let view_raw = format!("{}_dep_view", c.prefix);
            let view_q = sql_item_name(&view_raw, c.conn.flavor(), schema.as_deref());
            c.conn
                .driver()
                .exec(&format!("CREATE VIEW {view_q} AS SELECT * FROM {live_q}"))
                .await
                .expect("create view");

            let shadow_target = c
                .conn
                .shadow_target_name(&live, "blkv")
                .expect("shadow target");
            let shadow = live.shadow_clone(&shadow_target);
            ok(c.sync(&shadow, vec![row(3, 99)]).await);

            let outcome = c
                .conn
                .swap_shadow_pipe(&live, &shadow)
                .await
                .expect("swap should return Blocked, not Err");
            assert!(
                matches!(outcome, ShadowSwapOutcome::Blocked { ref reason } if !reason.is_empty()),
                "{}: expected Blocked for dependent view, got {outcome:?}",
                c.flavor
            );

            // Live table must still have its original rows untouched.
            let live_ids: Vec<i64> = c
                .docs(&live)
                .await
                .iter()
                .filter_map(|d| as_int(&d["id"]))
                .collect();
            assert_eq!(live_ids, vec![1, 2], "{}", c.flavor);

            ok(c.conn.cleanup_shadow_pipe(&shadow).await);
            let _ = c.conn.driver().exec(&format!("DROP VIEW {view_q}")).await;
        }

        // 2. Dependent foreign key check (SQLite, Postgres, MySQL/MariaDB, MSSQL).
        if c.is_sqlite() || c.is_pg() || c.is_mysql() || c.is_mssql() {
            let fk_live = c.pipe(
                "sf",
                "blocked_fk",
                None,
                r#"{"columns": {"primary": "id"}, "hypertable": false}"#,
            );
            let pk_row = |id: i64, v: i64| doc(vec![("id", i(id)), ("v", i(v))]);
            ok(c.sync(&fk_live, vec![pk_row(1, 10), pk_row(2, 20)]).await);

            let fk_sp = c.conn.sql_pipe(&fk_live).expect("sql_pipe");
            let fk_schema = c.conn.get_pipe_schema(&fk_sp);
            let fk_live_q = c.conn.pipe_table_name(&fk_sp);
            let child_raw = format!("{}_fk_child", c.prefix);
            let child_q = sql_item_name(&child_raw, c.conn.flavor(), fk_schema.as_deref());
            let id_q = sql_item_name("id", c.conn.flavor(), None);
            let ref_q = sql_item_name("ref_id", c.conn.flavor(), None);
            c.conn
                .driver()
                .exec(&format!(
                    "CREATE TABLE {child_q} ({ref_q} BIGINT, FOREIGN KEY ({ref_q}) REFERENCES {fk_live_q} ({id_q}))"
                ))
                .await
                .expect("create child fk table");
            c.conn
                .driver()
                .exec(&format!("INSERT INTO {child_q} ({ref_q}) VALUES (1)"))
                .await
                .expect("insert child fk row");

            let shadow_target = c
                .conn
                .shadow_target_name(&fk_live, "blkf")
                .expect("shadow target");
            let shadow = fk_live.shadow_clone(&shadow_target);
            ok(c.sync(&shadow, vec![pk_row(10, 100)]).await);

            let outcome = c
                .conn
                .swap_shadow_pipe(&fk_live, &shadow)
                .await
                .expect("swap should return Blocked, not Err");
            assert!(
                matches!(outcome, ShadowSwapOutcome::Blocked { ref reason } if !reason.is_empty()),
                "{}: expected Blocked for foreign key, got {outcome:?}",
                c.flavor
            );

            // Live table must still have its original rows untouched.
            let mut live_ids: Vec<i64> = c
                .docs(&fk_live)
                .await
                .iter()
                .filter_map(|d| as_int(&d["id"]))
                .collect();
            live_ids.sort();
            assert_eq!(live_ids, vec![1, 2], "{}", c.flavor);

            ok(c.conn.cleanup_shadow_pipe(&shadow).await);
            let _ = c.conn.driver().exec(&format!("DROP TABLE {child_q}")).await;
            c.delete(&fk_live).await;
        }

        c.delete(&live).await;
    }
);
