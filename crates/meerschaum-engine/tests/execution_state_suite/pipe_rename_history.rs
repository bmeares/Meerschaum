//! Engine history attribution across atomic Pipe renames (`EngineReader` + `sync_metrics`).
//!
//! Verifies that pre-rename `engine_runs`, `engine_nodes`, `engine_events`, and `engine_metrics`
//! remain attributable to the renamed Pipe through `registration_id` and alias resolution
//! (including multi-hop and reverse renames), while a brand-new Pipe later registered under the
//! old keys never inherits the old Pipe's history.

use std::time::Duration;

use crate::common::*;
use meerschaum_connector::sync_metrics::{self, MetricsQuery};
use meerschaum_connector::{InstanceConnector, RenamePipeRequest};
use meerschaum_core::Pipe;
use meerschaum_engine::{EngineReader, PipeRef, RunFilter, RunOptions, Selection};
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renamed_pipe_retains_runs_nodes_events_and_metrics_without_leaking_to_reused_old_keys() {
    let env = env("rename_history").await;
    let pipe_a = env
        .register(
            "orders_orig",
            &json!({
                "fetch": {"definition": "SELECT 1 AS id"},
                "columns": {"id": "id"},
            }),
        )
        .await;
    let saved_pipeline = Pipe::builder("mrsm", "pipeline")
        .location(Some("daily"))
        .instance(INSTANCE)
        .parameters(json_map(&json!({
            "pipeline": {"id": "rename-hist-pipeline", "name": "daily"}
        })))
        .build()
        .unwrap();
    assert!(env.conn.register_pipe(&saved_pipeline).await.success);

    // 1. Run the engine on Pipe A before renaming.
    let run_a = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([PipeRef::from_pipe(&pipe_a)]).with_graph(true)),
            pipeline_definitions: vec![json!({
                "id": "rename-hist-pipeline",
                "name": "daily",
                "registry": INSTANCE,
            })],
            ..Default::default()
        })
        .await;
    assert!(run_a.success, "{}", run_a.message);
    let run_a_id = run_a.record.as_ref().unwrap().run.run_id.clone();
    sync_metrics::flush(Duration::from_secs(4)).await;

    // 2. Atomically rename Pipe A -> Pipe B (keeping pipe_id and registration_id).
    let report = InstanceConnector::rename_pipe(
        env.conn.as_ref(),
        &pipe_a,
        &RenamePipeRequest {
            metric_key: Some("orders_renamed".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(report.success, "{}", report.message);
    let ref_b = report.new_ref.clone();

    let pipe_b_bare = Pipe::builder(pipe_a.connector_keys(), "orders_renamed")
        .instance(INSTANCE)
        .build()
        .unwrap();
    let b_params = env
        .conn
        .get_pipe_attributes(&pipe_b_bare)
        .await
        .unwrap()
        .get("parameters")
        .unwrap()
        .to_map();
    let pipe_b = Pipe::builder(pipe_a.connector_keys(), "orders_renamed")
        .instance(INSTANCE)
        .parameters(b_params)
        .build()
        .unwrap();

    // 3. Register a brand-new Pipe A' reusing the old keys (must get a new pipe_id / stamp)
    //    and run it so it has its own separate history.
    let pipe_a_prime = env
        .register(
            "orders_orig",
            &json!({
                "fetch": {"definition": "SELECT 2 AS id"},
                "columns": {"id": "id"},
            }),
        )
        .await;
    let run_a_prime = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([PipeRef::from_pipe(&pipe_a_prime)]).with_graph(true)),
            ..Default::default()
        })
        .await;
    assert!(run_a_prime.success, "{}", run_a_prime.message);
    let run_a_prime_id = run_a_prime.record.as_ref().unwrap().run.run_id.clone();
    sync_metrics::flush(Duration::from_secs(4)).await;

    let reader = EngineReader::new(env.registry.clone(), env.config());

    // 4. Generation checks: both runs remain valid for their respective live registrations.
    let gens = reader
        .run_generations(&[run_a_id.clone(), run_a_prime_id.clone()])
        .await
        .unwrap();
    assert_eq!(gens.get(&run_a_id), Some(&true), "{gens:?}");
    assert_eq!(gens.get(&run_a_prime_id), Some(&true), "{gens:?}");

    // 5. Pipe-filtered runs:
    //    - Filtering by Pipe B returns pre-rename `run_a` (and NOT `run_a_prime`).
    //    - Filtering by new Pipe A' returns ONLY `run_a_prime` (NEVER `run_a`!).
    let runs_b = reader
        .runs(&RunFilter {
            pipe: Some(ref_b.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_b
            .iter()
            .map(|r| r.run.run_id.as_str())
            .collect::<Vec<_>>(),
        vec![run_a_id.as_str()],
        "renamed Pipe B must see its pre-rename run"
    );

    let runs_a_prime = reader
        .runs(&RunFilter {
            pipe: Some(pipe_a_prime.pipe_ref()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_a_prime
            .iter()
            .map(|r| r.run.run_id.as_str())
            .collect::<Vec<_>>(),
        vec![run_a_prime_id.as_str()],
        "brand-new Pipe A' reusing old keys must NEVER inherit old Pipe A's runs"
    );

    // 6. Run detail and events resolve pre-rename Pipe A refs to live Pipe B, while keeping
    //    Pipe A''s run attributed to Pipe A'.
    let detail_a = reader.run_detail(&run_a_id).await.unwrap().unwrap();
    assert_eq!(detail_a.nodes.len(), 1);
    assert_eq!(detail_a.nodes[0].pipe_ref.as_str(), ref_b);
    assert_eq!(detail_a.bars[0].pipe_ref.as_str(), ref_b);
    assert_eq!(
        detail_a.summary.run.targets,
        vec![PipeRef::from_string(ref_b.clone())]
    );

    let events_a = reader.events_after(&run_a_id, None).await.unwrap();
    assert!(!events_a.is_empty());
    assert!(
        events_a
            .iter()
            .filter_map(|e| e.pipe_ref.as_ref())
            .all(|r| r.as_str() == ref_b),
        "all pipe-scoped events of run_a should resolve to renamed Pipe B: {events_a:?}"
    );

    let detail_a_prime = reader.run_detail(&run_a_prime_id).await.unwrap().unwrap();
    assert_eq!(
        detail_a_prime.nodes[0].pipe_ref.as_str(),
        pipe_a_prime.pipe_ref()
    );

    // 7. Metrics attribution: Pipe B retains pre-rename sync metrics and saved Pipeline metrics;
    //    brand-new Pipe A' sees ONLY its own sync metric.
    let metrics_b = env
        .conn
        .get_engine_metrics(&MetricsQuery {
            pipe_ref: Some(ref_b.clone()),
            visible_refs: Some(vec![ref_b.clone()]),
            visible_pipelines: Some(vec!["daily".into()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(metrics_b.summary.syncs, 1, "{metrics_b:?}");
    assert_eq!(metrics_b.summary.rows, 1);
    assert_eq!(metrics_b.pipes.len(), 1);
    assert_eq!(metrics_b.pipes[0].pipe_ref, ref_b);
    assert_eq!(metrics_b.pipelines.len(), 1);
    assert_eq!(metrics_b.pipelines[0].name, "daily");
    assert_eq!(metrics_b.pipelines[0].summary.syncs, 1);

    let metrics_a_prime = env
        .conn
        .get_engine_metrics(&MetricsQuery {
            pipe_ref: Some(pipe_a_prime.pipe_ref()),
            visible_refs: Some(vec![pipe_a_prime.pipe_ref()]),
            visible_pipelines: Some(vec!["daily".into()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(metrics_a_prime.summary.syncs, 1, "{metrics_a_prime:?}");
    assert_eq!(metrics_a_prime.pipes[0].pipe_ref, pipe_a_prime.pipe_ref());
    assert!(
        metrics_a_prime.pipelines.is_empty(),
        "new Pipe A' must not inherit old Pipe A's saved Pipeline run"
    );

    // 8. Multi-hop and reverse rename (delete A', run B, B -> C -> A):
    //    restored Pipe A retains BOTH run_a and run_b without alias cycles.
    assert!(env.conn.delete_pipe(&pipe_a_prime).await.success);
    let run_b = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([PipeRef::from_pipe(&pipe_b)]).with_graph(true)),
            ..Default::default()
        })
        .await;
    assert!(run_b.success, "{}", run_b.message);
    let run_b_id = run_b.record.as_ref().unwrap().run.run_id.clone();
    sync_metrics::flush(Duration::from_secs(4)).await;

    let hop_c = InstanceConnector::rename_pipe(
        env.conn.as_ref(),
        &pipe_b,
        &RenamePipeRequest {
            metric_key: Some("orders_hop_c".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(hop_c.success, "{}", hop_c.message);
    let pipe_c = Pipe::builder(pipe_a.connector_keys(), "orders_hop_c")
        .instance(INSTANCE)
        .build()
        .unwrap();
    let rev_a = InstanceConnector::rename_pipe(
        env.conn.as_ref(),
        &pipe_c,
        &RenamePipeRequest {
            metric_key: Some("orders_orig".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(rev_a.success, "{}", rev_a.message);

    let restored_runs = reader
        .runs(&RunFilter {
            pipe: Some(pipe_a.pipe_ref()),
            ..Default::default()
        })
        .await
        .unwrap();
    let restored_ids: std::collections::BTreeSet<&str> = restored_runs
        .iter()
        .map(|r| r.run.run_id.as_str())
        .collect();
    assert!(
        restored_ids.contains(run_a_id.as_str()) && restored_ids.contains(run_b_id.as_str()),
        "restored Pipe A must attribute both run_a and run_b: {restored_ids:?}"
    );
    assert!(
        !restored_ids.contains(run_a_prime_id.as_str()),
        "deleted Pipe A''s run must never attach to restored Pipe A: {restored_ids:?}"
    );

    let detail_b_after_rev = reader.run_detail(&run_b_id).await.unwrap().unwrap();
    assert_eq!(
        detail_b_after_rev.nodes[0].pipe_ref.as_str(),
        pipe_a.pipe_ref()
    );
    let events_b_after_rev = reader.events_after(&run_b_id, None).await.unwrap();
    assert!(
        events_b_after_rev
            .iter()
            .filter_map(|e| e.pipe_ref.as_ref())
            .all(|r| r.as_str() == pipe_a.pipe_ref())
    );

    let metrics_restored = env
        .conn
        .get_engine_metrics(&MetricsQuery {
            pipe_ref: Some(pipe_a.pipe_ref()),
            visible_refs: Some(vec![pipe_a.pipe_ref()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(metrics_restored.summary.syncs, 2, "{metrics_restored:?}");

    // 9. Deleting the renamed Pipe invalidates its historical runs and metrics cleanly, even if
    //    a fresh Pipe is subsequently registered under the same keys with a different ACL.
    assert!(env.conn.delete_pipe(&pipe_a).await.success);
    let _replacement = env
        .register(
            "orders_orig",
            &json!({"access": {"owner": "someone_else", "visibility": "private"}}),
        )
        .await;
    let gens_after_delete = reader
        .run_generations(&[run_a_id.clone(), run_b_id.clone()])
        .await
        .unwrap();
    assert_eq!(gens_after_delete.get(&run_a_id), Some(&false));
    assert_eq!(gens_after_delete.get(&run_b_id), Some(&false));

    let metrics_after_delete = env
        .conn
        .get_engine_metrics(&MetricsQuery {
            pipe_ref: Some(pipe_a.pipe_ref()),
            visible_refs: Some(vec![pipe_a.pipe_ref()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(metrics_after_delete.summary.syncs, 0);
}
