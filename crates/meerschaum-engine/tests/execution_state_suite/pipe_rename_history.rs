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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renamed_pipe_isolates_nodeless_runs_and_events_from_reused_old_keys() {
    let env = env("rename_hist_nodeless").await;
    let pipe_1 = env
        .register(
            "orders_iso",
            &json!({
                "fetch": {"definition": "SELECT 1 AS id"},
                "columns": {"id": "id"},
            }),
        )
        .await;
    let ref_a = pipe_1.pipe_ref();

    // 1. Run Pipe 1 normally so engine tables exist and a real run/node/event/metric is persisted.
    let run_1 = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([PipeRef::from_pipe(&pipe_1)]).with_graph(true)),
            ..Default::default()
        })
        .await;
    assert!(run_1.success, "{}", run_1.message);
    let run_1_id = run_1.record.as_ref().unwrap().run.run_id.clone();
    sync_metrics::flush(Duration::from_secs(4)).await;

    // Also seed a node-less run (zero rows in `mrsm_engine_nodes`) and an event-only row
    // targeting Pipe 1 (`ref_a`).
    let runs_tbl = env
        .conn
        .engine_state_pipe(INSTANCE, "engine_runs")
        .unwrap()
        .target(None)
        .unwrap();
    let events_tbl = env
        .conn
        .engine_state_pipe(INSTANCE, "engine_events")
        .unwrap()
        .target(None)
        .unwrap();
    let nodeless_id = "nodeless-run-pipe1";
    let targets_json = serde_json::json!([ref_a]).to_string();
    env.exec(&format!(
        "INSERT INTO \"{runs_tbl}\" \
         (run_id, started, finished, success, message, targets, workers, num_nodes, resumed_from, holder, selection) \
         VALUES ('{nodeless_id}', '2025-01-01T00:00:00Z', '2025-01-01T00:00:01Z', 1, 'ok', '{targets_json}', 1, 0, NULL, 'test', NULL)"
    ))
    .await;
    env.exec(&format!(
        "INSERT INTO \"{events_tbl}\" (ts, run_id, seq, pipe_ref, event, payload) \
         VALUES ('2025-01-01T00:00:00Z', '{nodeless_id}', 1, '{ref_a}', 'node_skipped', '{{}}')"
    ))
    .await;

    // 2. Rename Pipe 1: A -> B.
    let report = InstanceConnector::rename_pipe(
        env.conn.as_ref(),
        &pipe_1,
        &RenamePipeRequest {
            metric_key: Some("orders_iso_b".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(report.success, "{}", report.message);
    let ref_b = report.new_ref.clone();

    // 3. Register brand-new Pipe 2 at A (do not run Pipe 2 yet).
    let pipe_2 = env
        .register(
            "orders_iso",
            &json!({
                "fetch": {"definition": "SELECT 99 AS id"},
                "columns": {"id": "id"},
            }),
        )
        .await;
    assert_eq!(pipe_2.pipe_ref(), ref_a);

    let reader = EngineReader::new(env.registry.clone(), env.config());

    // Pipe 2 must see ZERO of Pipe 1's runs (neither normal nor node-less), events, or metrics.
    let pipe2_runs = reader
        .runs(&RunFilter {
            pipe: Some(ref_a.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        pipe2_runs.is_empty(),
        "Pipe 2 at reused key A must see ZERO of Pipe 1's runs (including node-less): {pipe2_runs:?}"
    );

    let nodeless_detail = reader.run_detail(nodeless_id).await.unwrap().unwrap();
    assert_eq!(
        nodeless_detail.summary.run.targets,
        vec![PipeRef::from_string(ref_b.clone())],
        "node-less run targets must attribute to renamed Pipe 1 (B), never Pipe 2 (A)"
    );
    let nodeless_events = reader.events_after(nodeless_id, None).await.unwrap();
    assert_eq!(nodeless_events.len(), 1);
    assert_eq!(
        nodeless_events[0].pipe_ref.as_ref().map(PipeRef::as_str),
        Some(ref_b.as_str()),
        "event-only pipe_ref must resolve to renamed Pipe 1 (B), never Pipe 2 (A)"
    );

    let run1_events = reader.events_after(&run_1_id, None).await.unwrap();
    assert!(
        run1_events
            .iter()
            .filter_map(|e| e.pipe_ref.as_ref())
            .all(|r| r.as_str() == ref_b),
        "Pipe 1 events must all resolve to B, never A: {run1_events:?}"
    );

    let pipe2_metrics = env
        .conn
        .get_engine_metrics(&MetricsQuery {
            pipe_ref: Some(ref_a.clone()),
            visible_refs: Some(vec![ref_a.clone()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(pipe2_metrics.summary.syncs, 0, "{pipe2_metrics:?}");

    // Pipe 1 (now B) retains BOTH its normal run AND its node-less run.
    let pipe1_runs = reader
        .runs(&RunFilter {
            pipe: Some(ref_b.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let pipe1_run_ids: std::collections::BTreeSet<&str> =
        pipe1_runs.iter().map(|r| r.run.run_id.as_str()).collect();
    assert!(
        pipe1_run_ids.contains(run_1_id.as_str()) && pipe1_run_ids.contains(nodeless_id),
        "renamed Pipe 1 (B) should retain both runs: {pipe1_run_ids:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_pipe_history_never_attaches_to_newly_registered_pipe_at_same_keys() {
    let env = env("rename_hist_deleted").await;
    let pipe_1 = env
        .register(
            "ephemeral_m",
            &json!({
                "fetch": {"definition": "SELECT 1 AS id"},
                "columns": {"id": "id"},
            }),
        )
        .await;
    let ref_a = pipe_1.pipe_ref();

    // Register a second pipe so SQLite's non-AUTOINCREMENT rowid does not reuse pipe_1's pipe_id
    // after deletion (matching PostgreSQL's monotonic sequence behavior).
    let _bystander = env
        .register("bystander_m", &json!({"columns": {"id": "id"}}))
        .await;
    let id_1 = env.conn.get_pipe_id(&pipe_1).await.unwrap().unwrap();

    // 1. Run Pipe 1 so runs, nodes, events, and metrics are persisted.
    let run_1 = env
        .engine()
        .run(RunOptions {
            selection: Some(Selection::refs([PipeRef::from_pipe(&pipe_1)]).with_graph(true)),
            ..Default::default()
        })
        .await;
    assert!(run_1.success, "{}", run_1.message);
    let run_1_id = run_1.record.as_ref().unwrap().run.run_id.clone();
    sync_metrics::flush(Duration::from_secs(4)).await;

    // 2. Delete Pipe 1 and register a brand-new Pipe 2 at the same keys `A`.
    assert!(env.conn.delete_pipe(&pipe_1).await.success);
    let pipe_2 = env
        .register(
            "ephemeral_m",
            &json!({
                "fetch": {"definition": "SELECT 2 AS id"},
                "columns": {"id": "id"},
            }),
        )
        .await;
    assert_eq!(pipe_2.pipe_ref(), ref_a);
    let id_2 = env.conn.get_pipe_id(&pipe_2).await.unwrap().unwrap();
    assert_ne!(
        id_2, id_1,
        "replacement Pipe 2 must have a distinct pipe_id"
    );

    let reader = EngineReader::new(env.registry.clone(), env.config());

    // 3. Pipe 2 sees ZERO of deleted Pipe 1's runs, events, run targets, or metrics.
    let runs_for_pipe2 = reader
        .runs(&RunFilter {
            pipe: Some(ref_a.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        runs_for_pipe2.is_empty(),
        "Pipe 2 must see ZERO runs from deleted Pipe 1: {runs_for_pipe2:?}"
    );

    let gens = reader
        .run_generations(std::slice::from_ref(&run_1_id))
        .await
        .unwrap();
    assert_eq!(gens.get(&run_1_id), Some(&false), "{gens:?}");

    let detail = reader.run_detail(&run_1_id).await.unwrap().unwrap();
    assert!(
        !detail
            .summary
            .run
            .targets
            .iter()
            .any(|t| t.as_str() == ref_a),
        "deleted Pipe 1's run.targets must not resolve to new Pipe 2: {:?}",
        detail.summary.run.targets
    );

    let events = reader.events_after(&run_1_id, None).await.unwrap();
    assert!(
        !events
            .iter()
            .filter_map(|e| e.pipe_ref.as_ref())
            .any(|r| r.as_str() == ref_a),
        "deleted Pipe 1's events must not attribute to new Pipe 2: {events:?}"
    );

    let metrics = env
        .conn
        .get_engine_metrics(&MetricsQuery {
            pipe_ref: Some(ref_a.clone()),
            visible_refs: Some(vec![ref_a.clone()]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(metrics.summary.syncs, 0, "{metrics:?}");
}
