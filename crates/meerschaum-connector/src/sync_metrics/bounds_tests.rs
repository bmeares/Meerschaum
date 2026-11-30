use super::*;
use crate::{
    Connector, ConnectorResult, DataQuery, DateBound, PipeId, PipeKeysEntry, PipesKeys,
    PipesKeysQuery, SyncOptions,
};
use indexmap::IndexMap;
use meerschaum_core::SuccessTuple;
use meerschaum_kernel::Frame;

struct MetricsOnly {
    saved_pipeline: bool,
    linked_run: bool,
}

#[crate::async_trait]
impl Connector for MetricsOnly {
    fn connector_type(&self) -> &str {
        "synthetic"
    }
    fn label(&self) -> &str {
        "metrics"
    }
    async fn test_connection(&self) -> ConnectorResult<bool> {
        Ok(true)
    }
}

#[crate::async_trait]
impl InstanceConnector for MetricsOnly {
    async fn registered_pipes(
        &self,
        query: &PipesKeysQuery,
    ) -> ConnectorResult<Vec<(Option<PipeId>, PipeKeysEntry)>> {
        if !query.connector_keys.is_empty() {
            return Ok(if self.saved_pipeline {
                vec![(
                    Some(PipeId::Int(2)),
                    PipeKeysEntry {
                        connector_keys: "mrsm".into(),
                        metric_key: "pipeline".into(),
                        location_key: Some("daily".into()),
                        extra: Some(
                            Value::from_json_str(r#"{"pipeline":{"id":"saved-daily"}}"#).unwrap(),
                        ),
                    },
                )]
            } else {
                Vec::new()
            });
        }
        Ok(vec![(
            Some(PipeId::Int(1)),
            PipeKeysEntry {
                connector_keys: "synthetic".into(),
                metric_key: "readings".into(),
                location_key: None,
                extra: Some(Value::Map(Map::new())),
            },
        )])
    }
    async fn read_engine_metric_rows(
        &self,
        metric: &str,
        _query: &DataQuery,
    ) -> ConnectorResult<(Vec<Doc>, bool)> {
        if metric != METRIC {
            return Err(ConnectorError::Invalid("Pipeline history was read".into()));
        }
        let pipe = Pipe::builder("synthetic", "readings")
            .instance(&self.connector_keys())
            .build()
            .unwrap();
        let outcome = SyncOutcome::new(true, "", crate::sync_status::SyncSource::Python, None)
            .with_counts(2, 0, 0);
        let mut metric = SyncMetric::from_outcome(&pipe, &outcome);
        metric.ts -= TimeDelta::seconds(1);
        metric.started = metric.ts;
        metric.registration_id = registration_stamp("1", &Map::new());
        if self.linked_run {
            metric.run_id = Some("standalone-engine-run".into());
        }
        Ok((vec![metric.to_doc()], false))
    }
    async fn register_pipe(&self, _pipe: &Pipe) -> SuccessTuple {
        unreachable!()
    }
    async fn get_pipe_attributes(&self, _pipe: &Pipe) -> ConnectorResult<Map> {
        unreachable!()
    }
    async fn get_pipe_id(&self, _pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        unreachable!()
    }
    async fn fetch_pipes_keys(&self, _query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
        unreachable!()
    }
    async fn pipe_exists(&self, _pipe: &Pipe) -> ConnectorResult<bool> {
        unreachable!()
    }
    async fn drop_pipe(&self, _pipe: &Pipe) -> SuccessTuple {
        unreachable!()
    }
    async fn sync_pipe(&self, _pipe: &Pipe, _frame: Frame, _options: &SyncOptions) -> SuccessTuple {
        unreachable!()
    }
    async fn get_pipe_data(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        unreachable!()
    }
    async fn get_sync_time(
        &self,
        _pipe: &Pipe,
        _params: Option<&Map>,
        _newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        unreachable!()
    }
    async fn get_pipe_rowcount(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        unreachable!()
    }
    async fn get_pipe_columns_types(
        &self,
        _pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>> {
        unreachable!()
    }
}

#[tokio::test]
async fn standalone_metrics_skip_unneeded_pipeline_history() {
    let result = read(
        &MetricsOnly {
            saved_pipeline: false,
            linked_run: false,
        },
        &MetricsQuery::default(),
    )
    .await
    .unwrap();
    assert_eq!(result.summary.syncs, 1);
    assert_eq!(result.summary.rows, 2);
    assert_eq!(result.history.len(), 1);
    assert!(!result.series.is_empty());
    assert!(result.pipelines.is_empty());
}

#[tokio::test]
async fn saved_pipelines_still_require_their_run_history() {
    let error = read(
        &MetricsOnly {
            saved_pipeline: true,
            linked_run: false,
        },
        &MetricsQuery::default(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("Pipeline history was read"));
}

#[tokio::test]
async fn unsaved_engine_runs_still_require_their_run_history() {
    let error = read(
        &MetricsOnly {
            saved_pipeline: false,
            linked_run: true,
        },
        &MetricsQuery::default(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("Pipeline history was read"));
}

#[test]
fn extreme_typed_bounds_return_validation_errors_instead_of_panicking() {
    assert!(
        MetricsQuery {
            end: Some(DateTime::<Utc>::MIN_UTC),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        MetricsQuery {
            end: Some(DateTime::<Utc>::MAX_UTC),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
    let end = DateTime::<Utc>::MIN_UTC + TimeDelta::hours(1);
    assert!(
        MetricsQuery {
            begin: Some(end - TimeDelta::minutes(1)),
            end: Some(end),
            ..Default::default()
        }
        .validate()
        .is_ok()
    );
}

#[test]
fn captured_start_preserves_submillisecond_duration_and_cannot_underflow() {
    let pipe = Pipe::builder("synthetic", "timing").build().unwrap();
    let mut outcome = SyncOutcome::new(true, "", crate::sync_status::SyncSource::Python, None)
        .with_duration(Some(Duration::from_micros(250)));
    let metric = SyncMetric::from_outcome(&pipe, &outcome);
    assert_eq!(metric.ts - metric.started, TimeDelta::microseconds(250));
    assert_eq!(
        SyncMetric::from_doc(&metric.to_doc())
            .unwrap()
            .started
            .timestamp_micros(),
        metric.started.timestamp_micros()
    );
    outcome.finished = DateTime::<Utc>::MIN_UTC;
    assert_eq!(
        SyncMetric::from_outcome(&pipe, &outcome).started,
        outcome.finished
    );
}

#[test]
fn registration_matches_follows_renamed_pipe_without_leaking_to_new_or_foreign_pipes() {
    use crate::pipe_ops::RenameAlias;

    let reg_1 = registration_stamp("1", &Map::new());
    let reg_2 = registration_stamp("2", &Map::new());
    let old_key = pipe_key("plugin:src", "old_metric", None);
    let new_key = pipe_key("plugin:src", "new_metric", Some("loc"));

    // Pipe 1 was renamed from old_metric -> new_metric (keeping pipe_id=1),
    // and a brand-new Pipe 2 was registered at old_metric.
    let current =
        std::collections::HashMap::from([(new_key, reg_1.clone()), (old_key, reg_2.clone())]);
    let aliases = std::collections::HashMap::from([(
        "sql:main|plugin:src|old_metric|None".to_string(),
        RenameAlias {
            to: "sql:main|plugin:src|new_metric|loc".to_string(),
            pipe_id: Some("1".to_string()),
            registration_id: Some(reg_1.clone()),
        },
    )]);

    // Without rename aliases, mismatched keys never match even if a numeric pipe_id was recycled.
    assert!(!registration_matches(
        "sql:main|plugin:src|old_metric|None",
        Some(&reg_1),
        "sql:main",
        &current,
    ));
    // With the verified rename alias, historical node under old ref carrying Pipe 1's
    // registration_id stays valid on the same instance.
    assert!(registration_matches_with_aliases(
        "sql:main|plugin:src|old_metric|None",
        Some(&reg_1),
        "sql:main",
        &current,
        &aliases,
    ));
    // Foreign instance alias carrying the same registration_id is still rejected.
    assert!(!registration_matches_with_aliases(
        "api:foreign|plugin:src|old_metric|None",
        Some(&reg_1),
        "sql:main",
        &current,
        &aliases,
    ));
    // Deleted/stale registration_id matching no live registration is rejected.
    assert!(!registration_matches_with_aliases(
        "sql:main|plugin:src|old_metric|None",
        Some(&registration_stamp("99", &Map::new())),
        "sql:main",
        &current,
        &aliases,
    ));
    // A brand-new Pipe registered with a recycled pipe_id (same reg_1) without an alias from an
    // unrelated deleted Pipe must NEVER inherit that deleted Pipe's history.
    assert!(!registration_matches_with_aliases(
        "sql:main|plugin:src|deleted_unrelated|None",
        Some(&reg_1),
        "sql:main",
        &current,
        &aliases,
    ));
}

#[tokio::test]
async fn metrics_query_attributes_renamed_history_to_live_pipe_and_never_to_reused_old_keys() {
    use crate::pipe_ops::{RenameAlias, rename_alias_key};
    use meerschaum_kernel::{Column, Frame, value::Value as KValue};

    struct RenamedMetricsStore {
        old_metric: SyncMetric,
        recycled_deleted_metric: SyncMetric,
        alias_row: (String, String),
    }

    #[crate::async_trait]
    impl Connector for RenamedMetricsStore {
        fn connector_type(&self) -> &str {
            "synthetic"
        }
        fn label(&self) -> &str {
            "renamed"
        }
        async fn test_connection(&self) -> ConnectorResult<bool> {
            Ok(true)
        }
    }

    #[crate::async_trait]
    impl InstanceConnector for RenamedMetricsStore {
        async fn registered_pipes(
            &self,
            query: &PipesKeysQuery,
        ) -> ConnectorResult<Vec<(Option<PipeId>, PipeKeysEntry)>> {
            if !query.connector_keys.is_empty() {
                return Ok(Vec::new());
            }
            // Pipe 1 renamed to new_metric; brand-new Pipe 2 registered under old_metric.
            Ok(vec![
                (
                    Some(PipeId::Int(1)),
                    PipeKeysEntry {
                        connector_keys: "plugin:src".into(),
                        metric_key: "new_metric".into(),
                        location_key: Some("loc".into()),
                        extra: Some(Value::Map(Map::new())),
                    },
                ),
                (
                    Some(PipeId::Int(2)),
                    PipeKeysEntry {
                        connector_keys: "plugin:src".into(),
                        metric_key: "old_metric".into(),
                        location_key: None,
                        extra: Some(Value::Map(Map::new())),
                    },
                ),
            ])
        }
        async fn read_engine_metric_rows(
            &self,
            metric: &str,
            query: &DataQuery,
        ) -> ConnectorResult<(Vec<Doc>, bool)> {
            if metric != METRIC {
                return Ok((Vec::new(), false));
            }
            let candidates = [&self.old_metric, &self.recycled_deleted_metric];
            let mut out = Vec::new();
            for candidate in candidates {
                if let Some(params) = &query.params {
                    if let Some(pk) = params.get("pipe_key") {
                        let matches_pk = match pk {
                            Value::Str(s) => s == &candidate.pipe_key,
                            Value::List(list) => list
                                .iter()
                                .any(|v| v.as_str() == Some(candidate.pipe_key.as_str())),
                            _ => false,
                        };
                        if !matches_pk {
                            continue;
                        }
                    }
                    if let Some(Value::List(regs)) = params.get("registration_id")
                        && !regs
                            .iter()
                            .any(|v| v.as_str() == Some(candidate.registration_id.as_str()))
                    {
                        continue;
                    }
                }
                out.push(candidate.to_doc());
            }
            Ok((out, false))
        }
        async fn register_pipe(&self, _pipe: &Pipe) -> SuccessTuple {
            unreachable!()
        }
        async fn get_pipe_attributes(&self, _pipe: &Pipe) -> ConnectorResult<Map> {
            unreachable!()
        }
        async fn get_pipe_id(&self, _pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
            unreachable!()
        }
        async fn fetch_pipes_keys(&self, _query: &PipesKeysQuery) -> ConnectorResult<PipesKeys> {
            unreachable!()
        }
        async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool> {
            Ok(pipe.connector_keys() == "mrsm" && pipe.metric_key() == "engine_state")
        }
        async fn drop_pipe(&self, _pipe: &Pipe) -> SuccessTuple {
            unreachable!()
        }
        async fn sync_pipe(
            &self,
            _pipe: &Pipe,
            _frame: Frame,
            _options: &SyncOptions,
        ) -> SuccessTuple {
            unreachable!()
        }
        async fn get_pipe_data(
            &self,
            pipe: &Pipe,
            _query: &DataQuery,
        ) -> ConnectorResult<Option<Frame>> {
            if pipe.connector_keys() == "mrsm" && pipe.metric_key() == "engine_state" {
                let frame = Frame::new(vec![
                    Column::object("pipe_ref", vec![KValue::Str(self.alias_row.0.clone())]),
                    Column::object(
                        "definition_hash",
                        vec![KValue::Str(self.alias_row.1.clone())],
                    ),
                ])
                .unwrap();
                return Ok(Some(frame));
            }
            Ok(None)
        }
        async fn get_sync_time(
            &self,
            _pipe: &Pipe,
            _params: Option<&Map>,
            _newest: bool,
        ) -> ConnectorResult<Option<DateBound>> {
            unreachable!()
        }
        async fn get_pipe_rowcount(
            &self,
            _pipe: &Pipe,
            _query: &DataQuery,
        ) -> ConnectorResult<Option<i64>> {
            unreachable!()
        }
        async fn get_pipe_columns_types(
            &self,
            _pipe: &Pipe,
        ) -> ConnectorResult<IndexMap<String, String>> {
            unreachable!()
        }
    }

    let old_pipe = Pipe::builder("plugin:src", "old_metric")
        .instance("synthetic:renamed")
        .build()
        .unwrap();
    let deleted_pipe = Pipe::builder("plugin:src", "deleted_unrelated")
        .instance("synthetic:renamed")
        .build()
        .unwrap();
    let outcome = SyncOutcome::new(true, "", crate::sync_status::SyncSource::Python, None)
        .with_counts(5, 0, 0);
    let mut old_metric = SyncMetric::from_outcome(&old_pipe, &outcome);
    old_metric.ts -= TimeDelta::seconds(5);
    old_metric.started = old_metric.ts;
    old_metric.registration_id = registration_stamp("1", &Map::new());
    // Simulates a previously deleted Pipe whose SQLite pipe_id=1 was recycled into Pipe 1.
    let mut recycled_deleted_metric = SyncMetric::from_outcome(&deleted_pipe, &outcome);
    recycled_deleted_metric.ts -= TimeDelta::seconds(10);
    recycled_deleted_metric.started = recycled_deleted_metric.ts;
    recycled_deleted_metric.registration_id = registration_stamp("1", &Map::new());

    let renamed_ref = "synthetic:renamed|plugin:src|new_metric|loc".to_string();
    let reused_old_ref = "synthetic:renamed|plugin:src|old_metric|None".to_string();
    let alias = RenameAlias {
        to: renamed_ref.clone(),
        pipe_id: Some("1".into()),
        registration_id: Some(old_metric.registration_id.clone()),
    };
    let store = RenamedMetricsStore {
        old_metric,
        recycled_deleted_metric,
        alias_row: (rename_alias_key(&reused_old_ref), alias.to_json()),
    };

    // Querying the renamed pipe returns ONLY its pre-rename history (1 sync, 5 rows) — NOT the
    // deleted unrelated pipe that happened to share a recycled numeric pipe_id=1.
    let renamed = read(
        &store,
        &MetricsQuery {
            pipe_ref: Some(renamed_ref.clone()),
            visible_refs: Some(vec![renamed_ref.clone()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(renamed.summary.syncs, 1);
    assert_eq!(renamed.summary.rows, 5);
    assert_eq!(renamed.pipes.len(), 1);
    assert_eq!(renamed.pipes[0].pipe_ref, renamed_ref);
    assert_eq!(renamed.pipes[0].metric_key, "new_metric");
    assert_eq!(renamed.pipes[0].location_key.as_deref(), Some("loc"));
    assert_eq!(renamed.history[0].pipe_ref, renamed_ref);

    // Querying the brand-new pipe registered under the old keys returns ZERO old history!
    let reused = read(
        &store,
        &MetricsQuery {
            pipe_ref: Some(reused_old_ref.clone()),
            visible_refs: Some(vec![reused_old_ref]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(reused.summary.syncs, 0);
    assert!(reused.history.is_empty());
    assert!(reused.pipes.is_empty());
}
