//! Read runs, nodes and activity windows on the home instance and persist and prune event history.

use super::rows::{
    doc_bool, doc_dt, doc_int, kv_dt, kv_opt_str, kv_str, node_from_doc, parse_enum, run_from_doc,
};
use super::{ActivityRow, InstanceState, WindowNode, engine_pipe_on, unreachable};
use crate::events::EventRow;
use crate::node::PipeRef;
use crate::plan::Action;
use crate::runs::{EnginePipe, NodeRow, NodeStatus, RunRecord, RunRow};
use crate::state::StateError;
use chrono::{DateTime, Timelike, Utc};
use meerschaum_connector::engine_state::{doc_f64, doc_str};
use meerschaum_connector::pipe_ops::{frame_to_docs, map_of};
use meerschaum_connector::{DataQuery, DateBound};
use meerschaum_core::Value;
use meerschaum_kernel::value::Value as KValue;
use std::collections::{BTreeMap, BTreeSet};

impl InstanceState {
    /// Load a run and its nodes from the home instance.
    pub async fn load_run(&self, run_id: &str) -> Result<Option<RunRecord>, StateError> {
        let params = map_of(&[("run_id", Value::Str(run_id.to_string()))]);
        let runs = self
            .read_rows(&self.home, EnginePipe::Runs, params.clone(), None)
            .await?;
        let Some(run) = runs.iter().find_map(run_from_doc) else {
            return Ok(None);
        };
        let nodes = self
            .read_rows(&self.home, EnginePipe::Nodes, params, None)
            .await?
            .iter()
            .filter_map(node_from_doc)
            .collect();
        Ok(Some(RunRecord { run, nodes }))
    }

    /// The most recent runs on the home instance, newest first.
    pub async fn recent_runs(&self, limit: usize) -> Result<Vec<RunRow>, StateError> {
        self.recent_runs_query(limit, None, None).await
    }

    /// One indexed time-ordered page. Bounds are pushed into the instance query rather than
    /// reading and sorting the entire history in the caller.
    pub async fn recent_runs_query(
        &self,
        limit: usize,
        since: Option<DateTime<Utc>>,
        before: Option<DateTime<Utc>>,
    ) -> Result<Vec<RunRow>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Runs)
            .await
            .map_err(|e| unreachable(&self.home, e))?;
        let query = DataQuery {
            limit: i64::try_from(limit).ok(),
            order: Some("desc".into()),
            // Some instance datetime expressions have whole-second precision. Page on whole
            // seconds and complete the boundary second before advancing the cursor.
            begin: since.map(|time| DateBound::utc(time.with_nanosecond(0).unwrap_or(time))),
            end: before.map(|time| DateBound::utc(time.with_nanosecond(0).unwrap_or(time))),
            ..Default::default()
        };
        let mut runs = match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => frame_to_docs(&frame)
                .iter()
                .filter_map(run_from_doc)
                .collect(),
            Ok(None) => Vec::new(),
            Err(error) => return Err(unreachable(&self.home, error)),
        };
        runs.sort_by(|a: &RunRow, b: &RunRow| {
            b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id))
        });
        runs.retain(|run| since.is_none_or(|since| run.started >= since));
        runs.truncate(limit);
        Ok(runs)
    }

    /// The runs started at or after `since`, newest first, at most `limit`, with only the
    /// columns that say when a run started and how it ended: `(run_id, started, finished,
    /// success)`. The selection, targets and messages are not read, so a day of a pipeline
    /// that runs every few seconds stays a small read.
    pub async fn run_activity_rows(
        &self,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ActivityRow>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Runs)
            .await
            .map_err(|error| unreachable(&self.home, error))?;
        let query = DataQuery {
            select_columns: Some(
                ["run_id", "started", "finished", "success"]
                    .map(String::from)
                    .to_vec(),
            ),
            limit: i64::try_from(limit).ok(),
            order: Some("desc".into()),
            begin: Some(DateBound::utc(since.with_nanosecond(0).unwrap_or(since))),
            ..Default::default()
        };
        let mut rows: Vec<ActivityRow> = match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => frame_to_docs(&frame)
                .iter()
                .filter_map(|doc| {
                    Some(ActivityRow {
                        run_id: doc_str(doc, "run_id")?,
                        started: doc_dt(doc, "started")?,
                        finished: doc_dt(doc, "finished"),
                        success: doc_bool(doc, "success"),
                    })
                })
                .filter(|row| row.started >= since)
                .collect(),
            Ok(None) => Vec::new(),
            Err(error) => return Err(unreachable(&self.home, error)),
        };
        rows.sort_by(|a, b| b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id)));
        rows.truncate(limit);
        Ok(rows)
    }

    /// Complete the boundary second, including fractional timestamps and ties. Equality on
    /// formatted strings is not portable (SQLite stores space-separated UTC timestamps).
    pub async fn runs_in_second(&self, started: DateTime<Utc>) -> Result<Vec<RunRow>, StateError> {
        let begin = started.with_nanosecond(0).unwrap_or(started);
        let end = begin
            .checked_add_signed(chrono::TimeDelta::seconds(1))
            .ok_or_else(|| {
                StateError::Other("run timestamp is outside the supported range".into())
            })?;
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Runs)
            .await
            .map_err(|error| unreachable(&self.home, error))?;
        let query = DataQuery {
            begin: Some(DateBound::utc(begin)),
            end: Some(DateBound::utc(end)),
            order: Some("desc".into()),
            ..Default::default()
        };
        let mut runs: Vec<RunRow> = match conn.get_pipe_data(&pipe, &query).await {
            Ok(Some(frame)) => frame_to_docs(&frame)
                .iter()
                .filter_map(run_from_doc)
                .filter(|run| run.started >= begin && run.started < end)
                .collect(),
            Ok(None) => Vec::new(),
            Err(error) => return Err(unreachable(&self.home, error)),
        };
        runs.sort_by(|a, b| b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id)));
        Ok(runs)
    }

    /// The runs started at or after `since`, newest first, at most `limit`: when each started
    /// and ended, how many nodes it planned and, with `selection`, its selection (the saved
    /// Pipelines it ran). Targets and messages are not read.
    pub async fn window_runs(
        &self,
        since: DateTime<Utc>,
        limit: usize,
        selection: bool,
    ) -> Result<Vec<RunRow>, StateError> {
        let mut columns = vec!["run_id", "started", "finished", "success", "num_nodes"];
        if selection {
            columns.push("selection");
        }
        let mut runs: Vec<RunRow> = self
            .newest_docs(
                &self.home,
                EnginePipe::Runs,
                Some(since),
                Some(&columns),
                limit,
            )
            .await?
            .iter()
            .filter_map(run_from_doc)
            .filter(|run| run.started >= since)
            .collect();
        runs.sort_by(|a, b| b.started.cmp(&a.started).then(b.run_id.cmp(&a.run_id)));
        runs.truncate(limit);
        Ok(runs)
    }

    /// The node rows of the runs started at or after `since`, newest run first, at most
    /// `limit`, with what a health view shows of them (no bounds, counts or messages).
    pub async fn window_nodes(
        &self,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<WindowNode>, StateError> {
        let columns = [
            "run_id",
            "pipe_ref",
            "action",
            "status",
            "reason",
            "attempts",
            "num_chunks",
            "started",
            "finished",
            "duration_seconds",
        ];
        let mut rows: Vec<WindowNode> = self
            .newest_docs(
                &self.home,
                EnginePipe::Nodes,
                Some(since),
                Some(&columns),
                limit,
            )
            .await?
            .iter()
            .filter_map(|doc| {
                Some(WindowNode {
                    run_id: doc_str(doc, "run_id")?,
                    pipe_ref: PipeRef::from_string(doc_str(doc, "pipe_ref")?),
                    run_started: doc_dt(doc, "started")?,
                    action: parse_enum(doc_str(doc, "action")).unwrap_or(Action::Skip),
                    status: parse_enum(doc_str(doc, "status")).unwrap_or(NodeStatus::Pending),
                    reason: doc_str(doc, "reason").unwrap_or_default(),
                    attempts: doc_int(doc, "attempts").unwrap_or(0).max(0) as u32,
                    num_chunks: doc_int(doc, "num_chunks").unwrap_or(0).max(0) as usize,
                    finished: doc_dt(doc, "finished"),
                    duration_seconds: doc_f64(doc, "duration_seconds"),
                })
            })
            .filter(|row| row.run_started >= since)
            .collect();
        rows.sort_by(|a, b| {
            b.run_started
                .cmp(&a.run_started)
                .then_with(|| a.run_id.cmp(&b.run_id))
                .then_with(|| a.pipe_ref.cmp(&b.pipe_ref))
        });
        rows.truncate(limit);
        Ok(rows)
    }

    /// Read nodes for a set of runs, in bounded IN batches (including SQLite/Oracle limits).
    /// The runs themselves have already been read; do not load each run a second time.
    ///
    /// Only what identifies a node and its outcome is read (`pipe_ref`, `registration_ref`,
    /// `registration_id`, `action`, `status`); every other field has its default.
    pub async fn load_nodes_for_runs(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, Vec<NodeRow>>, StateError> {
        let mut out: BTreeMap<String, Vec<NodeRow>> = BTreeMap::new();
        const COLUMNS: [&str; 6] = [
            "run_id",
            "pipe_ref",
            "registration_ref",
            "registration_id",
            "action",
            "status",
        ];
        for ids in run_ids.chunks(128) {
            let params = map_of(&[(
                "run_id",
                Value::List(ids.iter().cloned().map(Value::Str).collect()),
            )]);
            for row in self
                .read_rows(&self.home, EnginePipe::Nodes, params, Some(&COLUMNS))
                .await?
            {
                if let Some(node) = node_from_doc(&row) {
                    out.entry(node.run_id.clone()).or_default().push(node);
                }
            }
        }
        Ok(out)
    }

    /// Recent successful duration samples for selected pipes, preferring the requested action.
    /// Reads project only scheduling fields and bound each pipe to at most 1024 rows.
    pub async fn node_duration_history(
        &self,
        selection: &[(PipeRef, Action)],
        since: Option<DateTime<Utc>>,
        before: Option<DateTime<Utc>>,
        limit: usize,
    ) -> Result<Vec<NodeRow>, StateError> {
        let selection: BTreeSet<_> = selection
            .iter()
            .filter(|(_, action)| action.runs())
            .cloned()
            .collect();
        if selection.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Nodes)
            .await
            .map_err(|error| unreachable(&self.home, error))?;
        let mut rows = Vec::new();
        for (pipe_ref, action) in selection {
            let mut params = map_of(&[
                ("pipe_ref", Value::Str(pipe_ref.as_str().into())),
                ("status", Value::Str("succeeded".into())),
                ("action", Value::Str(action.name().into())),
            ]);
            // A new action may use the same pipe's other successful syncs as a fallback.
            for _ in 0..2 {
                let query = DataQuery {
                    select_columns: Some(
                        [
                            "run_id",
                            "pipe_ref",
                            "action",
                            "status",
                            "started",
                            "actual_started",
                            "attempts",
                            "finished",
                            "duration_seconds",
                        ]
                        .into_iter()
                        .map(String::from)
                        .collect(),
                    ),
                    params: Some(params.clone()),
                    begin: since.map(DateBound::utc),
                    // SQL datetime expressions may round to seconds; enforce the exact
                    // cutoff after reading the bounded page, including its boundary second.
                    end: before.map(|time| {
                        DateBound::utc(
                            time.with_nanosecond(0)
                                .unwrap_or(time)
                                .checked_add_signed(chrono::TimeDelta::seconds(1))
                                .unwrap_or(time),
                        )
                    }),
                    order: Some("desc".into()),
                    limit: Some(limit.min(1024) as i64),
                    ..Default::default()
                };
                let samples: Vec<_> = match conn.get_pipe_data(&pipe, &query).await {
                    Ok(Some(frame)) => frame_to_docs(&frame)
                        .iter()
                        .filter_map(node_from_doc)
                        .filter(|row| row.duration_seconds.is_some())
                        .filter(|row| {
                            before.is_none_or(|end| row.started.is_some_and(|start| start < end))
                        })
                        .collect(),
                    Ok(None) => Vec::new(),
                    Err(error) => return Err(unreachable(&self.home, error)),
                };
                if !samples.is_empty() {
                    rows.extend(samples);
                    break;
                }
                params.shift_remove("action");
            }
        }
        let mut seen = BTreeSet::new();
        rows.retain(|row| seen.insert((row.run_id.clone(), row.pipe_ref.clone(), row.action)));
        rows.sort_by_key(|row| row.started);
        Ok(rows)
    }

    /// Complete successful node rows on the home instance since `since` (oldest first).
    /// Duration estimates use [`Self::node_duration_history`] instead of scanning this history.
    pub async fn node_history(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<NodeRow>, StateError> {
        let conn = self.conn(&self.home)?;
        let pipe = engine_pipe_on(conn.as_ref(), &self.home, EnginePipe::Nodes)
            .await
            .map_err(|e| unreachable(&self.home, e))?;
        let q = DataQuery {
            params: Some(map_of(&[("status", Value::Str("succeeded".into()))])),
            begin: since.map(DateBound::utc),
            ..Default::default()
        };
        let mut rows: Vec<NodeRow> = match conn.get_pipe_data(&pipe, &q).await {
            Ok(Some(df)) => frame_to_docs(&df)
                .iter()
                .filter_map(node_from_doc)
                .collect(),
            Ok(None) => Vec::new(),
            Err(e) => return Err(unreachable(&self.home, e)),
        };
        rows.sort_by_key(|r| r.started);
        Ok(rows)
    }

    /// Persist events (`mrsm:engine_events`) on the home instance.
    pub async fn write_events(&self, rows: &[EventRow]) -> Result<(), StateError> {
        let docs = rows
            .iter()
            .map(|e| {
                [
                    ("ts", kv_dt(e.ts)),
                    ("run_id", kv_str(&e.run_id)),
                    ("seq", KValue::Int(e.seq as i64)),
                    (
                        "pipe_ref",
                        kv_opt_str(e.pipe_ref.as_ref().map(PipeRef::as_str)),
                    ),
                    ("event", kv_str(&e.event)),
                    (
                        "payload",
                        serde_json::from_str(&e.payload)
                            .map(KValue::json)
                            .unwrap_or_else(|_| kv_str(&e.payload)),
                    ),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect()
            })
            .collect();
        self.write_rows(&self.home, EnginePipe::Events, docs).await
    }

    /// The events of a run, in order.
    pub async fn load_events(&self, run_id: &str) -> Result<Vec<EventRow>, StateError> {
        let docs = self
            .read_rows(
                &self.home,
                EnginePipe::Events,
                map_of(&[("run_id", Value::Str(run_id.to_string()))]),
                None,
            )
            .await?;
        let mut out: Vec<EventRow> = docs
            .iter()
            .filter_map(|d| {
                Some(EventRow {
                    ts: doc_dt(d, "ts")?,
                    run_id: doc_str(d, "run_id")?,
                    seq: doc_int(d, "seq")?.max(0) as u64,
                    pipe_ref: doc_str(d, "pipe_ref").map(PipeRef::from_string),
                    event: doc_str(d, "event")?,
                    payload: match d.get("payload") {
                        Some(KValue::Json(j)) => j.to_string(),
                        Some(KValue::Str(s)) => s.clone(),
                        _ => String::new(),
                    },
                })
            })
            .collect();
        out.sort_by_key(|e| e.seq);
        Ok(out)
    }

    /// Retention (§5.8): delete runs, nodes and events older than `before` on the home
    /// instance. Ledger entries are not aged out: consumed entries are pruned by compaction
    /// ([`crate::state::StateWriter::compact_ledger`]), and an unconsumed entry must survive until its children
    /// read it.
    pub async fn prune_history(&self, before: DateTime<Utc>) -> Vec<StateError> {
        let conn = match self.conn(&self.home) {
            Ok(conn) => conn,
            Err(error) => return vec![error],
        };
        let mut errors = Vec::new();
        for kind in [EnginePipe::Runs, EnginePipe::Nodes, EnginePipe::Events] {
            let pipe = match engine_pipe_on(conn.as_ref(), &self.home, kind).await {
                Ok(pipe) => pipe,
                Err(e) => {
                    errors.push(unreachable(&self.home, e));
                    continue;
                }
            };
            if conn.pipe_exists(&pipe).await.unwrap_or(false) {
                let result = conn.expire_history(&pipe, DateBound::utc(before)).await;
                if !result.success {
                    errors.push(StateError::Other(result.message));
                }
            }
        }
        errors
    }
}
