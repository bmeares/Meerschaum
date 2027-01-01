//! Re-plan ready nodes and choose early passes from committed parent windows.

use super::Dispatcher;
use super::contract::SyncExecutor;
use super::leasing::LeaseSource;
use super::pipelining::PipelinedView;
use crate::events::EventKind;
use crate::node::PipeRef;
use crate::plan::{Action, ParentState, PlannedNode, plan_node};
use crate::runs::NodeStatus;
use crate::state::{StateSource, StateWriter};
use chrono::Utc;
use std::collections::{HashMap, HashSet};

impl<S, E, L> Dispatcher<'_, '_, S, E, L>
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    /// Re-plan a node whose parents finished, and settle it if it does not run.
    /// Returns `true` if the node still needs to run.
    pub(super) async fn resolve(&mut self, r: &PipeRef) -> bool {
        let mut node = self.planned[r].clone();
        let parent_failed = self
            .parents
            .get(r)
            .into_iter()
            .flatten()
            .any(|p| self.outcome.get(p) == Some(&ParentState::Failed));
        if let Some(authority) = &self.options.plan_authority {
            node =
                match authority.ready(r).await.and_then(|issued| {
                    crate::accepted_plan::validate_ready(self.ctx.graph, r, issued)
                }) {
                    Ok(issued) => issued,
                    Err(reason) => {
                        let mut refused = node.clone();
                        refused.action = Action::UpstreamFailed;
                        refused.reason = reason;
                        refused.bounds = None;
                        refused.chunks.clear();
                        refused.ranges.clear();
                        refused.provisional = false;
                        refused.clear = false;
                        refused
                    }
                };
            self.planned.insert(r.clone(), node.clone());
        } else if !self.flat && (node.provisional || parent_failed) {
            let states: HashMap<PipeRef, ParentState> = self
                .parents
                .get(r)
                .into_iter()
                .flatten()
                .map(|p| {
                    (
                        p.clone(),
                        self.outcome.get(p).copied().unwrap_or(ParentState::Idle),
                    )
                })
                .collect();
            let mut replanned = plan_node(
                self.ctx.graph,
                self.ctx.subgraph,
                r,
                &states,
                &self.cached,
                &self.options.plan,
            )
            .await;
            if node.action == Action::Flush && !node.requires_confirmation {
                // A confirmed flush stays confirmed.
                replanned.requires_confirmation = false;
            }
            for w in &replanned.warnings {
                let formatted = format!("{}: {w}", r.label());
                if !self.state_warnings.contains(&formatted) {
                    self.state_warnings.push(formatted);
                }
            }
            self.emitter.emit(
                Some(r),
                EventKind::NodePlanned {
                    action: replanned.action,
                    reason: replanned.reason.clone(),
                    provisional: false,
                },
            );
            node = replanned;
            self.planned.insert(r.clone(), node.clone());
        }
        if self.options.plan_authority.is_none()
            && !self.flat
            && self.options.flush_decision == Some(crate::engine::FlushDecision::AcceptDefinition)
            && (node.requires_confirmation
                || (node.action == Action::FlushPending && node.definition_changed))
        {
            self.write_hash(&node).await;
            self.cached.invalidate(r);
            let states: HashMap<PipeRef, ParentState> = self
                .parents
                .get(r)
                .into_iter()
                .flatten()
                .map(|p| {
                    (
                        p.clone(),
                        self.outcome.get(p).copied().unwrap_or(ParentState::Idle),
                    )
                })
                .collect();
            let mut accept_opts = self.options.plan.clone();
            accept_opts.skip_flush = true;
            let mut replanned = plan_node(
                self.ctx.graph,
                self.ctx.subgraph,
                r,
                &states,
                &self.cached,
                &accept_opts,
            )
            .await;
            replanned.clear = false;
            replanned.requires_confirmation = false;
            self.emitter.emit(
                Some(r),
                EventKind::NodePlanned {
                    action: replanned.action,
                    reason: replanned.reason.clone(),
                    provisional: false,
                },
            );
            node = replanned;
            self.planned.insert(r.clone(), node.clone());
        } else if self.options.plan_authority.is_none()
            && !self.flat
            && self.options.flush_decision == Some(crate::engine::FlushDecision::AcceptDefinition)
            && node.definition_changed
        {
            // Persist the accepted definition hash before running the forward sync so a transient
            // source failure does not re-trigger flush prompts for the same definition edit.
            self.write_hash(&node).await;
        }
        if matches!(node.action, Action::Skip) && !self.flat && self.early.contains_key(r) {
            // Early passes already synced everything: the node succeeded.
            let result = self.early.remove(r).expect("checked");
            if let Some(row) = self.rows.get_mut(r) {
                row.attempts = row.attempts.max(1);
                row.action = Action::Incremental;
                row.reason = format!(
                    "pre-synced chunk by chunk while its parents ran; {}",
                    node.reason
                );
                row.finished = Some(Utc::now());
                row.message = Some(result.message.clone());
                row.duration_seconds = result.duration.map(|d| d.as_secs_f64());
                row.inserted = result.inserted;
                row.updated = result.updated;
                row.upserted = result.upserted;
                row.deleted = result.deleted;
            }
            self.on_success(r, &result).await;
            self.record_status(r, &result, None);
            self.finish(r, NodeStatus::Succeeded, None);
            return false;
        }
        if let Some(row) = self.rows.get_mut(r) {
            row.action = node.action;
            row.reason = node.reason.clone();
            row.begin = node.bounds.as_ref().and_then(|b| b.begin.bound());
            row.end = node.bounds.as_ref().and_then(|b| b.end);
            row.num_chunks = node.chunks.len();
        }
        let (status, kind) = match node.action {
            a if a.runs() && !node.requires_confirmation => return true,
            Action::Flush => (
                NodeStatus::FlushPending,
                EventKind::NodeFlushPending {
                    reason: format!("{}; the flush was not approved", node.reason),
                },
            ),
            Action::FlushPending => (
                NodeStatus::FlushPending,
                EventKind::NodeFlushPending {
                    reason: node.reason.clone(),
                },
            ),
            Action::Observe => (
                NodeStatus::Observed,
                EventKind::NodeSkipped {
                    reason: node.reason.clone(),
                },
            ),
            Action::UpstreamFailed => (
                NodeStatus::UpstreamFailed,
                EventKind::NodeSkipped {
                    reason: node.reason.clone(),
                },
            ),
            // Locked (`parameters['locks']`): not a failure; children use its current data.
            Action::Locked => (
                NodeStatus::Locked,
                EventKind::NodeSkipped {
                    reason: node.reason.clone(),
                },
            ),
            _ => (
                NodeStatus::Skipped,
                EventKind::NodeSkipped {
                    reason: node.reason.clone(),
                },
            ),
        };
        if status == NodeStatus::Skipped
            && !self.flat
            && (node.stored_definition_hash.is_none()
                || ((self.options.plan.skip_flush
                    || self.options.plan.begin.is_some()
                    || self.options.plan.end.is_some())
                    && node.definition_changed))
        {
            // Establish the baseline hash for a current node, or persist the new hash when
            // `--skip-flush` or a bounded sync dismisses a definition diff with no new upstream
            // data.
            self.write_hash(&node).await;
        }
        self.emitter.emit(Some(r), kind);
        self.finish(r, status, None);
        false
    }

    /// A running chunked node: children may pre-sync what it has committed.
    pub(super) async fn register_pipelined(&mut self, r: &PipeRef) {
        let mut initial = HashMap::new();
        for instance in self.ctx.graph.ledger_instances(r) {
            if let Ok(Some(seq)) = self.cached.inner().latest_seq(&instance, r).await {
                initial.insert(instance, seq);
            }
        }
        self.progress.register(r, initial);
    }

    /// Children that can pre-sync now (R6): not yet dispatched, every parent either succeeded
    /// or running chunk by chunk, and a running parent committed a window since the child's
    /// last pass. Returns each with its plan against the committed state.
    pub(super) async fn early_candidates(
        &mut self,
        resolved: &HashSet<PipeRef>,
    ) -> Vec<(PipeRef, PlannedNode, u64)> {
        let mut out = Vec::new();
        let children: Vec<PipeRef> = self.parents.keys().cloned().collect();
        for c in children {
            if self.outcome.contains_key(&c)
                || resolved.contains(&c)
                || self.early_running.contains(&c)
                || self.planned[&c].action == Action::Observe
            {
                continue;
            }
            let parents = self.parents[&c].clone();
            let mut running = Vec::new();
            let mut states: HashMap<PipeRef, ParentState> = HashMap::new();
            let mut eligible = true;
            for p in &parents {
                if self.progress.is_running(p) {
                    running.push(p.clone());
                    states.insert(p.clone(), ParentState::Succeeded);
                } else if self.outcome.get(p) == Some(&ParentState::Succeeded) {
                    states.insert(p.clone(), ParentState::Succeeded);
                } else {
                    eligible = false;
                    break;
                }
            }
            if !eligible || running.is_empty() {
                continue;
            }
            let seen: u64 = running.iter().map(|p| self.progress.commit_count(p)).sum();
            if seen <= self.early_seen.get(&c).copied().unwrap_or(0) {
                continue;
            }
            for p in &running {
                self.cached.invalidate(p);
            }
            self.cached.invalidate(&c);
            let view = PipelinedView {
                inner: &self.cached,
                progress: &self.progress,
            };
            let node = plan_node(
                self.ctx.graph,
                self.ctx.subgraph,
                &c,
                &states,
                &view,
                &self.options.plan,
            )
            .await;
            self.early_seen.insert(c.clone(), seen);
            if matches!(node.action, Action::Incremental | Action::Backfill)
                && !node.requires_confirmation
            {
                out.push((c, node, seen));
            }
        }
        out
    }
}
