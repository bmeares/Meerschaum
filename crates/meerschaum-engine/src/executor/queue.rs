//! Schedule ready nodes in priority order, acquiring every worker permit before starting an attempt.

use super::Dispatcher;
use super::attempt::{TaskOutput, spawn_sync};
use super::completion::handle_finished;
use super::contract::{NodeEvents, Priority, SyncExecutor, SyncRequest};
use super::leasing::LeaseSource;
use crate::events::EventKind;
use crate::node::{PipeRecord, PipeRef};
use crate::plan::{Action, Plan};
use crate::runs::{NodeStatus, RunRow};
use crate::schedule::Schedule;
use crate::state::{StateSource, StateWriter};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

fn try_permits(
    record: &PipeRecord,
    global: &Arc<Semaphore>,
    connectors: &HashMap<String, Arc<Semaphore>>,
    instances: &HashMap<String, Arc<Semaphore>>,
    python: Option<&Arc<Semaphore>>,
) -> Option<Vec<OwnedSemaphorePermit>> {
    let mut permits = vec![global.clone().try_acquire_owned().ok()?];
    if let Some(s) = instances.get(&record.instance_keys) {
        permits.push(s.clone().try_acquire_owned().ok()?);
    }
    if let Some(s) = connectors.get(&record.connector_keys) {
        permits.push(s.clone().try_acquire_owned().ok()?);
    }
    if record.python
        && let Some(s) = python
    {
        permits.push(s.clone().try_acquire_owned().ok()?);
    }
    Some(permits)
}

/// An attempt a scheduling pass chose to start, with the worker slots it holds.
struct Start {
    request: SyncRequest,
    permits: Vec<OwnedSemaphorePermit>,
}

impl<S, E, L> Dispatcher<'_, '_, S, E, L>
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    /// Start the attempts one scheduling pass chose: mark their nodes as started, record that in
    /// one write (with the nodes that finished or were settled since the last one), then spawn
    /// them. Nothing is spawned before the write, so a node that may have synced is always
    /// recorded; a process that dies in between leaves a run without an end, as when it dies
    /// while they sync.
    async fn start(
        &mut self,
        starting: Vec<Start>,
        early: bool,
        run: &RunRow,
        join: &mut JoinSet<TaskOutput>,
    ) {
        let now = Utc::now();
        for Start { request, .. } in &starting {
            if let Some(row) = self.rows.get_mut(&request.pipe_ref) {
                row.started.get_or_insert(now);
                row.finished = None;
                row.attempts = request.attempt;
            }
        }
        self.persist_progress(run).await;
        for Start { request, permits } in starting {
            self.emitter.emit(
                Some(&request.pipe_ref),
                EventKind::NodeStarted {
                    action: request.action,
                    attempt: request.attempt,
                },
            );
            spawn_sync(
                join,
                self.ctx.executor.clone(),
                self.ctx.leases.clone(),
                request,
                permits,
                early,
                self.options,
            );
        }
    }
}

pub(super) async fn run_ready<S, E, L>(
    d: &mut Dispatcher<'_, '_, S, E, L>,
    plan: &Plan,
    sched: &Schedule,
    order: &HashMap<PipeRef, usize>,
    running: &RunRow,
) where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    let ctx = d.ctx;
    let options = d.options;
    let run_id = &running.run_id;
    let global = Arc::new(Semaphore::new(options.workers));
    let sems = |m: &HashMap<String, usize>| -> HashMap<String, Arc<Semaphore>> {
        m.iter()
            .map(|(k, v)| (k.clone(), Arc::new(Semaphore::new(*v))))
            .collect()
    };
    let connector_sems = sems(&options.limits.connectors);
    let instance_sems = sems(&options.limits.instances);
    let python_sem = options
        .limits
        .python_workers
        .map(|n| Arc::new(Semaphore::new(n)));
    let by_rank = options.priority == Priority::UpwardRank;
    let rank = |r: &PipeRef| {
        if by_rank {
            sched.nodes.get(r).map_or(Duration::ZERO, |t| t.upward_rank)
        } else {
            Duration::ZERO
        }
    };

    let mut ready: Vec<PipeRef> = plan
        .nodes
        .iter()
        .filter(|n| d.indegree[&n.pipe_ref] == 0)
        .map(|n| n.pipe_ref.clone())
        .collect();
    let mut resolved: HashSet<PipeRef> = HashSet::new();
    let mut join: JoinSet<TaskOutput> = JoinSet::new();

    loop {
        ready.sort_by(|a, b| rank(b).cmp(&rank(a)).then_with(|| order[a].cmp(&order[b])));
        let mut deferred = Vec::new();
        let mut progressed = false;
        let mut starting: Vec<Start> = Vec::new();
        let mut started = false;
        let mut chosen_at = tokio::time::Instant::now();
        for r in std::mem::take(&mut ready) {
            // Nor do the chosen nodes wait long for nodes without a slot or with nothing to sync.
            if !starting.is_empty() && chosen_at.elapsed() >= d.chosen_wait {
                let chosen = std::mem::take(&mut starting);
                d.start(chosen, false, running, &mut join).await;
            }
            if d.early_running.contains(&r) {
                // Its early pass must finish first (one sync of a pipe at a time).
                deferred.push(r);
                continue;
            }
            if resolved.insert(r.clone()) && !d.resolve(&r).await {
                progressed = true;
                continue;
            }
            let Some(node) = ctx.graph.node(&r) else {
                d.finish(&r, NodeStatus::Failed, Some("not in the graph".into()));
                progressed = true;
                continue;
            };
            let Some(permits) = try_permits(
                &node.record,
                &global,
                &connector_sems,
                &instance_sems,
                python_sem.as_ref(),
            ) else {
                deferred.push(r);
                // The chosen nodes do not wait until the rest is resolved: they start at the
                // first node without a slot, and later in the pass whenever every worker is
                // taken (which takes a sync that ended meanwhile, so a write for each such time).
                if !starting.is_empty() && (!started || global.available_permits() == 0) {
                    started = true;
                    let chosen = std::mem::take(&mut starting);
                    d.start(chosen, false, running, &mut join).await;
                }
                continue;
            };
            progressed = true;
            let attempt = {
                let a = d.attempts.entry(r.clone()).or_insert(0);
                *a += 1;
                *a
            };
            let planned = d.planned[&r].clone();
            let request = SyncRequest {
                run_id: run_id.clone(),
                pipe_ref: r.clone(),
                delivery: options
                    .plan_authority
                    .as_ref()
                    .and_then(|authority| authority.node_delivery(&r)),
                record: node.record.clone(),
                action: planned.action,
                clear: planned.clear,
                flush_swap: node.pipe.flush_swap(options.plan.flush_swap),
                bounds: planned.bounds,
                ranges: planned.ranges.clone(),
                chunks: planned.chunks.clone(),
                attempt,
                events: NodeEvents {
                    emitter: d.emitter.clone(),
                    pipe_ref: r.clone(),
                },
                progress: d.pipelining.then(|| d.progress.clone()),
            };
            if d.pipelining
                && matches!(planned.action, Action::Incremental | Action::Backfill)
                && planned.chunks.len() >= 2
            {
                d.register_pipelined(&r).await;
            }
            if starting.is_empty() {
                chosen_at = tokio::time::Instant::now();
            }
            starting.push(Start { request, permits });
        }
        ready = deferred;
        d.start(starting, false, running, &mut join).await;
        if !d.newly_ready.is_empty() {
            ready.append(&mut d.newly_ready);
            continue;
        }
        if progressed && !ready.is_empty() {
            continue;
        }
        if join.is_empty() {
            if ready.is_empty() {
                break;
            }
            // Nothing runs and nothing can start: a concurrency limit of zero.
            for r in std::mem::take(&mut ready) {
                d.finish(
                    &r,
                    NodeStatus::Failed,
                    Some("no worker slot available (a concurrency limit is 0)".into()),
                );
                d.emitter.emit(
                    Some(&r),
                    EventKind::NodeFailed {
                        error: "no worker slot available (a concurrency limit is 0)".into(),
                        traceback: None,
                        attempt: 0,
                        will_retry: false,
                    },
                );
            }
            ready.append(&mut d.newly_ready);
            continue;
        }
        if d.pipelining {
            let mut starting: Vec<Start> = Vec::new();
            for (c, node, seen) in d.early_candidates(&resolved).await {
                let Some(gnode) = ctx.graph.node(&c) else {
                    continue;
                };
                let Some(permits) = try_permits(
                    &gnode.record,
                    &global,
                    &connector_sems,
                    &instance_sems,
                    python_sem.as_ref(),
                ) else {
                    // Try again on the next wake-up.
                    d.early_seen.remove(&c);
                    continue;
                };
                let _ = seen;
                let request = SyncRequest {
                    run_id: run_id.clone(),
                    pipe_ref: c.clone(),
                    delivery: None, // Speculative pipelining is disabled for admitted plans.
                    record: gnode.record.clone(),
                    action: node.action,
                    clear: false,
                    flush_swap: false,
                    bounds: node.bounds,
                    ranges: node.ranges.clone(),
                    chunks: node.chunks.clone(),
                    attempt: 1,
                    events: NodeEvents {
                        emitter: d.emitter.clone(),
                        pipe_ref: c.clone(),
                    },
                    progress: None,
                };
                d.early_running.insert(c.clone());
                d.early_plans.insert(c, node);
                starting.push(Start { request, permits });
            }
            d.start(starting, true, running, &mut join).await;
        }
        let woke = if d.pipelining {
            let progress = d.progress.clone();
            tokio::select! {
                joined = join.join_next() => Some(joined),
                _ = progress.notify.notified() => None,
            }
        } else {
            Some(join.join_next().await)
        };
        let Some(joined) = woke else {
            // A parent committed a window: look for children to pre-sync.
            continue;
        };
        let Some(joined) = joined else {
            continue;
        };
        handle_finished(d, joined, &mut join, &mut resolved, &mut ready).await;
    }
}
