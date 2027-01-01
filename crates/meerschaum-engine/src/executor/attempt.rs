//! Run a sync attempt under a renewing pipe lease, releasing it after the sync future drops.

use super::contract::{ExecutorOptions, SyncExecutor, SyncRequest};
use super::leasing::{LeaseHold, LeaseSource};
use crate::node::PipeRef;
use chrono::Utc;
use meerschaum_core::success::SyncResult;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinSet;

pub(super) enum TaskOutput {
    Done {
        early: bool,
        pipe_ref: PipeRef,
        attempt: u32,
        result: SyncResult,
        started: chrono::DateTime<Utc>,
        finished: chrono::DateTime<Utc>,
        elapsed: Duration,
        /// The attempt never synced: another holder kept the pipe's lease (another process is
        /// syncing it, and records that sync itself).
        contended: bool,
        issued_batch: bool,
    },
    Retry(PipeRef),
}

/// Spawn one node attempt (leases, heartbeat, the sync) on the join set.
pub(super) fn spawn_sync<E: SyncExecutor, L: LeaseSource>(
    join: &mut JoinSet<TaskOutput>,
    executor: Arc<E>,
    leases: Arc<L>,
    request: SyncRequest,
    permits: Vec<OwnedSemaphorePermit>,
    early: bool,
    options: &ExecutorOptions,
) {
    let holder = options.holder.clone();
    let attempt = request.attempt;
    let (ttl, wait, poll) = (options.lease_ttl, options.lease_wait, options.lease_poll);
    join.spawn(async move {
            let _permits = permits;
            let started = Utc::now();
            let t0 = tokio::time::Instant::now();
            let done = |result: SyncResult, contended: bool| TaskOutput::Done {
                early,
                pipe_ref: request.pipe_ref.clone(),
                attempt,
                result,
                started,
                finished: Utc::now(),
                elapsed: t0.elapsed(),
                contended,
                issued_batch: false,
            };
            let deadline = t0 + wait;
            let mut errored = false;
            let mut hold = loop {
                match LeaseHold::acquire(leases.clone(), request.pipe_ref.clone(), holder.clone(), ttl).await {
                    Ok(Some(hold)) => break hold,
                    Ok(None) if tokio::time::Instant::now() < deadline => {
                        errored = false;
                        tokio::time::sleep(poll).await;
                    }
                    // One error is retried after a poll: an instance's acquire can race a
                    // lease expiring between its statements (a crashed holder's lease running
                    // out, §14). Defense in depth only: the primary fix is in the instance
                    // (`meerschaum-connector-sql`'s acquire retries that window itself); a custom
                    // instance may not. A persistent error still fails the node at once.
                    Err(_) if !errored && tokio::time::Instant::now() < deadline => {
                        errored = true;
                        tokio::time::sleep(poll).await;
                    }
                    Ok(None) => {
                        return done(
                            SyncResult::new(
                                false,
                                format!(
                                    "another process is syncing {} (it holds the pipe's lease)",
                                    request.pipe_ref.label()
                                ),
                            ),
                            true,
                        );
                    }
                    Err(e) => {
                        return done(
                            SyncResult::new(false, format!("cannot acquire the lease: {e}")),
                            false,
                        );
                    }
                }
            };
            let pipe_ref = request.pipe_ref.clone();
            let delivery = request.delivery.clone();
            let lease_failure = |mut message: String| {
                if delivery.as_ref().is_some_and(|owner| owner.has_issued()) {
                    message.push_str(". Earlier native batches may have committed. Consult Main's receipt for this attempt.");
                }
                SyncResult::new(false, message)
            };
            let mut result = {
                let sync = executor.sync(request);
                tokio::pin!(sync);
                let period = (ttl / 3).max(Duration::from_millis(1));
                let mut heartbeat =
                    tokio::time::interval_at(tokio::time::Instant::now() + period, period);
                loop {
                    tokio::select! {
                        result = &mut sync => break result,
                        _ = heartbeat.tick() => {
                            match leases.renew(&pipe_ref, &holder, ttl).await {
                                Ok(true) => {},
                                Ok(false) => break lease_failure(format!("the lease on {} was lost during sync", pipe_ref.label())),
                                Err(e) => break lease_failure(format!("cannot renew the lease during sync: {e}")),
                            }
                        }
                    }
                }
            }; // Drop the cancelled sync future before inspecting its delivery or releasing the lease.
            if let Some(owner) = &delivery {
                owner.finish(&mut result);
            }
            let _ = leases.release(&pipe_ref, &holder).await;
            hold.disarm();
            TaskOutput::Done {
                early,
                pipe_ref,
                attempt,
                result,
                started,
                finished: Utc::now(),
                elapsed: t0.elapsed(),
                contended: false,
                issued_batch: delivery.is_some_and(|owner| owner.has_issued()),
            }
        });
}
