//! Leases around node syncs: the [`LeaseSource`] trait with its in-memory and no-op sources, and
//! the lease one attempt holds, handed back even when the attempt is dropped mid-sync.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use crate::node::PipeRef;
use crate::state::StateError;

/// Failure to acquire or hold a per-pipe lease during an operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LeaseError {
    /// Another holder kept the lease past the wait timeout.
    #[error("another process is syncing {pipe} (it holds the pipe's lease)")]
    Contended {
        /// Human-readable pipe label.
        pipe: String,
    },
    /// Acquiring the lease failed with a backend error.
    #[error("cannot acquire the lease: {0}")]
    Acquire(String),
    /// The lease was lost while the operation was running.
    #[error("the lease on {pipe} was lost during operation")]
    Lost {
        /// Human-readable pipe label.
        pipe: String,
    },
    /// Renewing the lease failed with a backend error.
    #[error("cannot renew the lease: {0}")]
    Renew(String),
}

/// Acquire a per-pipe lease on `pipe_ref` (polling up to `wait` every `poll`), run `work` while
/// renewing the lease every `ttl / 3`, and release the lease on completion or cancellation.
///
/// If acquisition times out or renewal is lost/fails, `work` is dropped before releasing the
/// lease and a [`LeaseError`] is returned.
pub async fn with_pipe_lease<L, F, Fut, T>(
    leases: Arc<L>,
    pipe_ref: PipeRef,
    holder: String,
    ttl: Duration,
    wait: Duration,
    poll: Duration,
    work: F,
) -> Result<T, LeaseError>
where
    L: LeaseSource,
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    let t0 = tokio::time::Instant::now();
    let deadline = t0 + wait;
    let poll = poll.max(Duration::from_millis(1));
    let mut errored = false;
    let mut hold = loop {
        match LeaseHold::acquire(leases.clone(), pipe_ref.clone(), holder.clone(), ttl).await {
            Ok(Some(hold)) => break hold,
            Ok(None) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(LeaseError::Contended {
                        pipe: pipe_ref.label(),
                    });
                }
                errored = false;
                tokio::time::sleep(poll.min(remaining)).await;
            }
            Err(error) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !errored && !remaining.is_zero() {
                    errored = true;
                    tokio::time::sleep(poll.min(remaining)).await;
                } else {
                    return Err(LeaseError::Acquire(error.to_string()));
                }
            }
        }
    };

    let outcome = {
        let fut = work();
        tokio::pin!(fut);
        let period = (ttl / 3).max(Duration::from_millis(1));
        let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        loop {
            tokio::select! {
                value = &mut fut => break Ok(value),
                _ = heartbeat.tick() => {
                    match leases.renew(&pipe_ref, &holder, ttl).await {
                        Ok(true) => {}
                        Ok(false) => {
                            break Err(LeaseError::Lost {
                                pipe: pipe_ref.label(),
                            });
                        }
                        Err(error) => {
                            break Err(LeaseError::Renew(error.to_string()));
                        }
                    }
                }
            }
        }
    };
    let _ = leases.release(&pipe_ref, &holder).await;
    hold.disarm();
    outcome
}

/// Per-pipe leases (§5.8): an atomic acquire with a TTL, renewed while a node syncs.
pub trait LeaseSource: Send + Sync + 'static {
    /// Try to take the lease. `Ok(false)` when another holder has it.
    fn acquire(
        &self,
        node: &PipeRef,
        holder: &str,
        ttl: Duration,
    ) -> impl Future<Output = Result<bool, StateError>> + Send;

    /// Extend a held lease. `Ok(false)` when the lease was lost.
    fn renew(
        &self,
        node: &PipeRef,
        holder: &str,
        ttl: Duration,
    ) -> impl Future<Output = Result<bool, StateError>> + Send;

    /// Release a held lease (a no-op if another holder has it).
    fn release(
        &self,
        node: &PipeRef,
        holder: &str,
    ) -> impl Future<Output = Result<(), StateError>> + Send;
}

/// In-memory leases with expiry (on tokio's clock).
#[derive(Debug, Default)]
pub struct MemoryLeases {
    pub(super) held: Mutex<HashMap<PipeRef, (String, tokio::time::Instant)>>,
}

impl MemoryLeases {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<PipeRef, (String, tokio::time::Instant)>> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The current holder, if the lease is live.
    pub fn holder(&self, node: &PipeRef) -> Option<String> {
        let now = tokio::time::Instant::now();
        self.lock()
            .get(node)
            .filter(|(_, exp)| *exp > now)
            .map(|(h, _)| h.clone())
    }
}

impl LeaseSource for MemoryLeases {
    async fn acquire(
        &self,
        node: &PipeRef,
        holder: &str,
        ttl: Duration,
    ) -> Result<bool, StateError> {
        let now = tokio::time::Instant::now();
        let mut held = self.lock();
        match held.get(node) {
            Some((h, exp)) if *exp > now && h != holder => Ok(false),
            _ => {
                held.insert(node.clone(), (holder.to_string(), now + ttl));
                Ok(true)
            }
        }
    }

    async fn renew(&self, node: &PipeRef, holder: &str, ttl: Duration) -> Result<bool, StateError> {
        let now = tokio::time::Instant::now();
        let mut held = self.lock();
        match held.get_mut(node) {
            Some((h, exp)) if h == holder => {
                *exp = now + ttl;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn release(&self, node: &PipeRef, holder: &str) -> Result<(), StateError> {
        let mut held = self.lock();
        if held.get(node).is_some_and(|(h, _)| h == holder) {
            held.remove(node);
        }
        Ok(())
    }
}

/// Leases that are always granted (single process, or leases disabled).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoLeases;

impl LeaseSource for NoLeases {
    async fn acquire(&self, _: &PipeRef, _: &str, _: Duration) -> Result<bool, StateError> {
        Ok(true)
    }

    async fn renew(&self, _: &PipeRef, _: &str, _: Duration) -> Result<bool, StateError> {
        Ok(true)
    }

    async fn release(&self, _: &PipeRef, _: &str) -> Result<(), StateError> {
        Ok(())
    }
}

/// Pending acquisitions and held leases of this process not handed back yet.
static HELD_LEASES: AtomicUsize = AtomicUsize::new(0);

/// Pipe references currently leased by this process (for nested worker callbacks on the same pipe).
static HELD_PIPE_REFS: LazyLock<Mutex<HashMap<PipeRef, usize>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn record_held_pipe(pipe_ref: &PipeRef) {
    let mut map = HELD_PIPE_REFS.lock().unwrap_or_else(|e| e.into_inner());
    *map.entry(pipe_ref.clone()).or_insert(0) += 1;
}

fn release_held_pipe(pipe_ref: &PipeRef) {
    let mut map = HELD_PIPE_REFS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(count) = map.get_mut(pipe_ref) {
        if *count <= 1 {
            map.remove(pipe_ref);
        } else {
            *count -= 1;
        }
    }
}

/// Whether this process currently holds an active lease on `pipe_ref`.
pub(crate) fn process_holds_lease(pipe_ref: &PipeRef) -> bool {
    HELD_PIPE_REFS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(pipe_ref)
}

/// Wait (up to `timeout`) until every lease a node attempt of this process took has been handed
/// back to its instance.
///
/// Dropping a run (Ctrl-C in the CLI, a closed API request, a Python `KeyboardInterrupt`) drops
/// its node attempts mid-sync; each hands its lease back in a task of its own (see
/// `LeaseHold`). A process that is about to exit awaits this first, or the leases stay held
/// until their TTL runs out and the next run waits for them. Counted before acquisition starts,
/// so a backend's committed claim whose acknowledgement is still pending is waited for too.
pub async fn drain_lease_releases(timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while HELD_LEASES.load(Ordering::SeqCst) > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// An owned pending claim or held lease: released by the attempt itself, or, when the attempt
/// is dropped before it got there (the run was cancelled), by a task spawned from [`Drop`].
pub(crate) struct LeaseHold<L: LeaseSource> {
    leases: Arc<L>,
    pipe_ref: PipeRef,
    holder: String,
    armed: bool,
    tracked_pipe: bool,
}

impl<L: LeaseSource> LeaseHold<L> {
    /// Count a held lease or an acquisition that is about to start.
    pub(crate) fn new(leases: Arc<L>, pipe_ref: PipeRef, holder: String) -> Self {
        HELD_LEASES.fetch_add(1, Ordering::SeqCst);
        LeaseHold {
            leases,
            pipe_ref,
            holder,
            armed: true,
            tracked_pipe: false,
        }
    }

    /// Finish acquisition on an owned task before handing its guard to the caller.
    /// Cancelling a database await need not cancel its committed write. If the caller drops
    /// the receiver, a late successful claim drops its guard and releases only this holder.
    /// Count before spawning so shutdown also drains the unacknowledged-acquire window.
    pub(crate) async fn acquire(
        leases: Arc<L>,
        pipe_ref: PipeRef,
        holder: String,
        ttl: Duration,
    ) -> Result<Option<Self>, StateError> {
        let mut hold = Self::new(leases, pipe_ref, holder);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let acquired = hold.leases.acquire(&hold.pipe_ref, &hold.holder, ttl).await;
            let result = match acquired {
                Ok(true) => {
                    record_held_pipe(&hold.pipe_ref);
                    hold.tracked_pipe = true;
                    Ok(Some(hold))
                }
                Ok(false) => {
                    hold.disarm();
                    Ok(None)
                }
                Err(error) => {
                    hold.disarm();
                    Err(error)
                }
            };
            // An abandoned successful handoff drops its guard here, after acquisition settled.
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| {
            StateError::Other(
                "The lease acquisition task ended before returning its result.".into(),
            )
        })?
    }

    /// The attempt handed the lease back itself.
    pub(crate) fn disarm(&mut self) {
        if std::mem::replace(&mut self.tracked_pipe, false) {
            release_held_pipe(&self.pipe_ref);
        }
        if std::mem::replace(&mut self.armed, false) {
            HELD_LEASES.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Uncounts a lease when dropped (the release task finished, or never got to run).
struct Uncount {
    tracked_pipe: Option<PipeRef>,
}

impl Drop for Uncount {
    fn drop(&mut self) {
        if let Some(pipe_ref) = self.tracked_pipe.take() {
            release_held_pipe(&pipe_ref);
        }
        HELD_LEASES.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<L: LeaseSource> Drop for LeaseHold<L> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let tracked_pipe =
            std::mem::replace(&mut self.tracked_pipe, false).then(|| self.pipe_ref.clone());
        // The count moves to the release task (or ends here when there is no runtime to run it:
        // it is shutting down, and the TTL expires the lease).
        let uncount = Uncount { tracked_pipe };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (leases, pipe_ref, holder) = (
            self.leases.clone(),
            self.pipe_ref.clone(),
            self.holder.clone(),
        );
        runtime.spawn(async move {
            let _uncount = uncount;
            let _ = leases.release(&pipe_ref, &holder).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn with_pipe_lease_excludes_other_holders_and_releases_on_completion() {
        let leases = Arc::new(MemoryLeases::default());
        let pipe_ref = PipeRef::from_string("sql:main|sql:src|readings|None");
        let ttl = Duration::from_secs(5);

        assert!(leases.acquire(&pipe_ref, "other", ttl).await.unwrap());
        let contended = with_pipe_lease(
            leases.clone(),
            pipe_ref.clone(),
            "caller-1".into(),
            ttl,
            Duration::from_millis(60),
            Duration::from_millis(20),
            || async { 42 },
        )
        .await;
        assert!(matches!(contended, Err(LeaseError::Contended { .. })));

        leases.release(&pipe_ref, "other").await.unwrap();
        let ok = with_pipe_lease(
            leases.clone(),
            pipe_ref.clone(),
            "caller-2".into(),
            ttl,
            Duration::from_millis(60),
            Duration::from_millis(20),
            || async { 42 },
        )
        .await;
        assert_eq!(ok, Ok(42));
        assert_eq!(leases.holder(&pipe_ref), None);
    }

    #[tokio::test]
    async fn with_pipe_lease_cancels_work_when_renewal_is_lost() {
        let leases = Arc::new(MemoryLeases::default());
        let pipe_ref = PipeRef::from_string("sql:main|sql:src|readings|None");
        let leases_for_work = leases.clone();
        let ref_for_work = pipe_ref.clone();

        let err = with_pipe_lease(
            leases.clone(),
            pipe_ref.clone(),
            "holder-a".into(),
            Duration::from_millis(90),
            Duration::from_millis(50),
            Duration::from_millis(10),
            move || async move {
                // Simulate losing the lease mid-operation before the heartbeat ticks.
                leases_for_work
                    .release(&ref_for_work, "holder-a")
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(5)).await;
            },
        )
        .await;
        assert!(matches!(err, Err(LeaseError::Lost { .. })), "{err:?}");
    }
}
