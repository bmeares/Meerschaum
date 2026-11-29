//! Chunk pipelining progress tracking (`--chunk-pipelining`, R6).

use std::collections::HashMap;
use std::sync::Mutex;

use meerschaum_core::success::Bound;

use crate::ledger::EdgeCursor;
use crate::node::PipeRef;
use crate::state::{CachedState, StateError, StateSource};

/// What the running, chunked nodes of a run have committed so far (`--chunk-pipelining`, R6).
///
/// A parent that syncs its chunks one window at a time publishes, after each window's data
/// commit, the highest ledger sequence number it has written. A child may then consume ledger
/// entries up to that number while the parent keeps running, because every such entry's data
/// is committed. Entries of the window in flight are written *before* its commit (§5.8), so the
/// child never sees them until the next window finishes.
#[derive(Debug, Default)]
pub struct ChunkProgress {
    committed: Mutex<HashMap<PipeRef, HashMap<String, i64>>>,
    commits: Mutex<HashMap<PipeRef, u64>>,
    pub(super) notify: tokio::sync::Notify,
}

impl ChunkProgress {
    /// A node starts running with its ledger already at `initial` (per state instance).
    pub fn register(&self, node: &PipeRef, initial: HashMap<String, i64>) {
        self.committed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node.clone(), initial);
        self.commits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node.clone(), 0);
    }

    /// A window of `node` finished and its data is committed. Ignored unless the node was
    /// registered as running chunk by chunk.
    pub fn commit(&self, node: &PipeRef, seqs: HashMap<String, i64>) {
        {
            let mut committed = self.committed.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = committed.get_mut(node) else {
                return;
            };
            for (instance, seq) in seqs {
                let slot = entry.entry(instance).or_insert(seq);
                *slot = (*slot).max(seq);
            }
        }
        *self
            .commits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(node.clone())
            .or_insert(0) += 1;
        self.notify.notify_one();
    }

    /// `node` stopped running: its ledger is fully committed.
    pub fn finish(&self, node: &PipeRef) {
        self.committed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(node);
        self.notify.notify_one();
    }

    /// Whether `node` is running chunk by chunk.
    pub fn is_running(&self, node: &PipeRef) -> bool {
        self.committed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(node)
    }

    /// The highest committed sequence number of a running node on `instance`.
    fn committed_seq(&self, node: &PipeRef, instance: &str) -> Option<Option<i64>> {
        self.committed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node)
            .map(|m| m.get(instance).copied())
    }

    /// How many windows of `node` have committed.
    pub(super) fn commit_count(&self, node: &PipeRef) -> u64 {
        self.commits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node)
            .copied()
            .unwrap_or(0)
    }
}

/// Planning state for a child whose parents are still running: running parents show only the
/// ledger entries they have committed.
pub(super) struct PipelinedView<'a, S> {
    pub(super) inner: &'a CachedState<'a, S>,
    pub(super) progress: &'a ChunkProgress,
}

impl<S: StateSource> StateSource for PipelinedView<'_, S> {
    async fn oldest_watermark(&self, node: &PipeRef) -> Result<Option<Bound>, StateError> {
        self.inner.oldest_watermark(node).await
    }

    async fn watermark(&self, node: &PipeRef) -> Result<Option<Bound>, StateError> {
        self.inner.watermark(node).await
    }

    async fn definition_hash(&self, node: &PipeRef) -> Result<Option<String>, StateError> {
        self.inner.definition_hash(node).await
    }

    async fn cursor(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        child: &PipeRef,
    ) -> Result<Option<EdgeCursor>, StateError> {
        self.inner.cursor(state_instance, parent, child).await
    }

    async fn ledger_after(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        after_seq: i64,
    ) -> Result<Vec<crate::ledger::LedgerEntry>, StateError> {
        let mut entries = self
            .inner
            .ledger_after(state_instance, parent, after_seq)
            .await?;
        if let Some(cap) = self.progress.committed_seq(parent, state_instance) {
            let cap = cap.unwrap_or(i64::MIN);
            entries.retain(|e| e.seq <= cap);
        }
        Ok(entries)
    }

    async fn latest_seq(
        &self,
        state_instance: &str,
        parent: &PipeRef,
    ) -> Result<Option<i64>, StateError> {
        let latest = self.inner.latest_seq(state_instance, parent).await?;
        Ok(match self.progress.committed_seq(parent, state_instance) {
            Some(cap) => match (latest, cap) {
                (Some(l), Some(c)) => Some(l.min(c)),
                (_, c) => c,
            },
            None => latest,
        })
    }
}
