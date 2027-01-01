//! Read-only engine state for Main's metadata and job planners. Each scope supplies
//! its own proof and watermark rules. Latch failures even if planning can continue.

use meerschaum_engine::{
    Bound, EdgeCursor, InstanceState, LedgerEntry, PipeRef, StateError, StateSource,
};
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) const MAX_RECORDS: usize = 100_000;
pub(super) const MAX_METADATA_BYTES: usize = 16 * 1024 * 1024;

pub(super) trait ReadScope: Send + Sync + Sized {
    fn unavailable() -> String;

    fn check(
        &self,
        nodes: &[&PipeRef],
        instance: Option<&str>,
    ) -> impl Future<Output = Result<(), String>> + Send;

    fn watermark(
        state: &ScopedState<Self>,
        node: &PipeRef,
    ) -> impl Future<Output = Result<Option<Bound>, StateError>> + Send;
}

pub(super) struct ScopedState<S> {
    pub(super) scope: S,
    pub(super) inner: InstanceState,
    failed: AtomicBool,
}

impl<S: ReadScope> ScopedState<S> {
    pub(super) fn new(scope: S, inner: InstanceState) -> Self {
        Self {
            scope,
            inner: inner
                .with_read_limit(MAX_RECORDS)
                .with_read_byte_limit(MAX_METADATA_BYTES),
            failed: AtomicBool::new(false),
        }
    }

    pub(super) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(super) fn bounded<T, E>(&self, result: Result<T, E>) -> Result<T, StateError> {
        result.map_err(|_| {
            self.failed.store(true, Ordering::Release);
            StateError::Other(S::unavailable())
        })
    }

    pub(super) async fn check(
        &self,
        nodes: &[&PipeRef],
        instance: Option<&str>,
    ) -> Result<(), StateError> {
        self.bounded(self.scope.check(nodes, instance).await)
    }

    /// Poll the read only after authorization, then recheck even on a read error.
    pub(super) async fn read<T>(
        &self,
        nodes: &[&PipeRef],
        instance: Option<&str>,
        read: impl Future<Output = Result<T, StateError>>,
    ) -> Result<T, StateError> {
        self.check(nodes, instance).await?;
        let result = self.bounded(read.await);
        self.check(nodes, instance).await?;
        result
    }
}

impl<S: ReadScope> StateSource for ScopedState<S> {
    async fn watermark(&self, node: &PipeRef) -> Result<Option<Bound>, StateError> {
        S::watermark(self, node).await
    }

    async fn oldest_watermark(&self, node: &PipeRef) -> Result<Option<Bound>, StateError> {
        self.read(&[node], None, self.inner.oldest_watermark(node))
            .await
    }
    async fn definition_hash(&self, node: &PipeRef) -> Result<Option<String>, StateError> {
        self.read(&[node], None, self.inner.definition_hash(node))
            .await
    }
    async fn cursor(
        &self,
        instance: &str,
        parent: &PipeRef,
        child: &PipeRef,
    ) -> Result<Option<EdgeCursor>, StateError> {
        if instance != child.instance_keys() {
            return Err(StateError::Other(S::unavailable()));
        }
        self.read(
            &[parent, child],
            Some(instance),
            self.inner.cursor(instance, parent, child),
        )
        .await
    }
    async fn ledger_after(
        &self,
        instance: &str,
        parent: &PipeRef,
        after: i64,
    ) -> Result<Vec<LedgerEntry>, StateError> {
        self.read(
            &[parent],
            Some(instance),
            self.inner.ledger_after(instance, parent, after),
        )
        .await
    }
    async fn latest_seq(
        &self,
        instance: &str,
        parent: &PipeRef,
    ) -> Result<Option<i64>, StateError> {
        self.read(
            &[parent],
            Some(instance),
            self.inner.latest_seq(instance, parent),
        )
        .await
    }
}
