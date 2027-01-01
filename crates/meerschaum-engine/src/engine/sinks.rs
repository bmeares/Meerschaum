//! Deliver run events to subscribers, persistent history, lap outcomes and process-wide sinks.

use super::config::EventGranularity;
use super::outcomes::{LapEvent, NodeOutcome};
use crate::events::{Event, EventKind, EventRow, EventSink};
use crate::node::PipeRef;
use meerschaum_core::success::SyncResult;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

/// Fans events out to subscribers, the persisted buffer and the run's outcome collector.
pub(super) struct RunSink {
    pub(super) broadcast: broadcast::Sender<Event>,
    pub(super) persist: Option<Arc<Mutex<Vec<EventRow>>>>,
    pub(super) granularity: EventGranularity,
    pub(super) labels: HashMap<PipeRef, String>,
    pub(super) outcomes: Mutex<Vec<NodeOutcome>>,
    pub(super) on_lap: Option<Arc<dyn Fn(LapEvent) + Send + Sync>>,
    pub(super) on_event: Option<Arc<dyn EventSink>>,
    /// The instance that keeps the run (for the process sinks).
    pub(super) home_instance: String,
}

impl EventSink for RunSink {
    fn emit(&self, event: Event) {
        if let Some(buf) = &self.persist
            && self.granularity.keeps(&event.kind)
        {
            buf.lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(event.to_row());
        }
        let outcome = match (&event.kind, &event.pipe_ref) {
            (EventKind::NodeFinished { result }, Some(r)) => Some((r, result.clone())),
            (
                EventKind::NodeFailed {
                    error,
                    will_retry: false,
                    ..
                },
                Some(r),
            ) => Some((r, SyncResult::new(false, error.clone()))),
            _ => None,
        };
        if let Some((r, result)) = outcome {
            let o = NodeOutcome {
                pipe_ref: r.clone(),
                pipe: self.labels.get(r).cloned().unwrap_or_else(|| r.label()),
                result,
            };
            if let Some(cb) = &self.on_lap {
                cb(LapEvent::PipeFinished(o.clone()));
            }
            self.outcomes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(o);
        }
        if let Some(sink) = &self.on_event {
            sink.emit(event.clone());
        }
        for (_, sink) in PROCESS_SINKS
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            sink.emit(&self.home_instance, event.clone());
        }
        let _ = self.broadcast.send(event);
    }
}

/// A consumer of the events of every engine run in this process ([`add_process_event_sink`]).
/// `emit` must not block.
pub trait ProcessEventSink: Send + Sync {
    /// Receive one event of a run kept on `home_instance` (its keys, `sql:main`): run IDs are
    /// unique per instance, so the instance and the run ID together name the run.
    fn emit(&self, home_instance: &str, event: Event);
}

/// Sinks that receive the events of every run in this process ([`add_process_event_sink`]),
/// by registration ID.
static PROCESS_SINKS: std::sync::RwLock<Vec<(u64, Arc<dyn ProcessEventSink>)>> =
    std::sync::RwLock::new(Vec::new());

/// Also deliver the events of every engine run in this process to `sink` (whatever started
/// the run) until the returned registration is dropped. `mrsm start api` installs one for as
/// long as it serves, so the runs its actions start in the server process
/// (`POST /actions/sync`, MCP action tools) stream live to
/// `GET /engine/runs/{run_id}/events/stream`.
#[must_use = "the sink is removed when the registration is dropped"]
pub fn add_process_event_sink(sink: Arc<dyn ProcessEventSink>) -> ProcessEventSinkRegistration {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    PROCESS_SINKS
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .push((id, sink));
    ProcessEventSinkRegistration { id }
}

/// The number of registered process event sinks (for tests).
pub fn process_event_sinks() -> usize {
    PROCESS_SINKS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .len()
}

/// A sink registered with [`add_process_event_sink`]; dropping it removes the sink (and the
/// process's reference to it).
#[derive(Debug)]
pub struct ProcessEventSinkRegistration {
    pub(super) id: u64,
}

impl Drop for ProcessEventSinkRegistration {
    fn drop(&mut self) {
        PROCESS_SINKS
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(id, _)| *id != self.id);
    }
}
