//! Send calls, route replies and chunks to their waiting callers, and answer callbacks.

use super::{Msg, Shared, Wire, Worker, WorkerError, WorkerResult, read_envelope};
use crate::callback::CallbackRequest;
use crate::chunk::FetchChunk;
use crate::error::PyErrorKind;
use crate::protocol::wire_map_to_core;
use crate::transport::ReadHalf;
use meerschaum_core::{Pipe, SuccessTuple};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, atomic::Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

/// Options for one call.
#[derive(Debug, Default, Clone)]
pub struct CallOptions {
    /// Kill the worker and fail the call after this long.
    pub timeout: Option<Duration>,
    /// Stream chunks here instead of collecting them into [`Reply::chunks`].
    pub chunks: Option<mpsc::Sender<FetchChunk>>,
}

/// A successful call's result.
#[derive(Debug)]
pub struct Reply {
    /// The `value` of the `result` message.
    pub value: Wire,
    /// The data frames that followed it.
    pub frames: Vec<Vec<u8>>,
    /// The chunks streamed before the result (unless [`CallOptions::chunks`] was set).
    pub chunks: Vec<FetchChunk>,
}

/// Bounded per-call incoming channel capacity so a streaming worker cannot buffer an entire
/// Python generator in RAM ahead of a slow or dropped consumer.
const CALL_CHANNEL_CAPACITY: usize = 16;

pub(super) enum Incoming {
    Chunk(FetchChunk),
    Done(Reply),
    Failed(WorkerError),
}

impl Worker {
    /// Run `op` with `args` (and data `frames`) and wait for its result.
    pub async fn call(
        &self,
        op: &str,
        args: Msg,
        frames: Vec<Vec<u8>>,
        opts: CallOptions,
    ) -> WorkerResult<Reply> {
        if !self.is_alive() {
            return Err(WorkerError::Crashed {
                op: op.to_string(),
                detail: format!(
                    "{} (the worker had already exited)",
                    self.exit_detail().await
                ),
            });
        }
        let id = self.shared.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, mut rx) = mpsc::channel(CALL_CHANNEL_CAPACITY);
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, tx);
        let mut msg = Msg::new()
            .set("t", "call")
            .set("id", id)
            .set("op", op)
            .set("args", Wire::from(args));
        // `--debug` reaches the Python side: the call's `kwargs` get `debug=True`
        // (`meerschaum/worker/_ops.py`), so plugin `dprint()`s print too.
        let debug = meerschaum_core::debug::enabled();
        let started = std::time::Instant::now();
        // `--allow-protected` (or `allow_protected()`) in the host reaches the call: the plugin
        // code it runs may write to protected connectors.
        if meerschaum_core::protected::allowed_by_flag() {
            msg = msg.set("allow_protected", true);
        }
        if debug {
            msg = msg.set("debug", true);
            meerschaum_core::dprint!(
                "Worker {} call '{op}' ({} frame(s), {} bytes).",
                self.pid(),
                frames.len(),
                frames.iter().map(Vec::len).sum::<usize>()
            );
        }
        if let Err(e) = self.shared.send(msg, &frames).await {
            self.forget(id);
            return Err(match e {
                WorkerError::Io(_) => WorkerError::Crashed {
                    op: op.to_string(),
                    detail: self.exit_detail().await,
                },
                other => other,
            });
        }

        let mut consumer_closed = false;
        let outcome = {
            let chunk_sink = opts.chunks.clone();
            let closed_flag = &mut consumer_closed;
            let wait = async move {
                let mut chunks = Vec::new();
                let r: Result<Reply, Option<WorkerError>> = loop {
                    match rx.recv().await {
                        Some(Incoming::Chunk(c)) => match &chunk_sink {
                            Some(sink) => {
                                if sink.send(c).await.is_err() {
                                    *closed_flag = true;
                                    break Err(Some(WorkerError::Protocol(
                                        "chunk consumer closed before the worker finished streaming"
                                            .into(),
                                    )));
                                }
                            }
                            None => chunks.push(c),
                        },
                        Some(Incoming::Done(mut reply)) => {
                            reply.chunks = chunks;
                            break Ok(reply);
                        }
                        Some(Incoming::Failed(e)) => break Err(Some(e)),
                        None => break Err(None),
                    }
                };
                r
            };
            match opts.timeout {
                Some(t) => match tokio::time::timeout(t, wait).await {
                    Ok(r) => r,
                    Err(_) => {
                        self.forget(id);
                        self.kill().await;
                        return Err(WorkerError::Timeout {
                            op: op.to_string(),
                            after: t,
                        });
                    }
                },
                None => wait.await,
            }
        };
        if consumer_closed {
            self.forget(id);
            self.kill().await;
        }
        if debug {
            meerschaum_core::dprint!(
                "Worker {} call '{op}' finished in {:?} ({}).",
                self.pid(),
                started.elapsed(),
                match &outcome {
                    Ok(reply) => format!(
                        "{} frame(s), {} chunk(s)",
                        reply.frames.len(),
                        reply.chunks.len()
                    ),
                    Err(_) => "failed".into(),
                }
            );
        }
        match outcome {
            Ok(reply) => Ok(reply),
            Err(Some(e)) => Err(e),
            Err(None) => Err(WorkerError::Crashed {
                op: op.to_string(),
                detail: self.exit_detail().await,
            }),
        }
    }

    fn forget(&self, id: u64) {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }
}

fn python_error(msg: &Msg) -> WorkerError {
    WorkerError::Python {
        kind: PyErrorKind::parse(msg.str("kind").unwrap_or("Exception")),
        exception: msg.str("exception").unwrap_or("Exception").to_string(),
        message: msg.str("message").unwrap_or_default().to_string(),
        traceback: msg.str("traceback").map(String::from),
    }
}

async fn route_incoming(
    pending: &Mutex<HashMap<u64, mpsc::Sender<Incoming>>>,
    id: u64,
    incoming: Incoming,
    done: bool,
) {
    let tx = {
        let mut map = pending.lock().unwrap_or_else(|e| e.into_inner());
        if done {
            map.remove(&id)
        } else {
            map.get(&id).cloned()
        }
    };
    if let Some(tx) = tx
        && tx.send(incoming).await.is_err()
        && !done
    {
        pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }
}

pub(super) async fn read_loop(shared: Arc<Shared>, mut reader: ReadHalf) {
    loop {
        let env = match read_envelope(&mut reader).await {
            Ok(env) => env,
            Err(e) => {
                tracing::debug!("worker connection closed: {e}");
                break;
            }
        };
        let mut msg = env.msg;
        let mut frames = env.frames;
        let id = msg.u64("id").unwrap_or(0);
        match msg.str("t") {
            Some("chunk") => {
                let kind = msg.str("kind").unwrap_or("none").to_string();
                let value = msg.take("value").unwrap_or(Wire::Nil);
                match FetchChunk::from_wire(&kind, &value, &mut frames) {
                    Ok(Some(chunk)) => {
                        route_incoming(&shared.pending, id, Incoming::Chunk(chunk), false).await;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        route_incoming(&shared.pending, id, Incoming::Failed(e), true).await;
                    }
                }
            }
            Some("result") => {
                let value = msg.take("value").unwrap_or(Wire::Nil);
                route_incoming(
                    &shared.pending,
                    id,
                    Incoming::Done(Reply {
                        value,
                        frames,
                        chunks: Vec::new(),
                    }),
                    true,
                )
                .await;
            }
            Some("error") => {
                route_incoming(
                    &shared.pending,
                    id,
                    Incoming::Failed(python_error(&msg)),
                    true,
                )
                .await;
            }
            Some("callback") => {
                let shared = Arc::clone(&shared);
                tokio::spawn(async move {
                    let cb = msg.u64("cb").unwrap_or(0);
                    let result = run_callback(&shared, msg, frames).await;
                    let reply = Msg::new().set("t", "cb_result").set("cb", cb).set(
                        "value",
                        Wire::Array(vec![
                            Wire::Boolean(result.success),
                            Wire::from(result.message.as_str()),
                        ]),
                    );
                    if let Err(e) = shared.send(reply, &[]).await {
                        tracing::warn!("failed to answer a worker callback: {e}");
                    }
                });
            }
            other => tracing::debug!("ignoring worker message {other:?}"),
        }
    }
    shared.alive.store(false, Ordering::SeqCst);
    // Dropping the senders fails every pending call with `Crashed`.
    shared
        .pending
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    let _ = shared.dead_tx.send(true);
}

async fn run_callback(shared: &Shared, mut msg: Msg, mut frames: Vec<Vec<u8>>) -> SuccessTuple {
    let handler = shared
        .handler
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let Some(handler) = handler else {
        return SuccessTuple::fail(
            "No callback handler is installed for this worker; `pipe.sync()` cannot run here.",
        );
    };
    let op = msg.str("op").unwrap_or("sync").to_string();
    let call_id = msg.u64("id").unwrap_or(0);
    let args = match msg.take("args") {
        Some(Wire::Map(m)) => Msg(m),
        _ => Msg::new(),
    };
    let pipe = match args.get("pipe") {
        Some(Wire::Map(m)) => match Pipe::from_state(&wire_map_to_core(m), &shared.defaults) {
            Ok(p) => Some(p),
            Err(e) => return SuccessTuple::fail(format!("Invalid pipe from the worker: {e}")),
        },
        _ => None,
    };
    let kind = args.str("kind").unwrap_or("none").to_string();
    let chunk =
        match FetchChunk::from_wire(&kind, args.get("value").unwrap_or(&Wire::Nil), &mut frames) {
            Ok(c) => c,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
    let kwargs = match args.get("kwargs") {
        Some(Wire::Map(m)) => wire_map_to_core(m),
        _ => Default::default(),
    };
    handler
        .handle(CallbackRequest {
            op,
            call_id,
            pipe,
            chunk,
            kwargs,
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_call_channel_applies_backpressure_and_prunes_dropped_receivers() {
        let pending = Arc::new(Mutex::new(HashMap::new()));
        let (tx, mut rx) = mpsc::channel(CALL_CHANNEL_CAPACITY);
        pending.lock().unwrap().insert(7, tx);

        for _ in 0..CALL_CHANNEL_CAPACITY {
            route_incoming(
                &pending,
                7,
                Incoming::Chunk(FetchChunk::Docs(Vec::new())),
                false,
            )
            .await;
        }

        // Next chunk must block until the consumer drains at least one item.
        let pending_clone = Arc::clone(&pending);
        let blocked = tokio::spawn(async move {
            route_incoming(
                &pending_clone,
                7,
                Incoming::Chunk(FetchChunk::Docs(Vec::new())),
                false,
            )
            .await;
        });
        tokio::task::yield_now().await;
        assert!(!blocked.is_finished());

        assert!(rx.recv().await.is_some());
        blocked.await.unwrap();

        // Dropping the receiver cleanly removes the pending entry on the next routed message.
        drop(rx);
        route_incoming(
            &pending,
            7,
            Incoming::Chunk(FetchChunk::Docs(Vec::new())),
            false,
        )
        .await;
        assert!(!pending.lock().unwrap().contains_key(&7));
    }
}
