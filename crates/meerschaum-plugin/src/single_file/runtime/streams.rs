//! Handle tables of the stream methods, which the host calls without its per-plugin call lock:
//! each entry is locked on its own.

use super::{Frame, Reply, Request, Result, error, executor, subscribe};
use serde_json::{Value, json};
use std::sync::LazyLock;

include!("../shared/handles.rs");

pub(crate) static SUBSCRIPTIONS: LazyLock<Handles<subscribe::Open>> = LazyLock::new(Handles::new);
pub(crate) static MONITORS: LazyLock<Handles<dyn executor::LogStream>> =
    LazyLock::new(Handles::new);
fn batch_rows(rows: Vec<Value>) -> Result<Option<Frame>> {
    // Empty rows cross as no data: the host acknowledges the token without syncing.
    if rows.is_empty() {
        Ok(None)
    } else {
        Frame::from_rows(rows).map(Some)
    }
}

/// The stream methods (`None`: not a stream method).
pub(crate) fn dispatch(request: &Request) -> Option<Result<Reply>> {
    let context = &request.context;
    Some(match request.method.as_str() {
        "next_batch" => (|| {
            let entry = SUBSCRIPTIONS.get(handle_of(context)?)?;
            let mut open = entry.lock().unwrap_or_else(|e| e.into_inner());
            let (status, rows, ack, redelivered) =
                match open.subscription.next_batch(timeout_of(context))? {
                    subscribe::Batch::Rows(r) => ("batch", r, None, false),
                    subscribe::Batch::RowsAck(r, token) => ("batch", r, Some(token), false),
                    subscribe::Batch::Data {
                        rows,
                        ack,
                        redelivered,
                    } => ("batch", rows, ack, redelivered),
                    subscribe::Batch::Timeout => ("timeout", Vec::new(), None, false),
                    subscribe::Batch::End => ("end", Vec::new(), None, false),
                };
            Ok(Reply {
                value: json!({"status": status, "ack": ack, "redelivered": redelivered}),
                data: batch_rows(rows)?,
            })
        })(),
        "ack_batches" => (|| {
            let tokens: Vec<u64> =
                serde_json::from_value(context["tokens"].clone()).map_err(error)?;
            let entry = SUBSCRIPTIONS.get(handle_of(context)?)?;
            let mut open = entry.lock().unwrap_or_else(|e| e.into_inner());
            open.subscription.ack(&tokens)?;
            if let Some(ack) = open.ack {
                ack(request, &tokens)?;
            }
            Ok(Reply::json(Value::Null))
        })(),
        "close_subscription" => (|| {
            // Closing an unknown handle is a no-op: close is idempotent.
            if let Some(entry) = SUBSCRIPTIONS.remove(handle_of(context)?) {
                entry
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .subscription
                    .close()?;
            }
            Ok(Reply::json(Value::Null))
        })(),
        "executor.next_logs" => (|| {
            let entry = MONITORS.get(handle_of(context)?)?;
            let mut stream = entry.lock().unwrap_or_else(|e| e.into_inner());
            Ok(Reply::json(
                match stream.next_lines(timeout_of(context))? {
                    executor::LogEvent::Lines(lines) => {
                        json!({"status": "lines", "lines": lines, "result": null})
                    }
                    executor::LogEvent::Timeout => {
                        json!({"status": "timeout", "lines": [], "result": null})
                    }
                    executor::LogEvent::End(result) => {
                        json!({"status": "end", "lines": [], "result": result})
                    }
                },
            ))
        })(),
        "executor.close_logs" => (|| {
            if let Some(entry) = MONITORS.remove(handle_of(context)?) {
                entry.lock().unwrap_or_else(|e| e.into_inner()).close()?;
            }
            Ok(Reply::json(Value::Null))
        })(),
        _ => return None,
    })
}
