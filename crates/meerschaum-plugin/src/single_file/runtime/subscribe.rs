//! Streaming connectors (`fn subscribe` in a `#[make_connector]` module): a pull model where the
//! host asks for each batch.

use super::{Frame, Reply, Request, Result};
use serde_json::{Value, json};
use std::time::Duration;

/// The result of one `next_batch`.
#[derive(Debug, Clone, PartialEq)]
pub enum Batch {
    /// Rows without an acknowledgement token.
    Rows(Vec<Value>),
    /// Rows to acknowledge with the token once they committed.
    RowsAck(Vec<Value>, u64),
    /// Rows with an optional token; `redelivered` forces `check_existing`.
    Data {
        rows: Vec<Value>,
        ack: Option<u64>,
        redelivered: bool,
    },
    /// Nothing arrived within the timeout; the host asks again.
    Timeout,
    /// The subscription ended (the host closes it and subscribes again after a backoff).
    End,
}

pub trait IntoBatch {
    fn into_batch(self) -> Result<Batch>;
}

impl IntoBatch for Batch {
    fn into_batch(self) -> Result<Batch> {
        Ok(self)
    }
}

impl IntoBatch for Result<Batch> {
    fn into_batch(self) -> Result<Batch> {
        self
    }
}

/// An open subscription: `subscribe` returns a closure `FnMut(Duration) -> Batch` (or
/// `-> Result<Batch>`) or a type implementing this trait. It may block up to the timeout.
pub trait Subscription: Send {
    fn next_batch(&mut self, timeout: Duration) -> Result<Batch>;
    /// Acknowledge committed batches (only ever called after the commit).
    fn ack(&mut self, tokens: &[u64]) -> Result<()> {
        let _ = tokens;
        Ok(())
    }
    /// Release the source (called once).
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

impl<F: FnMut(Duration) -> R + Send, R: IntoBatch> Subscription for F {
    fn next_batch(&mut self, timeout: Duration) -> Result<Batch> {
        self(timeout).into_batch()
    }
}

/// The packaged SDK's return type: `subscribe` may answer `Box<dyn Subscription>`.
impl Subscription for Box<dyn Subscription> {
    fn next_batch(&mut self, timeout: Duration) -> Result<Batch> {
        (**self).next_batch(timeout)
    }
    fn ack(&mut self, tokens: &[u64]) -> Result<()> {
        (**self).ack(tokens)
    }
    fn close(&mut self) -> Result<()> {
        (**self).close()
    }
}

/// A subscription fed by a producer thread over a bounded channel, as the packaged SDK's
/// `ChannelSubscription`: a full channel blocks the producer (back-pressure), and the
/// subscription ends when every sender is dropped.
pub struct ChannelSubscription {
    receiver: Option<std::sync::mpsc::Receiver<Frame>>,
}

impl ChannelSubscription {
    /// A sender for the producer thread and the subscription to return from `subscribe`.
    pub fn new(capacity: usize) -> (std::sync::mpsc::SyncSender<Frame>, Self) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(capacity);
        (
            sender,
            Self {
                receiver: Some(receiver),
            },
        )
    }
}

impl Subscription for ChannelSubscription {
    fn next_batch(&mut self, timeout: Duration) -> Result<Batch> {
        use std::sync::mpsc::RecvTimeoutError;
        let Some(receiver) = &self.receiver else {
            return Ok(Batch::End);
        };
        match receiver.recv_timeout(timeout) {
            Ok(frame) => Ok(Batch::Rows(frame.into_rows())),
            Err(RecvTimeoutError::Timeout) => Ok(Batch::Timeout),
            Err(RecvTimeoutError::Disconnected) => Ok(Batch::End),
        }
    }
    fn close(&mut self) -> Result<()> {
        self.receiver = None;
        Ok(())
    }
}

/// A module-level `fn ack(tokens: &[u64])`, called after the subscription's own `ack`.
pub type Ack = fn(&Request, &[u64]) -> Result<()>;
pub(crate) struct Open {
    pub(crate) subscription: Box<dyn Subscription>,
    pub(crate) ack: Option<Ack>,
}

/// Register a subscription and answer `subscribe` with its handle.
pub fn open(subscription: Box<dyn Subscription>, ack: Option<Ack>) -> Result<Reply> {
    let handle = super::streams::SUBSCRIPTIONS.insert(Box::new(Open { subscription, ack }));
    Ok(Reply::json(json!({"handle": handle})))
}

/// `()` or `Result<()>` from a module-level `ack`.
pub trait AckOutput {
    fn into_ack(self) -> Result<()>;
}

impl AckOutput for () {
    fn into_ack(self) -> Result<()> {
        Ok(())
    }
}

impl AckOutput for Result<()> {
    fn into_ack(self) -> Result<()> {
        self
    }
}
