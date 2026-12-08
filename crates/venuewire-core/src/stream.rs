//! [`EventStream`]: the stream of [`Event`]s that every venue client returns.

use crate::error::Result;
use crate::event::Event;
use futures_util::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// A stream of market data from one venue, fed by a background task.
///
/// Items are `Ok(Event)` for data and for news about the stream (gaps,
/// resyncs, reconnects), and `Err(Error)` for problems the stream recovers
/// from on its own, such as a failed connect or a message it could not read.
/// The stream ends only when it is dropped. Dropping it stops the task.
#[derive(Debug)]
pub struct EventStream {
    events: mpsc::Receiver<Result<Event>>,
    task: JoinHandle<()>,
}

impl EventStream {
    /// A stream that yields what `task` sends into `events`. For venue crates.
    pub fn new(events: mpsc::Receiver<Result<Event>>, task: JoinHandle<()>) -> Self {
        Self { events, task }
    }

    /// The next item, or `None` if the background task has stopped.
    pub async fn next_event(&mut self) -> Option<Result<Event>> {
        self.events.recv().await
    }
}

impl Stream for EventStream {
    type Item = Result<Event>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.poll_recv(cx)
    }
}

impl Drop for EventStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}
