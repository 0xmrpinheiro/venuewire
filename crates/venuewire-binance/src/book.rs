//! The task behind [`Client::order_book`](crate::Client::order_book): the steps of
//! "How to manage a local order book correctly" in the Binance Spot docs.
//!
//! 1. Open the diff-depth stream and buffer its deltas.
//! 2. Once a delta has come, fetch a REST snapshot.
//! 3. If the snapshot is older than the buffered deltas, fetch a newer one.
//! 4. Apply the snapshot and the deltas after it, then every new delta in order.
//! 5. On a gap or a reconnect, start again from 1, and tell the user.

use crate::client::{BookOptions, Client};
use crate::rule::BinanceRule;
use crate::wire::{StreamEvent, parse_event};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};
use tracing::{debug, warn};
use venuewire_core::backoff::Backoff;
use venuewire_core::ws::{DisconnectReason, WsConnection, WsEvent};
use venuewire_core::{
    BookSnapshot, BookSync, Channel, Desync, Error, Event, Result, ResyncCause, StreamGap, Symbol,
    Venue,
};

type Tx = mpsc::Sender<Result<Event>>;

/// The most deltas kept while waiting for a snapshot: over a minute of 100 ms
/// updates.
const MAX_BUFFER: usize = 1000;

struct BookTask {
    client: Client,
    symbol: Symbol,
    options: BookOptions,
    sync: BookSync<BinanceRule>,
    /// A snapshot request in flight.
    fetch: Option<JoinHandle<Result<BookSnapshot>>>,
    /// When to ask for a snapshot again, after one failed or was too old.
    retry_at: Option<Instant>,
    retry_backoff: Backoff,
    /// Why the next sync is a resync, to tell the user once it is done.
    resync_cause: Option<ResyncCause>,
    synced_once: bool,
}

/// Keeps the book until the receiver is dropped.
pub(crate) async fn run(
    client: Client,
    mut ws: WsConnection,
    symbol: Symbol,
    options: BookOptions,
    tx: Tx,
) {
    let mut task = BookTask {
        client,
        sync: BookSync::new(BinanceRule, Venue::Binance, symbol.clone(), MAX_BUFFER),
        symbol,
        options,
        fetch: None,
        retry_at: None,
        retry_backoff: Backoff::new(Duration::from_millis(500), Duration::from_secs(10)),
        resync_cause: None,
        synced_once: false,
    };

    loop {
        let mut items = Vec::new();
        tokio::select! {
            event = ws.next_event() => {
                let Some(event) = event else { return };
                task.on_ws_event(event, &ws, &mut items);
            }
            joined = async { task.fetch.as_mut().expect("checked").await }, if task.fetch.is_some() => {
                task.fetch = None;
                let result = joined.unwrap_or_else(|e| Err(Error::Protocol(format!("snapshot task: {e}"))));
                task.on_snapshot(result, &mut items);
            }
            () = async { sleep_until(task.retry_at.expect("checked")).await }, if task.retry_at.is_some() => {
                task.retry_at = None;
                task.fetch_if_needed();
            }
        }
        for item in items {
            if tx.send(item).await.is_err() {
                return;
            }
        }
    }
}

impl BookTask {
    fn on_ws_event(&mut self, event: WsEvent, ws: &WsConnection, items: &mut Vec<Result<Event>>) {
        match event {
            WsEvent::Connected { connection } => {
                if connection > 1 {
                    items.push(Ok(Event::Reconnected { venue: Venue::Binance, connection }));
                    if self.synced_once && self.resync_cause.is_none() {
                        self.resync_cause = Some(ResyncCause::Reconnect);
                    }
                }
                // Deltas from the old connection cannot be joined to the new one.
                self.restart();
            }
            WsEvent::Disconnected { reason: DisconnectReason::Stale, .. } => {
                items.push(Ok(Event::Stale { venue: Venue::Binance }));
            }
            WsEvent::ConnectFailed { error, .. } => items.push(Err(Error::Connect {
                url: format!("Binance depth stream of {}", self.symbol.native()),
                message: error,
            })),
            WsEvent::Text(text) => match parse_event(&text) {
                Ok(StreamEvent::Depth(msg)) if msg.symbol == self.symbol.native() => {
                    match msg.to_delta() {
                        Ok(delta) => self.on_delta(delta, items),
                        Err(e) => items.push(Err(e)),
                    }
                }
                Ok(StreamEvent::ServerShutdown) => {
                    debug!("Binance announced a shutdown; reconnecting now");
                    let _ = ws.reconnect();
                }
                Ok(_) => {}
                Err(e) => items.push(Err(e)),
            },
            _ => {}
        }
    }

    fn on_delta(&mut self, delta: venuewire_core::BookDelta, items: &mut Vec<Result<Event>>) {
        match self.sync.push_delta(delta) {
            Ok(true) => self.push_book(items),
            Ok(false) => self.fetch_if_needed(),
            Err(desync @ Desync::NoBridge { .. }) => {
                // The snapshot was older than the stream. Nothing was shown from
                // it yet, so this is not a gap: just get a newer snapshot.
                debug!(%desync, "snapshot too old");
                self.schedule_retry(None);
            }
            Err(desync) => self.desynced(desync, items),
        }
    }

    /// The book broke: report a gap if updates were missed, and resync from
    /// the next delta, which is buffered and starts a new snapshot request.
    fn desynced(&mut self, desync: Desync, items: &mut Vec<Result<Event>>) {
        warn!(symbol = %self.symbol.native(), %desync, "order book out of sync; resyncing");
        if let Desync::OutOfSequence { last_update_id, first_update_id, .. } = desync {
            items.push(Ok(Event::Gap(StreamGap {
                venue: Venue::Binance,
                symbol: self.symbol.clone(),
                channel: Channel::Book,
                expected: last_update_id + 1,
                received: first_update_id,
                across_reconnect: false,
            })));
        }
        if self.resync_cause.is_none() || matches!(desync, Desync::OutOfSequence { .. }) {
            self.resync_cause = Some(ResyncCause::Desync(desync));
        }
    }

    fn on_snapshot(&mut self, result: Result<BookSnapshot>, items: &mut Vec<Result<Event>>) {
        let snapshot = match result {
            Ok(snapshot) => snapshot,
            Err(error) => {
                let wait = match &error {
                    Error::RateLimited { retry_after: Some(after), .. } => Some(*after),
                    _ => None,
                };
                items.push(Err(error));
                self.schedule_retry(wait);
                return;
            }
        };
        match self.sync.apply_snapshot(snapshot) {
            Ok(()) => {
                self.retry_backoff.reset();
                self.synced_once = true;
                if let Some(cause) = self.resync_cause.take() {
                    items.push(Ok(Event::Resynced {
                        venue: Venue::Binance,
                        symbol: self.symbol.clone(),
                        cause,
                    }));
                }
                self.push_book(items);
            }
            Err(desync @ Desync::NoBridge { .. }) => {
                debug!(%desync, "snapshot too old; asking again");
                self.schedule_retry(None);
            }
            // The buffered deltas had a hole after the snapshot.
            Err(desync) => self.desynced(desync, items),
        }
    }

    fn push_book(&self, items: &mut Vec<Result<Event>>) {
        if let Some(book) = self.sync.book() {
            items.push(Ok(Event::Book(book.top(self.options.depth))));
        }
    }

    /// Ask for a snapshot if the book needs one, a delta is waiting for it,
    /// and no request is in flight or waiting to be retried.
    fn fetch_if_needed(&mut self) {
        if !self.sync.awaiting_snapshot()
            || self.sync.buffered() == 0
            || self.fetch.is_some()
            || self.retry_at.is_some()
        {
            return;
        }
        let client = self.client.clone();
        let symbol = self.symbol.native().to_string();
        let limit = self.options.snapshot_limit;
        self.fetch = Some(tokio::spawn(async move { client.snapshot(&symbol, limit).await }));
    }

    fn schedule_retry(&mut self, wait: Option<Duration>) {
        let wait = wait.unwrap_or_else(|| self.retry_backoff.next_delay());
        self.retry_at = Some(Instant::now() + wait);
    }

    /// Throw the book away and start again from the next delta.
    fn restart(&mut self) {
        self.sync.reset();
        if let Some(fetch) = self.fetch.take() {
            fetch.abort();
        }
        self.retry_at = None;
    }
}
