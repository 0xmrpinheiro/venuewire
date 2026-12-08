//! The task behind [`Client::order_book`](crate::Client::order_book).
//!
//! 1. Subscribe; Bybit answers with a snapshot, then deltas.
//! 2. Apply each delta whose update id is one more than the last.
//! 3. On a jump, report the gap, subscribe again for a fresh snapshot, and say
//!    so once it is in. If no snapshot comes in time, reconnect.
//! 4. A snapshot Bybit sends on its own replaces the book, and is reported.

use crate::client::{BookOptions, request};
use crate::rule::BybitRule;
use crate::wire::{BookData, Push, parse};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};
use tracing::warn;
use venuewire_core::ws::{DisconnectReason, WsConnection, WsEvent};
use venuewire_core::{
    BookSync, Channel, Desync, Error, Event, Result, ResyncCause, StreamGap, Symbol, Venue,
};

type Tx = mpsc::Sender<Result<Event>>;

/// How long to wait for the snapshot after subscribing before reconnecting.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(10);

struct BookTask {
    symbol: Symbol,
    topic: String,
    options: BookOptions,
    sync: BookSync<BybitRule>,
    /// Set while waiting for the snapshot of our own (re)subscription.
    snapshot_due: Option<Instant>,
    resync_cause: Option<ResyncCause>,
    synced_once: bool,
}

/// Keeps the book until the receiver is dropped.
pub(crate) async fn run(
    mut ws: WsConnection,
    symbol: Symbol,
    topic: String,
    options: BookOptions,
    tx: Tx,
) {
    let mut task = BookTask {
        // Deltas are never buffered: Bybit's snapshot comes first.
        sync: BookSync::new(BybitRule, Venue::Bybit, symbol.clone(), 0),
        symbol,
        topic,
        options,
        snapshot_due: None,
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
            () = async { sleep_until(task.snapshot_due.expect("checked")).await }, if task.snapshot_due.is_some() => {
                warn!(topic = %task.topic, "no snapshot after subscribing; reconnecting");
                task.snapshot_due = None;
                let _ = ws.reconnect();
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
                    items.push(Ok(Event::Reconnected { venue: Venue::Bybit, connection }));
                    if self.synced_once && self.resync_cause.is_none() {
                        self.resync_cause = Some(ResyncCause::Reconnect);
                    }
                }
                self.sync.reset();
                self.snapshot_due = Some(Instant::now() + SNAPSHOT_TIMEOUT);
            }
            WsEvent::Disconnected { reason: DisconnectReason::Stale, .. } => {
                items.push(Ok(Event::Stale { venue: Venue::Bybit }));
            }
            WsEvent::ConnectFailed { error, .. } => items
                .push(Err(Error::Connect { url: format!("Bybit {}", self.topic), message: error })),
            WsEvent::Text(text) => match parse(&text) {
                Ok(Push::Book { snapshot, book, ts }) if book.symbol == self.symbol.native() => {
                    let result = if snapshot {
                        self.on_snapshot(&book, ts, items)
                    } else {
                        self.on_delta(&book, ts, ws, items)
                    };
                    if let Err(e) = result {
                        items.push(Err(e));
                    }
                }
                Ok(Push::Refused { op, message }) => {
                    items.push(Err(Error::Protocol(format!("Bybit refused {op}: {message}"))));
                }
                Ok(_) => {}
                Err(e) => items.push(Err(e)),
            },
            _ => {}
        }
    }

    fn on_snapshot(
        &mut self,
        book: &BookData,
        ts: i64,
        items: &mut Vec<Result<Event>>,
    ) -> Result<()> {
        let snapshot = book.to_snapshot(ts)?;
        // A snapshot we did not ask for, on a book that was live: Bybit restarted
        // or re-sent it. Depth 1 sends nothing but snapshots, so it does not count.
        let unasked = self.snapshot_due.is_none()
            && !self.sync.awaiting_snapshot()
            && self.options.subscription_depth > 1;
        self.sync.reset();
        self.sync
            .apply_snapshot(snapshot)
            .expect("a snapshot without buffered deltas always applies");
        self.snapshot_due = None;
        self.synced_once = true;

        let cause = self.resync_cause.take().or(unasked.then_some(ResyncCause::VenueSnapshot));
        if let Some(cause) = cause {
            items.push(Ok(Event::Resynced {
                venue: Venue::Bybit,
                symbol: self.symbol.clone(),
                cause,
            }));
        }
        self.push_book(items);
        Ok(())
    }

    fn on_delta(
        &mut self,
        book: &BookData,
        ts: i64,
        ws: &WsConnection,
        items: &mut Vec<Result<Event>>,
    ) -> Result<()> {
        if self.sync.awaiting_snapshot() {
            // From before our snapshot; the snapshot will hold it.
            return Ok(());
        }
        let delta = book.to_delta(ts)?;
        match self.sync.push_delta(delta) {
            Ok(true) => {
                if let Some(book) = self.sync.book_mut() {
                    book.truncate(self.options.subscription_depth as usize);
                }
                self.push_book(items);
            }
            Ok(false) => {}
            Err(desync) => {
                warn!(topic = %self.topic, %desync, "order book out of sync; subscribing again");
                if let Desync::OutOfSequence { last_update_id, first_update_id, .. } = desync {
                    items.push(Ok(Event::Gap(StreamGap {
                        venue: Venue::Bybit,
                        symbol: self.symbol.clone(),
                        channel: Channel::Book,
                        expected: last_update_id + 1,
                        received: first_update_id,
                        across_reconnect: false,
                    })));
                }
                self.resync_cause = Some(ResyncCause::Desync(desync));
                let topics = std::slice::from_ref(&self.topic);
                ws.send(request("unsubscribe", topics))?;
                ws.send(request("subscribe", topics))?;
                self.snapshot_due = Some(Instant::now() + SNAPSHOT_TIMEOUT);
            }
        }
        Ok(())
    }

    fn push_book(&self, items: &mut Vec<Result<Event>>) {
        if let Some(book) = self.sync.book() {
            items.push(Ok(Event::Book(book.top(self.options.depth))));
        }
    }
}
