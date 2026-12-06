//! The task behind [`Client::order_book`](crate::Client::order_book).
//!
//! 1. Subscribe to `books`; OKX answers with a snapshot, then updates.
//! 2. Apply each update whose `prevSeqId` is the last `seqId`.
//! 3. Otherwise report the gap, subscribe again for a fresh snapshot, and say
//!    so once it is in. If no snapshot comes in time, reconnect.
//! 4. A snapshot OKX sends on its own replaces the book, and is reported.

use crate::client::{BOOK_LEVELS, BookOptions, request};
use crate::rule::OkxRule;
use crate::wire::{BookData, NOTICE_RECONNECT, Push, parse};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};
use tracing::{debug, warn};
use venuewire_core::ws::{DisconnectReason, WsConnection, WsEvent};
use venuewire_core::{
    BookSync, Channel, Desync, Error, Event, Result, ResyncCause, StreamGap, Symbol, Venue,
};

type Tx = mpsc::Sender<Result<Event>>;

/// How long to wait for the snapshot after subscribing before reconnecting.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(10);

struct BookTask {
    symbol: Symbol,
    options: BookOptions,
    sync: BookSync<OkxRule>,
    /// Set while waiting for the snapshot of our own (re)subscription.
    snapshot_due: Option<Instant>,
    resync_cause: Option<ResyncCause>,
    synced_once: bool,
}

/// Keeps the book until the receiver is dropped.
pub(crate) async fn run(mut ws: WsConnection, symbol: Symbol, options: BookOptions, tx: Tx) {
    let mut task = BookTask {
        // Updates are never buffered: OKX's snapshot comes first.
        sync: BookSync::new(OkxRule, Venue::Okx, symbol.clone(), 0),
        symbol,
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
                warn!(symbol = %task.symbol, "no snapshot after subscribing; reconnecting");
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
                    items.push(Ok(Event::Reconnected { venue: Venue::Okx, connection }));
                    if self.synced_once && self.resync_cause.is_none() {
                        self.resync_cause = Some(ResyncCause::Reconnect);
                    }
                }
                self.sync.reset();
                self.snapshot_due = Some(Instant::now() + SNAPSHOT_TIMEOUT);
            }
            WsEvent::Disconnected { reason: DisconnectReason::Stale, .. } => {
                items.push(Ok(Event::Stale { venue: Venue::Okx }));
            }
            WsEvent::ConnectFailed { error, .. } => items.push(Err(Error::Connect {
                url: format!("OKX books {}", self.symbol.native()),
                message: error,
            })),
            WsEvent::Text(text) => match parse(&text) {
                Ok(Push::Book { snapshot, inst_id, book }) if inst_id == self.symbol.native() => {
                    let result = if snapshot {
                        self.on_snapshot(&book, items)
                    } else {
                        self.on_update(&book, ws, items)
                    };
                    if let Err(e) = result {
                        items.push(Err(e));
                    }
                }
                Ok(Push::Refused { code, message }) => items.push(Err(Error::Protocol(format!(
                    "OKX refused a request: {message} (code {code})"
                )))),
                Ok(Push::Notice { code, message }) => {
                    if code == NOTICE_RECONNECT {
                        debug!(%message, "OKX announced a disconnect; reconnecting now");
                        let _ = ws.reconnect();
                    } else {
                        debug!(%code, %message, "OKX notice");
                    }
                }
                Ok(_) => {}
                Err(e) => items.push(Err(e)),
            },
            _ => {}
        }
    }

    fn on_snapshot(&mut self, book: &BookData, items: &mut Vec<Result<Event>>) -> Result<()> {
        let snapshot = book.to_snapshot()?;
        // A snapshot we did not ask for, on a book that was live.
        let unasked = self.snapshot_due.is_none() && !self.sync.awaiting_snapshot();
        self.sync.reset();
        self.sync
            .apply_snapshot(snapshot)
            .expect("a snapshot without buffered updates always applies");
        self.snapshot_due = None;
        self.synced_once = true;

        let cause = self.resync_cause.take().or(unasked.then_some(ResyncCause::VenueSnapshot));
        if let Some(cause) = cause {
            items.push(Ok(Event::Resynced {
                venue: Venue::Okx,
                symbol: self.symbol.clone(),
                cause,
            }));
        }
        self.push_book(items);
        Ok(())
    }

    fn on_update(
        &mut self,
        book: &BookData,
        ws: &WsConnection,
        items: &mut Vec<Result<Event>>,
    ) -> Result<()> {
        if self.sync.awaiting_snapshot() {
            // From before our snapshot; the snapshot will hold it.
            return Ok(());
        }
        let delta = book.to_delta()?;
        // OKX sends an empty update after about a minute without changes.
        let changes = !delta.bids.is_empty() || !delta.asks.is_empty();
        match self.sync.push_delta(delta) {
            Ok(true) => {
                if let Some(book) = self.sync.book_mut() {
                    book.truncate(BOOK_LEVELS);
                }
                if changes {
                    self.push_book(items);
                }
            }
            Ok(false) => {}
            Err(desync) => {
                warn!(symbol = %self.symbol, %desync, "order book out of sync; subscribing again");
                if let Desync::OutOfSequence { last_update_id, prev_update_id: Some(prev), .. } =
                    desync
                    && prev > last_update_id
                {
                    // Updates with sequence ids up to `prev` never came.
                    items.push(Ok(Event::Gap(StreamGap {
                        venue: Venue::Okx,
                        symbol: self.symbol.clone(),
                        channel: Channel::Book,
                        expected: last_update_id + 1,
                        received: prev + 1,
                        across_reconnect: false,
                    })));
                }
                self.resync_cause = Some(ResyncCause::Desync(desync));
                let ids = [self.symbol.native()];
                ws.send(request("unsubscribe", "books", &ids))?;
                ws.send(request("subscribe", "books", &ids))?;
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
