//! Keeps an [`OrderBook`] in step with a venue: one snapshot, then every delta
//! after it in order, and a clear error the moment that order breaks.
//!
//! Venues differ in how a delta proves that it follows the one before it.
//! Binance gives each delta a range of update ids, OKX gives each delta the id
//! of the one before it, and some venues add a checksum. A venue crate writes
//! those rules as a [`SyncRule`], and [`BookSync`] does the rest:
//!
//! 1. Deltas that come before the snapshot are buffered.
//! 2. Buffered deltas that the snapshot already holds are dropped. The first one
//!    left must [`bridge`](SyncRule::bridges) the snapshot. If it does not, the
//!    snapshot is older than the stream: [`Desync::NoBridge`] asks for a newer
//!    one, and the buffer is kept for it.
//! 3. The snapshot replaces the book and the buffered deltas are applied in order.
//! 4. Each new delta must [`follow`](SyncRule::follows) the last one, and the
//!    book must pass the rule's [`verify`](SyncRule::verify).
//!
//! On any other break, `BookSync` returns a [`Desync`], clears the book and waits
//! for a new snapshot. It never shows a book it knows to be wrong.

use crate::book::OrderBook;
use crate::types::{Level, Symbol, Venue};
use std::collections::VecDeque;
use std::fmt;

/// A full order book from the venue, such as from a REST call or the first
/// message of a WebSocket subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookSnapshot {
    /// The venue's id of the snapshot, in the same numbering as the deltas.
    pub update_id: u64,
    /// The bids, in any order.
    pub bids: Vec<Level>,
    /// The asks, in any order.
    pub asks: Vec<Level>,
    /// The venue's time of the snapshot, in milliseconds since the Unix epoch,
    /// or 0 when the venue does not give one.
    pub exchange_ts_ms: i64,
}

/// A change to an order book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookDelta {
    /// The first update id the delta covers. Equal to `final_update_id` on venues
    /// whose deltas carry one id.
    pub first_update_id: u64,
    /// The last update id the delta covers.
    pub final_update_id: u64,
    /// The id of the delta before this one, on venues that send it.
    pub prev_update_id: Option<u64>,
    /// Bid levels to set. A zero quantity removes the price.
    pub bids: Vec<Level>,
    /// Ask levels to set. A zero quantity removes the price.
    pub asks: Vec<Level>,
    /// The venue's time of the delta, in milliseconds since the Unix epoch.
    pub exchange_ts_ms: i64,
    /// A checksum of the book after this delta, on venues that send one.
    pub checksum: Option<i64>,
}

/// How a venue's deltas line up with its snapshots and with each other.
pub trait SyncRule: Send {
    /// Whether the book, at `book_update_id`, already holds everything in
    /// `delta`, so that the delta is dropped. By default: when the delta ends at
    /// or before the book's id.
    fn is_stale(&self, book_update_id: u64, delta: &BookDelta) -> bool {
        delta.final_update_id <= book_update_id
    }

    /// Whether `delta` is the right first delta to apply on top of the
    /// snapshot with id `snapshot_id`.
    fn bridges(&self, snapshot_id: u64, delta: &BookDelta) -> bool;

    /// Whether `delta` comes right after the last applied delta, which ended at
    /// `last_update_id`.
    fn follows(&self, last_update_id: u64, delta: &BookDelta) -> bool;

    /// Check the book after `delta` was applied, such as against the delta's
    /// checksum. By default every book passes.
    fn verify(&self, book: &OrderBook, delta: &BookDelta) -> Result<(), String> {
        let _ = (book, delta);
        Ok(())
    }
}

/// Why a book had to be thrown away and needs a new snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Desync {
    /// A delta did not follow the one before it: updates were missed.
    OutOfSequence {
        /// Where the book was.
        last_update_id: u64,
        /// The first id of the delta that came.
        first_update_id: u64,
        /// The previous id the delta named, if the venue sends one.
        prev_update_id: Option<u64>,
    },
    /// The snapshot is older than the deltas: the first delta after it does not
    /// line up with it. Get a newer snapshot; the deltas are kept for it.
    NoBridge {
        /// The id of the snapshot.
        snapshot_id: u64,
        /// The first id of the first delta after it.
        first_update_id: u64,
    },
    /// More deltas came while waiting for a snapshot than the buffer holds.
    BufferFull {
        /// The size of the buffer.
        limit: usize,
    },
    /// The book failed the venue's check, such as a checksum.
    Verify(String),
}

impl fmt::Display for Desync {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Desync::OutOfSequence { last_update_id, first_update_id, prev_update_id } => {
                write!(f, "delta starting at {first_update_id} ")?;
                if let Some(prev) = prev_update_id {
                    write!(f, "(after {prev}) ")?;
                }
                write!(f, "does not follow update {last_update_id}")
            }
            Desync::NoBridge { snapshot_id, first_update_id } => write!(
                f,
                "no delta lines up with snapshot {snapshot_id}: the first starts at {first_update_id}"
            ),
            Desync::BufferFull { limit } => {
                write!(f, "more than {limit} deltas came while waiting for a snapshot")
            }
            Desync::Verify(message) => write!(f, "book check failed: {message}"),
        }
    }
}

impl std::error::Error for Desync {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// No usable book: deltas are buffered until a snapshot comes.
    AwaitingSnapshot,
    /// A snapshot was applied and no delta yet.
    Snapshot,
    /// At least one delta was applied after the snapshot.
    Live,
}

/// An order book kept in sync by a venue's [`SyncRule`].
#[derive(Debug)]
pub struct BookSync<R> {
    rule: R,
    book: OrderBook,
    state: State,
    buffer: VecDeque<BookDelta>,
    max_buffer: usize,
}

impl<R: SyncRule> BookSync<R> {
    /// A book that waits for its first snapshot and buffers up to `max_buffer`
    /// deltas meanwhile.
    pub fn new(rule: R, venue: Venue, symbol: Symbol, max_buffer: usize) -> Self {
        Self {
            rule,
            book: OrderBook::new(venue, symbol),
            state: State::AwaitingSnapshot,
            buffer: VecDeque::new(),
            max_buffer,
        }
    }

    /// The book, once it is in sync. `None` while waiting for a snapshot.
    pub fn book(&self) -> Option<&OrderBook> {
        (self.state != State::AwaitingSnapshot).then_some(&self.book)
    }

    /// Mutable access to the book, such as to [`truncate`](OrderBook::truncate)
    /// it. `None` while waiting for a snapshot.
    pub fn book_mut(&mut self) -> Option<&mut OrderBook> {
        (self.state != State::AwaitingSnapshot).then_some(&mut self.book)
    }

    /// Whether a snapshot is needed before the book can be used.
    pub fn awaiting_snapshot(&self) -> bool {
        self.state == State::AwaitingSnapshot
    }

    /// The number of deltas buffered while waiting for a snapshot.
    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    /// The venue's rule.
    pub fn rule(&self) -> &R {
        &self.rule
    }

    /// Throw the book and the buffered deltas away and wait for a new snapshot.
    pub fn reset(&mut self) {
        self.book.clear();
        self.buffer.clear();
        self.state = State::AwaitingSnapshot;
    }

    /// Take a delta. Returns whether the book changed. While waiting for a
    /// snapshot, the delta is buffered and the answer is `false`.
    ///
    /// On a [`Desync`] the book is reset: get a new snapshot.
    pub fn push_delta(&mut self, delta: BookDelta) -> Result<bool, Desync> {
        if self.state == State::AwaitingSnapshot {
            if self.buffer.len() >= self.max_buffer {
                self.reset();
                return Err(Desync::BufferFull { limit: self.max_buffer });
            }
            self.buffer.push_back(delta);
            return Ok(false);
        }
        let current = self.book.update_id();
        if self.state == State::Snapshot
            && !self.rule.is_stale(current, &delta)
            && !self.rule.bridges(current, &delta)
        {
            // The snapshot is older than the stream. Keep the delta for the next one.
            let first_update_id = delta.first_update_id;
            self.reset();
            self.buffer.push_back(delta);
            return Err(Desync::NoBridge { snapshot_id: current, first_update_id });
        }
        self.apply(delta).inspect_err(|_| self.reset())
    }

    /// Take a snapshot: replace the book with it and apply the buffered deltas
    /// that come after it. Returns `Ok` once the book is in sync.
    ///
    /// On [`Desync::NoBridge`] the snapshot is too old: nothing changes and the
    /// buffer is kept, so fetch a newer snapshot. On any other [`Desync`] the
    /// book is reset: get a new snapshot.
    pub fn apply_snapshot(&mut self, snapshot: BookSnapshot) -> Result<(), Desync> {
        while self.buffer.front().is_some_and(|d| self.rule.is_stale(snapshot.update_id, d)) {
            self.buffer.pop_front();
        }
        if let Some(first) = self.buffer.front()
            && !self.rule.bridges(snapshot.update_id, first)
        {
            return Err(Desync::NoBridge {
                snapshot_id: snapshot.update_id,
                first_update_id: first.first_update_id,
            });
        }
        self.book.replace(
            &snapshot.bids,
            &snapshot.asks,
            snapshot.update_id,
            snapshot.exchange_ts_ms,
        );
        self.state = State::Snapshot;
        while let Some(delta) = self.buffer.pop_front() {
            if let Err(desync) = self.apply(delta) {
                self.reset();
                return Err(desync);
            }
        }
        Ok(())
    }

    fn apply(&mut self, delta: BookDelta) -> Result<bool, Desync> {
        let current = self.book.update_id();
        if self.rule.is_stale(current, &delta) {
            return Ok(false);
        }
        match self.state {
            State::Snapshot if !self.rule.bridges(current, &delta) => {
                return Err(Desync::NoBridge {
                    snapshot_id: current,
                    first_update_id: delta.first_update_id,
                });
            }
            State::Live if !self.rule.follows(current, &delta) => {
                return Err(Desync::OutOfSequence {
                    last_update_id: current,
                    first_update_id: delta.first_update_id,
                    prev_update_id: delta.prev_update_id,
                });
            }
            _ => {}
        }
        self.book.apply(&delta.bids, &delta.asks, delta.final_update_id, delta.exchange_ts_ms);
        self.state = State::Live;
        self.rule.verify(&self.book, &delta).map_err(Desync::Verify)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    /// Binance Spot's documented rule: the first delta after a snapshot with id
    /// `s` covers `s + 1`, and each delta starts right after the last one.
    /// (This test rule is strict about the start; Binance's own crate also
    /// accepts overlaps.)
    struct RangeRule;

    impl SyncRule for RangeRule {
        fn bridges(&self, snapshot_id: u64, delta: &BookDelta) -> bool {
            delta.first_update_id <= snapshot_id + 1 && snapshot_id < delta.final_update_id
        }

        fn follows(&self, last_update_id: u64, delta: &BookDelta) -> bool {
            delta.first_update_id == last_update_id + 1
        }
    }

    /// An OKX-like rule: each delta names the one before it, and the best bid
    /// quantity must match the delta's "checksum".
    struct PrevIdRule;

    impl SyncRule for PrevIdRule {
        fn bridges(&self, snapshot_id: u64, delta: &BookDelta) -> bool {
            delta.prev_update_id == Some(snapshot_id)
        }

        fn follows(&self, last_update_id: u64, delta: &BookDelta) -> bool {
            delta.prev_update_id == Some(last_update_id)
        }

        fn verify(&self, book: &OrderBook, delta: &BookDelta) -> Result<(), String> {
            let Some(expected) = delta.checksum else { return Ok(()) };
            let got = book.best_bid().map(|l| l.qty).unwrap_or_default();
            if got == Decimal::from(expected) {
                Ok(())
            } else {
                Err(format!("expected {expected}, got {got}"))
            }
        }
    }

    fn symbol() -> Symbol {
        Symbol::new("BTCUSDT", "BTC", "USDT")
    }

    fn snapshot(id: u64) -> BookSnapshot {
        BookSnapshot {
            update_id: id,
            bids: vec![Level::new(dec!(100), dec!(1))],
            asks: vec![Level::new(dec!(101), dec!(1))],
            exchange_ts_ms: 0,
        }
    }

    /// A delta covering `first..=last` that sets the best bid quantity to `last`.
    fn delta(first: u64, last: u64) -> BookDelta {
        BookDelta {
            first_update_id: first,
            final_update_id: last,
            prev_update_id: None,
            bids: vec![Level::new(dec!(100), Decimal::from(last))],
            asks: vec![],
            exchange_ts_ms: i64::try_from(last).unwrap(),
            checksum: None,
        }
    }

    fn linked(prev: u64, id: u64) -> BookDelta {
        BookDelta { prev_update_id: Some(prev), ..delta(id, id) }
    }

    fn best_bid_qty<R: SyncRule>(sync: &BookSync<R>) -> Option<Decimal> {
        sync.book()?.best_bid().map(|l| l.qty)
    }

    #[test]
    fn no_book_before_the_first_snapshot() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        assert!(sync.awaiting_snapshot());
        assert_eq!(sync.push_delta(delta(1, 3)), Ok(false));
        assert!(sync.book().is_none());
        assert_eq!(sync.buffered(), 1);
    }

    #[test]
    fn buffered_deltas_are_dropped_bridged_and_applied_in_order() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        for (first, last) in [(90, 95), (96, 100), (101, 104), (105, 105)] {
            sync.push_delta(delta(first, last)).unwrap();
        }
        // The snapshot at 102 already holds 90..=100; 101..=104 bridges it.
        sync.apply_snapshot(snapshot(102)).unwrap();
        let book = sync.book().unwrap();
        assert_eq!(book.update_id(), 105);
        assert_eq!(best_bid_qty(&sync), Some(dec!(105)));
        assert_eq!(sync.buffered(), 0);

        assert_eq!(sync.push_delta(delta(106, 110)), Ok(true));
        assert_eq!(best_bid_qty(&sync), Some(dec!(110)));
    }

    #[test]
    fn a_snapshot_without_buffered_deltas_is_usable_at_once() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        sync.apply_snapshot(snapshot(50)).unwrap();
        assert_eq!(sync.book().unwrap().update_id(), 50);
        // The first live delta must still bridge the snapshot.
        assert_eq!(sync.push_delta(delta(48, 52)), Ok(true));
        assert_eq!(sync.push_delta(delta(53, 53)), Ok(true));
    }

    #[test]
    fn stale_deltas_after_the_snapshot_are_ignored() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        sync.apply_snapshot(snapshot(50)).unwrap();
        assert_eq!(sync.push_delta(delta(40, 50)), Ok(false));
        assert_eq!(sync.push_delta(delta(51, 55)), Ok(true));
        assert_eq!(sync.push_delta(delta(51, 55)), Ok(false));
        assert_eq!(best_bid_qty(&sync), Some(dec!(55)));
    }

    #[test]
    fn a_gap_resets_the_book() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        sync.apply_snapshot(snapshot(50)).unwrap();
        sync.push_delta(delta(51, 55)).unwrap();
        assert_eq!(
            sync.push_delta(delta(60, 62)),
            Err(Desync::OutOfSequence {
                last_update_id: 55,
                first_update_id: 60,
                prev_update_id: None
            })
        );
        assert!(sync.awaiting_snapshot());
        assert!(sync.book().is_none());

        // Deltas are buffered again until the next snapshot.
        sync.push_delta(delta(63, 70)).unwrap();
        sync.apply_snapshot(snapshot(65)).unwrap();
        assert_eq!(sync.book().unwrap().update_id(), 70);
    }

    #[test]
    fn a_snapshot_older_than_the_deltas_is_refused_and_the_deltas_are_kept() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        sync.push_delta(delta(200, 210)).unwrap();
        sync.push_delta(delta(211, 215)).unwrap();
        assert_eq!(
            sync.apply_snapshot(snapshot(100)),
            Err(Desync::NoBridge { snapshot_id: 100, first_update_id: 200 })
        );
        assert!(sync.awaiting_snapshot());
        assert_eq!(sync.buffered(), 2);

        // A newer snapshot uses the kept deltas.
        sync.apply_snapshot(snapshot(205)).unwrap();
        assert_eq!(sync.book().unwrap().update_id(), 215);
    }

    #[test]
    fn a_first_live_delta_after_an_old_snapshot_is_kept_for_the_next_one() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 10);
        sync.apply_snapshot(snapshot(100)).unwrap();
        assert_eq!(
            sync.push_delta(delta(150, 160)),
            Err(Desync::NoBridge { snapshot_id: 100, first_update_id: 150 })
        );
        assert!(sync.awaiting_snapshot());
        assert_eq!(sync.buffered(), 1);
        sync.apply_snapshot(snapshot(155)).unwrap();
        assert_eq!(sync.book().unwrap().update_id(), 160);
    }

    #[test]
    fn too_many_buffered_deltas_reset_the_buffer() {
        let mut sync = BookSync::new(RangeRule, Venue::Binance, symbol(), 2);
        sync.push_delta(delta(1, 1)).unwrap();
        sync.push_delta(delta(2, 2)).unwrap();
        assert_eq!(sync.push_delta(delta(3, 3)), Err(Desync::BufferFull { limit: 2 }));
        assert_eq!(sync.buffered(), 0);
    }

    #[test]
    fn linked_deltas_follow_by_previous_id() {
        let mut sync = BookSync::new(PrevIdRule, Venue::Okx, symbol(), 10);
        sync.apply_snapshot(snapshot(7)).unwrap();
        assert_eq!(sync.push_delta(linked(7, 9)), Ok(true));
        assert_eq!(sync.push_delta(linked(9, 12)), Ok(true));
        assert_eq!(
            sync.push_delta(linked(13, 14)),
            Err(Desync::OutOfSequence {
                last_update_id: 12,
                first_update_id: 14,
                prev_update_id: Some(13)
            })
        );
    }

    #[test]
    fn a_failed_check_resets_the_book() {
        let mut sync = BookSync::new(PrevIdRule, Venue::Okx, symbol(), 10);
        sync.apply_snapshot(snapshot(7)).unwrap();
        let good = BookDelta { checksum: Some(8), ..linked(7, 8) };
        assert_eq!(sync.push_delta(good), Ok(true));
        let bad = BookDelta { checksum: Some(1), ..linked(8, 9) };
        assert_eq!(sync.push_delta(bad), Err(Desync::Verify("expected 1, got 9".into())));
        assert!(sync.awaiting_snapshot());
    }

    #[test]
    fn desync_messages_are_readable() {
        let gap = Desync::OutOfSequence {
            last_update_id: 12,
            first_update_id: 14,
            prev_update_id: Some(13),
        };
        assert_eq!(gap.to_string(), "delta starting at 14 (after 13) does not follow update 12");
        let full = Desync::BufferFull { limit: 2 };
        assert_eq!(full.to_string(), "more than 2 deltas came while waiting for a snapshot");
    }
}
