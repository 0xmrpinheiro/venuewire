//! A local order book, kept from a snapshot and the deltas that follow it.

use crate::types::{Level, Symbol, Venue};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

/// A full local order book for one symbol.
///
/// It only stores what it is given. [`BookSync`](crate::BookSync) decides
/// which snapshots and deltas are applied, and in which order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBook {
    venue: Venue,
    symbol: Symbol,
    /// price -> quantity. The best bid is the last entry.
    bids: BTreeMap<Decimal, Decimal>,
    /// price -> quantity. The best ask is the first entry.
    asks: BTreeMap<Decimal, Decimal>,
    update_id: u64,
    exchange_ts_ms: i64,
}

impl OrderBook {
    /// An empty book.
    pub fn new(venue: Venue, symbol: Symbol) -> Self {
        Self {
            venue,
            symbol,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            update_id: 0,
            exchange_ts_ms: 0,
        }
    }

    /// The venue of the book.
    pub fn venue(&self) -> Venue {
        self.venue
    }

    /// The symbol of the book.
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The id of the last snapshot or delta applied, in the venue's numbering.
    pub fn update_id(&self) -> u64 {
        self.update_id
    }

    /// The venue's time of the last snapshot or delta applied, in milliseconds
    /// since the Unix epoch.
    pub fn exchange_ts_ms(&self) -> i64 {
        self.exchange_ts_ms
    }

    /// Replace the whole book with a snapshot. Levels with a zero quantity are
    /// left out.
    pub fn replace(&mut self, bids: &[Level], asks: &[Level], update_id: u64, exchange_ts_ms: i64) {
        self.bids.clear();
        self.asks.clear();
        self.apply(bids, asks, update_id, exchange_ts_ms);
    }

    /// Apply a delta: each level sets the total quantity at its price, and a
    /// zero quantity removes the price.
    pub fn apply(&mut self, bids: &[Level], asks: &[Level], update_id: u64, exchange_ts_ms: i64) {
        set_levels(&mut self.bids, bids);
        set_levels(&mut self.asks, asks);
        self.update_id = update_id;
        self.exchange_ts_ms = exchange_ts_ms;
    }

    /// Remove every level and set the update id back to zero.
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.update_id = 0;
        self.exchange_ts_ms = 0;
    }

    /// Keep only the best `depth` levels on each side. Venues that send a
    /// limited depth, such as the top 400 levels, expect the book to be cut to
    /// it.
    pub fn truncate(&mut self, depth: usize) {
        while self.bids.len() > depth {
            self.bids.pop_first();
        }
        while self.asks.len() > depth {
            self.asks.pop_last();
        }
    }

    /// The highest bid.
    pub fn best_bid(&self) -> Option<Level> {
        self.bids.last_key_value().map(level)
    }

    /// The lowest ask.
    pub fn best_ask(&self) -> Option<Level> {
        self.asks.first_key_value().map(level)
    }

    /// The best ask minus the best bid.
    pub fn spread(&self) -> Option<Decimal> {
        Some(self.best_ask()?.price - self.best_bid()?.price)
    }

    /// Halfway between the best bid and the best ask.
    pub fn mid(&self) -> Option<Decimal> {
        Some((self.best_ask()?.price + self.best_bid()?.price) / Decimal::TWO)
    }

    /// Whether the best bid is at or above the best ask. A crossed book is a
    /// sign that it is out of sync with the venue.
    pub fn is_crossed(&self) -> bool {
        matches!((self.best_bid(), self.best_ask()), (Some(bid), Some(ask)) if bid.price >= ask.price)
    }

    /// The bids, best (highest) first.
    pub fn bids(&self) -> impl Iterator<Item = Level> + '_ {
        self.bids.iter().rev().map(level)
    }

    /// The asks, best (lowest) first.
    pub fn asks(&self) -> impl Iterator<Item = Level> + '_ {
        self.asks.iter().map(level)
    }

    /// The number of bid and ask levels.
    pub fn depth(&self) -> (usize, usize) {
        (self.bids.len(), self.asks.len())
    }

    /// Whether both sides are empty.
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    /// The best `depth` levels of each side, as a value you can keep.
    pub fn top(&self, depth: usize) -> BookTop {
        BookTop {
            venue: self.venue,
            symbol: self.symbol.clone(),
            update_id: self.update_id,
            exchange_ts_ms: self.exchange_ts_ms,
            bids: self.bids().take(depth).collect(),
            asks: self.asks().take(depth).collect(),
        }
    }
}

fn level((price, qty): (&Decimal, &Decimal)) -> Level {
    Level { price: *price, qty: *qty }
}

fn set_levels(side: &mut BTreeMap<Decimal, Decimal>, levels: &[Level]) {
    for level in levels {
        if level.qty.is_zero() {
            side.remove(&level.price);
        } else {
            side.insert(level.price, level.qty);
        }
    }
}

/// The best levels of an order book at one moment.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookTop {
    /// The venue of the book.
    pub venue: Venue,
    /// The symbol of the book.
    pub symbol: Symbol,
    /// The id of the last snapshot or delta applied.
    pub update_id: u64,
    /// The venue's time of the last update, in milliseconds since the Unix epoch.
    pub exchange_ts_ms: i64,
    /// Bids, best (highest) first.
    pub bids: Vec<Level>,
    /// Asks, best (lowest) first.
    pub asks: Vec<Level>,
}

impl BookTop {
    /// The highest bid.
    pub fn best_bid(&self) -> Option<Level> {
        self.bids.first().copied()
    }

    /// The lowest ask.
    pub fn best_ask(&self) -> Option<Level> {
        self.asks.first().copied()
    }

    /// The best ask minus the best bid.
    pub fn spread(&self) -> Option<Decimal> {
        Some(self.best_ask()?.price - self.best_bid()?.price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn lv(price: Decimal, qty: Decimal) -> Level {
        Level::new(price, qty)
    }

    fn book() -> OrderBook {
        let mut book = OrderBook::new(Venue::Binance, Symbol::new("BTCUSDT", "BTC", "USDT"));
        book.replace(
            &[lv(dec!(99), dec!(1)), lv(dec!(100), dec!(2)), lv(dec!(98), dec!(3))],
            &[lv(dec!(101), dec!(1)), lv(dec!(103), dec!(2)), lv(dec!(102), dec!(0))],
            10,
            1_000,
        );
        book
    }

    #[test]
    fn a_snapshot_sorts_the_sides_and_leaves_out_empty_levels() {
        let book = book();
        let bids: Vec<_> = book.bids().map(|l| l.price).collect();
        let asks: Vec<_> = book.asks().map(|l| l.price).collect();
        assert_eq!(bids, [dec!(100), dec!(99), dec!(98)]);
        assert_eq!(asks, [dec!(101), dec!(103)]);
        assert_eq!(book.best_bid(), Some(lv(dec!(100), dec!(2))));
        assert_eq!(book.best_ask(), Some(lv(dec!(101), dec!(1))));
        assert_eq!(book.spread(), Some(dec!(1)));
        assert_eq!(book.mid(), Some(dec!(100.5)));
        assert_eq!((book.update_id(), book.exchange_ts_ms()), (10, 1_000));
    }

    #[test]
    fn a_delta_sets_quantities_and_zero_removes_a_level() {
        let mut book = book();
        book.apply(
            &[lv(dec!(100), dec!(0)), lv(dec!(99), dec!(5)), lv(dec!(99.5), dec!(1))],
            &[lv(dec!(101), dec!(0))],
            11,
            1_100,
        );
        assert_eq!(book.best_bid(), Some(lv(dec!(99.5), dec!(1))));
        assert_eq!(book.bids().nth(1), Some(lv(dec!(99), dec!(5))));
        assert_eq!(book.best_ask(), Some(lv(dec!(103), dec!(2))));
        assert_eq!(book.depth(), (3, 1));
        assert_eq!(book.update_id(), 11);
    }

    #[test]
    fn removing_a_missing_level_changes_nothing() {
        let mut book = book();
        let before: Vec<_> = book.bids().collect();
        book.apply(&[lv(dec!(42), dec!(0))], &[], 11, 0);
        assert_eq!(book.bids().collect::<Vec<_>>(), before);
    }

    #[test]
    fn decimals_with_different_scales_are_the_same_level() {
        let mut book = book();
        book.apply(&[lv(dec!(100.00), dec!(7))], &[], 11, 0);
        assert_eq!(book.depth().0, 3);
        assert_eq!(book.best_bid().map(|l| l.qty), Some(dec!(7)));
    }

    #[test]
    fn top_and_truncate_keep_the_best_levels() {
        let mut book = book();
        let top = book.top(2);
        assert_eq!(top.bids, [lv(dec!(100), dec!(2)), lv(dec!(99), dec!(1))]);
        assert_eq!(top.asks.len(), 2);
        assert_eq!(top.spread(), Some(dec!(1)));

        book.truncate(1);
        assert_eq!(book.depth(), (1, 1));
        assert_eq!(book.best_bid().map(|l| l.price), Some(dec!(100)));
        assert_eq!(book.best_ask().map(|l| l.price), Some(dec!(101)));
    }

    #[test]
    fn a_crossed_book_is_detected() {
        let mut book = book();
        assert!(!book.is_crossed());
        book.apply(&[lv(dec!(101), dec!(1))], &[], 11, 0);
        assert!(book.is_crossed());
    }

    #[test]
    fn clear_empties_the_book() {
        let mut book = book();
        book.clear();
        assert!(book.is_empty());
        assert_eq!((book.update_id(), book.spread(), book.mid()), (0, None, None));
    }
}
