//! How Binance's depth deltas line up, from "How to manage a local order book
//! correctly" in the Binance Spot docs (read 2026-12-05):
//! <https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams>.

use venuewire_core::{BookDelta, SyncRule};

/// Binance Spot's order-book rule.
///
/// - A delta covers the update ids `U` to `u`. One whose `u` is at or below the
///   book's id holds nothing new and is dropped.
/// - The first delta after a snapshot with id `lastUpdateId` must cover
///   `lastUpdateId + 1`: `U <= lastUpdateId + 1 <= u`.
/// - After that, a delta with `U > last u + 1` means updates were missed.
///   Normally `U` is exactly `last u + 1`.
#[derive(Debug, Clone, Copy, Default)]
pub struct BinanceRule;

impl SyncRule for BinanceRule {
    fn bridges(&self, snapshot_id: u64, delta: &BookDelta) -> bool {
        let next = snapshot_id.saturating_add(1);
        delta.first_update_id <= next && next <= delta.final_update_id
    }

    fn follows(&self, last_update_id: u64, delta: &BookDelta) -> bool {
        delta.first_update_id <= last_update_id.saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(first: u64, last: u64) -> BookDelta {
        BookDelta {
            first_update_id: first,
            final_update_id: last,
            prev_update_id: None,
            bids: vec![],
            asks: vec![],
            exchange_ts_ms: 0,
            checksum: None,
        }
    }

    #[test]
    fn the_first_delta_must_cover_the_id_after_the_snapshot() {
        let rule = BinanceRule;
        assert!(rule.bridges(100, &delta(95, 101)));
        assert!(rule.bridges(100, &delta(101, 105)));
        assert!(rule.bridges(100, &delta(101, 101)));
        assert!(!rule.bridges(100, &delta(102, 110)), "update 101 is missing");
        assert!(!rule.bridges(100, &delta(90, 100)), "holds nothing new");
    }

    #[test]
    fn later_deltas_must_not_skip_an_id() {
        let rule = BinanceRule;
        assert!(rule.follows(100, &delta(101, 104)));
        assert!(rule.follows(100, &delta(99, 104)), "an overlap is not a gap");
        assert!(!rule.follows(100, &delta(102, 104)));
    }

    #[test]
    fn stale_deltas_end_at_or_before_the_book() {
        let rule = BinanceRule;
        assert!(rule.is_stale(100, &delta(90, 100)));
        assert!(!rule.is_stale(100, &delta(90, 101)));
    }
}
