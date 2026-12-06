//! How Bybit's order-book deltas line up.
//!
//! Bybit sends a snapshot on subscribe, then deltas, each with an update id
//! `u`. The docs (read 2026-12-06) say a new snapshot replaces the book, and
//! that `u = 1` means the service restarted, but they do not promise that `u`
//! rises by one. On 2026-12-06, 1306 BTCUSDT deltas on `stream.bybit.com` and
//! 404 BTCEUR deltas on `stream.bybit.eu` all rose by exactly one, so a jump is
//! taken as missed updates, and the book is resynced.

use venuewire_core::{BookDelta, SyncRule};

/// Bybit V5's order-book rule: each delta's `u` is one more than the last.
#[derive(Debug, Clone, Copy, Default)]
pub struct BybitRule;

impl SyncRule for BybitRule {
    fn bridges(&self, snapshot_id: u64, delta: &BookDelta) -> bool {
        delta.final_update_id == snapshot_id.saturating_add(1)
    }

    fn follows(&self, last_update_id: u64, delta: &BookDelta) -> bool {
        delta.final_update_id == last_update_id.saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(u: u64) -> BookDelta {
        BookDelta {
            first_update_id: u,
            final_update_id: u,
            prev_update_id: None,
            bids: vec![],
            asks: vec![],
            exchange_ts_ms: 0,
            checksum: None,
        }
    }

    #[test]
    fn each_delta_is_one_more_than_the_last() {
        let rule = BybitRule;
        assert!(rule.bridges(10, &delta(11)));
        assert!(!rule.bridges(10, &delta(12)));
        assert!(rule.follows(11, &delta(12)));
        assert!(!rule.follows(11, &delta(14)));
        assert!(rule.is_stale(11, &delta(11)));
        assert!(rule.is_stale(11, &delta(3)));
    }
}
