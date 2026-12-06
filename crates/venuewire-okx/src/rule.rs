//! How OKX's order-book updates line up.
//!
//! OKX sends a snapshot on subscribe (`prevSeqId` -1), then updates. Each
//! update's `prevSeqId` is the `seqId` of the one before. The docs (read
//! 2026-12-06) name two exceptions, and both still follow that rule:
//!
//! - After about 60 seconds without changes, an update with no levels and
//!   `prevSeqId == seqId` shows the connection is alive.
//! - After maintenance the sequence may restart: `seqId` is then smaller than
//!   `prevSeqId`, and later updates follow the new sequence.
//!
//! So an update never counts as stale for being lower than the book's id.
//! The `checksum` field was deprecated on 2026-06-23 and is always 0, so it is
//! not checked.

use venuewire_core::{BookDelta, SyncRule};

/// OKX v5's order-book rule: each update's `prevSeqId` is the last `seqId`.
#[derive(Debug, Clone, Copy, Default)]
pub struct OkxRule;

impl SyncRule for OkxRule {
    fn is_stale(&self, _book_update_id: u64, _delta: &BookDelta) -> bool {
        // A restarted sequence goes down, and is still current.
        false
    }

    fn bridges(&self, snapshot_id: u64, delta: &BookDelta) -> bool {
        delta.prev_update_id == Some(snapshot_id)
    }

    fn follows(&self, last_update_id: u64, delta: &BookDelta) -> bool {
        delta.prev_update_id == Some(last_update_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(prev: u64, seq: u64) -> BookDelta {
        BookDelta {
            first_update_id: seq,
            final_update_id: seq,
            prev_update_id: Some(prev),
            bids: vec![],
            asks: vec![],
            exchange_ts_ms: 0,
            checksum: None,
        }
    }

    #[test]
    fn each_update_names_the_last_one() {
        let rule = OkxRule;
        assert!(rule.bridges(10, &delta(10, 15)));
        assert!(!rule.bridges(10, &delta(12, 15)));
        assert!(rule.follows(15, &delta(15, 18)));
        assert!(!rule.follows(15, &delta(16, 18)));
    }

    #[test]
    fn keep_alives_and_restarts_follow_too() {
        let rule = OkxRule;
        // No change: the same id again.
        assert!(rule.follows(15, &delta(15, 15)));
        assert!(!rule.is_stale(15, &delta(15, 15)));
        // The sequence restarted after maintenance.
        assert!(rule.follows(15, &delta(15, 3)));
        assert!(!rule.is_stale(15, &delta(15, 3)));
        assert!(rule.follows(3, &delta(3, 5)));
    }
}
