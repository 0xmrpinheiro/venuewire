//! Finds holes in id sequences, such as trade ids or order-book update ids.
//! Holes are reported, never filled.
//!
//! Each event covers the ids `first` to `last` (a trade covers one id), so the
//! next event of the same key is due to start at `last + 1`.
//!
//! Only the keys you [`follow`](Continuity::follow) are checked. Ids in events come
//! from the venue, so this keeps memory bounded by the list you chose.

use std::collections::HashMap;
use std::hash::Hash;

/// A jump of more than this many ids, forward or back, is not taken as a gap: the
/// numbering is taken to start again at the new id. So one wrong id (such as
/// 2^64 - 1) does not add billions of missing ids and does not stop the checks
/// for the ids that follow. For scale: one busy Binance symbol used about 17
/// million trade ids a day.
pub const MAX_JUMP: u64 = 1_000_000_000;

/// What [`Continuity::check`] found out about an event, when it is worth reporting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finding<K> {
    /// Events are missing before this one.
    Gap(Gap<K>),
    /// The id moved by more than [`MAX_JUMP`]. Checks go on from the new id.
    Reset(Reset<K>),
    /// The event was not checked.
    Skipped(Skipped<K>),
}

/// Ids that should have come between two received events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gap<K> {
    /// The key whose sequence has the hole.
    pub key: K,
    /// The id that was due.
    pub expected: u64,
    /// The first id that came instead.
    pub received: u64,
    /// The previous event came on an earlier connection.
    pub across_reconnect: bool,
}

impl<K> Gap<K> {
    /// How many ids are missing.
    pub fn missing(&self) -> u64 {
        self.received - self.expected
    }
}

/// An id that moved too far from the one before it: see [`MAX_JUMP`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reset<K> {
    /// The key whose numbering started again.
    pub key: K,
    /// The last id before the jump.
    pub previous: u64,
    /// The first id of the event that jumped.
    pub received: u64,
}

/// An event that was not checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped<K> {
    /// The key named in the event.
    pub key: K,
    /// Why it was not checked.
    pub reason: SkipReason,
}

/// Why an event was not checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkipReason {
    /// A key that is not followed.
    NotFollowed,
    /// An event whose first id is larger than its last id.
    FirstIdAfterLast,
}

impl SkipReason {
    /// Every reason, such as for registering metric labels up front.
    pub const ALL: [SkipReason; 2] = [SkipReason::NotFollowed, SkipReason::FirstIdAfterLast];

    /// A short label in snake case, such as `not_followed`.
    pub fn label(self) -> &'static str {
        match self {
            SkipReason::NotFollowed => "not_followed",
            SkipReason::FirstIdAfterLast => "first_id_after_last",
        }
    }
}

/// The last id seen per followed key.
///
/// It is kept across reconnects, so that a hole caused by a reconnect is found
/// too. The first event of each key is never a gap.
#[derive(Debug, Clone)]
pub struct Continuity<K> {
    connection: u64,
    /// key -> (last id, connection it came on), `None` before the first event.
    followed: HashMap<K, Option<(u64, u64)>>,
}

impl<K: Eq + Hash + Clone> Continuity<K> {
    /// Follow these keys.
    pub fn new(keys: impl IntoIterator<Item = K>) -> Self {
        Self { connection: 0, followed: keys.into_iter().map(|key| (key, None)).collect() }
    }

    /// Start following a key. Does nothing if it is already followed.
    pub fn follow(&mut self, key: K) {
        self.followed.entry(key).or_insert(None);
    }

    /// Stop following a key and forget its last id.
    pub fn unfollow(&mut self, key: &K) {
        self.followed.remove(key);
    }

    /// Forget the last id of a key, so that its next event starts afresh. Use it
    /// after an order book was resynced from a new snapshot.
    pub fn restart(&mut self, key: &K) {
        if let Some(entry) = self.followed.get_mut(key) {
            *entry = None;
        }
    }

    /// Note that the events from now on come on a new connection.
    pub fn new_connection(&mut self) {
        self.connection += 1;
    }

    /// Note an event covering the ids `first` to `last`, and say what is wrong
    /// with it, if anything.
    pub fn check(&mut self, key: &K, first: u64, last: u64) -> Option<Finding<K>> {
        let connection = self.connection;
        let skip = |reason| Some(Finding::Skipped(Skipped { key: key.clone(), reason }));

        let Some(entry) = self.followed.get_mut(key) else {
            return skip(SkipReason::NotFollowed);
        };
        if first > last {
            return skip(SkipReason::FirstIdAfterLast);
        }
        let Some((previous, previous_connection)) = entry else {
            *entry = Some((last, connection));
            return None;
        };

        let reset =
            |previous| Finding::Reset(Reset { key: key.clone(), previous, received: first });
        let finding = if last <= *previous {
            // An event that was already seen, or an older one: nothing to learn from
            // it, unless it is so much older that the numbering must have restarted.
            if *previous - last <= MAX_JUMP {
                return None;
            }
            Some(reset(*previous))
        } else {
            // `previous < last`, so this does not overflow.
            let expected = *previous + 1;
            match first.checked_sub(expected) {
                Some(missing) if missing > MAX_JUMP => Some(reset(*previous)),
                Some(missing) if missing > 0 => Some(Finding::Gap(Gap {
                    key: key.clone(),
                    expected,
                    received: first,
                    across_reconnect: *previous_connection != connection,
                })),
                _ => None,
            }
        };
        *entry = Some((last, connection));
        finding
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type C = Continuity<String>;

    fn trade(continuity: &mut C, symbol: &str, id: u64) -> Option<Finding<String>> {
        continuity.check(&format!("trade:{symbol}"), id, id)
    }

    fn depth(continuity: &mut C, stream: &str, first: u64, last: u64) -> Option<Finding<String>> {
        continuity.check(&format!("depth:{stream}"), first, last)
    }

    fn gap(key: &str, expected: u64, received: u64, across: bool) -> Gap<String> {
        Gap { key: key.to_string(), expected, received, across_reconnect: across }
    }

    /// Follows trades of BTCUSDT and ETHUSDT and two order-book streams of BTCUSDT.
    fn following() -> C {
        Continuity::new(
            ["trade:BTCUSDT", "trade:ETHUSDT", "depth:btcusdt@depth@100ms", "depth:btcusdt@depth"]
                .map(String::from),
        )
    }

    fn found_gap(finding: Option<Finding<String>>) -> Gap<String> {
        match finding {
            Some(Finding::Gap(gap)) => gap,
            other => panic!("expected a gap, got {other:?}"),
        }
    }

    #[test]
    fn consecutive_trades_have_no_gap() {
        let mut c = following();
        for id in 100..110 {
            assert_eq!(trade(&mut c, "BTCUSDT", id), None);
        }
    }

    #[test]
    fn counts_the_missing_trade_ids() {
        let mut c = following();
        trade(&mut c, "BTCUSDT", 100);
        let found = found_gap(trade(&mut c, "BTCUSDT", 104));
        assert_eq!(found, gap("trade:BTCUSDT", 101, 104, false));
        assert_eq!(found.missing(), 3);
        // Counting goes on from the new id.
        assert_eq!(trade(&mut c, "BTCUSDT", 105), None);
    }

    #[test]
    fn each_key_is_followed_on_its_own() {
        let mut c = following();
        trade(&mut c, "BTCUSDT", 100);
        trade(&mut c, "ETHUSDT", 7);
        depth(&mut c, "btcusdt@depth@100ms", 1, 5);
        depth(&mut c, "btcusdt@depth", 1, 9);
        assert_eq!(trade(&mut c, "ETHUSDT", 8), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 101), None);
        assert_eq!(depth(&mut c, "btcusdt@depth", 10, 12), None);
        assert_eq!(depth(&mut c, "btcusdt@depth@100ms", 6, 6), None);
    }

    #[test]
    fn the_first_event_is_never_a_gap() {
        let mut c = following();
        c.new_connection();
        assert_eq!(trade(&mut c, "BTCUSDT", 5_000_000), None);
        assert_eq!(depth(&mut c, "btcusdt@depth@100ms", 900, 950), None);
    }

    #[test]
    fn ranges_continue_at_the_next_id() {
        let mut c = following();
        let stream = "btcusdt@depth@100ms";
        depth(&mut c, stream, 400, 402);
        assert_eq!(depth(&mut c, stream, 403, 410), None);
        let found = found_gap(depth(&mut c, stream, 420, 425));
        assert_eq!(found, gap("depth:btcusdt@depth@100ms", 411, 420, false));
        assert_eq!(found.missing(), 9);
        assert_eq!(depth(&mut c, stream, 426, 426), None);
    }

    #[test]
    fn repeated_and_older_events_are_not_gaps_and_do_not_move_back() {
        let mut c = following();
        trade(&mut c, "BTCUSDT", 100);
        assert_eq!(trade(&mut c, "BTCUSDT", 100), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 50), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 101), None);

        let stream = "btcusdt@depth@100ms";
        depth(&mut c, stream, 400, 402);
        assert_eq!(depth(&mut c, stream, 400, 402), None);
        // Overlaps the last range: no gap.
        assert_eq!(depth(&mut c, stream, 401, 405), None);
        assert_eq!(depth(&mut c, stream, 406, 406), None);
    }

    #[test]
    fn a_hole_over_a_reconnect_is_found_and_marked() {
        let mut c = following();
        let stream = "btcusdt@depth@100ms";
        c.new_connection();
        trade(&mut c, "BTCUSDT", 100);
        depth(&mut c, stream, 400, 402);

        c.new_connection();
        let found = found_gap(trade(&mut c, "BTCUSDT", 130));
        assert_eq!(found, gap("trade:BTCUSDT", 101, 130, true));
        let found = found_gap(depth(&mut c, stream, 500, 510));
        assert_eq!(found, gap("depth:btcusdt@depth@100ms", 403, 500, true));

        // Later holes on the same connection are not across a reconnect.
        let found = found_gap(trade(&mut c, "BTCUSDT", 132));
        assert_eq!(found, gap("trade:BTCUSDT", 131, 132, false));
    }

    #[test]
    fn a_reconnect_without_a_hole_is_not_a_gap() {
        let mut c = following();
        c.new_connection();
        trade(&mut c, "BTCUSDT", 100);
        c.new_connection();
        assert_eq!(trade(&mut c, "BTCUSDT", 101), None);
        // A replay that sends the same events on every connection.
        c.new_connection();
        assert_eq!(trade(&mut c, "BTCUSDT", 100), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 101), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 102), None);
    }

    #[test]
    fn a_key_first_seen_after_a_reconnect_has_no_gap() {
        let mut c = following();
        c.new_connection();
        trade(&mut c, "BTCUSDT", 100);
        c.new_connection();
        assert_eq!(trade(&mut c, "ETHUSDT", 900), None);
        assert_eq!(found_gap(trade(&mut c, "ETHUSDT", 902)).missing(), 1);
    }

    #[test]
    fn a_resent_event_after_a_reconnect_keeps_the_older_connection() {
        // Events sent again on a new connection: a hole after them still lies
        // between the two connections.
        let mut c = following();
        c.new_connection();
        trade(&mut c, "BTCUSDT", 100);
        c.new_connection();
        assert_eq!(trade(&mut c, "BTCUSDT", 100), None);
        let found = found_gap(trade(&mut c, "BTCUSDT", 105));
        assert_eq!(found, gap("trade:BTCUSDT", 101, 105, true));
    }

    fn skipped(key: &str, reason: SkipReason) -> Option<Finding<String>> {
        Some(Finding::Skipped(Skipped { key: key.to_string(), reason }))
    }

    #[test]
    fn keys_that_are_not_followed_are_skipped_and_take_no_memory() {
        let mut c = following();
        let not_followed = SkipReason::NotFollowed;
        for id in [1, 5, 9] {
            assert_eq!(trade(&mut c, "XRPUSDT", id), skipped("trade:XRPUSDT", not_followed));
        }
        // Keys are compared exactly.
        assert_eq!(trade(&mut c, "btcusdt", 1), skipped("trade:btcusdt", not_followed));
        assert_eq!(
            depth(&mut c, "ethusdt@depth@100ms", 1, 2),
            skipped("depth:ethusdt@depth@100ms", not_followed)
        );

        for n in 0..10_000 {
            trade(&mut c, &format!("S{n}"), 1);
            depth(&mut c, &format!("s{n}@depth"), 1, 1);
        }
        assert_eq!(c.followed.len(), 4);

        // The followed keys are still checked.
        trade(&mut c, "BTCUSDT", 10);
        assert_eq!(found_gap(trade(&mut c, "BTCUSDT", 12)).missing(), 1);
    }

    #[test]
    fn an_event_whose_first_id_is_after_its_last_is_skipped() {
        let mut c = following();
        let stream = "btcusdt@depth@100ms";
        let key = "depth:btcusdt@depth@100ms";
        let reason = SkipReason::FirstIdAfterLast;
        // Also as the first event: it does not set the starting point.
        assert_eq!(depth(&mut c, stream, 9, 3), skipped(key, reason));
        depth(&mut c, stream, 400, 402);
        assert_eq!(depth(&mut c, stream, 420, 410), skipped(key, reason));
        // It did not move the last id: the next range follows on from 402.
        assert_eq!(depth(&mut c, stream, 403, 411), None);
        assert_eq!(depth(&mut c, stream, 412, 412), None);
    }

    fn reset(key: &str, previous: u64, received: u64) -> Option<Finding<String>> {
        Some(Finding::Reset(Reset { key: key.to_string(), previous, received }))
    }

    #[test]
    fn a_huge_jump_starts_the_numbering_again_and_checks_go_on() {
        let mut c = following();
        trade(&mut c, "BTCUSDT", 100);
        // One wrong id is not a gap of 2^64 ids ...
        assert_eq!(trade(&mut c, "BTCUSDT", u64::MAX), reset("trade:BTCUSDT", 100, u64::MAX));
        // ... and does not hide the real ids that follow.
        assert_eq!(trade(&mut c, "BTCUSDT", 101), reset("trade:BTCUSDT", u64::MAX, 101));
        assert_eq!(trade(&mut c, "BTCUSDT", 102), None);
        let found = found_gap(trade(&mut c, "BTCUSDT", 105));
        assert_eq!(found, gap("trade:BTCUSDT", 103, 105, false));

        let stream = "btcusdt@depth";
        depth(&mut c, stream, 1, 5);
        let far = 6 + MAX_JUMP + 1;
        assert_eq!(depth(&mut c, stream, far, far + 3), reset("depth:btcusdt@depth", 5, far));
        assert_eq!(depth(&mut c, stream, far + 4, far + 4), None);
        assert_eq!(found_gap(depth(&mut c, stream, far + 7, far + 7)).missing(), 2);
    }

    #[test]
    fn a_jump_of_exactly_the_limit_is_still_a_gap() {
        let mut c = following();
        trade(&mut c, "BTCUSDT", 1);
        let found = found_gap(trade(&mut c, "BTCUSDT", 2 + MAX_JUMP));
        assert_eq!(found.missing(), MAX_JUMP);
        // Back by exactly the limit: an old event, not a new start.
        assert_eq!(trade(&mut c, "BTCUSDT", 2), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 1), reset("trade:BTCUSDT", 2 + MAX_JUMP, 1));
        assert_eq!(trade(&mut c, "BTCUSDT", 2), None);
    }

    #[test]
    fn restart_and_follow_change_what_is_checked() {
        let mut c = following();
        trade(&mut c, "BTCUSDT", 100);
        c.restart(&"trade:BTCUSDT".to_string());
        // After a restart the next event is a new starting point.
        assert_eq!(trade(&mut c, "BTCUSDT", 500), None);
        assert_eq!(trade(&mut c, "BTCUSDT", 501), None);

        c.follow("trade:SOLUSDT".to_string());
        trade(&mut c, "SOLUSDT", 1);
        assert_eq!(found_gap(trade(&mut c, "SOLUSDT", 3)).missing(), 1);

        c.unfollow(&"trade:SOLUSDT".to_string());
        assert_eq!(trade(&mut c, "SOLUSDT", 4), skipped("trade:SOLUSDT", SkipReason::NotFollowed));
    }
}
