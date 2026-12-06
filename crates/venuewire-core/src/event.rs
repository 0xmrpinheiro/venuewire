//! What a venue stream yields: market data, and everything that affects how
//! far you can trust it.

use crate::book::BookTop;
use crate::sync::Desync;
use crate::types::{Symbol, Trade, Venue};

/// One item of a venue stream.
///
/// Besides the data, a stream tells you about every gap, resync, reconnect and
/// silent connection, so you always know when your view was incomplete.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// A trade.
    Trade(Trade),
    /// The best levels of an order book, after a change.
    Book(BookTop),
    /// Updates were missed. For order books a [`Event::Resynced`] follows once
    /// the book is whole again.
    Gap(StreamGap),
    /// An order book was rebuilt from a new snapshot.
    Resynced {
        /// The venue of the book.
        venue: Venue,
        /// The symbol of the book.
        symbol: Symbol,
        /// What made the rebuild necessary.
        cause: ResyncCause,
    },
    /// A connection was opened again after it was lost. Subscriptions are
    /// renewed for you.
    Reconnected {
        /// The venue that was reconnected.
        venue: Venue,
        /// The number of the new connection, counting from 1.
        connection: u64,
    },
    /// Nothing came for too long, so the connection was taken as dead and is
    /// being replaced.
    Stale {
        /// The venue whose connection went silent.
        venue: Venue,
    },
}

/// Which stream of a symbol an event belongs to.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Channel {
    /// Trades.
    Trades,
    /// Order-book updates.
    Book,
}

/// A hole in a stream: the ids `expected` to `received - 1` never came.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamGap {
    /// The venue of the stream.
    pub venue: Venue,
    /// The symbol of the stream.
    pub symbol: Symbol,
    /// The stream with the hole.
    pub channel: Channel,
    /// The id that was due.
    pub expected: u64,
    /// The first id that came instead.
    pub received: u64,
    /// The hole lies between two connections.
    pub across_reconnect: bool,
}

impl StreamGap {
    /// How many ids are missing.
    pub fn missing(&self) -> u64 {
        self.received.saturating_sub(self.expected)
    }
}

/// Why an order book was rebuilt.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResyncCause {
    /// The deltas broke their order or failed a check.
    Desync(Desync),
    /// The connection was replaced, so the book was taken afresh.
    Reconnect,
    /// The venue sent a new snapshot on its own, such as after a restart on
    /// its side, and the book was replaced with it.
    VenueSnapshot,
}
