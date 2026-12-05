//! Core building blocks for [venuewire](https://github.com/0xmrpinheiro/venuewire).
//!
//! Most users depend on the `venuewire` crate instead, which re-exports this one.
//! Venue crates build on these parts:
//!
//! - [`types`]: normalized market data ([`Trade`], [`Level`], [`Symbol`], ...),
//!   with prices and quantities as [`Decimal`], never floats.
//! - [`book`]: a local [`OrderBook`] and its top-of-book view, [`BookTop`].
//! - [`sync`]: [`BookSync`], which takes a snapshot and deltas and keeps the
//!   book in order, following a venue's [`SyncRule`].
//! - [`continuity`]: finds holes in id sequences, such as trade ids.
//! - [`ws`]: a WebSocket connection that reconnects on its own, notices a
//!   silent connection, and resubscribes after each reconnect.
//! - [`event`] and [`stream`]: the [`Event`]s that a venue's [`EventStream`]
//!   yields to users.

pub mod backoff;
pub mod book;
pub mod continuity;
pub mod error;
pub mod event;
pub mod stream;
pub mod sync;
pub mod tls;
pub mod types;
pub mod ws;

pub use book::{BookTop, OrderBook};
pub use error::{Error, Result};
pub use event::{Channel, Event, ResyncCause, StreamGap};
pub use rust_decimal::Decimal;
pub use stream::EventStream;
pub use sync::{BookDelta, BookSnapshot, BookSync, Desync, SyncRule};
pub use types::{Endpoint, Level, Market, Side, Symbol, Trade, Venue, now_ms};
