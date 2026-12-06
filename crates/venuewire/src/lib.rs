//! Verified real-time crypto market data for Rust.
//!
//! venuewire streams trades and order books from Binance, Bybit and OKX,
//! including their EU/EEA endpoints. Order books resync themselves after a
//! gap, and every gap, resync and reconnect is an event in your stream.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use venuewire::core::{Endpoint, Event};
//!
//! # async fn run() -> venuewire::core::Result<()> {
//! let client = venuewire::okx::Client::new(Endpoint::Eea)?;
//! let mut book = client.order_book("BTC-EUR").await?;
//! while let Some(item) = book.next().await {
//!     match item {
//!         Ok(Event::Book(top)) => println!("{:?} / {:?}", top.best_bid(), top.best_ask()),
//!         Ok(Event::Gap(gap)) => println!("missed {} updates, resyncing", gap.missing()),
//!         Ok(other) => println!("{other:?}"),
//!         // Errors are reported and the stream goes on.
//!         Err(error) => println!("{error}"),
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Venues
//!
//! | Venue | Crate | [`Endpoint::Eea`](core::Endpoint::Eea) | Symbols |
//! |---|---|---|---|
//! | Binance | [`binance`] | refused: no separate EU API | `BTCUSDT` |
//! | Bybit | [`bybit`] | Bybit EU | `BTCUSDT`, `BTCEUR` |
//! | OKX | [`okx`] | OKX EEA | `BTC-USDT`, `BTC-EUR` |
//!
//! Each venue's crate says which hosts it uses and what it checks.
//!
//! # Features
//!
//! - `binance`, `bybit`, `okx`: each venue, all on by default.
//! - `serde`: `Serialize` and `Deserialize` for the market-data types.
//!
//! # What you get
//!
//! A stream yields `Result<`[`Event`](core::Event)`>`. An `Err` item is
//! reported and the stream goes on: it reconnects and resyncs by itself. The
//! events:
//!
//! - [`Trade`](core::Event::Trade) and [`Book`](core::Event::Book): the data.
//!   Prices and quantities are exact decimals.
//! - [`Gap`](core::Event::Gap): updates were missed.
//! - [`Resynced`](core::Event::Resynced): a book was rebuilt from a new
//!   snapshot, and why.
//! - [`Reconnected`](core::Event::Reconnected) and
//!   [`Stale`](core::Event::Stale): the connection was replaced.
//!
//! venuewire is not affiliated with any exchange, and nothing here is
//! investment advice.

pub use venuewire_core as core;

#[cfg(feature = "binance")]
pub use venuewire_binance as binance;
#[cfg(feature = "bybit")]
pub use venuewire_bybit as bybit;
#[cfg(feature = "okx")]
pub use venuewire_okx as okx;
