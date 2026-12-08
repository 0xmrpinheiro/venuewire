//! Binance Spot public market data for
//! [venuewire](https://github.com/0xmrpinheiro/venuewire): trades, and order
//! books that resync themselves.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use venuewire_binance::Client;
//! use venuewire_core::{Endpoint, Event};
//!
//! # async fn run() -> venuewire_core::Result<()> {
//! let client = Client::new(Endpoint::Global)?;
//! let mut book = client.order_book("BTCUSDT").await?;
//! while let Some(item) = book.next().await {
//!     match item? {
//!         Event::Book(top) => println!("{:?} / {:?}", top.best_bid(), top.best_ask()),
//!         Event::Gap(gap) => println!("missed {} updates, resyncing", gap.missing()),
//!         other => println!("{other:?}"),
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Binance has no separate EU/EEA API: [`Endpoint::Eea`](venuewire_core::Endpoint::Eea)
//! is refused, and EU users connect to [`Endpoint::Global`](venuewire_core::Endpoint::Global).
//!
//! Behaviour follows the Binance Spot docs as read on 2026-12-05:
//! <https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams>
//! and <https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints>.

mod book;
mod client;
mod rule;
mod trades;
mod wire;

pub use client::{BookOptions, Client, ClientBuilder};
pub use rule::BinanceRule;
