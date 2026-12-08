//! Bybit Spot (V5) public market data for
//! [venuewire](https://github.com/0xmrpinheiro/venuewire), on Bybit's global
//! site or on Bybit EU: trades, and order books that resync themselves.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use venuewire_bybit::Client;
//! use venuewire_core::{Endpoint, Event};
//!
//! # async fn run() -> venuewire_core::Result<()> {
//! // Bybit EU lists pairs in EUR, USDC and PLN, not USDT.
//! let client = Client::new(Endpoint::Eea)?;
//! let mut book = client.order_book("BTCEUR").await?;
//! while let Some(item) = book.next().await {
//!     match item? {
//!         Event::Book(top) => println!("{:?} / {:?}", top.best_bid(), top.best_ask()),
//!         other => println!("{other:?}"),
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Endpoints
//!
//! | Endpoint | WebSocket | REST |
//! |---|---|---|
//! | [`Global`](venuewire_core::Endpoint::Global) | `wss://stream.bybit.com/v5/public/spot` | `https://api.bybit.com` |
//! | [`Eea`](venuewire_core::Endpoint::Eea) | `wss://stream.bybit.eu/v5/public/spot` | `https://api.bybit.eu` |
//! | [`Testnet`](venuewire_core::Endpoint::Testnet) | `wss://stream-testnet.bybit.com/v5/public/spot` | `https://api-testnet.bybit.com` |
//!
//! Bybit's docs list `api.bybit.eu` but no EU WebSocket host. `stream.bybit.eu`
//! served public spot data when checked on 2026-12-06.
//!
//! # What is checked
//!
//! - Order books: every delta's update id must be one more than the last. On a
//!   jump the stream reports [`Event::Gap`](venuewire_core::Event::Gap),
//!   subscribes again for a fresh snapshot, and reports
//!   [`Event::Resynced`](venuewire_core::Event::Resynced).
//! - Trades: Bybit's trade ids are not one by one per symbol, so missed trades
//!   cannot be detected. [`Trade::sequence`](venuewire_core::Trade::sequence)
//!   is `None`.
//!
//! Behaviour follows the Bybit V5 docs as read on 2026-12-06:
//! <https://bybit-exchange.github.io/docs/v5/ws/connect>.

mod book;
mod client;
mod rule;
mod trades;
mod wire;

pub use client::{BookOptions, Client, ClientBuilder};
pub use rule::BybitRule;
