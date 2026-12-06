//! OKX Spot (v5) public market data for
//! [venuewire](https://github.com/0xmrpinheiro/venuewire), on OKX's global
//! site or on OKX EEA: trades, and order books that resync themselves.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use venuewire_okx::Client;
//! use venuewire_core::{Endpoint, Event};
//!
//! # async fn run() -> venuewire_core::Result<()> {
//! let client = Client::new(Endpoint::Eea)?;
//! let mut book = client.order_book("BTC-EUR").await?;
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
//! | [`Global`](venuewire_core::Endpoint::Global) | `wss://ws.okx.com/ws/v5/public` | `https://openapi.okx.com` |
//! | [`Eea`](venuewire_core::Endpoint::Eea) | `wss://wseea.okx.com/ws/v5/public` | `https://eea.okx.com` |
//! | [`Testnet`](venuewire_core::Endpoint::Testnet) (demo trading) | `wss://wspap.okx.com/ws/v5/public` | `https://openapi.okx.com`, with `x-simulated-trading: 1` |
//!
//! OKX asks users who registered on its EU site to use the EEA hosts. For
//! OKX EEA's demo trading, use [`ClientBuilder::ws_url`] with
//! `wss://wseeapap.okx.com/ws/v5/public`. Instrument ids look like `BTC-USDT`.
//!
//! # What is checked
//!
//! - Order books: each update's `prevSeqId` must be the last `seqId`. On a
//!   mismatch the stream reports [`Event::Gap`](venuewire_core::Event::Gap)
//!   (in sequence ids, which rise by more than one per update), subscribes
//!   again for a fresh snapshot, and reports
//!   [`Event::Resynced`](venuewire_core::Event::Resynced). OKX's book
//!   `checksum` has been deprecated since 2026-06-23 and is always 0, so it is
//!   not checked.
//! - Trades: OKX sends the fills of one taker order at one price as one
//!   trade, with the last fill's id and their summed quantity. Fill ids run
//!   one by one per instrument, so missed trades are reported as gaps, and
//!   [`Trade::sequence`](venuewire_core::Trade::sequence) is the last fill's
//!   id.
//!
//! Behaviour follows the OKX v5 docs as read on 2026-12-06:
//! <https://www.okx.com/docs-v5/en/#overview-websocket>.

mod book;
mod client;
mod rule;
mod trades;
mod wire;

pub use client::{BookOptions, Client, ClientBuilder};
pub use rule::OkxRule;
