//! Verified real-time crypto market data for Rust.
//!
//! venuewire streams trades and order books from Binance, Bybit and OKX,
//! including their EU/EEA endpoints. Order books resync themselves after a gap,
//! and every gap is reported to you.
//!
//! Pre-release: there is no public API yet. See the
//! [repository](https://github.com/0xmrpinheiro/venuewire) for the roadmap.
//!
//! Each venue is behind a feature of the same name: `binance`, `bybit` and
//! `okx`. All three are on by default.

pub use venuewire_core as core;

#[cfg(feature = "binance")]
pub use venuewire_binance as binance;
#[cfg(feature = "bybit")]
pub use venuewire_bybit as bybit;
#[cfg(feature = "okx")]
pub use venuewire_okx as okx;
