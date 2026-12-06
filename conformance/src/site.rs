//! The sites under test, and one client type over all venues.

use venuewire::core::{Endpoint, EventStream, Result, Symbol, Venue};
use venuewire::{binance, bybit, okx};

/// A venue's site: its global endpoint, or its EU/EEA one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Site {
    /// Binance. It has no separate EU/EEA API.
    Binance,
    /// Bybit's global site.
    Bybit,
    /// Bybit EU.
    BybitEu,
    /// OKX's global site.
    Okx,
    /// OKX EEA.
    OkxEea,
}

impl Site {
    /// Every site, in the order of the matrix.
    pub const ALL: [Site; 5] = [Site::Binance, Site::Bybit, Site::BybitEu, Site::Okx, Site::OkxEea];

    /// The name in the matrix.
    pub fn name(self) -> &'static str {
        match self {
            Site::Binance => "Binance",
            Site::Bybit => "Bybit",
            Site::BybitEu => "Bybit EU",
            Site::Okx => "OKX",
            Site::OkxEea => "OKX EEA",
        }
    }

    /// The venue.
    pub fn venue(self) -> Venue {
        match self {
            Site::Binance => Venue::Binance,
            Site::Bybit | Site::BybitEu => Venue::Bybit,
            Site::Okx | Site::OkxEea => Venue::Okx,
        }
    }

    /// The live endpoint.
    pub fn endpoint(self) -> Endpoint {
        match self {
            Site::BybitEu | Site::OkxEea => Endpoint::Eea,
            _ => Endpoint::Global,
        }
    }

    /// The symbol whose book is checked, as the site writes it.
    pub fn book_symbol(self) -> &'static str {
        match self {
            Site::Binance | Site::Bybit => "BTCUSDT",
            Site::BybitEu => "BTCEUR",
            Site::Okx => "BTC-USDT",
            Site::OkxEea => "BTC-EUR",
        }
    }

    /// The book symbol, normalized.
    pub fn symbol(self) -> Symbol {
        let quote = if matches!(self, Site::BybitEu | Site::OkxEea) { "EUR" } else { "USDT" };
        Symbol::new(self.book_symbol(), "BTC", quote)
    }

    /// A symbol the site does not list.
    pub fn unknown_symbol(self) -> &'static str {
        match self {
            Site::Binance | Site::Bybit => "NOPEUSDT",
            Site::BybitEu => "NOPEEUR",
            Site::Okx => "NOPE-USDT",
            Site::OkxEea => "NOPE-EUR",
        }
    }

    /// Busy symbols for the live trade check. The EU sites trade less, so
    /// they get more.
    pub fn live_trade_symbols(self) -> &'static [&'static str] {
        match self {
            Site::Binance | Site::Bybit => &["BTCUSDT", "ETHUSDT"],
            Site::BybitEu => &["BTCEUR", "ETHEUR", "BTCUSDC", "ETHUSDC"],
            Site::Okx => &["BTC-USDT", "ETH-USDT"],
            Site::OkxEea => &["BTC-EUR", "ETH-EUR", "BTC-USDC", "ETH-USDC"],
        }
    }

    /// The site's folder under `fixtures/`, and the prefix of its files there.
    pub fn fixtures(self) -> (&'static str, &'static str) {
        match self {
            Site::Binance => ("binance", ""),
            Site::Bybit => ("bybit", "global-"),
            Site::BybitEu => ("bybit", "eu-"),
            Site::Okx => ("okx", "global-"),
            Site::OkxEea => ("okx", "eea-"),
        }
    }
}

/// A client of any venue.
#[derive(Debug, Clone)]
pub enum AnyClient {
    /// A Binance client.
    Binance(binance::Client),
    /// A Bybit client.
    Bybit(bybit::Client),
    /// An OKX client.
    Okx(okx::Client),
}

impl AnyClient {
    /// A client for the site's live endpoint.
    pub fn live(site: Site) -> Result<Self> {
        Ok(match site.venue() {
            Venue::Binance => Self::Binance(binance::Client::new(site.endpoint())?),
            Venue::Bybit => Self::Bybit(bybit::Client::new(site.endpoint())?),
            _ => Self::Okx(okx::Client::new(site.endpoint())?),
        })
    }

    /// A client for a fake of the site's venue, at these addresses.
    pub fn fake(site: Site, ws_base: &str, rest_base: &str) -> Result<Self> {
        Ok(match site.venue() {
            Venue::Binance => Self::Binance(
                binance::Client::builder()
                    .endpoint(Endpoint::Custom(ws_base.to_string()))
                    .rest_url(rest_base)
                    .build()?,
            ),
            Venue::Bybit => Self::Bybit(
                bybit::Client::builder()
                    .endpoint(Endpoint::Custom(format!("{ws_base}/v5/public/spot")))
                    .rest_url(rest_base)
                    .build()?,
            ),
            _ => Self::Okx(
                okx::Client::builder()
                    .endpoint(Endpoint::Custom(format!("{ws_base}/ws/v5/public")))
                    .rest_url(rest_base)
                    .build()?,
            ),
        })
    }

    /// The order book of one symbol, with `depth` levels per side in each event.
    pub async fn order_book(&self, symbol: &str, depth: usize) -> Result<EventStream> {
        match self {
            Self::Binance(c) => {
                c.order_book_with(symbol, binance::BookOptions::default().depth(depth)).await
            }
            Self::Bybit(c) => {
                c.order_book_with(symbol, bybit::BookOptions::default().depth(depth)).await
            }
            Self::Okx(c) => {
                c.order_book_with(symbol, okx::BookOptions::default().depth(depth)).await
            }
        }
    }

    /// Trades of these symbols.
    pub async fn trades(&self, symbols: &[&str]) -> Result<EventStream> {
        match self {
            Self::Binance(c) => c.trades(symbols).await,
            Self::Bybit(c) => c.trades(symbols).await,
            Self::Okx(c) => c.trades(symbols).await,
        }
    }
}
