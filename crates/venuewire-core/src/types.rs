//! Normalized market-data types, the same for every venue.

use rust_decimal::Decimal;
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// An exchange that venuewire connects to.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Venue {
    /// Binance Spot.
    Binance,
    /// Bybit, global or Bybit EU.
    Bybit,
    /// OKX, global or OKX EEA.
    Okx,
}

impl Venue {
    /// The venue's name in lower case, such as `binance`.
    pub fn name(self) -> &'static str {
        match self {
            Venue::Binance => "binance",
            Venue::Bybit => "bybit",
            Venue::Okx => "okx",
        }
    }
}

impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The kind of market. v0.1 covers spot markets only.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Market {
    /// Spot: buying and selling the asset itself.
    Spot,
}

/// Which deployment of a venue to connect to.
///
/// A venue refuses an endpoint it does not have, such as [`Endpoint::Eea`] on a
/// venue without a separate EU/EEA service.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Endpoint {
    /// The venue's global service.
    Global,
    /// The venue's EU/EEA entity, where it runs its own hosts.
    Eea,
    /// The venue's public test network.
    Testnet,
    /// Another base URL, such as a local replay server in tests.
    Custom(String),
}

/// The side of the taker: the order that crossed the spread and caused the trade.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    /// The taker bought, at the ask.
    Buy,
    /// The taker sold, at the bid.
    Sell,
}

/// A trading pair, with the venue's own spelling and the normalized one.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Symbol {
    native: String,
    base: String,
    quote: String,
}

impl Symbol {
    /// A symbol such as `Symbol::new("BTC-USDT", "btc", "usdt")`. `base` and
    /// `quote` are stored in upper case.
    pub fn new(
        native: impl Into<String>,
        base: impl Into<String>,
        quote: impl Into<String>,
    ) -> Self {
        Self {
            native: native.into(),
            base: base.into().to_uppercase(),
            quote: quote.into().to_uppercase(),
        }
    }

    /// The venue's own name for the pair, such as `BTCUSDT` or `BTC-USDT`.
    pub fn native(&self) -> &str {
        &self.native
    }

    /// The asset being bought or sold, such as `BTC`.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// The asset the price is in, such as `USDT`.
    pub fn quote(&self) -> &str {
        &self.quote
    }
}

/// Written as `BASE/QUOTE`, such as `BTC/USDT`, whatever the venue.
impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.base, self.quote)
    }
}

/// One price level of an order book.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Level {
    /// The price of the level.
    pub price: Decimal,
    /// The total quantity at that price. In a delta, zero removes the level.
    pub qty: Decimal,
}

impl Level {
    /// A level with this price and quantity.
    pub fn new(price: Decimal, qty: Decimal) -> Self {
        Self { price, qty }
    }
}

/// One trade, as the venue reported it.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trade {
    /// Where the trade happened.
    pub venue: Venue,
    /// The kind of market.
    pub market: Market,
    /// The pair that was traded.
    pub symbol: Symbol,
    /// The venue's trade id, as text, since venues differ in its format.
    pub id: String,
    /// The trade's place in a gap-free sequence, on venues that number trades
    /// one by one. `None` where the venue gives no such promise.
    pub sequence: Option<u64>,
    /// The price of the trade.
    pub price: Decimal,
    /// The quantity traded, in the base asset.
    pub qty: Decimal,
    /// The side of the taker.
    pub side: Side,
    /// When the venue says the trade happened, in milliseconds since the Unix epoch.
    pub exchange_ts_ms: i64,
    /// When venuewire received it, in milliseconds since the Unix epoch.
    pub received_ts_ms: i64,
}

impl Trade {
    /// The value of the trade in the quote asset: price times quantity.
    pub fn notional(&self) -> Decimal {
        self.price * self.qty
    }
}

/// The current time in milliseconds since the Unix epoch.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn symbols_normalize_base_and_quote_but_keep_the_native_name() {
        let symbol = Symbol::new("btc-usdt", "btc", "usdt");
        assert_eq!(symbol.native(), "btc-usdt");
        assert_eq!(symbol.to_string(), "BTC/USDT");
    }

    #[test]
    fn notional_is_exact() {
        let trade = Trade {
            venue: Venue::Binance,
            market: Market::Spot,
            symbol: Symbol::new("BTCUSDT", "BTC", "USDT"),
            id: "1".into(),
            sequence: Some(1),
            price: dec!(65000.10),
            qty: dec!(0.003),
            side: Side::Buy,
            exchange_ts_ms: 0,
            received_ts_ms: 0,
        };
        assert_eq!(trade.notional(), dec!(195.00030));
    }

    #[test]
    fn now_is_after_2026() {
        assert!(now_ms() > 1_767_225_600_000);
    }
}
