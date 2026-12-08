//! Binance's JSON messages, and their conversion to venuewire's types.
//!
//! Field names follow the Binance Spot docs (read 2026-12-05):
//! <https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams>.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::str::FromStr;
use venuewire_core::{BookDelta, BookSnapshot, Error, Level, Result};

/// A message of a combined stream: `{"stream": "...", "data": {...}}`.
#[derive(Debug, Deserialize)]
struct Combined<'a> {
    #[serde(borrow)]
    data: &'a RawValue,
}

/// The events this crate reads, by their `e` field.
#[derive(Debug, Deserialize)]
#[serde(tag = "e")]
pub(crate) enum StreamEvent {
    #[serde(rename = "trade")]
    Trade(TradeMsg),
    #[serde(rename = "depthUpdate")]
    Depth(DepthMsg),
    /// Sent 10 minutes before the server closes the connection.
    #[serde(rename = "serverShutdown")]
    ServerShutdown,
    #[serde(other)]
    Other,
}

/// `<symbol>@trade`.
#[derive(Debug, Deserialize)]
pub(crate) struct TradeMsg {
    /// Symbol, upper case.
    #[serde(rename = "s")]
    pub(crate) symbol: String,
    /// Trade id, one by one per symbol.
    #[serde(rename = "t")]
    pub(crate) id: u64,
    #[serde(rename = "p")]
    pub(crate) price: String,
    #[serde(rename = "q")]
    pub(crate) qty: String,
    /// Trade time, ms.
    #[serde(rename = "T")]
    pub(crate) trade_time: i64,
    /// Whether the buyer was the maker; then the taker sold.
    #[serde(rename = "m")]
    pub(crate) buyer_is_maker: bool,
}

/// `<symbol>@depth` and `<symbol>@depth@100ms`.
#[derive(Debug, Deserialize)]
pub(crate) struct DepthMsg {
    /// Event time, ms.
    #[serde(rename = "E")]
    pub(crate) event_time: i64,
    /// Symbol, upper case.
    #[serde(rename = "s")]
    pub(crate) symbol: String,
    #[serde(rename = "U")]
    pub(crate) first_update_id: u64,
    #[serde(rename = "u")]
    pub(crate) final_update_id: u64,
    #[serde(rename = "b")]
    pub(crate) bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    pub(crate) asks: Vec<[String; 2]>,
}

/// `GET /api/v3/depth`.
#[derive(Debug, Deserialize)]
pub(crate) struct DepthSnapshot {
    #[serde(rename = "lastUpdateId")]
    pub(crate) last_update_id: u64,
    pub(crate) bids: Vec<[String; 2]>,
    pub(crate) asks: Vec<[String; 2]>,
}

/// `GET /api/v3/exchangeInfo`.
#[derive(Debug, Deserialize)]
pub(crate) struct ExchangeInfo {
    pub(crate) symbols: Vec<SymbolInfo>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SymbolInfo {
    pub(crate) symbol: String,
    pub(crate) status: String,
    #[serde(rename = "baseAsset")]
    pub(crate) base_asset: String,
    #[serde(rename = "quoteAsset")]
    pub(crate) quote_asset: String,
}

/// The body of a REST error: `{"code": -1121, "msg": "Invalid symbol."}`.
#[derive(Debug, Deserialize)]
pub(crate) struct ApiError {
    pub(crate) code: i64,
    pub(crate) msg: String,
}

/// Read a stream message, combined (`{"stream":..,"data":..}`) or raw.
pub(crate) fn parse_event(text: &str) -> Result<StreamEvent> {
    let decode = |e: serde_json::Error| Error::Decode(format!("{e}: {}", preview(text)));
    let data = match serde_json::from_str::<Combined<'_>>(text) {
        Ok(combined) => combined.data.get(),
        Err(_) => text,
    };
    serde_json::from_str(data).map_err(decode)
}

pub(crate) fn decimal(text: &str) -> Result<Decimal> {
    Decimal::from_str(text).map_err(|e| Error::Decode(format!("bad number {text:?}: {e}")))
}

pub(crate) fn levels(raw: &[[String; 2]]) -> Result<Vec<Level>> {
    raw.iter().map(|[price, qty]| Ok(Level::new(decimal(price)?, decimal(qty)?))).collect()
}

impl DepthMsg {
    pub(crate) fn to_delta(&self) -> Result<BookDelta> {
        Ok(BookDelta {
            first_update_id: self.first_update_id,
            final_update_id: self.final_update_id,
            prev_update_id: None,
            bids: levels(&self.bids)?,
            asks: levels(&self.asks)?,
            exchange_ts_ms: self.event_time,
            checksum: None,
        })
    }
}

impl DepthSnapshot {
    pub(crate) fn to_snapshot(&self) -> Result<BookSnapshot> {
        Ok(BookSnapshot {
            update_id: self.last_update_id,
            bids: levels(&self.bids)?,
            asks: levels(&self.asks)?,
            exchange_ts_ms: 0,
        })
    }
}

/// The start of a message, for error texts.
pub(crate) fn preview(text: &str) -> &str {
    match text.char_indices().nth(120) {
        Some((end, _)) => &text[..end],
        None => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn reads_a_combined_trade() {
        let text = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1672515782136,"s":"BTCUSDT","t":12345,"p":"65000.10","q":"0.00100000","T":1672515782135,"m":true,"M":true}}"#;
        let StreamEvent::Trade(trade) = parse_event(text).unwrap() else { panic!() };
        assert_eq!((trade.symbol.as_str(), trade.id), ("BTCUSDT", 12345));
        assert_eq!(decimal(&trade.price).unwrap(), dec!(65000.10));
        assert_eq!(trade.trade_time, 1672515782135);
        assert!(trade.buyer_is_maker);
    }

    #[test]
    fn reads_a_raw_depth_update() {
        let text = r#"{"e":"depthUpdate","E":1672515782136,"s":"BNBBTC","U":157,"u":160,"b":[["0.0024","10"]],"a":[["0.0026","100"],["0.0027","0"]]}"#;
        let StreamEvent::Depth(depth) = parse_event(text).unwrap() else { panic!() };
        let delta = depth.to_delta().unwrap();
        assert_eq!((delta.first_update_id, delta.final_update_id), (157, 160));
        assert_eq!(delta.bids, [Level::new(dec!(0.0024), dec!(10))]);
        assert_eq!(delta.asks[1], Level::new(dec!(0.0027), dec!(0)));
    }

    #[test]
    fn knows_the_shutdown_notice_and_skips_other_events() {
        let shutdown = r#"{"e":"serverShutdown","E":1,"T":2}"#;
        assert!(matches!(parse_event(shutdown).unwrap(), StreamEvent::ServerShutdown));
        let wrapped = r#"{"stream":"x","data":{"e":"serverShutdown","E":1,"T":2}}"#;
        assert!(matches!(parse_event(wrapped).unwrap(), StreamEvent::ServerShutdown));
        let other = r#"{"stream":"btcusdt@kline_1m","data":{"e":"kline","E":1}}"#;
        assert!(matches!(parse_event(other).unwrap(), StreamEvent::Other));
    }

    #[test]
    fn bad_messages_are_decode_errors() {
        assert!(matches!(parse_event("not json"), Err(Error::Decode(_))));
        assert!(matches!(parse_event(r#"{"result":null,"id":1}"#), Err(Error::Decode(_))));
        assert!(matches!(decimal("1e5x"), Err(Error::Decode(_))));
    }

    #[test]
    fn reads_a_snapshot() {
        let text = r#"{"lastUpdateId":1027024,"bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]}"#;
        let snapshot: DepthSnapshot = serde_json::from_str(text).unwrap();
        let snapshot = snapshot.to_snapshot().unwrap();
        assert_eq!(snapshot.update_id, 1027024);
        assert_eq!(snapshot.asks, [Level::new(dec!(4.000002), dec!(12))]);
    }
}
