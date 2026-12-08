//! Bybit's V5 JSON messages, and their conversion to venuewire's types.
//!
//! Field names follow the Bybit V5 docs (read 2026-12-06):
//! <https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook> and
//! <https://bybit-exchange.github.io/docs/v5/websocket/public/trade>.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::str::FromStr;
use venuewire_core::{BookDelta, BookSnapshot, Error, Level, Result};

/// Any message on a public connection: a topic push, or the answer to a
/// `subscribe`, `unsubscribe` or `ping` request.
#[derive(Debug, Deserialize)]
pub(crate) struct Message<'a> {
    pub(crate) topic: Option<&'a str>,
    #[serde(rename = "type")]
    pub(crate) kind: Option<&'a str>,
    pub(crate) ts: Option<i64>,
    /// The matching engine's time, on order-book pushes.
    pub(crate) cts: Option<i64>,
    #[serde(borrow)]
    pub(crate) data: Option<&'a RawValue>,
    pub(crate) success: Option<bool>,
    pub(crate) ret_msg: Option<String>,
    pub(crate) op: Option<String>,
}

/// What a message means to this crate.
#[derive(Debug)]
pub(crate) enum Push {
    /// `orderbook.{depth}.{symbol}`.
    Book { snapshot: bool, book: BookData, ts: i64 },
    /// `publicTrade.{symbol}`: one or more trades.
    Trades(Vec<TradeData>),
    /// A refused request, such as a subscription to an unknown symbol.
    Refused { op: String, message: String },
    /// Anything else: accepted requests, pongs, other topics.
    Other,
}

/// The `data` of an order-book push.
#[derive(Debug, Deserialize)]
pub(crate) struct BookData {
    #[serde(rename = "s")]
    pub(crate) symbol: String,
    #[serde(rename = "b")]
    pub(crate) bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    pub(crate) asks: Vec<[String; 2]>,
    /// Update id. `1` means the service restarted and this is a new snapshot.
    pub(crate) u: u64,
}

/// One trade of a `publicTrade` push.
#[derive(Debug, Deserialize)]
pub(crate) struct TradeData {
    #[serde(rename = "s")]
    pub(crate) symbol: String,
    /// Trade id. Numeric, but not one by one per symbol.
    #[serde(rename = "i")]
    pub(crate) id: String,
    /// Fill time, ms.
    #[serde(rename = "T")]
    pub(crate) time: i64,
    #[serde(rename = "p")]
    pub(crate) price: String,
    #[serde(rename = "v")]
    pub(crate) qty: String,
    /// Taker side: `Buy` or `Sell`.
    #[serde(rename = "S")]
    pub(crate) side: String,
}

/// `GET /v5/market/instruments-info`, and the wrapper of every V5 REST answer.
#[derive(Debug, Deserialize)]
pub(crate) struct RestResponse<T> {
    #[serde(rename = "retCode")]
    pub(crate) ret_code: i64,
    #[serde(rename = "retMsg")]
    pub(crate) ret_msg: String,
    pub(crate) result: Option<T>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct InstrumentList {
    pub(crate) list: Vec<Instrument>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Instrument {
    pub(crate) symbol: String,
    #[serde(rename = "baseCoin")]
    pub(crate) base_coin: String,
    #[serde(rename = "quoteCoin")]
    pub(crate) quote_coin: String,
    pub(crate) status: String,
}

pub(crate) fn parse(text: &str) -> Result<Push> {
    let decode = |e: serde_json::Error| Error::Decode(format!("{e}: {}", preview(text)));
    let message: Message<'_> = serde_json::from_str(text).map_err(decode)?;

    if message.success == Some(false) {
        return Ok(Push::Refused {
            op: message.op.unwrap_or_default(),
            message: message.ret_msg.unwrap_or_default(),
        });
    }
    let (Some(topic), Some(data)) = (message.topic, message.data) else {
        return Ok(Push::Other);
    };
    if topic.starts_with("orderbook.") {
        let book: BookData = serde_json::from_str(data.get()).map_err(decode)?;
        let snapshot = match message.kind {
            Some("snapshot") => true,
            Some("delta") => false,
            other => return Err(Error::Decode(format!("order-book push of type {other:?}"))),
        };
        let ts = message.cts.or(message.ts).unwrap_or(0);
        Ok(Push::Book { snapshot, book, ts })
    } else if topic.starts_with("publicTrade.") {
        Ok(Push::Trades(serde_json::from_str(data.get()).map_err(decode)?))
    } else {
        Ok(Push::Other)
    }
}

pub(crate) fn decimal(text: &str) -> Result<Decimal> {
    Decimal::from_str(text).map_err(|e| Error::Decode(format!("bad number {text:?}: {e}")))
}

fn levels(raw: &[[String; 2]]) -> Result<Vec<Level>> {
    raw.iter().map(|[price, qty]| Ok(Level::new(decimal(price)?, decimal(qty)?))).collect()
}

impl BookData {
    pub(crate) fn to_snapshot(&self, ts: i64) -> Result<BookSnapshot> {
        Ok(BookSnapshot {
            update_id: self.u,
            bids: levels(&self.bids)?,
            asks: levels(&self.asks)?,
            exchange_ts_ms: ts,
        })
    }

    pub(crate) fn to_delta(&self, ts: i64) -> Result<BookDelta> {
        Ok(BookDelta {
            first_update_id: self.u,
            final_update_id: self.u,
            prev_update_id: None,
            bids: levels(&self.bids)?,
            asks: levels(&self.asks)?,
            exchange_ts_ms: ts,
            checksum: None,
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
    fn reads_an_order_book_delta() {
        let text = r#"{"topic":"orderbook.50.BTCUSDT","ts":1796515375200,"type":"delta","data":{"s":"BTCUSDT","b":[],"a":[["43271.8","0.203237"],["43288","0"]],"u":10521046,"seq":120283660784},"cts":1796515375197}"#;
        let Push::Book { snapshot, book, ts } = parse(text).unwrap() else { panic!() };
        assert!(!snapshot);
        assert_eq!(ts, 1796515375197, "the matching engine's time");
        let delta = book.to_delta(ts).unwrap();
        assert_eq!((delta.first_update_id, delta.final_update_id), (10521046, 10521046));
        assert_eq!(
            delta.asks,
            [Level::new(dec!(43271.8), dec!(0.203237)), Level::new(dec!(43288), dec!(0))]
        );
    }

    #[test]
    fn reads_trades() {
        let text = r#"{"topic":"publicTrade.BTCUSDT","ts":1796515375290,"type":"snapshot","data":[{"i":"2290000001296573848","T":1796515375289,"p":"43261.1","v":"0.007327","S":"Sell","seq":120283660900,"s":"BTCUSDT","BT":false,"RPI":false}]}"#;
        let Push::Trades(trades) = parse(text).unwrap() else { panic!() };
        assert_eq!(trades.len(), 1);
        assert_eq!(
            (trades[0].id.as_str(), trades[0].side.as_str()),
            ("2290000001296573848", "Sell")
        );
    }

    #[test]
    fn tells_refusals_from_other_answers() {
        let refused = r#"{"success":false,"ret_msg":"Invalid symbol :[orderbook.50.NOPE]","conn_id":"x","op":"subscribe"}"#;
        assert!(
            matches!(parse(refused).unwrap(), Push::Refused { op, message } if op == "subscribe" && message.contains("NOPE"))
        );
        let pong = r#"{"success":true,"ret_msg":"pong","conn_id":"x","op":"ping"}"#;
        assert!(matches!(parse(pong).unwrap(), Push::Other));
        let other = r#"{"topic":"tickers.BTCUSDT","type":"snapshot","data":{}}"#;
        assert!(matches!(parse(other).unwrap(), Push::Other));
    }

    #[test]
    fn bad_messages_are_decode_errors() {
        assert!(matches!(parse("nope"), Err(Error::Decode(_))));
        let no_type =
            r#"{"topic":"orderbook.50.BTCUSDT","data":{"s":"BTCUSDT","b":[],"a":[],"u":1}}"#;
        assert!(matches!(parse(no_type), Err(Error::Decode(_))));
    }
}
