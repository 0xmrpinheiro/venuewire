//! OKX's v5 JSON messages, and their conversion to venuewire's types.
//!
//! Field names follow the OKX v5 docs (read 2026-12-06):
//! <https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel>
//! and <https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-trades-channel>.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, SeqAccess, Visitor};
use serde_json::value::RawValue;
use std::fmt;
use std::str::FromStr;
use venuewire_core::{BookDelta, BookSnapshot, Error, Level, Result};

/// Any message on a public connection: a channel push, or an event such as
/// the answer to a `subscribe` request, an error, or a notice.
#[derive(Debug, Deserialize)]
struct Message<'a> {
    event: Option<&'a str>,
    #[serde(borrow)]
    arg: Option<Arg<'a>>,
    action: Option<&'a str>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    code: Option<String>,
    msg: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Arg<'a> {
    channel: &'a str,
    #[serde(rename = "instId")]
    inst_id: Option<&'a str>,
}

/// What a message means to this crate.
#[derive(Debug)]
pub(crate) enum Push {
    /// The `books` channel: a full snapshot, or an update.
    Book { snapshot: bool, inst_id: String, book: BookData },
    /// The `trades` channel: one or more trades.
    Trades(Vec<TradeData>),
    /// An `error` event, such as a subscription to an unknown instrument.
    Refused { code: String, message: String },
    /// A `notice` event, such as `64008`: the connection closes soon for a
    /// service upgrade.
    Notice { code: String, message: String },
    /// Anything else: accepted requests, `pong`, other channels.
    Other,
}

/// The notice that the connection will close soon for a service upgrade.
pub(crate) const NOTICE_RECONNECT: &str = "64008";

/// One entry of a `books` push.
#[derive(Debug, Deserialize)]
pub(crate) struct BookData {
    pub(crate) bids: Vec<RawLevel>,
    pub(crate) asks: Vec<RawLevel>,
    /// Ms, as a string.
    pub(crate) ts: String,
    #[serde(rename = "seqId")]
    pub(crate) seq_id: u64,
    /// `-1` on snapshots.
    #[serde(rename = "prevSeqId")]
    pub(crate) prev_seq_id: i64,
}

/// A price level: `[price, size, deprecated, order count]`. Only the first two
/// are kept.
#[derive(Debug)]
pub(crate) struct RawLevel(String, String);

impl<'de> Deserialize<'de> for RawLevel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LevelVisitor;

        impl<'de> Visitor<'de> for LevelVisitor {
            type Value = RawLevel;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a level [price, size, ...]")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<RawLevel, A::Error> {
                let price =
                    seq.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
                let size =
                    seq.next_element()?.ok_or_else(|| de::Error::invalid_length(1, &self))?;
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(RawLevel(price, size))
            }
        }

        deserializer.deserialize_seq(LevelVisitor)
    }
}

/// One entry of a `trades` push: all fills of one taker order at one price.
#[derive(Debug, Deserialize)]
pub(crate) struct TradeData {
    #[serde(rename = "instId")]
    pub(crate) inst_id: String,
    /// The last trade id of the fills this entry adds up.
    #[serde(rename = "tradeId")]
    pub(crate) trade_id: String,
    pub(crate) px: String,
    pub(crate) sz: String,
    /// Taker side: `buy` or `sell`.
    pub(crate) side: String,
    /// Fill time, ms, as a string.
    pub(crate) ts: String,
    /// How many fills this entry adds up; their ids run up to `trade_id`.
    pub(crate) count: Option<String>,
}

/// The wrapper of every v5 REST answer.
#[derive(Debug, Deserialize)]
pub(crate) struct RestResponse<T> {
    pub(crate) code: String,
    #[serde(default)]
    pub(crate) msg: String,
    pub(crate) data: Option<Vec<T>>,
}

/// One entry of `GET /api/v5/public/instruments`.
#[derive(Debug, Deserialize)]
pub(crate) struct Instrument {
    #[serde(rename = "instId")]
    pub(crate) inst_id: String,
    #[serde(rename = "baseCcy")]
    pub(crate) base_ccy: String,
    #[serde(rename = "quoteCcy")]
    pub(crate) quote_ccy: String,
    pub(crate) state: String,
}

pub(crate) fn parse(text: &str) -> Result<Push> {
    if text == "pong" {
        return Ok(Push::Other);
    }
    let decode = |e: serde_json::Error| Error::Decode(format!("{e}: {}", preview(text)));
    let message: Message<'_> = serde_json::from_str(text).map_err(decode)?;

    match message.event {
        Some("error") => {
            return Ok(Push::Refused {
                code: message.code.unwrap_or_default(),
                message: message.msg.unwrap_or_default(),
            });
        }
        Some("notice") => {
            return Ok(Push::Notice {
                code: message.code.unwrap_or_default(),
                message: message.msg.unwrap_or_default(),
            });
        }
        Some(_) => return Ok(Push::Other),
        None => {}
    }
    let (Some(arg), Some(data)) = (message.arg, message.data) else {
        return Ok(Push::Other);
    };
    match arg.channel {
        "books" => {
            let snapshot = match message.action {
                Some("snapshot") => true,
                Some("update") => false,
                other => return Err(Error::Decode(format!("books push with action {other:?}"))),
            };
            let mut entries: Vec<BookData> = serde_json::from_str(data.get()).map_err(decode)?;
            if entries.len() != 1 {
                return Err(Error::Decode(format!("books push with {} entries", entries.len())));
            }
            let inst_id = arg.inst_id.unwrap_or_default().to_string();
            Ok(Push::Book { snapshot, inst_id, book: entries.remove(0) })
        }
        "trades" => Ok(Push::Trades(serde_json::from_str(data.get()).map_err(decode)?)),
        _ => Ok(Push::Other),
    }
}

pub(crate) fn decimal(text: &str) -> Result<Decimal> {
    Decimal::from_str(text).map_err(|e| Error::Decode(format!("bad number {text:?}: {e}")))
}

pub(crate) fn millis(text: &str) -> Result<i64> {
    text.parse().map_err(|e| Error::Decode(format!("bad timestamp {text:?}: {e}")))
}

fn levels(raw: &[RawLevel]) -> Result<Vec<Level>> {
    raw.iter()
        .map(|RawLevel(price, size)| Ok(Level::new(decimal(price)?, decimal(size)?)))
        .collect()
}

impl BookData {
    pub(crate) fn to_snapshot(&self) -> Result<BookSnapshot> {
        Ok(BookSnapshot {
            update_id: self.seq_id,
            bids: levels(&self.bids)?,
            asks: levels(&self.asks)?,
            exchange_ts_ms: millis(&self.ts)?,
        })
    }

    pub(crate) fn to_delta(&self) -> Result<BookDelta> {
        Ok(BookDelta {
            first_update_id: self.seq_id,
            final_update_id: self.seq_id,
            prev_update_id: u64::try_from(self.prev_seq_id).ok(),
            bids: levels(&self.bids)?,
            asks: levels(&self.asks)?,
            exchange_ts_ms: millis(&self.ts)?,
            // OKX deprecated the checksum on 2026-06-23; it is always 0 now.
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
    fn reads_a_book_update() {
        let text = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{"asks":[["43271.8","0.2","0","3"],["43288","0","0","0"]],"bids":[],"ts":"1796516525806","checksum":0,"seqId":86254360000,"prevSeqId":86254359943}]}"#;
        let Push::Book { snapshot, inst_id, book } = parse(text).unwrap() else { panic!() };
        assert!(!snapshot);
        assert_eq!(inst_id, "BTC-USDT");
        let delta = book.to_delta().unwrap();
        assert_eq!(delta.final_update_id, 86254360000);
        assert_eq!(delta.prev_update_id, Some(86254359943));
        assert_eq!(delta.exchange_ts_ms, 1796516525806);
        assert_eq!(
            delta.asks,
            [Level::new(dec!(43271.8), dec!(0.2)), Level::new(dec!(43288), dec!(0))]
        );
    }

    #[test]
    fn a_snapshot_has_no_previous_id() {
        let text = r#"{"arg":{"channel":"books","instId":"BTC-EUR"},"action":"snapshot","data":[{"asks":[["2","1","0","1"]],"bids":[["1","1","0","1"]],"ts":"1","checksum":0,"prevSeqId":-1,"seqId":10}]}"#;
        let Push::Book { snapshot, book, .. } = parse(text).unwrap() else { panic!() };
        assert!(snapshot);
        assert_eq!(book.to_delta().unwrap().prev_update_id, None);
        assert_eq!(book.to_snapshot().unwrap().update_id, 10);
    }

    #[test]
    fn reads_trades() {
        let text = r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"1100945909","px":"43262.8","sz":"0.00002329","side":"sell","ts":"1796516526047","count":"3","source":"0","seqId":86254360881}]}"#;
        let Push::Trades(trades) = parse(text).unwrap() else { panic!() };
        assert_eq!(trades.len(), 1);
        assert_eq!(
            (trades[0].trade_id.as_str(), trades[0].side.as_str(), trades[0].count.as_deref()),
            ("1100945909", "sell", Some("3"))
        );
    }

    #[test]
    fn tells_events_apart() {
        let error = r#"{"event":"error","code":"60018","msg":"Wrong URL or channel:books,instId:NOPE-USDT doesn't exist.","connId":"x"}"#;
        assert!(
            matches!(parse(error).unwrap(), Push::Refused { code, message } if code == "60018" && message.contains("NOPE"))
        );
        let notice = r#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","connId":"x"}"#;
        assert!(
            matches!(parse(notice).unwrap(), Push::Notice { code, .. } if code == NOTICE_RECONNECT)
        );
        let ack =
            r#"{"event":"subscribe","arg":{"channel":"books","instId":"BTC-USDT"},"connId":"x"}"#;
        assert!(matches!(parse(ack).unwrap(), Push::Other));
        assert!(matches!(parse("pong").unwrap(), Push::Other));
        let other = r#"{"arg":{"channel":"tickers","instId":"BTC-USDT"},"data":[{}]}"#;
        assert!(matches!(parse(other).unwrap(), Push::Other));
    }

    #[test]
    fn bad_messages_are_decode_errors() {
        assert!(matches!(parse("nope"), Err(Error::Decode(_))));
        let no_action = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"data":[{"asks":[],"bids":[],"ts":"1","seqId":1,"prevSeqId":0}]}"#;
        assert!(matches!(parse(no_action), Err(Error::Decode(_))));
        let short_level = r#"{"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update","data":[{"asks":[["1"]],"bids":[],"ts":"1","seqId":1,"prevSeqId":0}]}"#;
        assert!(matches!(parse(short_level), Err(Error::Decode(_))));
    }
}
