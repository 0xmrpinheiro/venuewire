//! The task behind [`Client::trades`](crate::Client::trades).

use crate::wire::{NOTICE_RECONNECT, Push, TradeData, decimal, millis, parse};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::debug;
use venuewire_core::continuity::{Continuity, Finding};
use venuewire_core::ws::{DisconnectReason, WsConnection, WsEvent};
use venuewire_core::{
    Channel, Error, Event, Market, Result, Side, StreamGap, Symbol, Trade, Venue, now_ms,
};

type Tx = mpsc::Sender<Result<Event>>;

/// Turns trade pushes into events until the receiver is dropped.
pub(crate) async fn run(mut ws: WsConnection, symbols: Vec<Symbol>, tx: Tx) {
    let mut continuity = Continuity::new(symbols.iter().map(|s| s.native().to_string()));
    let symbols: HashMap<String, Symbol> =
        symbols.into_iter().map(|s| (s.native().to_string(), s)).collect();

    while let Some(event) = ws.next_event().await {
        let items: Vec<Result<Event>> = match event {
            WsEvent::Connected { connection } => {
                continuity.new_connection();
                if connection > 1 {
                    vec![Ok(Event::Reconnected { venue: Venue::Okx, connection })]
                } else {
                    vec![]
                }
            }
            WsEvent::Disconnected { reason: DisconnectReason::Stale, .. } => {
                vec![Ok(Event::Stale { venue: Venue::Okx })]
            }
            WsEvent::ConnectFailed { error, .. } => {
                vec![Err(Error::Connect { url: "OKX trade stream".into(), message: error })]
            }
            WsEvent::Text(text) => match parse(&text) {
                Ok(Push::Trades(trades)) => {
                    trades.iter().flat_map(|t| on_trade(t, &symbols, &mut continuity)).collect()
                }
                Ok(Push::Refused { code, message }) => {
                    vec![Err(Error::Protocol(format!(
                        "OKX refused a request: {message} (code {code})"
                    )))]
                }
                Ok(Push::Notice { code, message }) => {
                    if code == NOTICE_RECONNECT {
                        debug!(%message, "OKX announced a disconnect; reconnecting now");
                        let _ = ws.reconnect();
                    } else {
                        debug!(%code, %message, "OKX notice");
                    }
                    vec![]
                }
                Ok(_) => vec![],
                Err(e) => vec![Err(e)],
            },
            _ => vec![],
        };
        for item in items {
            if tx.send(item).await.is_err() {
                return;
            }
        }
    }
}

fn on_trade(
    t: &TradeData,
    symbols: &HashMap<String, Symbol>,
    continuity: &mut Continuity<String>,
) -> Vec<Result<Event>> {
    let Some(symbol) = symbols.get(&t.inst_id) else {
        debug!(symbol = %t.inst_id, "trade for an instrument not asked for");
        return vec![];
    };
    let trade = match to_trade(t, symbol) {
        Ok(trade) => trade,
        Err(e) => return vec![Err(e)],
    };
    let mut items = Vec::with_capacity(2);
    if let Some(last) = trade.sequence {
        // The fills of this trade have the ids `last - count + 1 ..= last`.
        let count = t.count.as_deref().and_then(|c| c.parse::<u64>().ok()).unwrap_or(1).max(1);
        let first = last.saturating_sub(count - 1);
        match continuity.check(&t.inst_id, first, last) {
            Some(Finding::Gap(gap)) => items.push(Ok(Event::Gap(StreamGap {
                venue: Venue::Okx,
                symbol: symbol.clone(),
                channel: Channel::Trades,
                expected: gap.expected,
                received: gap.received,
                across_reconnect: gap.across_reconnect,
            }))),
            Some(other) => debug!(?other, "trade id not checked"),
            None => {}
        }
    }
    items.push(Ok(Event::Trade(trade)));
    items
}

fn to_trade(t: &TradeData, symbol: &Symbol) -> Result<Trade> {
    let side = match t.side.as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        other => return Err(Error::Decode(format!("trade side {other:?}"))),
    };
    Ok(Trade {
        venue: Venue::Okx,
        market: Market::Spot,
        symbol: symbol.clone(),
        id: t.trade_id.clone(),
        sequence: t.trade_id.parse().ok(),
        price: decimal(&t.px)?,
        qty: decimal(&t.sz)?,
        side,
        exchange_ts_ms: millis(&t.ts)?,
        received_ts_ms: now_ms(),
    })
}
