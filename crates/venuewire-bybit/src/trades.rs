//! The task behind [`Client::trades`](crate::Client::trades).

use crate::wire::{Push, TradeData, decimal, parse};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::debug;
use venuewire_core::ws::{DisconnectReason, WsConnection, WsEvent};
use venuewire_core::{Error, Event, Market, Result, Side, Symbol, Trade, Venue, now_ms};

type Tx = mpsc::Sender<Result<Event>>;

/// Turns trade pushes into events until the receiver is dropped.
pub(crate) async fn run(mut ws: WsConnection, symbols: Vec<Symbol>, tx: Tx) {
    let symbols: HashMap<String, Symbol> =
        symbols.into_iter().map(|s| (s.native().to_string(), s)).collect();

    while let Some(event) = ws.next_event().await {
        let items: Vec<Result<Event>> = match event {
            WsEvent::Connected { connection } if connection > 1 => {
                vec![Ok(Event::Reconnected { venue: Venue::Bybit, connection })]
            }
            WsEvent::Disconnected { reason: DisconnectReason::Stale, .. } => {
                vec![Ok(Event::Stale { venue: Venue::Bybit })]
            }
            WsEvent::ConnectFailed { error, .. } => {
                vec![Err(Error::Connect { url: "Bybit trade stream".into(), message: error })]
            }
            WsEvent::Text(text) => match parse(&text) {
                Ok(Push::Trades(trades)) => trades
                    .iter()
                    .filter_map(|t| match symbols.get(&t.symbol) {
                        Some(symbol) => Some(to_trade(t, symbol).map(Event::Trade)),
                        None => {
                            debug!(symbol = %t.symbol, "trade for a symbol not asked for");
                            None
                        }
                    })
                    .collect(),
                Ok(Push::Refused { op, message }) => {
                    vec![Err(Error::Protocol(format!("Bybit refused {op}: {message}")))]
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

fn to_trade(t: &TradeData, symbol: &Symbol) -> Result<Trade> {
    let side = match t.side.as_str() {
        "Buy" => Side::Buy,
        "Sell" => Side::Sell,
        other => return Err(Error::Decode(format!("trade side {other:?}"))),
    };
    Ok(Trade {
        venue: Venue::Bybit,
        market: Market::Spot,
        symbol: symbol.clone(),
        id: t.id.clone(),
        // Bybit's trade ids are not one by one per symbol.
        sequence: None,
        price: decimal(&t.price)?,
        qty: decimal(&t.qty)?,
        side,
        exchange_ts_ms: t.time,
        received_ts_ms: now_ms(),
    })
}
