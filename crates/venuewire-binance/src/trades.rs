//! The task behind [`Client::trades`](crate::Client::trades).

use crate::wire::{StreamEvent, TradeMsg, decimal, parse_event};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::debug;
use venuewire_core::continuity::{Continuity, Finding};
use venuewire_core::ws::{DisconnectReason, WsConnection, WsEvent};
use venuewire_core::{
    Channel, Error, Event, Market, Result, Side, StreamGap, Symbol, Trade, Venue, now_ms,
};

type Tx = mpsc::Sender<Result<Event>>;

/// Turns trade messages into events until the receiver is dropped.
pub(crate) async fn run(mut ws: WsConnection, symbols: Vec<Symbol>, tx: Tx) {
    let mut continuity = Continuity::new(symbols.iter().map(|s| s.native().to_string()));
    let symbols: HashMap<String, Symbol> =
        symbols.into_iter().map(|s| (s.native().to_string(), s)).collect();

    while let Some(event) = ws.next_event().await {
        let items = match event {
            WsEvent::Connected { connection } => {
                continuity.new_connection();
                if connection > 1 {
                    vec![Ok(Event::Reconnected { venue: Venue::Binance, connection })]
                } else {
                    vec![]
                }
            }
            WsEvent::Disconnected { reason: DisconnectReason::Stale, .. } => {
                vec![Ok(Event::Stale { venue: Venue::Binance })]
            }
            WsEvent::Disconnected { .. } => vec![],
            WsEvent::ConnectFailed { error, .. } => {
                vec![Err(Error::Connect { url: "Binance trade stream".into(), message: error })]
            }
            WsEvent::Text(text) => match parse_event(&text) {
                Ok(StreamEvent::Trade(msg)) => on_trade(msg, &symbols, &mut continuity),
                Ok(StreamEvent::ServerShutdown) => {
                    debug!("Binance announced a shutdown; reconnecting now");
                    let _ = ws.reconnect();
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
    msg: TradeMsg,
    symbols: &HashMap<String, Symbol>,
    continuity: &mut Continuity<String>,
) -> Vec<Result<Event>> {
    let Some(symbol) = symbols.get(&msg.symbol) else {
        debug!(symbol = %msg.symbol, "trade for a symbol not asked for");
        return vec![];
    };
    let trade = match to_trade(&msg, symbol) {
        Ok(trade) => trade,
        Err(e) => return vec![Err(e)],
    };
    let mut items = Vec::with_capacity(2);
    match continuity.check(&msg.symbol, msg.id, msg.id) {
        Some(Finding::Gap(gap)) => items.push(Ok(Event::Gap(StreamGap {
            venue: Venue::Binance,
            symbol: symbol.clone(),
            channel: Channel::Trades,
            expected: gap.expected,
            received: gap.received,
            across_reconnect: gap.across_reconnect,
        }))),
        Some(other) => debug!(?other, "trade id not checked"),
        None => {}
    }
    items.push(Ok(Event::Trade(trade)));
    items
}

fn to_trade(msg: &TradeMsg, symbol: &Symbol) -> Result<Trade> {
    Ok(Trade {
        venue: Venue::Binance,
        market: Market::Spot,
        symbol: symbol.clone(),
        id: msg.id.to_string(),
        sequence: Some(msg.id),
        price: decimal(&msg.price)?,
        qty: decimal(&msg.qty)?,
        // The buyer was the maker, so the taker sold.
        side: if msg.buyer_is_maker { Side::Sell } else { Side::Buy },
        exchange_ts_ms: msg.trade_time,
        received_ts_ms: now_ms(),
    })
}
