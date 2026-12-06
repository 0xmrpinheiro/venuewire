//! The OKX client against a fake OKX: recorded traffic from both sites in
//! `fixtures/okx/`, and handmade cases for gaps, restarts and reconnects.

mod common;

use common::*;
use rust_decimal_macros::dec;
use venuewire_core::{
    Channel, Desync, Error, Event, Level, OrderBook, ResyncCause, Side, Symbol, Venue,
};
use venuewire_okx::BookOptions;

/// Replays the recording of a site after the client subscribed, then holds.
fn replay(
    site: &'static str,
) -> impl Fn(u64, Ws) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
+ Send
+ Sync
+ 'static {
    move |_, mut ws| {
        Box::pin(async move {
            recv(&mut ws).await;
            for line in fixture(&format!("{site}-stream.jsonl")).lines() {
                send(&mut ws, line).await;
            }
            hold(ws).await;
        })
    }
}

fn recorded(site: &str, channel: &str) -> Vec<serde_json::Value> {
    fixture(&format!("{site}-stream.jsonl"))
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .filter(|m| m["arg"]["channel"] == channel && m.get("data").is_some())
        .collect()
}

/// The book a recording should give: the snapshot, then every update.
fn expected_book(site: &str, symbol: Symbol) -> OrderBook {
    let mut book = OrderBook::new(Venue::Okx, symbol);
    for message in recorded(site, "books") {
        let data = &message["data"][0];
        let (bids, asks) = (levels(&data["bids"]), levels(&data["asks"]));
        let seq = data["seqId"].as_u64().unwrap();
        let ts = data["ts"].as_str().unwrap().parse().unwrap();
        if message["action"] == "snapshot" {
            book.replace(&bids, &asks, seq, ts);
        } else {
            book.apply(&bids, &asks, seq, ts);
        }
    }
    book
}

fn levels(raw: &serde_json::Value) -> Vec<Level> {
    raw.as_array()
        .unwrap()
        .iter()
        .map(|l| {
            Level::new(
                l[0].as_str().unwrap().parse().unwrap(),
                l[1].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect()
}

async fn recorded_book_matches(site: &'static str, symbol: Symbol) {
    let (client, log) = start(replay(site), |_, _| None).await;
    let mut book =
        client.order_book_with(symbol.native(), BookOptions::default().depth(10)).await.unwrap();
    let expected = expected_book(site, symbol);

    let events = books_until(&mut book, expected.update_id()).await;
    for event in &events {
        let Event::Book(top) = event else { panic!("unexpected {event:?}") };
        if let (Some(bid), Some(ask)) = (top.best_bid(), top.best_ask()) {
            assert!(bid.price < ask.price, "crossed at {}", top.update_id);
        }
    }
    let Some(Event::Book(last)) = events.last() else { unreachable!() };
    assert_eq!(*last, expected.top(10));
    assert_eq!(log.ws(), ["/ws/v5/public"]);
}

#[tokio::test]
async fn the_recorded_global_book_matches_one_applied_by_hand() {
    recorded_book_matches("global", Symbol::new("BTC-USDT", "BTC", "USDT")).await;
}

#[tokio::test]
async fn the_recorded_eea_book_matches_one_applied_by_hand() {
    recorded_book_matches("eea", Symbol::new("BTC-EUR", "BTC", "EUR")).await;
}

#[tokio::test]
async fn recorded_trades_all_come_through_without_gaps() {
    let (client, _) = start(replay("global"), |_, _| None).await;
    let mut trades = client.trades(&["BTC-USDT"]).await.unwrap();
    let expected: Vec<String> = recorded("global", "trades")
        .iter()
        .flat_map(|m| m["data"].as_array().unwrap().clone())
        .map(|t| t["tradeId"].as_str().unwrap().to_string())
        .collect();
    assert!(expected.len() > 100, "the recording has trades");

    for id in expected {
        match next(&mut trades).await {
            Event::Trade(t) => {
                assert_eq!((t.venue, t.symbol.to_string()), (Venue::Okx, "BTC/USDT".into()));
                assert_eq!(t.id, id);
                assert_eq!(t.sequence, id.parse().ok());
                assert!(t.price > dec!(0) && t.qty > dec!(0));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn subscribes_with_the_documented_request() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (client, log) = start(
        move |_, mut ws| {
            let tx = tx.clone();
            async move {
                tx.send(recv(&mut ws).await).unwrap();
                hold(ws).await;
            }
        },
        |_, _| None,
    )
    .await;
    let _trades = client.trades(&["btc-usdt", "BTC-EUR"]).await.unwrap();
    let request = tokio::time::timeout(WAIT, rx.recv()).await.unwrap().unwrap();
    assert_eq!(
        request,
        r#"{"args":[{"channel":"trades","instId":"BTC-USDT"},{"channel":"trades","instId":"BTC-EUR"}],"op":"subscribe"}"#
    );
    assert_eq!(log.rest(), ["/api/v5/public/instruments?instType=SPOT"]);
}

#[tokio::test]
async fn a_gap_is_reported_and_a_fresh_snapshot_is_requested() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (client, _) = start(
        move |_, mut ws| {
            let tx = tx.clone();
            async move {
                recv(&mut ws).await;
                send(&mut ws, book("snapshot", -1, 10)).await;
                send(&mut ws, book("update", 10, 15)).await;
                // The update from 15 to 18 never comes.
                send(&mut ws, book("update", 18, 20)).await;
                // The client asks again; old updates may still come first.
                tx.send(recv(&mut ws).await).unwrap();
                tx.send(recv(&mut ws).await).unwrap();
                send(&mut ws, book("update", 20, 22)).await;
                send(&mut ws, book("snapshot", -1, 30)).await;
                send(&mut ws, book("update", 30, 31)).await;
                hold(ws).await;
            }
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTC-USDT").await.unwrap();

    books_until(&mut stream, 15).await;
    match next(&mut stream).await {
        Event::Gap(gap) => {
            assert_eq!((gap.channel, gap.expected, gap.received), (Channel::Book, 16, 19));
        }
        other => panic!("expected a gap, got {other:?}"),
    }
    match next(&mut stream).await {
        Event::Resynced { cause: ResyncCause::Desync(Desync::OutOfSequence { .. }), .. } => {}
        other => panic!("expected a resync, got {other:?}"),
    }
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 30));
    match next(&mut stream).await {
        Event::Book(top) => {
            assert_eq!(top.update_id, 31);
            assert_eq!(top.best_bid(), Some(Level::new(dec!(100), dec!(31))));
        }
        other => panic!("expected the book, got {other:?}"),
    }
    let unsubscribe = rx.recv().await.unwrap();
    let subscribe = rx.recv().await.unwrap();
    assert_eq!(
        unsubscribe,
        r#"{"args":[{"channel":"books","instId":"BTC-USDT"}],"op":"unsubscribe"}"#
    );
    assert_eq!(subscribe, r#"{"args":[{"channel":"books","instId":"BTC-USDT"}],"op":"subscribe"}"#);
}

#[tokio::test]
async fn keep_alives_and_a_restarted_sequence_are_not_gaps() {
    let (client, _) = start(
        |_, mut ws| async move {
            recv(&mut ws).await;
            send(&mut ws, book("snapshot", -1, 10)).await;
            send(&mut ws, keep_alive(10)).await;
            // Maintenance restarted the sequence.
            send(&mut ws, book("update", 10, 3)).await;
            send(&mut ws, book("update", 3, 5)).await;
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTC-USDT").await.unwrap();

    // The keep-alive changes nothing, so it is not shown.
    for id in [10, 3, 5] {
        assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == id));
    }
}

#[tokio::test]
async fn a_snapshot_okx_sends_on_its_own_is_reported() {
    let (client, _) = start(
        |_, mut ws| async move {
            recv(&mut ws).await;
            send(&mut ws, book("snapshot", -1, 10)).await;
            send(&mut ws, book("update", 10, 11)).await;
            send(&mut ws, book("snapshot", -1, 50)).await;
            send(&mut ws, book("update", 50, 51)).await;
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTC-USDT").await.unwrap();

    books_until(&mut stream, 11).await;
    assert!(matches!(
        next(&mut stream).await,
        Event::Resynced { cause: ResyncCause::VenueSnapshot, .. }
    ));
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 50));
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 51));
}

#[tokio::test]
async fn a_reconnect_rebuilds_the_book_and_says_so() {
    let (client, _) = start(
        |n, mut ws| async move {
            recv(&mut ws).await;
            if n == 1 {
                send(&mut ws, book("snapshot", -1, 10)).await;
                send(&mut ws, book("update", 10, 11)).await;
                let _ = ws.close(None).await;
            } else {
                send(&mut ws, book("snapshot", -1, 50)).await;
                hold(ws).await;
            }
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTC-USDT").await.unwrap();

    books_until(&mut stream, 11).await;
    assert_eq!(next(&mut stream).await, Event::Reconnected { venue: Venue::Okx, connection: 2 });
    assert!(matches!(
        next(&mut stream).await,
        Event::Resynced { cause: ResyncCause::Reconnect, .. }
    ));
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 50));
}

#[tokio::test]
async fn missed_fills_are_reported_before_the_next_trade() {
    let (client, _) = start(
        |_, mut ws| async move {
            recv(&mut ws).await;
            // Fills 1, 2 to 4 (three in one trade), then 7 and 8.
            for (id, count) in [(1, 1), (4, 3), (8, 2)] {
                send(&mut ws, trade(id, count)).await;
            }
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut trades = client.trades(&["BTC-USDT"]).await.unwrap();

    for id in ["1", "4"] {
        assert!(matches!(next(&mut trades).await, Event::Trade(t) if t.id == id));
    }
    match next(&mut trades).await {
        Event::Gap(gap) => {
            assert_eq!((gap.channel, gap.expected, gap.received), (Channel::Trades, 5, 7));
            assert_eq!(gap.missing(), 2);
        }
        other => panic!("expected a gap, got {other:?}"),
    }
    match next(&mut trades).await {
        Event::Trade(t) => {
            assert_eq!((t.id.as_str(), t.side), ("8", Side::Buy));
            assert_eq!(t.notional(), dec!(25.125));
        }
        other => panic!("expected a trade, got {other:?}"),
    }
}

#[tokio::test]
async fn a_shutdown_notice_moves_to_a_new_connection() {
    let (client, log) = start(
        |n, mut ws| async move {
            recv(&mut ws).await;
            if n == 1 {
                send(&mut ws, trade(1, 1)).await;
                send(&mut ws, r#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","connId":"x"}"#).await;
            } else {
                send(&mut ws, trade(2, 1)).await;
            }
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut trades = client.trades(&["BTC-USDT"]).await.unwrap();

    assert!(matches!(next(&mut trades).await, Event::Trade(t) if t.id == "1"));
    assert_eq!(next(&mut trades).await, Event::Reconnected { venue: Venue::Okx, connection: 2 });
    // Trade 2 follows trade 1, so the reconnect lost nothing.
    assert!(matches!(next(&mut trades).await, Event::Trade(t) if t.id == "2"));
    assert_eq!(log.ws().len(), 2);
}

#[tokio::test]
async fn a_refused_subscription_is_an_error_item() {
    let (client, _) = start(
        |_, mut ws| async move {
            recv(&mut ws).await;
            send(&mut ws, r#"{"event":"error","code":"60018","msg":"Wrong URL or channel:books,instId:BTC-USDT doesn't exist.","connId":"x"}"#).await;
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTC-USDT").await.unwrap();
    match tokio::time::timeout(WAIT, futures_util::StreamExt::next(&mut stream)).await {
        Ok(Some(Err(Error::Protocol(message)))) => {
            assert!(message.contains("doesn't exist. (code 60018)"), "{message}");
        }
        other => panic!("expected a protocol error, got {other:?}"),
    }
}

#[tokio::test]
async fn instruments_must_be_listed() {
    let (client, log) = start(|_, ws| hold(ws), |_, _| None).await;
    // The fake lists BTC-USDT and BTC-EUR only.
    let error = client.order_book("BTCUSDT").await.unwrap_err();
    assert!(matches!(&error, Error::Unsupported(m) if m.contains("BTCUSDT")), "{error}");
    let error = client.trades(&["BTC-USDT", "ETH-USDT"]).await.unwrap_err();
    assert!(matches!(&error, Error::Unsupported(m) if m.contains("ETH-USDT")), "{error}");
    assert_eq!(log.rest_calls("/api/v5/public/instruments"), 2);
    assert!(log.ws().is_empty());
}
