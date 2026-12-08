//! The Bybit client against a fake Bybit: recorded traffic from both sites in
//! `fixtures/bybit/`, and handmade cases for gaps, restarts and reconnects.

mod common;

use common::*;
use rust_decimal_macros::dec;
use venuewire_bybit::BookOptions;
use venuewire_core::{Channel, Desync, Error, Event, Level, OrderBook, ResyncCause, Symbol, Venue};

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

/// The book a recording should give: each snapshot, then the deltas after it.
fn expected_book(site: &str, symbol: Symbol) -> OrderBook {
    let mut book = OrderBook::new(Venue::Bybit, symbol);
    for line in fixture(&format!("{site}-stream.jsonl")).lines() {
        let message: serde_json::Value = serde_json::from_str(line).unwrap();
        if !message["topic"].as_str().unwrap_or_default().starts_with("orderbook") {
            continue;
        }
        let data = &message["data"];
        let (bids, asks) = (levels(&data["b"]), levels(&data["a"]));
        let (u, ts) = (data["u"].as_u64().unwrap(), message["cts"].as_i64().unwrap());
        if message["type"] == "snapshot" {
            book.replace(&bids, &asks, u, ts);
        } else {
            book.apply(&bids, &asks, u, ts);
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
    assert_eq!(log.ws(), ["/v5/public/spot"]);
}

#[tokio::test]
async fn the_recorded_global_book_matches_one_applied_by_hand() {
    recorded_book_matches("global", Symbol::new("BTCUSDT", "BTC", "USDT")).await;
}

#[tokio::test]
async fn the_recorded_eu_book_matches_one_applied_by_hand() {
    recorded_book_matches("eu", Symbol::new("BTCEUR", "BTC", "EUR")).await;
}

#[tokio::test]
async fn recorded_trades_all_come_through() {
    let (client, _) = start(replay("global"), |_, _| None).await;
    let mut trades = client.trades(&["BTCUSDT"]).await.unwrap();
    let expected: usize = fixture("global-stream.jsonl")
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .filter(|m| m["topic"].as_str().unwrap_or_default().starts_with("publicTrade"))
        .map(|m| m["data"].as_array().unwrap().len())
        .sum();
    assert!(expected > 0, "the recording has trades");

    for _ in 0..expected {
        match next(&mut trades).await {
            Event::Trade(t) => {
                assert_eq!((t.venue, t.symbol.to_string()), (Venue::Bybit, "BTC/USDT".into()));
                assert_eq!(t.sequence, None);
                assert!(t.price > dec!(0) && t.qty > dec!(0));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn subscribes_with_the_documented_request() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (client, _) = start(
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
    let _trades = client.trades(&["btcusdt", "BTCEUR"]).await.unwrap();
    let request = tokio::time::timeout(WAIT, rx.recv()).await.unwrap().unwrap();
    assert_eq!(
        request,
        r#"{"args":["publicTrade.BTCUSDT","publicTrade.BTCEUR"],"op":"subscribe"}"#
    );
}

#[tokio::test]
async fn a_gap_is_reported_and_a_fresh_snapshot_is_requested() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (client, _) = start(
        move |_, mut ws| {
            let tx = tx.clone();
            async move {
                recv(&mut ws).await;
                send(&mut ws, book("snapshot", 10)).await;
                send(&mut ws, book("delta", 11)).await;
                send(&mut ws, book("delta", 12)).await;
                // 13 and 14 never come.
                send(&mut ws, book("delta", 15)).await;
                // The client asks again; old deltas may still come first.
                tx.send(recv(&mut ws).await).unwrap();
                tx.send(recv(&mut ws).await).unwrap();
                send(&mut ws, book("delta", 16)).await;
                send(&mut ws, book("snapshot", 20)).await;
                send(&mut ws, book("delta", 21)).await;
                hold(ws).await;
            }
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTCUSDT").await.unwrap();

    books_until(&mut stream, 12).await;
    match next(&mut stream).await {
        Event::Gap(gap) => {
            assert_eq!((gap.channel, gap.expected, gap.received), (Channel::Book, 13, 15));
        }
        other => panic!("expected a gap, got {other:?}"),
    }
    match next(&mut stream).await {
        Event::Resynced { cause: ResyncCause::Desync(Desync::OutOfSequence { .. }), .. } => {}
        other => panic!("expected a resync, got {other:?}"),
    }
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 20));
    match next(&mut stream).await {
        Event::Book(top) => {
            assert_eq!(top.update_id, 21);
            assert_eq!(top.best_bid(), Some(Level::new(dec!(100), dec!(21))));
        }
        other => panic!("expected the book, got {other:?}"),
    }
    let unsubscribe = rx.recv().await.unwrap();
    let subscribe = rx.recv().await.unwrap();
    assert_eq!(unsubscribe, r#"{"args":["orderbook.50.BTCUSDT"],"op":"unsubscribe"}"#);
    assert_eq!(subscribe, r#"{"args":["orderbook.50.BTCUSDT"],"op":"subscribe"}"#);
}

#[tokio::test]
async fn a_snapshot_after_a_restart_on_bybits_side_is_reported() {
    let (client, _) = start(
        |_, mut ws| async move {
            recv(&mut ws).await;
            send(&mut ws, book("snapshot", 10)).await;
            send(&mut ws, book("delta", 11)).await;
            // "u"=1: the service restarted.
            send(&mut ws, book("snapshot", 1)).await;
            send(&mut ws, book("delta", 2)).await;
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTCUSDT").await.unwrap();

    books_until(&mut stream, 11).await;
    assert!(matches!(
        next(&mut stream).await,
        Event::Resynced { cause: ResyncCause::VenueSnapshot, .. }
    ));
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 1));
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 2));
}

#[tokio::test]
async fn a_reconnect_rebuilds_the_book_and_says_so() {
    let (client, _) = start(
        |n, mut ws| async move {
            recv(&mut ws).await;
            if n == 1 {
                send(&mut ws, book("snapshot", 10)).await;
                send(&mut ws, book("delta", 11)).await;
                let _ = ws.close(None).await;
            } else {
                send(&mut ws, book("snapshot", 50)).await;
                hold(ws).await;
            }
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTCUSDT").await.unwrap();

    books_until(&mut stream, 11).await;
    assert_eq!(next(&mut stream).await, Event::Reconnected { venue: Venue::Bybit, connection: 2 });
    assert!(matches!(
        next(&mut stream).await,
        Event::Resynced { cause: ResyncCause::Reconnect, .. }
    ));
    assert!(matches!(next(&mut stream).await, Event::Book(top) if top.update_id == 50));
}

#[tokio::test]
async fn a_refused_subscription_is_an_error_item() {
    let (client, _) = start(
        |_, mut ws| async move {
            recv(&mut ws).await;
            send(&mut ws, r#"{"success":false,"ret_msg":"Invalid symbol :[orderbook.50.BTCUSDT]","conn_id":"x","op":"subscribe"}"#).await;
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut stream = client.order_book("BTCUSDT").await.unwrap();
    match tokio::time::timeout(WAIT, futures_util::StreamExt::next(&mut stream)).await {
        Ok(Some(Err(Error::Protocol(message)))) => {
            assert!(message.contains("refused subscribe: Invalid symbol"), "{message}");
        }
        other => panic!("expected a protocol error, got {other:?}"),
    }
}

#[tokio::test]
async fn symbols_must_be_listed_on_the_site() {
    let (client, _) = start(|_, ws| hold(ws), |_, _| None).await;
    // The fake lists BTCUSDT and BTCEUR only.
    let error = client.order_book("ETHUSDT").await.unwrap_err();
    assert!(matches!(&error, Error::Unsupported(m) if m.contains("ETHUSDT")), "{error}");
    let error = client.order_book_with("BTCUSDT", BookOptions::default().subscription_depth(25));
    assert!(matches!(error.await, Err(Error::Unsupported(_))));
}
