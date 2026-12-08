//! The Binance client against a fake Binance: recorded traffic from
//! `fixtures/binance/`, and handmade cases for gaps, reconnects and errors.

mod common;

use common::*;
use rust_decimal_macros::dec;
use std::time::Duration;
use venuewire_binance::BookOptions;
use venuewire_core::{Channel, Desync, Event, Level, OrderBook, ResyncCause, Side, Symbol, Venue};

const PAUSE: Duration = Duration::from_millis(300);

/// Replays every line of the recording on each connection, then holds it open.
async fn replay(_: u64, mut ws: Ws) {
    for line in fixture("stream.jsonl").lines() {
        send(&mut ws, line).await;
    }
    hold(ws).await;
}

#[tokio::test]
async fn recorded_trades_come_through_in_order_without_gaps() {
    let (client, log) = start(replay, |_, _| None).await;
    let mut trades = client.trades(&["btcusdt"]).await.unwrap();

    let mut ids = Vec::new();
    while ids.len() < 400 {
        match next(&mut trades).await {
            Event::Trade(trade) => {
                assert_eq!(trade.venue, Venue::Binance);
                assert_eq!(trade.symbol.to_string(), "BTC/USDT");
                assert!(trade.price > dec!(0) && trade.qty > dec!(0));
                assert_eq!(trade.sequence, trade.id.parse().ok());
                ids.push(trade.sequence.unwrap());
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(ids.windows(2).all(|w| w[1] == w[0] + 1));
    assert_eq!(log.ws(), ["/stream?streams=btcusdt@trade"]);
}

#[tokio::test]
async fn recorded_depth_builds_the_same_book_as_applying_it_by_hand() {
    let (client, log) = start(replay, |path, _| {
        path.starts_with("/api/v3/depth").then(|| Reply::ok(fixture("snapshot.json")))
    })
    .await;
    let options = BookOptions::default().fast(false).snapshot_limit(100).depth(10);
    let mut book = client.order_book_with("BTCUSDT", options).await.unwrap();

    // The expected book: the snapshot, then every recorded delta after it.
    let snapshot: serde_json::Value = serde_json::from_str(&fixture("snapshot.json")).unwrap();
    let snapshot_id = snapshot["lastUpdateId"].as_u64().unwrap();
    let mut expected = OrderBook::new(Venue::Binance, Symbol::new("BTCUSDT", "BTC", "USDT"));
    expected.replace(&levels(&snapshot["bids"]), &levels(&snapshot["asks"]), snapshot_id, 0);
    let mut last_id = snapshot_id;
    for line in fixture("stream.jsonl").lines() {
        let data = &serde_json::from_str::<serde_json::Value>(line).unwrap()["data"];
        if data["e"] == "depthUpdate" && data["u"].as_u64().unwrap() > snapshot_id {
            last_id = data["u"].as_u64().unwrap();
            let time = data["E"].as_i64().unwrap();
            expected.apply(&levels(&data["b"]), &levels(&data["a"]), last_id, time);
        }
    }

    let events = books_until(&mut book, last_id).await;
    for event in &events {
        let Event::Book(top) = event else { panic!("unexpected {event:?}") };
        assert!(top.best_bid().unwrap().price < top.best_ask().unwrap().price, "crossed");
        assert!(top.bids.len() <= 10 && top.asks.len() <= 10);
    }
    let Some(Event::Book(last)) = events.last() else { unreachable!() };
    assert_eq!(*last, expected.top(10));
    assert_eq!(log.ws(), ["/stream?streams=btcusdt@depth"]);
    assert!(log.rest().contains(&"/api/v3/depth?symbol=BTCUSDT&limit=100".to_string()));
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

#[tokio::test]
async fn a_missed_trade_is_reported_before_the_next_one() {
    let (client, _) = start(
        |_, mut ws| async move {
            for id in [1, 2, 5, 6] {
                send(&mut ws, trade(id)).await;
            }
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut trades = client.trades(&["BTCUSDT"]).await.unwrap();

    for id in [1, 2] {
        assert!(matches!(next(&mut trades).await, Event::Trade(t) if t.id == id.to_string()));
    }
    match next(&mut trades).await {
        Event::Gap(gap) => {
            assert_eq!((gap.channel, gap.expected, gap.received), (Channel::Trades, 3, 5));
            assert_eq!(gap.missing(), 2);
            assert!(!gap.across_reconnect);
        }
        other => panic!("expected a gap, got {other:?}"),
    }
    match next(&mut trades).await {
        Event::Trade(t) => {
            assert_eq!(t.id, "5");
            // `"m":false`: the buyer was the taker.
            assert_eq!(t.side, Side::Buy);
            assert_eq!(t.notional(), dec!(25.125));
        }
        other => panic!("expected a trade, got {other:?}"),
    }
}

#[tokio::test]
async fn a_gap_in_the_deltas_is_reported_and_the_book_resyncs() {
    let (client, log) = start(
        |_, mut ws| async move {
            send(&mut ws, depth(95, 101)).await;
            tokio::time::sleep(PAUSE).await;
            send(&mut ws, depth(102, 103)).await;
            // 104 to 109 never come.
            send(&mut ws, depth(110, 112)).await;
            tokio::time::sleep(PAUSE).await;
            send(&mut ws, depth(113, 121)).await;
            hold(ws).await;
        },
        |path, n| path.starts_with("/api/v3/depth").then(|| Reply::ok(snapshot([100, 120][n - 1]))),
    )
    .await;
    let mut book = client.order_book("BTCUSDT").await.unwrap();

    books_until(&mut book, 103).await;
    match next(&mut book).await {
        Event::Gap(gap) => {
            assert_eq!((gap.channel, gap.expected, gap.received), (Channel::Book, 104, 110));
        }
        other => panic!("expected a gap, got {other:?}"),
    }
    match next(&mut book).await {
        Event::Resynced { cause: ResyncCause::Desync(Desync::OutOfSequence { .. }), .. } => {}
        other => panic!("expected a resync, got {other:?}"),
    }
    match next(&mut book).await {
        Event::Book(top) => {
            assert_eq!(top.update_id, 121);
            assert_eq!(top.best_bid(), Some(Level::new(dec!(100), dec!(121))));
        }
        other => panic!("expected the resynced book, got {other:?}"),
    }
    assert_eq!(log.rest_calls("/api/v3/depth"), 2);
}

#[tokio::test]
async fn a_reconnect_rebuilds_the_book_and_says_so() {
    let (client, _) = start(
        |n, mut ws| async move {
            if n == 1 {
                send(&mut ws, depth(95, 101)).await;
                tokio::time::sleep(PAUSE).await;
                send(&mut ws, depth(102, 103)).await;
                tokio::time::sleep(PAUSE).await;
                let _ = ws.close(None).await;
            } else {
                send(&mut ws, depth(104, 106)).await;
                hold(ws).await;
            }
        },
        |path, n| path.starts_with("/api/v3/depth").then(|| Reply::ok(snapshot([100, 105][n - 1]))),
    )
    .await;
    let mut book = client.order_book("BTCUSDT").await.unwrap();

    books_until(&mut book, 103).await;
    assert_eq!(next(&mut book).await, Event::Reconnected { venue: Venue::Binance, connection: 2 });
    assert!(matches!(next(&mut book).await, Event::Resynced { cause: ResyncCause::Reconnect, .. }));
    assert!(matches!(next(&mut book).await, Event::Book(top) if top.update_id == 106));
}

#[tokio::test]
async fn a_snapshot_older_than_the_stream_is_fetched_again_quietly() {
    let (client, log) = start(
        |_, mut ws| async move {
            send(&mut ws, depth(95, 101)).await;
            hold(ws).await;
        },
        |path, n| path.starts_with("/api/v3/depth").then(|| Reply::ok(snapshot([50, 100][n - 1]))),
    )
    .await;
    let mut book = client.order_book("BTCUSDT").await.unwrap();

    // No gap and no resync: nothing was shown from the old snapshot.
    assert!(matches!(next(&mut book).await, Event::Book(top) if top.update_id == 101));
    assert_eq!(log.rest_calls("/api/v3/depth"), 2);
}

#[tokio::test]
async fn a_rate_limited_snapshot_is_reported_and_retried() {
    let (client, _) = start(
        |_, mut ws| async move {
            send(&mut ws, depth(95, 101)).await;
            hold(ws).await;
        },
        |path, n| {
            path.starts_with("/api/v3/depth").then(|| match n {
                1 => Reply(
                    429,
                    vec![("Retry-After", "0".into())],
                    r#"{"code":-1003,"msg":"Too many requests"}"#.into(),
                ),
                _ => Reply::ok(snapshot(100)),
            })
        },
    )
    .await;
    let mut book = client.order_book("BTCUSDT").await.unwrap();

    match tokio::time::timeout(WAIT, futures_util::StreamExt::next(&mut book)).await {
        Ok(Some(Err(venuewire_core::Error::RateLimited { venue, retry_after }))) => {
            assert_eq!(venue, Venue::Binance);
            assert_eq!(retry_after, Some(Duration::ZERO));
        }
        other => panic!("expected a rate limit, got {other:?}"),
    }
    assert!(matches!(next(&mut book).await, Event::Book(top) if top.update_id == 101));
}

#[tokio::test]
async fn an_unknown_symbol_fails_at_once() {
    let (client, _) = start(
        |_, ws| hold(ws),
        |path, _| {
            path.starts_with("/api/v3/exchangeInfo")
                .then(|| Reply(400, vec![], r#"{"code":-1121,"msg":"Invalid symbol."}"#.into()))
        },
    )
    .await;
    let error = client.order_book("NOPEUSDT").await.unwrap_err();
    assert!(error.to_string().contains("Invalid symbol. (code -1121)"), "{error}");
}

#[tokio::test]
async fn a_shutdown_notice_moves_to_a_new_connection() {
    let (client, log) = start(
        |n, mut ws| async move {
            if n == 1 {
                send(&mut ws, trade(1)).await;
                send(
                    &mut ws,
                    r#"{"stream":"btcusdt@trade","data":{"e":"serverShutdown","E":1,"T":2}}"#,
                )
                .await;
            } else {
                send(&mut ws, trade(2)).await;
            }
            hold(ws).await;
        },
        |_, _| None,
    )
    .await;
    let mut trades = client.trades(&["BTCUSDT"]).await.unwrap();

    assert!(matches!(next(&mut trades).await, Event::Trade(t) if t.id == "1"));
    assert_eq!(
        next_non_book(&mut trades).await,
        Event::Reconnected { venue: Venue::Binance, connection: 2 }
    );
    // Trade 2 follows trade 1, so the reconnect lost nothing.
    assert!(matches!(next(&mut trades).await, Event::Trade(t) if t.id == "2"));
    assert_eq!(log.ws().len(), 2);
}
