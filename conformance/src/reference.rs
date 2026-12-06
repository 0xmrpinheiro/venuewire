//! What a recording should give, worked out independently of the venue
//! crates: straight from the recorded JSON, following each venue's docs.

use crate::site::Site;
use serde_json::Value;
use venuewire::core::{Level, OrderBook, Venue};

/// The text of a file in the site's `fixtures/` folder, such as
/// `stream.jsonl`.
pub fn fixture(site: Site, name: &str) -> std::io::Result<String> {
    let (dir, prefix) = site.fixtures();
    let path = format!("{}/../fixtures/{dir}/{prefix}{name}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&path)
        .map_err(|e| std::io::Error::new(e.kind(), format!("{path}: {e}")))
}

/// The site's recorded symbol list, as its REST API answered it.
pub fn instruments(site: Site) -> std::io::Result<String> {
    match site {
        Site::Binance => fixture(site, "exchange_info.json"),
        _ => fixture(site, "instruments.json"),
    }
}

fn messages(site: Site) -> std::io::Result<Vec<Value>> {
    fixture(site, "stream.jsonl")?
        .lines()
        .map(|line| serde_json::from_str(line).map_err(std::io::Error::other))
        .collect()
}

fn levels(raw: &Value) -> Vec<Level> {
    let parse = |v: &Value| v.as_str().and_then(|s| s.parse().ok()).unwrap_or_default();
    raw.as_array()
        .map(|levels| levels.iter().map(|l| Level::new(parse(&l[0]), parse(&l[1]))).collect())
        .unwrap_or_default()
}

/// The book a recording should end with.
///
/// - Binance: the REST snapshot, then every depth update past its id.
/// - Bybit: each snapshot, then the deltas after it.
/// - OKX: the snapshot, then every update.
pub fn expected_book(site: Site) -> std::io::Result<OrderBook> {
    let mut book = OrderBook::new(site.venue(), site.symbol());
    match site.venue() {
        Venue::Binance => {
            let snapshot: Value = serde_json::from_str(&fixture(site, "snapshot.json")?)
                .map_err(std::io::Error::other)?;
            let id = snapshot["lastUpdateId"].as_u64().unwrap_or_default();
            book.replace(&levels(&snapshot["bids"]), &levels(&snapshot["asks"]), id, 0);
            for message in messages(site)? {
                let data = &message["data"];
                let last = data["u"].as_u64().unwrap_or_default();
                if data["e"] == "depthUpdate" && last > id {
                    let time = data["E"].as_i64().unwrap_or_default();
                    book.apply(&levels(&data["b"]), &levels(&data["a"]), last, time);
                }
            }
        }
        Venue::Bybit => {
            for message in messages(site)? {
                if !message["topic"].as_str().unwrap_or_default().starts_with("orderbook.") {
                    continue;
                }
                let data = &message["data"];
                let (bids, asks) = (levels(&data["b"]), levels(&data["a"]));
                let u = data["u"].as_u64().unwrap_or_default();
                let time = message["cts"].as_i64().unwrap_or_default();
                if message["type"] == "snapshot" {
                    book.replace(&bids, &asks, u, time);
                } else {
                    book.apply(&bids, &asks, u, time);
                }
            }
        }
        _ => {
            for message in messages(site)? {
                if message["arg"]["channel"] != "books" || message.get("data").is_none() {
                    continue;
                }
                let data = &message["data"][0];
                let (bids, asks) = (levels(&data["bids"]), levels(&data["asks"]));
                let seq = data["seqId"].as_u64().unwrap_or_default();
                let time = data["ts"].as_str().and_then(|t| t.parse().ok()).unwrap_or_default();
                if message["action"] == "snapshot" {
                    book.replace(&bids, &asks, seq, time);
                } else {
                    book.apply(&bids, &asks, seq, time);
                }
            }
        }
    }
    Ok(book)
}

/// The ids of the recorded trades, in order.
pub fn trade_ids(site: Site) -> std::io::Result<Vec<String>> {
    let mut ids = Vec::new();
    for message in messages(site)? {
        match site.venue() {
            Venue::Binance if message["data"]["e"] == "trade" => {
                ids.push(message["data"]["t"].to_string());
            }
            Venue::Bybit
                if message["topic"].as_str().unwrap_or_default().starts_with("publicTrade.") =>
            {
                for trade in message["data"].as_array().into_iter().flatten() {
                    ids.push(trade["i"].as_str().unwrap_or_default().to_string());
                }
            }
            Venue::Okx if message["arg"]["channel"] == "trades" => {
                for trade in message["data"].as_array().into_iter().flatten() {
                    ids.push(trade["tradeId"].as_str().unwrap_or_default().to_string());
                }
            }
            _ => {}
        }
    }
    Ok(ids)
}
