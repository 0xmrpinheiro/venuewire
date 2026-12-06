//! Records live Bybit traffic into `fixtures/bybit/`, for the replay tests.
//!
//! ```sh
//! cargo run -p venuewire-bybit --example record -- global BTCUSDT 30
//! cargo run -p venuewire-bybit --example record -- eu BTCEUR 30
//! ```
//!
//! Writes `<site>-stream.jsonl`, every message of `orderbook.50.<SYMBOL>` and
//! `publicTrade.<SYMBOL>` for the given seconds (at most 400 trade messages),
//! and `<site>-instruments.json`, the symbol's entry of `instruments-info`.

use futures_util::StreamExt;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;
use venuewire_core::ws::{WsConfig, WsConnection, WsEvent};

const MAX_TRADE_MESSAGES: usize = 400;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let site = args.next().unwrap_or_else(|| "global".into());
    let symbol = args.next().unwrap_or_else(|| "BTCUSDT".into());
    let seconds: u64 = args.next().map(|s| s.parse()).transpose()?.unwrap_or(30);
    let (ws_host, rest_host) = match site.as_str() {
        "global" => ("stream.bybit.com", "api.bybit.com"),
        "eu" => ("stream.bybit.eu", "api.bybit.eu"),
        other => return Err(format!("unknown site {other}").into()),
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/bybit");
    std::fs::create_dir_all(&dir)?;

    let url =
        format!("https://{rest_host}/v5/market/instruments-info?category=spot&symbol={symbol}");
    let body = reqwest::get(url).await?.error_for_status()?.text().await?;
    let info: serde_json::Value = serde_json::from_str(&body)?;
    let entry = &info["result"]["list"][0];
    let trimmed = serde_json::json!({ "retCode": 0, "retMsg": "OK", "result": { "category": "spot", "list": [{
        "symbol": entry["symbol"], "baseCoin": entry["baseCoin"],
        "quoteCoin": entry["quoteCoin"], "status": entry["status"],
    }]}});
    std::fs::write(dir.join(format!("{site}-instruments.json")), format!("{trimmed}\n"))?;

    let subscribe =
        format!(r#"{{"op":"subscribe","args":["orderbook.50.{symbol}","publicTrade.{symbol}"]}}"#);
    let config = WsConfig::new(format!("wss://{ws_host}/v5/public/spot"))
        .subscribe([subscribe])
        .client_ping(Duration::from_secs(20), r#"{"op":"ping"}"#);
    let mut ws = WsConnection::spawn(config)?;
    let mut out =
        std::io::BufWriter::new(std::fs::File::create(dir.join(format!("{site}-stream.jsonl")))?);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    let (mut trades, mut books) = (0, 0);

    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, ws.next()).await {
        let WsEvent::Text(text) = event else {
            eprintln!("{event:?}");
            continue;
        };
        if text.contains(r#""topic":"publicTrade"#) {
            trades += 1;
            if trades > MAX_TRADE_MESSAGES {
                continue;
            }
        } else if text.contains(r#""topic":"orderbook"#) {
            books += 1;
        }
        writeln!(out, "{text}")?;
    }
    out.flush()?;
    eprintln!("{site}: {books} book messages, {trades} trade messages");
    Ok(())
}
