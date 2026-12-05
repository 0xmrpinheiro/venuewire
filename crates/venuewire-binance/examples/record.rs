//! Records live Binance traffic into `fixtures/binance/`, for the replay tests.
//!
//! ```sh
//! cargo run -p venuewire-binance --example record -- 30
//! ```
//!
//! Writes, for BTCUSDT:
//! - `stream.jsonl`: every message of the combined `btcusdt@trade` and
//!   `btcusdt@depth` (1 s) streams, one per line, for the given seconds
//!   (default 30), at most 400 trades;
//! - `snapshot.json`: a REST snapshot (100 levels) taken after the first delta;
//! - `exchange_info.json`: the symbol's entry of `exchangeInfo`, trimmed.

use futures_util::StreamExt;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;
use venuewire_core::ws::{WsConfig, WsConnection, WsEvent};

const WS: &str = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@depth";
const REST: &str = "https://api.binance.com/api/v3";
const MAX_TRADES: usize = 400;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let seconds: u64 = std::env::args().nth(1).map(|s| s.parse()).transpose()?.unwrap_or(30);
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/binance");
    std::fs::create_dir_all(&dir)?;
    let http = reqwest::Client::new();

    let info: serde_json::Value =
        serde_json::from_str(&get(&http, "/exchangeInfo?symbols=[%22BTCUSDT%22]").await?)?;
    let symbol = &info["symbols"][0];
    let trimmed = serde_json::json!({ "symbols": [{
        "symbol": symbol["symbol"], "status": symbol["status"],
        "baseAsset": symbol["baseAsset"], "quoteAsset": symbol["quoteAsset"],
    }]});
    std::fs::write(dir.join("exchange_info.json"), format!("{trimmed}\n"))?;

    let mut out = std::io::BufWriter::new(std::fs::File::create(dir.join("stream.jsonl"))?);
    let mut ws = WsConnection::spawn(WsConfig::new(WS))?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    let (mut trades, mut deltas, mut snapshot_taken) = (0, 0, false);

    while let Ok(Some(event)) = tokio::time::timeout_at(deadline, ws.next()).await {
        let WsEvent::Text(text) = event else {
            eprintln!("{event:?}");
            continue;
        };
        if text.contains(r#""e":"trade""#) {
            trades += 1;
            if trades > MAX_TRADES {
                continue;
            }
        } else if text.contains(r#""e":"depthUpdate""#) {
            deltas += 1;
            if !snapshot_taken {
                snapshot_taken = true;
                let snapshot = get(&http, "/depth?symbol=BTCUSDT&limit=100").await?;
                std::fs::write(dir.join("snapshot.json"), format!("{}\n", snapshot.trim()))?;
            }
        }
        writeln!(out, "{text}")?;
    }
    out.flush()?;
    eprintln!(
        "recorded {deltas} deltas and {} trades in {}",
        trades.min(MAX_TRADES),
        dir.display()
    );
    Ok(())
}

async fn get(http: &reqwest::Client, path: &str) -> Result<String, Box<dyn std::error::Error>> {
    Ok(http.get(format!("{REST}{path}")).send().await?.error_for_status()?.text().await?)
}
