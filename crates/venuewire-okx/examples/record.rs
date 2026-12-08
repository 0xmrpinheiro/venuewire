//! Records live OKX traffic into `fixtures/okx/`, for the replay tests.
//!
//! ```sh
//! cargo run -p venuewire-okx --example record -- global BTC-USDT 30
//! cargo run -p venuewire-okx --example record -- eea BTC-EUR 30
//! ```
//!
//! Writes `<site>-stream.jsonl`, every message of the `books` and `trades`
//! channels of the symbol for the given seconds (at most 400 trade messages),
//! and `<site>-instruments.json`, the symbol's entry of `public/instruments`.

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
    let symbol = args.next().unwrap_or_else(|| "BTC-USDT".into());
    let seconds: u64 = args.next().map(|s| s.parse()).transpose()?.unwrap_or(30);
    let (ws_host, rest_host) = match site.as_str() {
        "global" => ("ws.okx.com", "openapi.okx.com"),
        "eea" => ("wseea.okx.com", "eea.okx.com"),
        other => return Err(format!("unknown site {other}").into()),
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/okx");
    std::fs::create_dir_all(&dir)?;

    let url =
        format!("https://{rest_host}/api/v5/public/instruments?instType=SPOT&instId={symbol}");
    let body = reqwest::get(url).await?.error_for_status()?.text().await?;
    let info: serde_json::Value = serde_json::from_str(&body)?;
    let entry = &info["data"][0];
    let trimmed = serde_json::json!({ "code": "0", "msg": "", "data": [{
        "instId": entry["instId"], "instType": entry["instType"], "baseCcy": entry["baseCcy"],
        "quoteCcy": entry["quoteCcy"], "state": entry["state"],
    }]});
    std::fs::write(dir.join(format!("{site}-instruments.json")), format!("{trimmed}\n"))?;

    let subscribe = format!(
        r#"{{"op":"subscribe","args":[{{"channel":"books","instId":"{symbol}"}},{{"channel":"trades","instId":"{symbol}"}}]}}"#
    );
    let config = WsConfig::new(format!("wss://{ws_host}/ws/v5/public"))
        .subscribe([subscribe])
        .client_ping(Duration::from_secs(20), "ping");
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
        if text == "pong" {
            continue;
        }
        if text.contains(r#""channel":"trades""#) && text.contains(r#""data""#) {
            trades += 1;
            if trades > MAX_TRADE_MESSAGES {
                continue;
            }
        } else if text.contains(r#""channel":"books""#) && text.contains(r#""data""#) {
            books += 1;
        }
        writeln!(out, "{text}")?;
    }
    out.flush()?;
    eprintln!("{site}: {books} book messages, {trades} trade messages");
    Ok(())
}
