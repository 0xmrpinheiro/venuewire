//! Prints live Bybit trades, global or EU.
//!
//! ```sh
//! cargo run -p venuewire-bybit --example trades -- global 30 BTCUSDT ETHUSDT
//! cargo run -p venuewire-bybit --example trades -- eu 60 BTCEUR ETHEUR BTCUSDC ETHUSDC
//! ```

use futures_util::StreamExt;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use venuewire_bybit::Client;
use venuewire_core::{Endpoint, Event};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let endpoint = match args.next().as_deref() {
        Some("eu") => Endpoint::Eea,
        _ => Endpoint::Global,
    };
    let seconds: u64 = args.next().map(|s| s.parse()).transpose()?.unwrap_or(30);
    let mut symbols: Vec<String> = args.collect();
    if symbols.is_empty() {
        symbols = vec!["BTCUSDT".into(), "ETHUSDT".into()];
    }

    let client = Client::new(endpoint)?;
    let mut trades = client.trades(&symbols).await?;
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let (mut count, mut gaps) = (0u64, 0u64);

    while let Ok(Some(item)) = timeout_at(deadline, trades.next()).await {
        match item? {
            Event::Trade(t) => {
                count += 1;
                if count <= 10 || count % 500 == 0 {
                    println!("{} {:?} {} @ {} (id {})", t.symbol, t.side, t.qty, t.price, t.id);
                }
            }
            Event::Gap(gap) => {
                gaps += 1;
                println!("gap in {}: {} trades missed", gap.symbol, gap.missing());
            }
            other => println!("{other:?}"),
        }
    }
    println!("{seconds}s: {count} trades, {gaps} gaps");
    Ok(())
}
