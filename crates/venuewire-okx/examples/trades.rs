//! Prints live OKX trades, global or EEA.
//!
//! ```sh
//! cargo run -p venuewire-okx --example trades -- global 30 BTC-USDT ETH-USDT
//! cargo run -p venuewire-okx --example trades -- eea 60 BTC-EUR ETH-EUR BTC-USDC
//! ```

use futures_util::StreamExt;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use venuewire_core::{Endpoint, Event};
use venuewire_okx::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let endpoint = match args.next().as_deref() {
        Some("eea") => Endpoint::Eea,
        _ => Endpoint::Global,
    };
    let seconds: u64 = args.next().map(|s| s.parse()).transpose()?.unwrap_or(30);
    let mut symbols: Vec<String> = args.collect();
    if symbols.is_empty() {
        symbols = vec!["BTC-USDT".into(), "ETH-USDT".into()];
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
