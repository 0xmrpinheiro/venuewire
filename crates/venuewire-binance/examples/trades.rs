//! Prints live Binance trades and checks that no trade id is skipped.
//!
//! ```sh
//! cargo run -p venuewire-binance --example trades -- 30 BTCUSDT ETHUSDT
//! ```

use futures_util::StreamExt;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use venuewire_binance::Client;
use venuewire_core::{Endpoint, Event};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let seconds: u64 = args.next().map(|s| s.parse()).transpose()?.unwrap_or(30);
    let mut symbols: Vec<String> = args.collect();
    if symbols.is_empty() {
        symbols = vec!["BTCUSDT".into(), "ETHUSDT".into()];
    }

    let client = Client::new(Endpoint::Global)?;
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
    if count == 0 {
        return Err("no trades arrived".into());
    }
    Ok(())
}
