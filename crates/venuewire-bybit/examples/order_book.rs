//! Follows a live Bybit order book, global or EU, and checks it as it goes.
//!
//! ```sh
//! cargo run -p venuewire-bybit --example order_book -- global BTCUSDT 60
//! cargo run -p venuewire-bybit --example order_book -- eu BTCEUR 60
//! ```
//!
//! Prints the top of the book every 5 seconds, then a summary. Exits with an
//! error if the book was ever crossed (best bid at or above best ask).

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
    let symbol = args.next().unwrap_or_else(|| "BTCUSDT".into());
    let seconds: u64 = args.next().map(|s| s.parse()).transpose()?.unwrap_or(60);

    let client = Client::new(endpoint)?;
    let mut book = client.order_book(&symbol).await?;
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let mut next_print = Instant::now();
    let (mut updates, mut crossed, mut gaps, mut resyncs, mut errors) =
        (0u64, 0u64, 0u64, 0u64, 0u64);

    while let Ok(Some(item)) = timeout_at(deadline, book.next()).await {
        match item {
            Ok(Event::Book(top)) => {
                updates += 1;
                let (Some(bid), Some(ask)) = (top.best_bid(), top.best_ask()) else { continue };
                if bid.price >= ask.price {
                    crossed += 1;
                    eprintln!("CROSSED at update {}: {bid:?} / {ask:?}", top.update_id);
                }
                if Instant::now() >= next_print {
                    next_print = Instant::now() + Duration::from_secs(5);
                    println!(
                        "{} bid {} x {}  ask {} x {}  spread {}  (update {})",
                        top.symbol,
                        bid.price,
                        bid.qty,
                        ask.price,
                        ask.qty,
                        ask.price - bid.price,
                        top.update_id
                    );
                }
            }
            Ok(Event::Gap(gap)) => {
                gaps += 1;
                println!("gap: {} updates missed", gap.missing());
            }
            Ok(Event::Resynced { cause, .. }) => {
                resyncs += 1;
                println!("resynced: {cause:?}");
            }
            Ok(other) => println!("{other:?}"),
            Err(error) => {
                errors += 1;
                println!("error: {error}");
            }
        }
    }

    println!(
        "{seconds}s: {updates} book updates, {gaps} gaps, {resyncs} resyncs, {errors} errors, {crossed} crossed"
    );
    if crossed > 0 || updates == 0 {
        return Err("the book was crossed or never arrived".into());
    }
    Ok(())
}
