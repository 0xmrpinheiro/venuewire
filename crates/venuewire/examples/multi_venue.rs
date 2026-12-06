//! The BTC order book on every venue and EU site at once, side by side.
//!
//! ```sh
//! cargo run -p venuewire --example multi_venue -- 30
//! ```
//!
//! Prints each book's best bid and ask every 5 seconds, and every gap, resync
//! and reconnect as it happens.

use futures_util::StreamExt;
use futures_util::stream::select_all;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use venuewire::core::{Endpoint, Event, EventStream};
use venuewire::{binance, bybit, okx};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let seconds: u64 = std::env::args().nth(1).map(|s| s.parse()).transpose()?.unwrap_or(30);

    let books: Vec<(&str, EventStream)> = vec![
        ("Binance", binance::Client::new(Endpoint::Global)?.order_book("BTCUSDT").await?),
        ("Bybit", bybit::Client::new(Endpoint::Global)?.order_book("BTCUSDT").await?),
        ("Bybit EU", bybit::Client::new(Endpoint::Eea)?.order_book("BTCEUR").await?),
        ("OKX", okx::Client::new(Endpoint::Global)?.order_book("BTC-USDT").await?),
        ("OKX EEA", okx::Client::new(Endpoint::Eea)?.order_book("BTC-EUR").await?),
    ];
    let mut all = select_all(
        books.into_iter().map(|(site, stream)| stream.map(move |item| (site, item)).boxed()),
    );

    let deadline = Instant::now() + Duration::from_secs(seconds);
    let mut next_print = Instant::now() + Duration::from_secs(5);
    let mut tops = BTreeMap::new();
    while let Ok(Some((site, item))) = timeout_at(deadline, all.next()).await {
        match item {
            Ok(Event::Book(top)) => {
                tops.insert(site, top);
            }
            Ok(other) => println!("{site}: {other:?}"),
            Err(error) => println!("{site}: {error}"),
        }
        if Instant::now() >= next_print {
            next_print += Duration::from_secs(5);
            for (site, top) in &tops {
                let (Some(bid), Some(ask)) = (top.best_bid(), top.best_ask()) else { continue };
                let (symbol, bid, ask) =
                    (top.symbol.to_string(), bid.price.normalize(), ask.price.normalize());
                println!("{site:>9} {symbol:>9}  bid {bid:>10}  ask {ask:>10}");
            }
            println!();
        }
    }
    Ok(())
}
