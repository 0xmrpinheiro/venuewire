# venuewire

[![CI](https://github.com/0xmrpinheiro/venuewire/actions/workflows/ci.yml/badge.svg)](https://github.com/0xmrpinheiro/venuewire/actions/workflows/ci.yml)
[![Nightly live checks](https://github.com/0xmrpinheiro/venuewire/actions/workflows/nightly-live.yml/badge.svg)](https://github.com/0xmrpinheiro/venuewire/actions/workflows/nightly-live.yml)
[![crates.io](https://img.shields.io/crates/v/venuewire.svg)](https://crates.io/crates/venuewire)
[![docs.rs](https://docs.rs/venuewire/badge.svg)](https://docs.rs/venuewire)

Verified real-time crypto market data for Rust.

venuewire streams trades and order books from **Binance**, **Bybit** and
**OKX**, including their EU/EEA endpoints. It is built for bots and data
pipelines that need the data to be right:

- **Order books that resync themselves.** venuewire takes the snapshot, applies
  the updates in the order the venue defines, and starts again on its own when
  an update goes missing.
- **Gaps are never silent.** Every gap, resync and reconnect is an event in
  your stream, so you know exactly when your view was incomplete.
- **Exact numbers.** Prices and quantities are decimals, never floats.
- **EU endpoints.** Bybit EU and OKX EEA are first-class endpoints.
- **Checked against recorded exchange traffic**, with a public
  [conformance matrix](CONFORMANCE.md) and nightly checks against the live
  endpoints.

> **Status: 0.1.** Public spot market data only. The API may change before
> 1.0.

## Quick start

```toml
[dependencies]
venuewire = "0.1"
futures-util = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use futures_util::StreamExt;
use venuewire::core::{Endpoint, Event};

#[tokio::main]
async fn main() -> venuewire::core::Result<()> {
    let client = venuewire::okx::Client::new(Endpoint::Eea)?;
    let mut book = client.order_book("BTC-EUR").await?;
    while let Some(item) = book.next().await {
        match item {
            Ok(Event::Book(top)) => println!("{:?} / {:?}", top.best_bid(), top.best_ask()),
            Ok(Event::Gap(gap)) => println!("missed {} updates, resyncing", gap.missing()),
            Ok(other) => println!("{other:?}"),
            // Errors are reported and the stream goes on.
            Err(error) => println!("{error}"),
        }
    }
    Ok(())
}
```

Trades work the same way: `client.trades(&["BTC-EUR", "ETH-EUR"])`. To see
every venue at once:

```sh
cargo run -p venuewire --example multi_venue -- 30
```

## Venues

| Venue | `Endpoint::Global` | `Endpoint::Eea` | `Endpoint::Testnet` | Symbols |
|---|---|---|---|---|
| Binance | `stream.binance.com`, `api.binance.com` | refused: Binance has no separate EU API | `testnet.binance.vision` | `BTCUSDT` |
| Bybit | `stream.bybit.com`, `api.bybit.com` | Bybit EU: `stream.bybit.eu`, `api.bybit.eu` | `stream-testnet.bybit.com` | `BTCUSDT`, `BTCEUR` |
| OKX | `ws.okx.com`, `openapi.okx.com` | OKX EEA: `wseea.okx.com`, `eea.okx.com` | demo trading: `wspap.okx.com` | `BTC-USDT`, `BTC-EUR` |

What is checked, per venue:

| | Order books | Trades |
|---|---|---|
| Binance | REST snapshot, then diff-depth updates; each must start right after the last. | Every trade id. |
| Bybit | WebSocket snapshot, then deltas; each update id must be one more than the last. | Not checkable: Bybit's trade ids do not run one by one. |
| OKX | WebSocket snapshot, then updates; each `prevSeqId` must be the last `seqId`. | Every fill id. |

Each venue's crate docs list the API docs they follow, and when they were
read.

## Crates

| Crate | What it holds |
|---|---|
| `venuewire` | The one to depend on. Each venue is behind a feature of the same name; `serde` adds serialization. |
| `venuewire-core` | Types, WebSocket transport, gap detection, order-book sync. |
| `venuewire-binance`, `venuewire-bybit`, `venuewire-okx` | One crate per venue. |

## Scope

0.1 covers public spot market data: trades and order books. No API keys, no
account data, no trading. Next: Python bindings, more venues, derivatives,
then authenticated endpoints and trading.

## Disclaimer

venuewire is not affiliated with, endorsed by or sponsored by any exchange.
Exchange names are used only to say which APIs it connects to. Nothing here is
investment advice. Market data can be delayed, incomplete or wrong; you are
responsible for how you use it.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this project by you, as defined in the Apache-2.0 license,
shall be dual licensed as above, without any additional terms or conditions.
