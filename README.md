# venuewire

Verified real-time crypto market data for Rust.

venuewire streams trades and order books from **Binance**, **Bybit** and
**OKX**, including their EU/EEA endpoints. It is built for bots and data
pipelines that need the data to be right:

- **Order books that resync themselves.** venuewire takes the snapshot, applies
  the deltas in order, and starts again on its own when a sequence gap or a bad
  checksum shows up.
- **Gaps are never silent.** Every gap, resync and reconnect is an event in
  your stream, so you know exactly when your view was incomplete.
- **Exact numbers.** Prices and quantities are decimals, never floats.
- **EU endpoints.** Each venue's EU/EEA entity is a first-class endpoint where
  one exists.
- **Tested against recorded exchange traffic**, with a public conformance
  matrix per venue and nightly checks against the live endpoints.

> **Status: pre-release.** There is no usable API yet. Follow the
> [v0.1.0 milestone](https://github.com/0xmrpinheiro/venuewire/milestone/1)
> for progress.

## v0.1.0 scope

- Public market data only: trades and order books for spot markets.
- Binance, Bybit (including Bybit EU) and OKX (including OKX EEA).
- No API keys, no account data, no trading.

Later: Python bindings, more venues, derivatives, then authenticated
endpoints and trading.

## Crates

| Crate | What it holds |
|---|---|
| `venuewire` | The one to depend on. Each venue is behind a feature of the same name. |
| `venuewire-core` | Types, WebSocket transport, gap detection, order-book sync. |
| `venuewire-binance`, `venuewire-bybit`, `venuewire-okx` | One crate per venue. |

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
