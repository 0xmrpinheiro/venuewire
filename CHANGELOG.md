# Changelog

All notable changes to this project are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## Unreleased

### Added

- `venuewire-core`: normalized market-data types with exact decimals
  (`Trade`, `Level`, `Symbol`, `Venue`, `Endpoint`, ...) and a typed `Error`.
- `venuewire-core`: `OrderBook` and `BookTop`, and `BookSync`, which keeps a
  book in order from a snapshot and deltas following a venue's `SyncRule`,
  and resets it on any gap, missing bridge or failed check.
- `venuewire-core`: `Continuity`, gap detection over any id sequence, ported
  from crypto-websocket-ingestion-pipeline.
- `venuewire-core`: `WsConnection`, a WebSocket connection that reconnects
  with jittered backoff, resubscribes, answers pings, sends client pings,
  detects silent connections and replaces old ones.
- `venuewire-core`: `Event`, what venue streams yield, including gaps,
  resyncs, reconnects and stale connections.
- Workspace scaffold: `venuewire`, `venuewire-core`, `venuewire-binance`,
  `venuewire-bybit`, `venuewire-okx` and the unpublished conformance crate.
