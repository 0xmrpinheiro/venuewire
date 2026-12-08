# Changelog

All notable changes to this project are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-08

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
  resyncs, reconnects and stale connections, and `EventStream`.
- `venuewire-core`: `WsConnection::reconnect`, to move to a new connection at
  once.
- `venuewire-binance`: Binance Spot trades and order books. `Client::trades`
  checks every trade id; `Client::order_book` keeps the book from a REST
  snapshot and the diff-depth stream, refetches a snapshot that is older than
  the stream, and resyncs after a gap or a reconnect. It moves to a new
  connection when Binance announces a shutdown and before the 24-hour limit.
  `Endpoint::Eea` is refused: Binance has no separate EU/EEA API.
- Recorded Binance fixtures in `fixtures/binance/` and a `record` example to
  refresh them.
- `venuewire-bybit`: Bybit Spot (V5) trades and order books, on Bybit's
  global site (`Endpoint::Global`) or Bybit EU (`Endpoint::Eea`, which lists
  EUR, USDC and PLN pairs). Order books check that each delta's update id is
  one more than the last, subscribe again for a fresh snapshot after a gap,
  and report snapshots Bybit sends on its own. Bybit's trade ids are not one
  by one per symbol, so trade gaps are not detected.
- `venuewire-core`: `ResyncCause::VenueSnapshot`.
- Recorded Bybit fixtures for both sites in `fixtures/bybit/`.
- `venuewire-okx`: OKX Spot (v5) trades and order books, on OKX's global
  site (`Endpoint::Global`) or OKX EEA (`Endpoint::Eea`). Order books follow
  the `books` channel's `seqId`/`prevSeqId` chain (keep-alives and sequence
  restarts included), subscribe again for a fresh snapshot after a gap, and
  report snapshots OKX sends on its own. OKX's book checksum is deprecated and
  always 0, so it is not checked. Trades check every fill id, counting the
  fills OKX adds up into one trade. OKX's `64008` notice moves to a new
  connection at once.
- Recorded OKX fixtures for both sites in `fixtures/okx/`.
- `venuewire-conformance` (not published): the same replay checks for every
  venue and EU site (recorded book and trades, book gap, reconnect, trade gap,
  unknown symbol) through local fake venues, and live read-only checks.
  `CONFORMANCE.md` is generated from the replay checks; a test keeps it
  current.
- `nightly-live.yml`: runs the live checks every night and opens an issue
  labelled `live-check` when they fail.
- `release.yml`: on a version tag, checks the version, publishes every crate
  through crates.io Trusted Publishing, and creates the GitHub release.
- `venuewire`: crate docs with an example and the venue table, a `serde`
  feature, and a `multi_venue` example.
- README: quick start, endpoints and what is checked per venue.

### Changed

- The Bybit EU fixture was recorded again for longer, so that it holds a trade.
- `BookSync` keeps the buffered deltas when a snapshot is older than the
  stream, and keeps a live delta that does not line up with the snapshot, so
  that a newer snapshot can use them.
- Workspace scaffold: `venuewire`, `venuewire-core`, `venuewire-binance`,
  `venuewire-bybit`, `venuewire-okx` and the unpublished conformance crate.
