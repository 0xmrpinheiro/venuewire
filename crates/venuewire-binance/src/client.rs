//! The Binance client: hosts, REST calls, and starting streams.

use crate::wire::{ApiError, DepthSnapshot, ExchangeInfo};
use crate::{book, trades};
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use venuewire_core::tls::client_config;
use venuewire_core::ws::{WsConfig, WsConnection};
use venuewire_core::{BookSnapshot, Endpoint, Error, EventStream, Result, Symbol, Venue};

const GLOBAL_WS: &str = "wss://stream.binance.com:9443";
const GLOBAL_REST: &str = "https://api.binance.com";
const TESTNET_WS: &str = "wss://stream.testnet.binance.vision";
const TESTNET_REST: &str = "https://testnet.binance.vision";

/// Binance allows at most this many streams on one connection.
const MAX_STREAMS: usize = 1024;
/// Binance closes each connection after 24 hours. Replace it a little earlier.
const MAX_AGE: Duration = Duration::from_secs(23 * 3600 + 50 * 60);
/// Binance pings every 20 seconds, so a minute of silence means a dead connection.
const STALE_AFTER: Duration = Duration::from_secs(60);
/// How many events may wait unread in an [`EventStream`].
const STREAM_CAPACITY: usize = 4096;

/// A client for Binance Spot public market data. Cheap to clone.
#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    ws_base: String,
    rest_base: String,
    http: reqwest::Client,
    extra_ca: Option<PathBuf>,
}

/// Settings for a [`Client`].
#[derive(Debug, Clone)]
pub struct ClientBuilder {
    endpoint: Endpoint,
    ws_base: Option<String>,
    rest_base: Option<String>,
    extra_ca: Option<PathBuf>,
    rest_timeout: Duration,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            endpoint: Endpoint::Global,
            ws_base: None,
            rest_base: None,
            extra_ca: None,
            rest_timeout: Duration::from_secs(10),
        }
    }
}

impl ClientBuilder {
    /// Which Binance deployment to use. The default is [`Endpoint::Global`].
    ///
    /// [`Endpoint::Eea`] is refused: Binance has no separate EU/EEA API.
    /// [`Endpoint::Custom`] takes the WebSocket base URL, and needs
    /// [`rest_url`](Self::rest_url) too.
    pub fn endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoint = endpoint;
        self
    }

    /// Use this WebSocket base URL, such as `wss://data-stream.binance.vision`.
    pub fn ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_base = Some(url.into());
        self
    }

    /// Use this REST base URL, such as `https://data-api.binance.vision`.
    pub fn rest_url(mut self, url: impl Into<String>) -> Self {
        self.rest_base = Some(url.into());
        self
    }

    /// Also trust the CA certificates in this PEM file.
    pub fn extra_ca(mut self, path: impl Into<PathBuf>) -> Self {
        self.extra_ca = Some(path.into());
        self
    }

    /// How long a REST call may take. The default is 10 seconds.
    pub fn rest_timeout(mut self, timeout: Duration) -> Self {
        self.rest_timeout = timeout;
        self
    }

    /// Build the client.
    pub fn build(self) -> Result<Client> {
        let (ws_default, rest_default) = match &self.endpoint {
            Endpoint::Global => (Some(GLOBAL_WS.to_string()), Some(GLOBAL_REST.to_string())),
            Endpoint::Testnet => (Some(TESTNET_WS.to_string()), Some(TESTNET_REST.to_string())),
            Endpoint::Custom(ws) => (Some(ws.clone()), None),
            Endpoint::Eea => {
                return Err(Error::Unsupported(
                    "Binance has no separate EU/EEA API; use Endpoint::Global".into(),
                ));
            }
            other => return Err(Error::Unsupported(format!("Binance endpoint {other:?}"))),
        };
        let ws_base = self.ws_base.or(ws_default).expect("every endpoint has a WebSocket URL");
        let rest_base = self
            .rest_base
            .or(rest_default)
            .ok_or_else(|| Error::Config("a custom endpoint needs rest_url too".into()))?;

        let tls = client_config(self.extra_ca.as_deref())?;
        let http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .timeout(self.rest_timeout)
            .user_agent(concat!("venuewire/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| Error::Config(format!("HTTP client: {e}")))?;

        Ok(Client {
            inner: Arc::new(Inner {
                ws_base: ws_base.trim_end_matches('/').to_string(),
                rest_base: rest_base.trim_end_matches('/').to_string(),
                http,
                extra_ca: self.extra_ca,
            }),
        })
    }
}

/// Settings for [`Client::order_book_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct BookOptions {
    /// How many levels per side each [`Event::Book`](venuewire_core::Event::Book)
    /// carries. The default is 20.
    pub depth: usize,
    /// How many levels per side the REST snapshot asks for, from 1 to 7500. The
    /// default, 1000, costs a request weight of 50. Levels outside the snapshot
    /// are only learned once they change.
    pub snapshot_limit: u32,
    /// Deltas every 100 ms (the default) rather than every second.
    pub fast: bool,
}

impl Default for BookOptions {
    fn default() -> Self {
        Self { depth: 20, snapshot_limit: 1000, fast: true }
    }
}

impl BookOptions {
    /// Carry this many levels per side in each book event.
    pub fn depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }

    /// Ask the REST snapshot for this many levels per side.
    pub fn snapshot_limit(mut self, limit: u32) -> Self {
        self.snapshot_limit = limit;
        self
    }

    /// Deltas every 100 ms if `true`, every second if `false`.
    pub fn fast(mut self, fast: bool) -> Self {
        self.fast = fast;
        self
    }
}

impl Client {
    /// A client for this endpoint, with default settings.
    pub fn new(endpoint: Endpoint) -> Result<Self> {
        Self::builder().endpoint(endpoint).build()
    }

    /// Settings for a client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// Look up symbols, such as `["BTCUSDT", "ETHUSDT"]`, with their base and
    /// quote assets. Fails if one of them does not exist.
    pub async fn symbols<S: AsRef<str>>(&self, names: &[S]) -> Result<Vec<Symbol>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let wanted: Vec<String> = names.iter().map(|n| n.as_ref().to_uppercase()).collect();
        let list = serde_json::to_string(&wanted).expect("strings serialize");
        let info: ExchangeInfo =
            self.get_json("/api/v3/exchangeInfo", &[("symbols", list.as_str())]).await?;
        let mut found: HashMap<String, Symbol> = info
            .symbols
            .into_iter()
            .map(|s| {
                if s.status != "TRADING" {
                    tracing::warn!(symbol = %s.symbol, status = %s.status, "symbol is not trading");
                }
                (s.symbol.clone(), Symbol::new(s.symbol, s.base_asset, s.quote_asset))
            })
            .collect();
        wanted
            .iter()
            .map(|name| {
                found
                    .remove(name)
                    .ok_or_else(|| Error::Unsupported(format!("Binance has no symbol {name}")))
            })
            .collect()
    }

    /// A REST order-book snapshot with up to `limit` levels per side.
    pub async fn snapshot(&self, symbol: &str, limit: u32) -> Result<BookSnapshot> {
        let symbol = symbol.to_uppercase();
        let limit = limit.clamp(1, 7500).to_string();
        let raw: DepthSnapshot = self
            .get_json("/api/v3/depth", &[("symbol", symbol.as_str()), ("limit", limit.as_str())])
            .await?;
        raw.to_snapshot()
    }

    /// Trades of these symbols, on one connection. Each trade id is checked, so
    /// missed trades show up as [`Event::Gap`](venuewire_core::Event::Gap).
    pub async fn trades<S: AsRef<str>>(&self, symbols: &[S]) -> Result<EventStream> {
        let symbols = self.symbols(symbols).await?;
        if symbols.is_empty() {
            return Err(Error::Config("no symbols given".into()));
        }
        if symbols.len() > MAX_STREAMS {
            return Err(Error::Unsupported(format!(
                "Binance takes at most {MAX_STREAMS} streams per connection"
            )));
        }
        let streams: Vec<String> =
            symbols.iter().map(|s| format!("{}@trade", s.native().to_lowercase())).collect();
        let ws = WsConnection::spawn(self.ws_config(&streams))?;
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(trades::run(ws, symbols, tx));
        Ok(EventStream::new(rx, task))
    }

    /// The order book of one symbol, with the default [`BookOptions`].
    pub async fn order_book(&self, symbol: &str) -> Result<EventStream> {
        self.order_book_with(symbol, BookOptions::default()).await
    }

    /// The order book of one symbol, kept in sync from a REST snapshot and the
    /// diff-depth stream. After a gap it resyncs on its own, and says so with
    /// [`Event::Gap`](venuewire_core::Event::Gap) and
    /// [`Event::Resynced`](venuewire_core::Event::Resynced).
    pub async fn order_book_with(&self, symbol: &str, options: BookOptions) -> Result<EventStream> {
        let symbol = self.symbols(&[symbol]).await?.remove(0);
        let speed = if options.fast { "@100ms" } else { "" };
        let stream = format!("{}@depth{speed}", symbol.native().to_lowercase());
        let ws = WsConnection::spawn(self.ws_config(&[stream]))?;
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(book::run(self.clone(), ws, symbol, options, tx));
        Ok(EventStream::new(rx, task))
    }

    /// A combined-stream connection for these streams.
    fn ws_config(&self, streams: &[String]) -> WsConfig {
        let url = format!("{}/stream?streams={}", self.inner.ws_base, streams.join("/"));
        let mut config = WsConfig::new(url).stale_after(STALE_AFTER).max_age(MAX_AGE);
        if let Some(ca) = &self.inner.extra_ca {
            config = config.extra_ca(ca);
        }
        config
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str, query: &[(&str, &str)]) -> Result<T> {
        let url = format!("{}{path}", self.inner.rest_base);
        let response = self
            .inner
            .http
            .get(&url)
            .query(query)
            .send()
            .await
            .map_err(|e| Error::Connect { url: url.clone(), message: e.to_string() })?;
        let status = response.status();
        if status.as_u16() == 429 || status.as_u16() == 418 {
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse().ok())
                .map(Duration::from_secs);
            return Err(Error::RateLimited { venue: Venue::Binance, retry_after });
        }
        let body = response.text().await.map_err(|e| Error::Connect {
            url: url.clone(),
            message: format!("reading the response: {e}"),
        })?;
        if !status.is_success() {
            let message = match serde_json::from_str::<ApiError>(&body) {
                Ok(api) => format!("{} (code {})", api.msg, api.code),
                Err(_) => crate::wire::preview(&body).to_string(),
            };
            return Err(Error::Protocol(format!("{path} returned {status}: {message}")));
        }
        serde_json::from_str(&body).map_err(|e| Error::Decode(format!("{path}: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eea_is_refused_with_a_hint() {
        let error = Client::new(Endpoint::Eea).unwrap_err();
        assert!(error.to_string().contains("Endpoint::Global"), "{error}");
    }

    #[test]
    fn a_custom_endpoint_needs_a_rest_url() {
        let error = Client::new(Endpoint::Custom("ws://127.0.0.1:1".into())).unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        let client = Client::builder()
            .endpoint(Endpoint::Custom("ws://127.0.0.1:1/".into()))
            .rest_url("http://127.0.0.1:2/")
            .build()
            .unwrap();
        assert_eq!(client.inner.ws_base, "ws://127.0.0.1:1");
        assert_eq!(client.inner.rest_base, "http://127.0.0.1:2");
    }

    #[test]
    fn combined_stream_urls() {
        let client = Client::new(Endpoint::Global).unwrap();
        let config = client.ws_config(&["btcusdt@trade".into(), "ethusdt@trade".into()]);
        assert_eq!(
            config.url,
            "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade"
        );
        assert_eq!(config.max_age, Some(MAX_AGE));
    }
}
