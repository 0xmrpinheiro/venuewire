//! The Bybit client: hosts, REST calls, and starting streams.

use crate::wire::{InstrumentList, RestResponse};
use crate::{book, trades};
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use venuewire_core::tls::client_config;
use venuewire_core::ws::{WsConfig, WsConnection};
use venuewire_core::{Endpoint, Error, EventStream, Result, Symbol, Venue};

const GLOBAL: (&str, &str) = ("wss://stream.bybit.com/v5/public/spot", "https://api.bybit.com");
const EEA: (&str, &str) = ("wss://stream.bybit.eu/v5/public/spot", "https://api.bybit.eu");
const TESTNET: (&str, &str) =
    ("wss://stream-testnet.bybit.com/v5/public/spot", "https://api-testnet.bybit.com");

/// Spot takes at most this many topics in one subscribe request.
const ARGS_PER_REQUEST: usize = 10;
/// The `args` of one public connection may not be longer than this.
const MAX_ARGS_CHARS: usize = 21_000;
/// Bybit asks for a ping every 20 seconds.
const PING_EVERY: Duration = Duration::from_secs(20);
/// Pongs answer every ping, so a minute of silence means a dead connection.
const STALE_AFTER: Duration = Duration::from_secs(60);
/// The order-book depths Bybit offers for spot.
const BOOK_DEPTHS: [u32; 4] = [1, 50, 200, 1000];
/// How many events may wait unread in an [`EventStream`].
const STREAM_CAPACITY: usize = 4096;

/// A client for Bybit Spot public market data. Cheap to clone.
#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    ws_url: String,
    rest_base: String,
    http: reqwest::Client,
    extra_ca: Option<PathBuf>,
}

/// Settings for a [`Client`].
#[derive(Debug, Clone)]
pub struct ClientBuilder {
    endpoint: Endpoint,
    ws_url: Option<String>,
    rest_base: Option<String>,
    extra_ca: Option<PathBuf>,
    rest_timeout: Duration,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            endpoint: Endpoint::Global,
            ws_url: None,
            rest_base: None,
            extra_ca: None,
            rest_timeout: Duration::from_secs(10),
        }
    }
}

impl ClientBuilder {
    /// Which Bybit site to use: [`Endpoint::Global`] (the default),
    /// [`Endpoint::Eea`] for Bybit EU, or [`Endpoint::Testnet`].
    /// [`Endpoint::Custom`] takes the full WebSocket URL, and needs
    /// [`rest_url`](Self::rest_url) too.
    pub fn endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoint = endpoint;
        self
    }

    /// Use this WebSocket URL, such as a regional host's
    /// `wss://stream.bybit.kz/v5/public/spot`.
    pub fn ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    /// Use this REST base URL, such as `https://api.bybit.kz`.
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
            Endpoint::Global => (Some(GLOBAL.0.to_string()), Some(GLOBAL.1.to_string())),
            Endpoint::Eea => (Some(EEA.0.to_string()), Some(EEA.1.to_string())),
            Endpoint::Testnet => (Some(TESTNET.0.to_string()), Some(TESTNET.1.to_string())),
            Endpoint::Custom(ws) => (Some(ws.clone()), None),
            other => return Err(Error::Unsupported(format!("Bybit endpoint {other:?}"))),
        };
        let ws_url = self.ws_url.or(ws_default).expect("every endpoint has a WebSocket URL");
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
                ws_url,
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
    /// Which Bybit depth to subscribe to: 1 (every 10 ms), 50 (every 20 ms, the
    /// default), 200 (every 100 ms) or 1000 (every 200 ms) levels per side.
    pub subscription_depth: u32,
}

impl Default for BookOptions {
    fn default() -> Self {
        Self { depth: 20, subscription_depth: 50 }
    }
}

impl BookOptions {
    /// Carry this many levels per side in each book event.
    pub fn depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }

    /// Subscribe to this Bybit depth: 1, 50, 200 or 1000.
    pub fn subscription_depth(mut self, depth: u32) -> Self {
        self.subscription_depth = depth;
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

    /// Look up spot symbols, such as `["BTCUSDT", "ETHUSDC"]`, with their base
    /// and quote coins. Fails if one of them is not listed on this site.
    pub async fn symbols<S: AsRef<str>>(&self, names: &[S]) -> Result<Vec<Symbol>> {
        let wanted: Vec<String> = names.iter().map(|n| n.as_ref().to_uppercase()).collect();
        let query: Vec<(&str, &str)> = match wanted.as_slice() {
            [] => return Ok(Vec::new()),
            [one] => vec![("category", "spot"), ("symbol", one.as_str())],
            // Spot has no paging: one call lists every symbol.
            _ => vec![("category", "spot")],
        };
        let list: InstrumentList = self.get("/v5/market/instruments-info", &query).await?;
        let mut found: HashMap<String, Symbol> = list
            .list
            .into_iter()
            .map(|i| {
                if i.status != "Trading" {
                    tracing::warn!(symbol = %i.symbol, status = %i.status, "symbol is not trading");
                }
                (i.symbol.clone(), Symbol::new(i.symbol, i.base_coin, i.quote_coin))
            })
            .collect();
        wanted
            .iter()
            .map(|name| {
                found.remove(name).ok_or_else(|| {
                    Error::Unsupported(format!("Bybit lists no spot symbol {name} on this site"))
                })
            })
            .collect()
    }

    /// Trades of these symbols, on one connection.
    ///
    /// Bybit's trade ids are not one by one per symbol, so missed trades cannot
    /// be detected; reconnects are still reported.
    pub async fn trades<S: AsRef<str>>(&self, symbols: &[S]) -> Result<EventStream> {
        let symbols = self.symbols(symbols).await?;
        if symbols.is_empty() {
            return Err(Error::Config("no symbols given".into()));
        }
        let topics: Vec<String> =
            symbols.iter().map(|s| format!("publicTrade.{}", s.native())).collect();
        let ws = WsConnection::spawn(self.ws_config(&topics)?)?;
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(trades::run(ws, symbols, tx));
        Ok(EventStream::new(rx, task))
    }

    /// The order book of one symbol, with the default [`BookOptions`].
    pub async fn order_book(&self, symbol: &str) -> Result<EventStream> {
        self.order_book_with(symbol, BookOptions::default()).await
    }

    /// The order book of one symbol, from Bybit's snapshot and deltas. After a
    /// gap it subscribes again for a fresh snapshot, and says so with
    /// [`Event::Gap`](venuewire_core::Event::Gap) and
    /// [`Event::Resynced`](venuewire_core::Event::Resynced).
    pub async fn order_book_with(&self, symbol: &str, options: BookOptions) -> Result<EventStream> {
        if !BOOK_DEPTHS.contains(&options.subscription_depth) {
            return Err(Error::Unsupported(format!(
                "Bybit spot order books come in depths {BOOK_DEPTHS:?}, not {}",
                options.subscription_depth
            )));
        }
        let symbol = self.symbols(&[symbol]).await?.remove(0);
        let topic = format!("orderbook.{}.{}", options.subscription_depth, symbol.native());
        let ws = WsConnection::spawn(self.ws_config(std::slice::from_ref(&topic))?)?;
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(book::run(ws, symbol, topic, options, tx));
        Ok(EventStream::new(rx, task))
    }

    /// A public spot connection that subscribes to these topics on each connect.
    fn ws_config(&self, topics: &[String]) -> Result<WsConfig> {
        let chars: usize = topics.iter().map(String::len).sum();
        if chars > MAX_ARGS_CHARS {
            return Err(Error::Unsupported(format!(
                "Bybit takes at most {MAX_ARGS_CHARS} characters of topics per connection"
            )));
        }
        let mut config = WsConfig::new(self.inner.ws_url.clone())
            .subscribe(topics.chunks(ARGS_PER_REQUEST).map(|chunk| request("subscribe", chunk)))
            .client_ping(PING_EVERY, r#"{"op":"ping"}"#)
            .stale_after(STALE_AFTER);
        if let Some(ca) = &self.inner.extra_ca {
            config = config.extra_ca(ca);
        }
        Ok(config)
    }

    async fn get<T: DeserializeOwned>(&self, path: &str, query: &[(&str, &str)]) -> Result<T> {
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
        if status.as_u16() == 429 || status.as_u16() == 403 {
            // Bybit answers 403 when an IP exceeds its HTTP limit.
            return Err(Error::RateLimited { venue: Venue::Bybit, retry_after: None });
        }
        let body = response.text().await.map_err(|e| Error::Connect {
            url: url.clone(),
            message: format!("reading the response: {e}"),
        })?;
        if !status.is_success() {
            let preview = crate::wire::preview(&body);
            return Err(Error::Protocol(format!("{path} returned {status}: {preview}")));
        }
        let response: RestResponse<T> =
            serde_json::from_str(&body).map_err(|e| Error::Decode(format!("{path}: {e}")))?;
        if response.ret_code != 0 {
            return Err(Error::Protocol(format!(
                "{path}: {} (retCode {})",
                response.ret_msg, response.ret_code
            )));
        }
        response.result.ok_or_else(|| Error::Decode(format!("{path}: no result")))
    }
}

/// A `subscribe` or `unsubscribe` request for these topics.
pub(crate) fn request(op: &str, topics: &[String]) -> String {
    serde_json::json!({ "op": op, "args": topics }).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eea_is_bybit_eu() {
        let client = Client::new(Endpoint::Eea).unwrap();
        assert_eq!(client.inner.ws_url, "wss://stream.bybit.eu/v5/public/spot");
        assert_eq!(client.inner.rest_base, "https://api.bybit.eu");
    }

    #[test]
    fn a_custom_endpoint_needs_a_rest_url() {
        let error = Client::new(Endpoint::Custom("ws://127.0.0.1:1".into())).unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
    }

    #[test]
    fn subscriptions_are_split_into_requests_of_ten() {
        let client = Client::new(Endpoint::Global).unwrap();
        let topics: Vec<String> = (0..23).map(|n| format!("publicTrade.S{n}USDT")).collect();
        let config = client.ws_config(&topics).unwrap();
        assert_eq!(config.subscribe.len(), 3);
        assert!(config.subscribe[0].starts_with(r#"{"args":["publicTrade.S0USDT","#));
        assert!(config.subscribe[2].contains("S22USDT"));
        assert_eq!(config.client_ping.unwrap().payload, r#"{"op":"ping"}"#);
    }

    #[test]
    fn too_many_topics_are_refused() {
        let client = Client::new(Endpoint::Global).unwrap();
        let topics: Vec<String> = (0..2000).map(|n| format!("publicTrade.SYMBOL{n}USDT")).collect();
        assert!(matches!(client.ws_config(&topics), Err(Error::Unsupported(_))));
    }
}
