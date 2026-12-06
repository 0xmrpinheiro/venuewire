//! The OKX client: hosts, REST calls, and starting streams.

use crate::wire::{Instrument, RestResponse};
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

const GLOBAL: (&str, &str) = ("wss://ws.okx.com/ws/v5/public", "https://openapi.okx.com");
const EEA: (&str, &str) = ("wss://wseea.okx.com/ws/v5/public", "https://eea.okx.com");
/// Demo trading. REST calls carry `x-simulated-trading: 1`.
const TESTNET: (&str, &str) = ("wss://wspap.okx.com/ws/v5/public", "https://openapi.okx.com");

/// How many channels go in one subscribe request. OKX allows 64 KB per
/// request; a hundred channels stay far below that.
const ARGS_PER_REQUEST: usize = 100;
/// OKX closes a connection after 30 seconds without data, and answers the text
/// `ping` with `pong`.
const PING_EVERY: Duration = Duration::from_secs(20);
/// Pongs answer every ping, so a minute of silence means a dead connection.
const STALE_AFTER: Duration = Duration::from_secs(60);
/// The `books` channel keeps 400 levels per side.
pub(crate) const BOOK_LEVELS: usize = 400;
/// How many events may wait unread in an [`EventStream`].
const STREAM_CAPACITY: usize = 4096;
/// OKX's answer to an instrument id it does not list.
const NO_SUCH_INSTRUMENT: &str = "51001";

/// A client for OKX Spot public market data. Cheap to clone.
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
    /// Which OKX site to use: [`Endpoint::Global`] (the default),
    /// [`Endpoint::Eea`] for OKX EEA, or [`Endpoint::Testnet`] for demo
    /// trading. [`Endpoint::Custom`] takes the full WebSocket URL, and needs
    /// [`rest_url`](Self::rest_url) too.
    pub fn endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoint = endpoint;
        self
    }

    /// Use this WebSocket URL, such as OKX EEA's demo trading host
    /// `wss://wseeapap.okx.com/ws/v5/public`.
    pub fn ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    /// Use this REST base URL, such as `https://us.okx.com`.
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
            other => return Err(Error::Unsupported(format!("OKX endpoint {other:?}"))),
        };
        let ws_url = self.ws_url.or(ws_default).expect("every endpoint has a WebSocket URL");
        let rest_base = self
            .rest_base
            .or(rest_default)
            .ok_or_else(|| Error::Config("a custom endpoint needs rest_url too".into()))?;

        let mut headers = reqwest::header::HeaderMap::new();
        if self.endpoint == Endpoint::Testnet {
            headers.insert("x-simulated-trading", reqwest::header::HeaderValue::from_static("1"));
        }
        let tls = client_config(self.extra_ca.as_deref())?;
        let http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .timeout(self.rest_timeout)
            .default_headers(headers)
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
    /// carries. The default is 20; OKX keeps 400.
    pub depth: usize,
}

impl Default for BookOptions {
    fn default() -> Self {
        Self { depth: 20 }
    }
}

impl BookOptions {
    /// Carry this many levels per side in each book event.
    pub fn depth(mut self, depth: usize) -> Self {
        self.depth = depth;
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

    /// Look up spot instruments, such as `["BTC-USDT", "ETH-EUR"]`, with their
    /// base and quote currencies. Fails if one of them is not listed.
    pub async fn symbols<S: AsRef<str>>(&self, names: &[S]) -> Result<Vec<Symbol>> {
        let wanted: Vec<String> = names.iter().map(|n| n.as_ref().to_uppercase()).collect();
        let query: Vec<(&str, &str)> = match wanted.as_slice() {
            [] => return Ok(Vec::new()),
            [one] => vec![("instType", "SPOT"), ("instId", one.as_str())],
            // One call lists every spot instrument.
            _ => vec![("instType", "SPOT")],
        };
        let response: RestResponse<Instrument> =
            self.get("/api/v5/public/instruments", &query).await?;
        let instruments = match response.code.as_str() {
            "0" => response.data.unwrap_or_default(),
            NO_SUCH_INSTRUMENT => Vec::new(),
            code => {
                return Err(Error::Protocol(format!(
                    "/api/v5/public/instruments: {} (code {code})",
                    response.msg
                )));
            }
        };
        let mut found: HashMap<String, Symbol> = instruments
            .into_iter()
            .map(|i| {
                if i.state != "live" {
                    tracing::warn!(symbol = %i.inst_id, state = %i.state, "instrument is not live");
                }
                (i.inst_id.clone(), Symbol::new(i.inst_id, i.base_ccy, i.quote_ccy))
            })
            .collect();
        wanted
            .iter()
            .map(|name| {
                found.remove(name).ok_or_else(|| {
                    Error::Unsupported(format!(
                        "OKX lists no spot instrument {name} (ids look like BTC-USDT)"
                    ))
                })
            })
            .collect()
    }

    /// Trades of these instruments, on one connection.
    ///
    /// OKX sends the fills of one taker order at one price as one trade: its
    /// [`id`](venuewire_core::Trade::id) is the last fill's id and its
    /// quantity is their sum. Fill ids run one by one per instrument, so missed
    /// trades are reported as [`Event::Gap`](venuewire_core::Event::Gap).
    pub async fn trades<S: AsRef<str>>(&self, symbols: &[S]) -> Result<EventStream> {
        let symbols = self.symbols(symbols).await?;
        if symbols.is_empty() {
            return Err(Error::Config("no symbols given".into()));
        }
        let ids: Vec<&str> = symbols.iter().map(Symbol::native).collect();
        let ws = WsConnection::spawn(self.ws_config("trades", &ids))?;
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(trades::run(ws, symbols, tx));
        Ok(EventStream::new(rx, task))
    }

    /// The order book of one instrument, with the default [`BookOptions`].
    pub async fn order_book(&self, symbol: &str) -> Result<EventStream> {
        self.order_book_with(symbol, BookOptions::default()).await
    }

    /// The order book of one instrument, from the `books` channel's snapshot
    /// and updates. After a gap it subscribes again for a fresh snapshot, and
    /// says so with [`Event::Gap`](venuewire_core::Event::Gap) and
    /// [`Event::Resynced`](venuewire_core::Event::Resynced).
    pub async fn order_book_with(&self, symbol: &str, options: BookOptions) -> Result<EventStream> {
        let symbol = self.symbols(&[symbol]).await?.remove(0);
        let ws = WsConnection::spawn(self.ws_config("books", &[symbol.native()]))?;
        let (tx, rx) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(book::run(ws, symbol, options, tx));
        Ok(EventStream::new(rx, task))
    }

    /// A public connection that subscribes to this channel of these
    /// instruments on each connect.
    fn ws_config(&self, channel: &str, inst_ids: &[&str]) -> WsConfig {
        let mut config = WsConfig::new(self.inner.ws_url.clone())
            .subscribe(
                inst_ids.chunks(ARGS_PER_REQUEST).map(|chunk| request("subscribe", channel, chunk)),
            )
            .client_ping(PING_EVERY, "ping")
            .stale_after(STALE_AFTER);
        if let Some(ca) = &self.inner.extra_ca {
            config = config.extra_ca(ca);
        }
        config
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<RestResponse<T>> {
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
        if status.as_u16() == 429 {
            return Err(Error::RateLimited { venue: Venue::Okx, retry_after: None });
        }
        let body = response.text().await.map_err(|e| Error::Connect {
            url: url.clone(),
            message: format!("reading the response: {e}"),
        })?;
        // OKX puts its error code in the body, even on 4xx answers.
        match serde_json::from_str::<RestResponse<T>>(&body) {
            Ok(response) => Ok(response),
            Err(_) if !status.is_success() => {
                let preview = crate::wire::preview(&body);
                Err(Error::Protocol(format!("{path} returned {status}: {preview}")))
            }
            Err(e) => Err(Error::Decode(format!("{path}: {e}"))),
        }
    }
}

/// A `subscribe` or `unsubscribe` request for one channel of these
/// instruments.
pub(crate) fn request(op: &str, channel: &str, inst_ids: &[&str]) -> String {
    let args: Vec<_> =
        inst_ids.iter().map(|id| serde_json::json!({ "channel": channel, "instId": id })).collect();
    serde_json::json!({ "op": op, "args": args }).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eea_is_okx_eea() {
        let client = Client::new(Endpoint::Eea).unwrap();
        assert_eq!(client.inner.ws_url, "wss://wseea.okx.com/ws/v5/public");
        assert_eq!(client.inner.rest_base, "https://eea.okx.com");
    }

    #[test]
    fn a_custom_endpoint_needs_a_rest_url() {
        let error = Client::new(Endpoint::Custom("ws://127.0.0.1:1".into())).unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
    }

    #[test]
    fn subscriptions_are_split_into_requests_of_a_hundred() {
        let client = Client::new(Endpoint::Global).unwrap();
        let names: Vec<String> = (0..230).map(|n| format!("S{n}-USDT")).collect();
        let ids: Vec<&str> = names.iter().map(String::as_str).collect();
        let config = client.ws_config("trades", &ids);
        assert_eq!(config.subscribe.len(), 3);
        assert!(
            config.subscribe[0].starts_with(r#"{"args":[{"channel":"trades","instId":"S0-USDT"},"#)
        );
        assert!(config.subscribe[2].contains("S229-USDT"));
        assert_eq!(config.client_ping.unwrap().payload, "ping");
    }
}
