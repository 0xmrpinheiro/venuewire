//! A WebSocket connection that looks after itself.
//!
//! [`WsConnection`] runs in a background task. It:
//!
//! - reconnects after any failure, with [`Backoff`] between attempts,
//! - sends the subscribe messages again on every new connection,
//! - answers pings, and sends the venue's own ping text when it needs one,
//! - treats a connection on which nothing arrives as dead,
//! - replaces a connection once it reaches a maximum age, before the venue
//!   cuts it off.
//!
//! It yields [`WsEvent`]s: the text messages, and every connect and disconnect,
//! so that the venue crate can resync and tell the user.

use crate::backoff::Backoff;
use crate::error::{Error, Result};
use crate::tls::client_config;
use futures_util::{SinkExt, Stream, StreamExt};
use rustls::ClientConfig;
use std::future::pending;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{Connector, connect_async_tls_with_config};
use tracing::{debug, info, warn};

/// Settings of a [`WsConnection`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WsConfig {
    /// A `ws://` or `wss://` URL.
    pub url: String,
    /// Text messages sent, in order, right after each connect.
    pub subscribe: Vec<String>,
    /// How long opening a connection may take.
    pub connect_timeout: Duration,
    /// A connection on which nothing arrives for this long is taken as dead.
    pub stale_after: Duration,
    /// After a connection stayed up this long, the backoff starts again from
    /// its base.
    pub stable_after: Duration,
    /// Replace each connection after this long, if set. Some venues close
    /// connections after a fixed time, such as 24 hours.
    pub max_age: Option<Duration>,
    /// A text ping the venue expects from the client, if any.
    pub client_ping: Option<ClientPing>,
    /// The first delay before reconnecting.
    pub backoff_base: Duration,
    /// The longest delay before reconnecting.
    pub backoff_max: Duration,
    /// A PEM file of extra CA certificates to trust.
    pub extra_ca: Option<PathBuf>,
    /// How many events may wait unread before the connection task pauses.
    pub channel_capacity: usize,
}

impl WsConfig {
    /// Settings for `url`, with defaults that suit the venues in venuewire:
    /// 10 s to connect, stale after 30 s of silence, stable after 30 s, and a
    /// backoff from 500 ms to 30 s.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            subscribe: Vec::new(),
            connect_timeout: Duration::from_secs(10),
            stale_after: Duration::from_secs(30),
            stable_after: Duration::from_secs(30),
            max_age: None,
            client_ping: None,
            backoff_base: Duration::from_millis(500),
            backoff_max: Duration::from_secs(30),
            extra_ca: None,
            channel_capacity: 1024,
        }
    }

    /// Send these messages after each connect.
    pub fn subscribe(mut self, messages: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.subscribe = messages.into_iter().map(Into::into).collect();
        self
    }

    /// Take the connection as dead after this long without a message.
    pub fn stale_after(mut self, after: Duration) -> Self {
        self.stale_after = after;
        self
    }

    /// Replace each connection after this long.
    pub fn max_age(mut self, age: Duration) -> Self {
        self.max_age = Some(age);
        self
    }

    /// Send `payload` as a text message every `every`.
    pub fn client_ping(mut self, every: Duration, payload: impl Into<String>) -> Self {
        self.client_ping = Some(ClientPing { every, payload: payload.into() });
        self
    }

    /// Wait from `base` up to `max` between reconnect attempts.
    pub fn backoff(mut self, base: Duration, max: Duration) -> Self {
        self.backoff_base = base;
        self.backoff_max = max;
        self
    }

    /// Restart the backoff after a connection stayed up this long.
    pub fn stable_after(mut self, after: Duration) -> Self {
        self.stable_after = after;
        self
    }

    /// Allow this long for opening a connection.
    pub fn connect_timeout(mut self, after: Duration) -> Self {
        self.connect_timeout = after;
        self
    }

    /// Also trust the CA certificates in this PEM file.
    pub fn extra_ca(mut self, path: impl Into<PathBuf>) -> Self {
        self.extra_ca = Some(path.into());
        self
    }
}

/// A text ping that the client sends on a timer, for venues that ask for one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientPing {
    /// How often to send it.
    pub every: Duration,
    /// The text to send, such as `ping` or `{"op":"ping"}`.
    pub payload: String,
}

/// What happened on a [`WsConnection`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WsEvent {
    /// A connection is open and the subscribe messages were sent.
    Connected {
        /// The number of the connection, counting from 1.
        connection: u64,
    },
    /// A text message from the venue.
    Text(String),
    /// An open connection was lost.
    Disconnected {
        /// The number of the connection that was lost.
        connection: u64,
        /// Why it was lost.
        reason: DisconnectReason,
        /// The wait before the next attempt.
        retry_in: Duration,
    },
    /// A connection could not be opened.
    ConnectFailed {
        /// Why.
        error: String,
        /// The wait before the next attempt.
        retry_in: Duration,
    },
}

/// Why a connection was lost.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DisconnectReason {
    /// The venue closed the connection.
    Closed,
    /// Nothing arrived for [`WsConfig::stale_after`].
    Stale,
    /// The connection reached [`WsConfig::max_age`] and was replaced.
    MaxAge,
    /// [`WsConnection::reconnect`] was called.
    Requested,
    /// Reading or writing failed.
    Error(String),
}

/// A WebSocket connection, kept open by a background task until it is dropped.
///
/// Read it as a [`Stream`] of [`WsEvent`]s, or with [`next_event`](Self::next_event).
#[derive(Debug)]
pub struct WsConnection {
    events: mpsc::Receiver<WsEvent>,
    commands: mpsc::UnboundedSender<Command>,
    task: JoinHandle<()>,
}

impl WsConnection {
    /// Start connecting in the background. Must be called inside a Tokio runtime.
    ///
    /// Fails only on settings that cannot work, such as a URL that is not
    /// `ws://` or `wss://`. Connection failures come later, as events.
    pub fn spawn(config: WsConfig) -> Result<Self> {
        if !(config.url.starts_with("ws://") || config.url.starts_with("wss://")) {
            return Err(Error::Config(format!("not a WebSocket URL: {}", config.url)));
        }
        if config.channel_capacity == 0 {
            return Err(Error::Config("channel_capacity must be at least 1".into()));
        }
        let tls = Arc::new(client_config(config.extra_ca.as_deref())?);
        let (events_tx, events) = mpsc::channel(config.channel_capacity);
        let (commands, commands_rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(config, tls, events_tx, commands_rx));
        Ok(Self { events, commands, task })
    }

    /// The next event, or `None` once the background task has stopped.
    pub async fn next_event(&mut self) -> Option<WsEvent> {
        self.events.recv().await
    }

    /// Send a text message on the open connection, or on the next one if none
    /// is open right now.
    pub fn send(&self, text: impl Into<String>) -> Result<()> {
        self.commands.send(Command::Send(text.into())).map_err(|_| Error::Closed)
    }

    /// Close the open connection and open a new one at once, such as when the
    /// venue announces that it will shut the connection down.
    pub fn reconnect(&self) -> Result<()> {
        self.commands.send(Command::Reconnect).map_err(|_| Error::Closed)
    }
}

#[derive(Debug)]
enum Command {
    Send(String),
    Reconnect,
}

impl Stream for WsConnection {
    type Item = WsEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<WsEvent>> {
        self.events.poll_recv(cx)
    }
}

impl Drop for WsConnection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Connects again and again until the receiver is dropped.
async fn run(
    config: WsConfig,
    tls: Arc<ClientConfig>,
    events: mpsc::Sender<WsEvent>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    let mut backoff = Backoff::new(config.backoff_base, config.backoff_max);
    let mut connection = 0;

    loop {
        let connector = Connector::Rustls(tls.clone());
        let connect = connect_async_tls_with_config(&config.url, None, false, Some(connector));
        let ws = match timeout(config.connect_timeout, connect).await {
            Ok(Ok((ws, _response))) => ws,
            failed => {
                let error = match failed {
                    Ok(Err(e)) => e.to_string(),
                    _ => format!("timed out after {:?}", config.connect_timeout),
                };
                let retry_in = backoff.next_delay();
                warn!(url = %config.url, %error, ?retry_in, "WebSocket connect failed");
                if events.send(WsEvent::ConnectFailed { error, retry_in }).await.is_err() {
                    return;
                }
                sleep(retry_in).await;
                continue;
            }
        };

        connection += 1;
        info!(url = %config.url, connection, "WebSocket connected");
        let connected_at = Instant::now();
        let Some(reason) = session(&config, ws, connection, &events, &mut commands).await else {
            return;
        };
        if connected_at.elapsed() >= config.stable_after {
            backoff.reset();
        }
        let retry_in = if matches!(reason, DisconnectReason::MaxAge | DisconnectReason::Requested) {
            Duration::ZERO
        } else {
            backoff.next_delay()
        };
        info!(connection, ?reason, ?retry_in, "WebSocket disconnected");
        let event = WsEvent::Disconnected { connection, reason, retry_in };
        if events.send(event).await.is_err() {
            return;
        }
        sleep(retry_in).await;
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Runs one connection. Returns why it ended, or `None` when nobody reads the
/// events any more.
async fn session(
    config: &WsConfig,
    ws: Socket,
    connection: u64,
    events: &mpsc::Sender<WsEvent>,
    commands: &mut mpsc::UnboundedReceiver<Command>,
) -> Option<DisconnectReason> {
    let (mut write, mut read) = ws.split();
    let write_error = |e: tokio_tungstenite::tungstenite::Error| {
        Some(DisconnectReason::Error(format!("sending failed: {e}")))
    };

    for message in &config.subscribe {
        if let Err(e) = write.send(Message::text(message.as_str())).await {
            return write_error(e);
        }
    }
    events.send(WsEvent::Connected { connection }).await.ok()?;

    let started = Instant::now();
    let mut last_received = started;
    let mut ping =
        config.client_ping.as_ref().map(|p| tokio::time::interval_at(started + p.every, p.every));

    loop {
        let ping_due = async {
            match ping.as_mut() {
                Some(interval) => interval.tick().await,
                None => pending().await,
            }
        };
        let too_old = async {
            match config.max_age {
                Some(age) => sleep_until(started + age).await,
                None => pending().await,
            }
        };

        tokio::select! {
            message = read.next() => {
                let message = match message {
                    None => return Some(DisconnectReason::Closed),
                    Some(Err(e)) => return Some(DisconnectReason::Error(e.to_string())),
                    Some(Ok(message)) => message,
                };
                last_received = Instant::now();
                match message {
                    Message::Text(text) => {
                        events.send(WsEvent::Text(text.as_str().to_owned())).await.ok()?;
                    }
                    Message::Binary(bytes) => match std::str::from_utf8(&bytes) {
                        Ok(text) => events.send(WsEvent::Text(text.to_owned())).await.ok()?,
                        Err(_) => debug!(len = bytes.len(), "ignoring a binary message"),
                    },
                    Message::Ping(payload) => {
                        if let Err(e) = write.send(Message::Pong(payload)).await {
                            return write_error(e);
                        }
                    }
                    Message::Close(frame) => {
                        debug!(?frame, "closed by the server");
                        return Some(DisconnectReason::Closed);
                    }
                    _ => {}
                }
            }
            () = sleep_until(last_received + config.stale_after) => {
                return Some(DisconnectReason::Stale);
            }
            command = commands.recv() => {
                // `None` only when the `WsConnection` is gone, which aborts this task.
                match command? {
                    Command::Send(text) => {
                        if let Err(e) = write.send(Message::text(text)).await {
                            return write_error(e);
                        }
                    }
                    Command::Reconnect => {
                        let _ = write.send(Message::Close(None)).await;
                        return Some(DisconnectReason::Requested);
                    }
                }
            }
            _ = ping_due => {
                if let Some(ping) = &config.client_ping
                    && let Err(e) = write.send(Message::text(ping.payload.as_str())).await
                {
                    return write_error(e);
                }
            }
            () = too_old => {
                let _ = write.send(Message::Close(None)).await;
                return Some(DisconnectReason::MaxAge);
            }
        }
    }
}
