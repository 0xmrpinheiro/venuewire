//! A fake venue: a WebSocket server that plays a script on each connection,
//! and an HTTP server that answers REST calls, both on local ports.

use futures_util::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};

type Ws = WebSocketStream<TcpStream>;

/// One step of what the fake WebSocket server does on a connection. After the
/// last step it keeps the connection open and logs what the client sends.
#[derive(Debug, Clone)]
pub enum Step {
    /// Wait for the client's next text message, other than a ping.
    Recv,
    /// Send this text.
    Send(String),
    /// Wait this long.
    Pause(Duration),
    /// Close the connection.
    Close,
}

/// A REST answer.
#[derive(Debug, Clone)]
pub struct Reply {
    /// HTTP status.
    pub status: u16,
    /// JSON body.
    pub body: String,
}

impl Reply {
    /// A `200 OK` with this body.
    pub fn ok(body: impl Into<String>) -> Self {
        Self { status: 200, body: body.into() }
    }

    /// Any status, with this body.
    pub fn status(status: u16, body: impl Into<String>) -> Self {
        Self { status, body: body.into() }
    }
}

/// What the fake servers were asked.
#[derive(Debug, Clone, Default)]
pub struct Log {
    ws: Arc<Mutex<Vec<String>>>,
    sent: Arc<Mutex<Vec<String>>>,
    rest: Arc<Mutex<Vec<String>>>,
}

impl Log {
    /// WebSocket request paths, one per connection.
    pub fn ws(&self) -> Vec<String> {
        self.ws.lock().unwrap().clone()
    }

    /// Text messages the client sent, pings left out.
    pub fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }

    /// REST request targets, such as `/api/v3/depth?symbol=BTCUSDT&limit=1000`.
    pub fn rest(&self) -> Vec<String> {
        self.rest.lock().unwrap().clone()
    }
}

/// A running fake venue.
#[derive(Debug, Clone)]
pub struct Fake {
    /// `ws://127.0.0.1:<port>`, without a path.
    pub ws_base: String,
    /// `http://127.0.0.1:<port>`.
    pub rest_base: String,
    /// What it was asked.
    pub log: Log,
}

/// Starts a fake venue. `script` gives the steps for each WebSocket
/// connection, numbered from 1; `rest` answers each REST call, given its
/// target and its number for that path, from 1.
pub async fn start<S, R>(script: S, rest: R) -> std::io::Result<Fake>
where
    S: Fn(u64) -> Vec<Step> + Send + Sync + 'static,
    R: Fn(&str, usize) -> Reply + Send + Sync + 'static,
{
    let log = Log::default();

    let ws_listener = TcpListener::bind("127.0.0.1:0").await?;
    let ws_addr = ws_listener.local_addr()?;
    let ws_log = log.clone();
    let script = Arc::new(script);
    tokio::spawn(async move {
        let mut n = 0;
        while let Ok((tcp, _)) = ws_listener.accept().await {
            n += 1;
            let paths = ws_log.ws.clone();
            let callback = move |request: &Request, response: Response| {
                paths.lock().unwrap().push(request.uri().to_string());
                Ok(response)
            };
            if let Ok(ws) = accept_hdr_async(tcp, callback).await {
                tokio::spawn(play(ws, script(n), ws_log.clone()));
            }
        }
    });

    let rest_listener = TcpListener::bind("127.0.0.1:0").await?;
    let rest_addr = rest_listener.local_addr()?;
    let rest_log = log.clone();
    let rest = Arc::new(rest);
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = rest_listener.accept().await {
            let log = rest_log.clone();
            let rest = rest.clone();
            tokio::spawn(async move {
                let Some(target) = read_request(&mut tcp).await else { return };
                let path = target.split('?').next().unwrap_or_default().to_string();
                let n = {
                    let mut lines = log.rest.lock().unwrap();
                    lines.push(target.clone());
                    lines.iter().filter(|l| l.split('?').next() == Some(path.as_str())).count()
                };
                write_response(&mut tcp, rest(&target, n)).await;
            });
        }
    });

    Ok(Fake { ws_base: format!("ws://{ws_addr}"), rest_base: format!("http://{rest_addr}"), log })
}

async fn play(mut ws: Ws, steps: Vec<Step>, log: Log) {
    for step in steps {
        match step {
            Step::Recv => {
                if recv(&mut ws, &log).await.is_none() {
                    return;
                }
            }
            Step::Send(text) => {
                if ws.send(Message::text(text)).await.is_err() {
                    return;
                }
            }
            Step::Pause(duration) => tokio::time::sleep(duration).await,
            Step::Close => {
                let _ = ws.close(None).await;
                return;
            }
        }
    }
    while recv(&mut ws, &log).await.is_some() {}
}

/// The client's next text message other than a ping, logged.
async fn recv(ws: &mut Ws, log: &Log) -> Option<String> {
    loop {
        match ws.next().await? {
            Ok(Message::Text(text)) => {
                let text = text.as_str();
                if text == "ping" || text.contains(r#""op":"ping""#) {
                    continue;
                }
                log.sent.lock().unwrap().push(text.to_owned());
                return Some(text.to_owned());
            }
            Ok(Message::Close(_)) | Err(_) => return None,
            Ok(_) => continue,
        }
    }
}

/// The request target of an HTTP/1.1 request.
async fn read_request(tcp: &mut TcpStream) -> Option<String> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    while !buffer.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = tcp.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..n]);
    }
    let text = String::from_utf8_lossy(&buffer);
    Some(text.lines().next()?.split(' ').nth(1)?.to_string())
}

async fn write_response(tcp: &mut TcpStream, reply: Reply) {
    let head = format!(
        "HTTP/1.1 {} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        reply.status,
        reply.body.len()
    );
    let _ = tcp.write_all(head.as_bytes()).await;
    let _ = tcp.write_all(reply.body.as_bytes()).await;
    let _ = tcp.shutdown().await;
}
