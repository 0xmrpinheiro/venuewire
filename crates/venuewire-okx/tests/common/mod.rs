//! A fake OKX: a WebSocket server and a REST server on local ports.

#![allow(dead_code, unreachable_pub)]

use futures_util::{SinkExt, StreamExt};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};
use venuewire_core::{Endpoint, Event, EventStream};
use venuewire_okx::Client;

pub type Ws = WebSocketStream<TcpStream>;

pub const WAIT: Duration = Duration::from_secs(10);

pub fn fixture(name: &str) -> String {
    let path = format!("{}/../../fixtures/okx/{name}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// What the fake servers were asked.
#[derive(Clone, Default)]
pub struct Log {
    /// WebSocket request paths, such as `/ws/v5/public`.
    pub ws: Arc<Mutex<Vec<String>>>,
    /// REST request lines, such as `/api/v5/public/instruments?instType=SPOT`.
    pub rest: Arc<Mutex<Vec<String>>>,
}

impl Log {
    pub fn ws(&self) -> Vec<String> {
        self.ws.lock().unwrap().clone()
    }

    pub fn rest(&self) -> Vec<String> {
        self.rest.lock().unwrap().clone()
    }

    pub fn rest_calls(&self, path: &str) -> usize {
        self.rest().iter().filter(|line| line.starts_with(path)).count()
    }
}

/// A REST answer: status, extra headers, body.
pub struct Reply(pub u16, pub Vec<(&'static str, String)>, pub String);

impl Reply {
    pub fn ok(body: impl Into<String>) -> Self {
        Reply(200, vec![], body.into())
    }
}

/// Starts both servers. `ws` handles each WebSocket connection, numbered from
/// 1; `rest` answers each REST call, given its path and its number for that
/// path, from 1. `/api/v5/public/instruments` answers from the fixtures
/// (both sites' instruments) unless `rest` handles it.
pub async fn start<W, WF, R>(ws: W, rest: R) -> (Client, Log)
where
    W: Fn(u64, Ws) -> WF + Send + Sync + 'static,
    WF: Future<Output = ()> + Send + 'static,
    R: Fn(&str, usize) -> Option<Reply> + Send + Sync + 'static,
{
    let log = Log::default();

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_log = log.clone();
    tokio::spawn(async move {
        let mut n = 0;
        while let Ok((tcp, _)) = ws_listener.accept().await {
            n += 1;
            let paths = ws_log.ws.clone();
            let callback = move |request: &Request, response: Response| {
                paths.lock().unwrap().push(request.uri().to_string());
                Ok(response)
            };
            if let Ok(stream) = accept_hdr_async(tcp, callback).await {
                tokio::spawn(ws(n, stream));
            }
        }
    });

    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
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
                let reply = rest(&target, n).unwrap_or_else(|| {
                    if path == "/api/v5/public/instruments" {
                        Reply::ok(instruments(&target))
                    } else {
                        Reply(404, vec![], r#"{"code":-1,"msg":"not found"}"#.into())
                    }
                });
                write_response(&mut tcp, reply).await;
            });
        }
    });

    let client = Client::builder()
        .endpoint(Endpoint::Custom(format!("ws://{ws_addr}/ws/v5/public")))
        .rest_url(format!("http://{rest_addr}"))
        .build()
        .unwrap();
    (client, log)
}

/// The request target of an HTTP/1.1 request, such as `/api/v3/depth?symbol=X`.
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
    let request_line = text.lines().next()?;
    Some(request_line.split(' ').nth(1)?.to_string())
}

async fn write_response(tcp: &mut TcpStream, Reply(status, headers, body): Reply) {
    let mut head = format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let _ = tcp.write_all(head.as_bytes()).await;
    let _ = tcp.write_all(body.as_bytes()).await;
    let _ = tcp.shutdown().await;
}

/// Keep a WebSocket open until the client goes away.
pub async fn hold(mut ws: Ws) {
    while let Some(Ok(_)) = ws.next().await {}
}

pub async fn send(ws: &mut Ws, text: impl Into<String>) {
    ws.send(Message::text(text.into())).await.unwrap();
}

/// Both recorded sites' instruments, as a `public/instruments` answer: the
/// one named by `instId`, or all of them.
pub fn instruments(target: &str) -> String {
    let wanted = target.split(['?', '&']).find_map(|p| p.strip_prefix("instId="));
    let mut list = Vec::new();
    for site in ["global", "eea"] {
        let answer: serde_json::Value =
            serde_json::from_str(&fixture(&format!("{site}-instruments.json"))).unwrap();
        list.extend(answer["data"].as_array().unwrap().iter().cloned());
    }
    list.retain(|i| wanted.is_none_or(|id| i["instId"] == id));
    if list.is_empty() {
        return r#"{"code":"51001","data":[],"msg":"Instrument ID doesn't exist."}"#.into();
    }
    serde_json::json!({"code": "0", "msg": "", "data": list}).to_string()
}

/// The next text message the client sent, skipping pings.
pub async fn recv(ws: &mut Ws) -> String {
    loop {
        match tokio::time::timeout(WAIT, ws.next()).await.expect("a message in time") {
            Some(Ok(Message::Text(text))) if text.as_str() != "ping" => {
                return text.as_str().to_owned();
            }
            Some(Ok(_)) => continue,
            other => panic!("expected text, got {other:?}"),
        }
    }
}

/// A handmade BTC-USDT `books` push, which sets the bid at 100 to `seq` and
/// keeps the ask at 101.
pub fn book(action: &str, prev: i64, seq: u64) -> String {
    format!(
        r#"{{"arg":{{"channel":"books","instId":"BTC-USDT"}},"action":"{action}","data":[{{"asks":[["101","1","0","1"]],"bids":[["100","{seq}","0","1"]],"ts":"{seq}","checksum":0,"prevSeqId":{prev},"seqId":{seq}}}]}}"#
    )
}

/// A `books` update with no levels: OKX's sign of life.
pub fn keep_alive(seq: u64) -> String {
    format!(
        r#"{{"arg":{{"channel":"books","instId":"BTC-USDT"}},"action":"update","data":[{{"asks":[],"bids":[],"ts":"1","checksum":0,"prevSeqId":{seq},"seqId":{seq}}}]}}"#
    )
}

/// A handmade BTC-USDT trade: `count` fills up to fill id `id`.
pub fn trade(id: u64, count: u64) -> String {
    format!(
        r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT"}},"data":[{{"instId":"BTC-USDT","tradeId":"{id}","px":"25.125","sz":"1","side":"buy","ts":"{id}","count":"{count}","source":"0","seqId":{id}}}]}}"#
    )
}

/// The next item of the stream, which must be an event.
pub async fn next(stream: &mut EventStream) -> Event {
    match tokio::time::timeout(WAIT, stream.next()).await {
        Ok(Some(Ok(event))) => event,
        other => panic!("expected an event, got {other:?}"),
    }
}

/// The next event that is not a book update.
pub async fn next_non_book(stream: &mut EventStream) -> Event {
    loop {
        match next(stream).await {
            Event::Book(_) => continue,
            event => return event,
        }
    }
}

/// Book events until one reaches `update_id`.
pub async fn books_until(stream: &mut EventStream, update_id: u64) -> Vec<Event> {
    let mut seen = Vec::new();
    loop {
        let event = next(stream).await;
        let done = matches!(&event, Event::Book(top) if top.update_id >= update_id);
        seen.push(event);
        if done {
            return seen;
        }
    }
}
