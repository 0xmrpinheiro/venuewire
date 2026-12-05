//! `WsConnection` against an in-process WebSocket server.

use futures_util::{SinkExt, StreamExt};
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, accept_async};
use venuewire_core::ws::{DisconnectReason, WsConfig, WsConnection, WsEvent};

const WAIT: Duration = Duration::from_secs(5);

type Server = WebSocketStream<TcpStream>;

/// A server that runs `handle` for each connection it accepts, numbered from 1.
async fn serve<F, Fut>(handle: F) -> SocketAddr
where
    F: Fn(u64, Server) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut n = 0;
        while let Ok((tcp, _)) = listener.accept().await {
            n += 1;
            if let Ok(ws) = accept_async(tcp).await {
                tokio::spawn(handle(n, ws));
            }
        }
    });
    addr
}

fn config(addr: SocketAddr) -> WsConfig {
    WsConfig::new(format!("ws://{addr}"))
        .backoff(Duration::from_millis(10), Duration::from_millis(50))
        .stale_after(Duration::from_secs(5))
}

async fn next(conn: &mut WsConnection) -> WsEvent {
    tokio::time::timeout(WAIT, conn.next_event())
        .await
        .expect("an event in time")
        .expect("the connection task is running")
}

/// The next text message the server receives, skipping pongs.
async fn recv_text(ws: &mut Server) -> String {
    loop {
        match tokio::time::timeout(WAIT, ws.next()).await.expect("a message in time") {
            Some(Ok(Message::Text(text))) => return text.as_str().to_owned(),
            Some(Ok(_)) => continue,
            other => panic!("expected text, got {other:?}"),
        }
    }
}

/// Keep the connection open until the client goes away.
async fn hold(mut ws: Server) {
    while let Some(Ok(_)) = ws.next().await {}
}

fn is_disconnect(event: &WsEvent, connection: u64, reason: DisconnectReason) -> bool {
    matches!(event, WsEvent::Disconnected { connection: c, reason: r, .. } if *c == connection && *r == reason)
}

#[tokio::test]
async fn subscribes_then_yields_the_messages() {
    let addr = serve(|_, mut ws| async move {
        assert_eq!(recv_text(&mut ws).await, "sub-1");
        assert_eq!(recv_text(&mut ws).await, "sub-2");
        ws.send(Message::text("hello")).await.unwrap();
        ws.send(Message::binary(b"world".to_vec())).await.unwrap();
        hold(ws).await;
    })
    .await;

    let mut conn = WsConnection::spawn(config(addr).subscribe(["sub-1", "sub-2"])).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    assert_eq!(next(&mut conn).await, WsEvent::Text("hello".into()));
    assert_eq!(next(&mut conn).await, WsEvent::Text("world".into()));
}

#[tokio::test]
async fn reconnects_after_the_server_closes_and_subscribes_again() {
    let addr = serve(|n, mut ws| async move {
        assert_eq!(recv_text(&mut ws).await, "sub");
        ws.send(Message::text(format!("connection {n}"))).await.unwrap();
        if n == 1 {
            ws.close(None).await.unwrap();
        } else {
            hold(ws).await;
        }
    })
    .await;

    let mut conn = WsConnection::spawn(config(addr).subscribe(["sub"])).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    assert_eq!(next(&mut conn).await, WsEvent::Text("connection 1".into()));
    let event = next(&mut conn).await;
    assert!(is_disconnect(&event, 1, DisconnectReason::Closed), "{event:?}");
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 2 });
    assert_eq!(next(&mut conn).await, WsEvent::Text("connection 2".into()));
}

#[tokio::test]
async fn a_silent_connection_is_stale_and_replaced() {
    let addr = serve(|_, ws| hold(ws)).await;

    let config = config(addr).stale_after(Duration::from_millis(200));
    let mut conn = WsConnection::spawn(config).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    let event = next(&mut conn).await;
    assert!(is_disconnect(&event, 1, DisconnectReason::Stale), "{event:?}");
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 2 });
}

#[tokio::test]
async fn client_pings_do_not_hide_a_silent_server() {
    let addr = serve(|_, ws| hold(ws)).await;

    let config = config(addr)
        .stale_after(Duration::from_millis(300))
        .client_ping(Duration::from_millis(50), "ping");
    let mut conn = WsConnection::spawn(config).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    let event = next(&mut conn).await;
    assert!(is_disconnect(&event, 1, DisconnectReason::Stale), "{event:?}");
}

#[tokio::test]
async fn answers_server_pings_with_the_same_payload() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = std::sync::Mutex::new(Some(tx));
    let addr = serve(move |_, mut ws| {
        let tx = tx.lock().unwrap().take();
        async move {
            ws.send(Message::Ping(b"are you there".to_vec().into())).await.unwrap();
            loop {
                match ws.next().await {
                    Some(Ok(Message::Pong(payload))) => {
                        let _ = tx.unwrap().send(payload.to_vec());
                        break;
                    }
                    Some(Ok(_)) => continue,
                    other => panic!("expected a pong, got {other:?}"),
                }
            }
            hold(ws).await;
        }
    })
    .await;

    let mut conn = WsConnection::spawn(config(addr)).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    let pong = tokio::time::timeout(WAIT, rx).await.unwrap().unwrap();
    assert_eq!(pong, b"are you there");
}

#[tokio::test]
async fn sends_the_client_ping_on_its_timer() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let addr = serve(move |_, mut ws| {
        let tx = tx.clone();
        async move {
            for _ in 0..2 {
                tx.send(recv_text(&mut ws).await).unwrap();
            }
            hold(ws).await;
        }
    })
    .await;

    let config = config(addr).client_ping(Duration::from_millis(50), r#"{"op":"ping"}"#);
    let _conn = WsConnection::spawn(config).unwrap();
    for _ in 0..2 {
        let text = tokio::time::timeout(WAIT, rx.recv()).await.unwrap().unwrap();
        assert_eq!(text, r#"{"op":"ping"}"#);
    }
}

#[tokio::test]
async fn sends_messages_on_request() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let addr = serve(move |_, mut ws| {
        let tx = tx.clone();
        async move {
            tx.send(recv_text(&mut ws).await).unwrap();
            hold(ws).await;
        }
    })
    .await;

    let mut conn = WsConnection::spawn(config(addr)).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    conn.send("subscribe more").unwrap();
    let text = tokio::time::timeout(WAIT, rx.recv()).await.unwrap().unwrap();
    assert_eq!(text, "subscribe more");
}

#[tokio::test]
async fn replaces_a_connection_at_its_maximum_age_without_waiting() {
    let addr = serve(|_, ws| hold(ws)).await;

    let config = config(addr).max_age(Duration::from_millis(150));
    let mut conn = WsConnection::spawn(config).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    match next(&mut conn).await {
        WsEvent::Disconnected { connection: 1, reason: DisconnectReason::MaxAge, retry_in } => {
            assert_eq!(retry_in, Duration::ZERO);
        }
        other => panic!("expected a max-age disconnect, got {other:?}"),
    }
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 2 });
}

#[tokio::test]
async fn reports_failed_connects_and_keeps_trying() {
    // Bind and drop a listener, so that nothing listens on its port.
    let addr = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();

    let mut conn = WsConnection::spawn(config(addr)).unwrap();
    for _ in 0..2 {
        match next(&mut conn).await {
            WsEvent::ConnectFailed { error, .. } => assert!(!error.is_empty()),
            other => panic!("expected a failed connect, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn refuses_a_url_that_is_not_a_websocket() {
    let error = WsConnection::spawn(WsConfig::new("https://example.com")).unwrap_err();
    assert!(error.to_string().contains("not a WebSocket URL"), "{error}");
}

#[tokio::test]
async fn reconnects_at_once_on_request() {
    let addr = serve(|_, ws| hold(ws)).await;

    let mut conn = WsConnection::spawn(config(addr)).unwrap();
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 1 });
    conn.reconnect().unwrap();
    match next(&mut conn).await {
        WsEvent::Disconnected { connection: 1, reason: DisconnectReason::Requested, retry_in } => {
            assert_eq!(retry_in, Duration::ZERO);
        }
        other => panic!("expected a requested disconnect, got {other:?}"),
    }
    assert_eq!(next(&mut conn).await, WsEvent::Connected { connection: 2 });
}
