//! Real WebSocket clients over loopback, in rooms, with one dropping out
//! partway through a broadcast.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use toxi_realtime::{Message, Received, WebSocketManager};

/// Accepts sockets, registers each with the manager, joins it to `room`
/// and runs its read and write loops. Each new connection id goes out on
/// `ids`; each frame a client sends comes back on `inbound`, as the
/// manager's `Message`.
async fn server(
    manager: Arc<WebSocketManager>,
    room: &'static str,
) -> (std::net::SocketAddr, mpsc::UnboundedReceiver<String>, mpsc::UnboundedReceiver<Message>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (ids_tx, ids) = mpsc::unbounded_channel();
    let (in_tx, inbound) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let manager = manager.clone();
            let ids_tx = ids_tx.clone();
            let in_tx = in_tx.clone();
            tokio::spawn(async move {
                let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                let (mut write, mut read) = ws.split();
                let (conn, mut sub) = manager.connect(None).await;
                manager.room_manager().join_room(room, conn.id.clone()).await.unwrap();
                let _ = ids_tx.send(conn.id.clone());

                let writer = async move {
                    while let Ok(Received::Message(msg)) = sub.recv().await {
                        if write.send(msg.to_ws_message().unwrap()).await.is_err() {
                            break;
                        }
                    }
                    // sub drops here: sends to this connection now fail
                };
                let reader = async move {
                    while let Some(Ok(frame)) = read.next().await {
                        if frame.is_close() {
                            break;
                        }
                        let _ = in_tx.send(Message::from_ws_frame(frame).unwrap());
                    }
                };
                // either side ending ends the connection
                tokio::select! {
                    _ = writer => {}
                    _ = reader => {}
                }
            });
        }
    });
    (addr, ids, inbound)
}

type Client = tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
>;

async fn client(addr: std::net::SocketAddr) -> Client {
    tokio_tungstenite::connect_async(format!("ws://{addr}/")).await.unwrap().0
}

async fn next_text(c: &mut Client) -> String {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), c.next())
            .await
            .expect("a frame in time")
            .expect("stream open")
            .expect("frame");
        if let WsMessage::Text(t) = frame {
            return t;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_leaves_mid_broadcast_shows_up_in_the_report() {
    let manager = Arc::new(WebSocketManager::new());
    let (addr, mut ids, _inbound) = server(manager.clone(), "lobby").await;
    let rooms = manager.room_manager();

    let mut clients = Vec::new();
    let mut conn_ids = Vec::new();
    for _ in 0..4 {
        clients.push(client(addr).await);
        conn_ids.push(ids.recv().await.unwrap());
    }

    let first = rooms.broadcast_to_room_report("lobby", Message::text("one"), &manager).await.unwrap();
    assert_eq!((first.delivered, first.failed.len()), (4, 0));
    for c in clients.iter_mut() {
        assert_eq!(next_text(c).await, "one");
    }

    // the third client goes away without a close handshake
    let gone = clients.remove(2);
    drop(gone);
    let gone_id = conn_ids[2].clone();
    // its server loop notices the dead socket on the next write or read
    let mut report = None;
    for i in 0..50 {
        let r = rooms
            .broadcast_to_room_report("lobby", Message::text(format!("tick {i}")), &manager)
            .await
            .unwrap();
        if !r.failed.is_empty() {
            report = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let report = report.expect("the dropped client was never reported");
    assert_eq!(report.failed, vec![gone_id.clone()]);
    assert_eq!(report.delivered, 3);

    // the plain call says so too, as a count
    let err = rooms.broadcast_to_room("lobby", Message::text("again"), &manager).await.unwrap_err();
    assert!(matches!(err, toxi_realtime::WebSocketError::PartialSend { failed: 1 }), "{err}");

    // the rest kept getting everything
    for c in clients.iter_mut() {
        let mut last = String::new();
        while last != "again" {
            last = next_text(c).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_text_frames_arrive_in_one_shape() {
    let manager = Arc::new(WebSocketManager::new());
    let (addr, mut ids, mut inbound) = server(manager.clone(), "json").await;
    let mut c = client(addr).await;
    ids.recv().await.unwrap();

    // whatever the client sends as text is Message::Text on the server,
    // JSON or not, and decodes with decode_json()
    for text in [r#"{"op":"move","x":3}"#, "not json", "42"] {
        c.send(WsMessage::Text(text.into())).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(5), inbound.recv()).await.unwrap().unwrap();
        match &got {
            Message::Text { content } => assert_eq!(content.as_str(), text),
            other => panic!("{text:?} came in as {other:?}"),
        }
    }
    let got: serde_json::Value = Message::text(r#"{"op":"move","x":3}"#).decode_json().unwrap().unwrap();
    assert_eq!(got["x"], 3);

    // and Message::json goes out as one text frame of JSON
    manager
        .room_manager()
        .broadcast_to_room("json", Message::json(serde_json::json!({"op": "moved", "x": 4})), &manager)
        .await
        .unwrap();
    let frame = next_text(&mut c).await;
    let value: serde_json::Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(value, serde_json::json!({"op": "moved", "x": 4}));
}
