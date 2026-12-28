//! Tests for connections, the manager and backpressure.

use super::*;

#[test]
fn message_roundtrip_json() {
    let message = Message::json(serde_json::json!({"k": "v"}));
    let ws = message.to_ws_message().expect("to ws");
    let parsed = Message::from_ws_message(ws).expect("from ws");
    match parsed {
        Message::Json { data } => assert_eq!(data["k"], "v"),
        other => panic!("expected json message, got: {other:?}"),
    }
}

#[tokio::test]
async fn send_to_unknown_user_returns_error() {
    let manager = WebSocketManager::new();
    let err = manager
        .send_to_user("missing-user", Message::text("hello"))
        .await
        .expect_err("expected user missing error");
    match err {
        WebSocketError::UserNotConnected(user) => assert_eq!(user, "missing-user"),
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn connection_count_tracks_lifecycle() {
    let manager = WebSocketManager::new();
    let (conn, _rx) = WebSocketConnection::new(Some("u1".to_string()));
    let conn = std::sync::Arc::new(conn);
    let id = conn.id.clone();

    manager.add_connection(conn).await;
    assert_eq!(manager.connection_count().await, 1);

    manager.remove_connection(&id).await;
    assert_eq!(manager.connection_count().await, 0);
}

/// A reader that falls behind must be told, not quietly skipped past.
/// Silent loss is the worst failure a realtime channel has available.
#[tokio::test]
async fn a_slow_reader_is_told_what_it_missed() {
    let (conn, mut sub) = WebSocketConnection::with_capacity(None, 4);

    for i in 0..20 {
        conn.send(Message::text(format!("m{i}"))).unwrap();
    }

    let first = sub.recv().await.expect("still connected");
    match first {
        Received::Lagged { count } => assert_eq!(count, 16),
        Received::Message(m) => panic!("lag went unreported, got {m:?}"),
    }
    assert_eq!(sub.missed(), 16);

    // Delivery carries on with what is still held.
    match sub.recv().await.unwrap() {
        Received::Message(m) => assert_eq!(m.as_text(), Some("m16")),
        other => panic!("expected a message, got {other:?}"),
    }
}

/// The buffer is the caller's to size. The old fixed 100 is still the
/// default, and a bigger one really does hold more.
#[tokio::test]
async fn the_buffer_size_is_the_callers_choice() {
    assert_eq!(DEFAULT_CHANNEL_CAPACITY, 100);

    let (conn, mut sub) = WebSocketConnection::with_capacity(None, 512);
    for i in 0..400 {
        conn.send(Message::text(format!("m{i}"))).unwrap();
    }
    for i in 0..400 {
        match sub.recv().await.unwrap() {
            Received::Message(m) => assert_eq!(m.as_text(), Some(format!("m{i}").as_str())),
            Received::Lagged { count } => {
                panic!("a 512-slot buffer dropped {count} of 400 messages")
            }
        }
    }
    assert_eq!(sub.missed(), 0);
}

#[tokio::test]
async fn the_manager_hands_out_its_own_capacity() {
    let manager = WebSocketManager::with_capacity(8);
    assert_eq!(manager.capacity(), 8);
    let (_conn, _sub) = manager.connect(Some("u1".into())).await;
    assert_eq!(manager.connection_count().await, 1);
}

#[tokio::test]
async fn a_closed_connection_ends_the_subscription() {
    let (conn, mut sub) = WebSocketConnection::with_capacity(None, 4);
    drop(conn);
    assert!(matches!(sub.recv().await, Err(WebSocketError::Closed)));
}

#[tokio::test]
async fn send_to_user_reaches_every_live_connection_and_prunes_dead_ones() {
    let manager = WebSocketManager::new();
    let mut live = Vec::new();
    for i in 0..6 {
        let (conn, sub) = WebSocketConnection::new(Some("u1".to_string()));
        let conn = Arc::new(conn);
        manager.add_connection(conn.clone()).await;
        manager.room_manager().join_room("lobby", conn.id.clone()).await.unwrap();
        // every other one has hung up
        if i % 2 == 0 {
            live.push(sub);
        }
    }
    let (other, _keep) = WebSocketConnection::new(Some("u2".to_string()));
    manager.add_connection(Arc::new(other)).await;

    manager
        .send_to_user("u1", Message::text("hi"))
        .await
        .expect("delivered to the live ones");

    for sub in &mut live {
        let got = sub.next_message().await.unwrap();
        assert_eq!(got.as_text(), Some("hi"));
    }
    assert_eq!(manager.connection_count().await, 4, "dead connections were kept");
    assert_eq!(manager.room_manager().room_member_count("lobby").await, 3);
}

#[tokio::test]
async fn a_user_with_only_dead_connections_is_not_connected() {
    let manager = WebSocketManager::new();
    let (conn, sub) = WebSocketConnection::new(Some("u1".to_string()));
    manager.add_connection(Arc::new(conn)).await;
    drop(sub);

    let err = manager.send_to_user("u1", Message::text("hi")).await.unwrap_err();
    assert!(matches!(err, WebSocketError::UserNotConnected(ref u) if u == "u1"), "{err}");
    assert_eq!(manager.connection_count().await, 0);
}
