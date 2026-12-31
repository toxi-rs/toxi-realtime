# Backpressure

Every connection has a bounded buffer. When a client stops reading, the
buffer fills and the oldest messages are dropped to make room for new
ones. The sender is never slowed down, so one slow client cannot stall the
server.

## Knowing you missed messages

`Subscription::recv` returns `Received`, which is either a message or a
count of messages that were dropped:

```rust
use toxi_realtime::{Message, Received, WebSocketConnection};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let (conn, mut sub) = WebSocketConnection::with_capacity(None, 4);

// Twenty messages into a four slot buffer, with nobody reading.
for i in 0..20 {
    conn.send(Message::text(format!("m{i}")))?;
}

match sub.recv().await? {
    Received::Lagged { count } => assert_eq!(count, 16),
    Received::Message(m) => panic!("expected a gap, got {m:?}"),
}
assert_eq!(sub.missed(), 16);

// Delivery carries on with the oldest message still held.
match sub.recv().await? {
    Received::Message(m) => assert_eq!(m.as_text(), Some("m16")),
    other => panic!("expected a message, got {other:?}"),
}
# Ok(())
# }
```

The notice arrives once per gap, before the next message.
`Subscription::missed()` is the running total.

A client that missed updates usually cannot rebuild its state from the next
one, so the usual answer is to send a fresh snapshot:

```rust
# use toxi_realtime::{Message, Received, Subscription};
# fn snapshot() -> Message { Message::text("{}") }
async fn pump(mut sub: Subscription) {
    while let Ok(item) = sub.recv().await {
        match item {
            Received::Message(_msg) => {
                // write it to the socket
            }
            Received::Lagged { count } => {
                eprintln!("{count} dropped, resending the snapshot");
                let _ = snapshot();
            }
        }
    }
    // recv returns an error once the connection is gone.
}
# fn main() {}
```

If only the latest message matters, as with a live position feed,
`Subscription::next_message` skips gaps for you and still counts them in
`missed()`.

## Sizing the buffer

`DEFAULT_CHANNEL_CAPACITY` is 100. Set your own on one connection or on a
manager, which applies it to every connection it opens:

```rust
use toxi_realtime::{WebSocketConnection, WebSocketManager, DEFAULT_CHANNEL_CAPACITY};

# #[tokio::main]
# async fn main() {
assert_eq!(DEFAULT_CHANNEL_CAPACITY, 100);

let (_conn, _sub) = WebSocketConnection::with_capacity(Some("u1".into()), 1024);

let manager = WebSocketManager::with_capacity(1024);
let (_conn, _sub) = manager.connect(Some("u2".into())).await;
# }
```

Size it for your largest burst, not your average rate. Each slot costs
memory on every connection, though broadcast payloads are shared behind an
`Arc`, so a slot holds a pointer rather than a copy. A capacity of zero is
treated as one.

## Errors

- `send` returns `WebSocketError::SendError` when no subscription is left
  for that connection. That means its write loop has exited and the
  connection can be removed.
- `recv` returns `WebSocketError::Closed` when every sender is gone. Exit
  the write loop.
- `WebSocketManager::broadcast` tries every connection and then returns
  `WebSocketError::PartialSend { failed }` if any had no live subscription.
  `broadcast_to_room` does the same for one room, and
  `broadcast_to_room_report` returns a `RoomDelivery` with the number
  delivered and the ids that failed, so you can remove them.

## Raw channels

`Subscription::into_inner` gives you the underlying
`tokio::sync::broadcast::Receiver<Message>`, and `Subscription::from`
converts one back. A raw receiver reports a gap as `RecvError::Lagged`
instead of `Received::Lagged`.

```rust
use tokio::sync::broadcast;
use toxi_realtime::{Message, WebSocketConnection};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let (conn, subscription) = WebSocketConnection::new(None);
let mut rx: broadcast::Receiver<Message> = subscription.into_inner();

conn.send(Message::text("hi"))?;
assert_eq!(rx.recv().await?.as_text(), Some("hi"));
# Ok(())
# }
```

## Pub/sub gaps

`PubSub` subscribers report a gap as an error instead:

```rust
use toxi_realtime::RealtimeError;

# fn handle(result: Result<toxi_realtime::Event, RealtimeError>) {
match result {
    Ok(_event) => {}
    // Fell behind; n events were dropped. The next recv carries on.
    Err(RealtimeError::Lagged(_n)) => {}
    // The channel is gone.
    Err(RealtimeError::Disconnected) => {}
    Err(_) => {}
}
# }
# fn main() {}
```

Channels buffer 100 events by default; `PubSub::with_capacity` changes that
for channels created afterwards.
