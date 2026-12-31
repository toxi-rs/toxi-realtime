# toxi-realtime

Push messages to browsers from a Toxi app: WebSocket connections with rooms
and per-user sends, an in-process pub/sub, and server-sent event formatting.

## Install

```toml
[dependencies]
toxi-realtime = "4"
```

Or through the facade:

```toml
toxi = { version = "4", features = ["realtime"] }
```

This crate has no feature flags.

## Quick start

A manager tracks who is connected. Each connection comes with a
`Subscription`, which is what your socket write loop reads from.

```rust
use toxi_realtime::{Message, Received, WebSocketManager};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let manager = WebSocketManager::new();

let (conn, mut sub) = manager.connect(Some("alice".into())).await;

manager.broadcast(Message::text("hello everyone")).await?;

match sub.recv().await? {
    Received::Message(msg) => assert_eq!(msg.as_text(), Some("hello everyone")),
    Received::Lagged { count } => println!("missed {count} messages"),
}

manager.remove_connection(&conn.id).await;
# Ok(())
# }
```

Upgrading the HTTP request is done by `toxi-core`'s `WebSocketUpgrade`
extractor. The read and write loop over the socket is yours; see
[Driving a socket](https://github.com/toxi-rs/toxi-realtime/blob/main/docs/driving-a-socket.md) for a complete one.

Everything here lives in one process. If you run several instances behind
a load balancer, put Redis or NATS between them.

## Common tasks

### Send to one user

```rust
use toxi_realtime::{Message, WebSocketError, WebSocketManager};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let manager = WebSocketManager::new();
let (_conn, _sub) = manager.connect(Some("alice".into())).await;

manager.send_to_user("alice", Message::text("just you")).await?;

let err = manager.send_to_user("bob", Message::text("hi")).await.unwrap_err();
assert!(matches!(err, WebSocketError::UserNotConnected(_)));
# Ok(())
# }
```

A user can have several connections (tabs, devices). `send_to_user`
delivers to every live one. A connection whose subscription has been
dropped is removed from the manager and its rooms on the way, and does not
stop the others. It returns `UserNotConnected` only when the user has no
live connection left.

### Rooms

```rust
use toxi_realtime::{Message, WebSocketManager};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let manager = WebSocketManager::new();
let rooms = manager.room_manager();

let (alice, _a) = manager.connect(Some("alice".into())).await;
let (bob, _b) = manager.connect(Some("bob".into())).await;

rooms.join_room("lobby", alice.id.clone()).await?;
rooms.join_room("lobby", bob.id.clone()).await?;
rooms.broadcast_to_room("lobby", Message::text("hello room"), &manager).await?;

// who got it, and the ids whose write loop has ended
let report = rooms.broadcast_to_room_report("lobby", Message::text("again"), &manager).await?;
assert_eq!(report.delivered, 2);
assert!(report.failed.is_empty());

rooms.leave_room("lobby", &alice.id).await?;
assert_eq!(rooms.room_member_count("lobby").await, 1);
# Ok(())
# }
```

`join_room` creates the room if needed, and a room is removed when its last
member leaves. `remove_connection` takes a connection out of every room.

### Messages

```rust
use serde_json::json;
use toxi_realtime::Message;

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let text = Message::text("hello");
let data = Message::json(json!({ "content": "hello" }));

assert_eq!(text.as_text(), Some("hello"));
assert_eq!(data.as_text(), Some("hello"));

// Convert to and from tungstenite frames.
let frame = text.to_ws_message()?;
let back = Message::from_ws_message(frame)?;
assert_eq!(back.as_text(), Some("hello"));
# Ok(())
# }
```

Reading frames off the socket, use `Message::from_ws_frame`: every text
frame comes back as `Message::Text`, JSON or not, and
`msg.decode_json::<T>()` decodes it, so a protocol that sends JSON in text
frames has one shape to handle. `decode_json` reads a `Message::Json` too.
Going out, `Message::json(value)` is written as one text frame holding the
JSON. The older `from_ws_message` turns any text that parses as JSON into
`Message::Json` and the rest into `Message::Text`.

### Slow clients

Each connection buffers 100 messages by default. When a client falls
behind, the oldest messages are dropped and the next `recv` returns
`Received::Lagged { count }` so you can resend a snapshot. The sender is
never blocked. Set a bigger buffer for bursty feeds:

```rust
use toxi_realtime::WebSocketManager;

let manager = WebSocketManager::with_capacity(1024);
assert_eq!(manager.capacity(), 1024);
```

See [Backpressure](https://github.com/toxi-rs/toxi-realtime/blob/main/docs/backpressure.md) for details.

### Pub/sub

```rust
use serde_json::json;
use toxi_realtime::{Event, PubSub};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let pubsub = PubSub::new();
let mut sub = pubsub.subscribe("news").await;

let reached = pubsub.publish("news", Event::message("news", json!({ "body": "hi" }))).await?;
assert_eq!(reached, 1);

let event = sub.recv().await?;
assert_eq!(event.data["body"], "hi");
# Ok(())
# }
```

Subscribe before you publish: an event sent to a channel with no
subscribers is not kept, and `publish` returns `Ok(0)`.

The event's `channel` must match the channel you publish to.
`publish("news", Event::message("sports", ..))` fails with
`RealtimeError::ChannelMismatch`, sends nothing and creates no channel.
`Channel::publish` checks the same way. `publish_message(channel, data)`
builds a matching event for you.

### Server-sent events

```rust
use toxi_realtime::SseEvent;

let event = SseEvent::new("Hello").id("42").event("greeting");
assert_eq!(event.to_sse_string(), "id: 42\nevent: greeting\ndata: Hello\n\n");
```

`SseEvent` only formats events. Writing them to a response is up to your
handler. See [Server-sent events](https://github.com/toxi-rs/toxi-realtime/blob/main/docs/sse.md).

## Docs

- [Driving a socket](https://github.com/toxi-rs/toxi-realtime/blob/main/docs/driving-a-socket.md)
- [Backpressure](https://github.com/toxi-rs/toxi-realtime/blob/main/docs/backpressure.md)
- [Server-sent events](https://github.com/toxi-rs/toxi-realtime/blob/main/docs/sse.md)

[Docs](https://rust-toxi.dev/docs/toxi-realtime) ·
[Repo](https://github.com/toxi-rs/toxi-realtime) ·
[Changelog](https://github.com/toxi-rs/toxi-realtime/blob/main/CHANGELOG.md)
