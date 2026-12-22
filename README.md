# toxi-realtime

The pieces Toxi uses to push to a browser: WebSocket connections with
rooms, an in-process pub/sub, and server-sent event formatting.

```toml
[dependencies]
toxi-realtime = "4"
```

Through the facade it is the `realtime` feature, which left `default` in
4.0.0:

```toml
toxi = { version = "4", features = ["realtime"] }
```

## Contents

- [What this crate is and is not](#what-this-crate-is-and-is-not)
- [A connection and its subscription](#a-connection-and-its-subscription)
- [Messages](#messages)
- [Backpressure, and the client that stops reading](#backpressure-and-the-client-that-stops-reading)
- [Sizing the buffer](#sizing-the-buffer)
- [Driving a real socket](#driving-a-real-socket)
- [The manager: broadcast and per-user sends](#the-manager-broadcast-and-per-user-sends)
- [Rooms](#rooms)
- [Pub/sub](#pubsub)
- [Server-sent events](#server-sent-events)

## What this crate is and is not

It is the fan-out and the bookkeeping: who is connected, who is in which
room, what message to send them, and what to do when one of them stops
reading.

It is not the socket. Upgrading an HTTP request to a WebSocket is
`toxi-core`'s `WebSocketUpgrade` extractor, and the read and write loop
over the resulting stream is yours to write. This crate gives you
`Message::to_ws_message` and `Message::from_ws_message` to cross between
its types and `tokio_tungstenite`'s, and leaves the loop alone.

It is also entirely in process. `PubSub` is a set of tokio broadcast
channels, `WebSocketManager` is a `HashMap` behind an `RwLock`, and nothing
crosses a process or machine boundary. Two instances behind a load
balancer do not see each other's messages. Put Redis or NATS underneath if
you run more than one.

## A connection and its subscription

`WebSocketConnection::new` returns a pair, and both halves matter:

```rust
use toxi_realtime::{Message, Received, WebSocketConnection};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let (conn, mut subscription) = WebSocketConnection::new(Some("u1".into()));

conn.send(Message::text("hello"))?;

match subscription.recv().await? {
    Received::Message(msg) => assert_eq!(msg.as_text(), Some("hello")),
    Received::Lagged { count } => panic!("dropped {count}"),
}
# Ok(())
# }
```

The `WebSocketConnection` is the sending half. It carries an `id`, a uuid
generated for it, and the `user_id` you passed, and `send` puts a message
on its way to everyone subscribed to it.

The `Subscription` is the receiving half, and it is what your socket write
loop reads. One is handed to you with the connection; `conn.subscribe()`
makes more, each of which sees everything sent from the moment it was
created.

Underneath it is a `tokio::sync::broadcast` channel, and
`Subscription::into_inner` gives you the raw `broadcast::Receiver<Message>`
if you would rather drive it yourself:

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

A `broadcast::Receiver` converts back with `Subscription::from`, so you can
drop down to the raw channel for one piece of code and come back up.

What you give up by going to `into_inner` is the lag handling described
below: a raw receiver reports a gap as `RecvError::Lagged`, which is an
error you can ignore with `?` or `let _ =`. That is the whole reason
`Subscription` exists.

**`send` returning `Err` means nobody is listening**, not that a buffer
filled up. The buffer never blocks the sender and never refuses a message.
If every `Subscription` for a connection has been dropped, `send` is
`WebSocketError::SendError`, which is how you notice a connection whose
write loop has exited.

## Messages

Six variants, and the three that carry data carry it behind an `Arc`, so
fanning one message out to ten thousand connections clones ten thousand
pointers rather than ten thousand copies of the payload:

```rust
use serde_json::json;
use toxi_realtime::Message;

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let text = Message::text("hello");
let data = Message::json(json!({"content": "hello"}));

// as_text reads through both: a Text, a Json string, or a Json object
// with a string `content` field.
assert_eq!(text.as_text(), Some("hello"));
assert_eq!(data.as_text(), Some("hello"));

// Ping, Pong and Close carry nothing.
assert_eq!(Message::Ping.as_text(), None);

// And they cross to tungstenite and back.
let ws = text.to_ws_message()?;
let back = Message::from_ws_message(ws)?;
assert_eq!(back.as_text(), Some("hello"));
# Ok(())
# }
```

One thing to know about the round trip: `from_ws_message` tries JSON
first, so a text frame whose body parses as JSON comes back as
`Message::Json`, not `Message::Text`. The example above survives it
because `as_text` reads through both, but a `match` on the variant will
not. Match on what you need, or go through `as_text`.

`to_ws_message` is where the payload is finally copied, once per
connection, because that is what writing to a socket is. The sharing is in
the fan-out before it.

## Backpressure, and the client that stops reading

A connection buffers a bounded number of messages. When a client stops
reading, its buffer fills, and the oldest messages are overwritten by the
newest.

The sender is never slowed down and never blocked. That is the deliberate
trade: one client on a bad mobile connection must not be able to stall the
server, so the cost of falling behind is paid by the client that fell
behind, in dropped messages.

**And it is told.** `Subscription::recv` returns `Received`, which is
either a message or a notice of how many were dropped:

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
    Received::Message(m) => panic!("the gap went unreported: {m:?}"),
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

The notice comes before the next message, once per gap, and
`Subscription::missed()` is the running total for that subscription.

**Lag is a variant of the ordinary result, not an error, and that is the
point.** The connection is fine and messages are still arriving, so it is
not a failure. But dropping messages silently is the one thing a realtime
channel must never do, so it cannot be an `Ok` you ignore either. Making it
a variant means the compiler asks you what to do about it.

What to do about it is almost always to resynchronise, because a client
that has missed sixteen updates cannot reconstruct the state from the
seventeenth:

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
                // The client is too slow for the stream. Send the state
                // again rather than carrying on as if nothing happened.
                eprintln!("{count} dropped, resending the snapshot");
                let _ = snapshot();
            }
        }
    }
    // recv errors only once the connection is gone.
}
# fn main() {}
```

If losing messages really is acceptable, for a feed of positions where only
the latest matters, `Subscription::next_message` skips the gaps for you and
still counts them on `missed()`. Reach for it knowingly.

`recv` returns `Err(WebSocketError::Closed)` when every
`WebSocketConnection` for this subscription has been dropped. That is the
end of the stream, and the signal to exit your write loop.

## Sizing the buffer

`DEFAULT_CHANNEL_CAPACITY` is 100 messages per connection.
`with_capacity` takes your own number, on a single connection or on a
manager that will hand it to every connection it opens:

```rust
use toxi_realtime::{WebSocketConnection, WebSocketManager, DEFAULT_CHANNEL_CAPACITY};

# #[tokio::main]
# async fn main() {
assert_eq!(DEFAULT_CHANNEL_CAPACITY, 100);

let (_conn, _sub) = WebSocketConnection::with_capacity(Some("u1".into()), 1024);

let manager = WebSocketManager::with_capacity(1024);
assert_eq!(manager.capacity(), 1024);
let (_conn, _sub) = manager.connect(Some("u2".into())).await;
# }
```

**Size it from the worst burst you produce, not from the steady rate.** The
buffer only has to cover the gap between a burst arriving and a client
draining it, so a feed that trickles ten messages a second but occasionally
emits a thousand at once needs a buffer for the thousand.

Per the changelog, against a socket that read nothing: with the buffer at
100, 400 messages posted and 268 arrived, with ids 140 to 271 gone. With a
1024 slot buffer, 400 posted and 400 arrived.

Every slot costs one message's memory per connection, so a large number
across many connections is a real figure: 1024 slots over 10,000
connections is ten million message slots. Since the payloads are behind an
`Arc`, a slot holding a broadcast message costs a pointer rather than the
payload, but it is not free.

A capacity of zero is raised to one, which is the minimum the channel
underneath allows.

## Driving a real socket

The loop is yours. Split it in two, so a slow write cannot block reads:
the read half takes frames off the socket and feeds
`Message::from_ws_message` into your application, and the write half takes
messages off the `Subscription` and writes `Message::to_ws_message` out.

The write half is where everything in this crate meets the socket, and it
is small enough to show in full. `write` here stands for whatever your
socket sink is:

```rust
use toxi_realtime::{Message, Received, Subscription, WebSocketError};
use tokio_tungstenite::tungstenite::Message as WsMessage;

async fn write_half<W, F>(mut sub: Subscription, mut write: W, snapshot: F)
where
    W: FnMut(WsMessage),
    F: Fn() -> Message,
{
    loop {
        match sub.recv().await {
            Ok(Received::Message(Message::Close)) => break,
            Ok(Received::Message(msg)) => match msg.to_ws_message() {
                Ok(frame) => write(frame),
                // A Json payload that will not serialise. Drop the one
                // message rather than the connection.
                Err(e) => eprintln!("undeliverable: {e}"),
            },
            Ok(Received::Lagged { count }) => {
                eprintln!("{count} dropped, resending the snapshot");
                if let Ok(frame) = snapshot().to_ws_message() {
                    write(frame);
                }
            }
            // Every sender is gone. Nothing more is coming.
            Err(WebSocketError::Closed) => break,
            Err(e) => {
                eprintln!("subscription ended: {e}");
                break;
            }
        }
    }
}

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# use toxi_realtime::WebSocketConnection;
let (conn, sub) = WebSocketConnection::new(None);
conn.send(Message::text("one"))?;
conn.send(Message::Close)?;

let mut written = Vec::new();
write_half(sub, |frame| written.push(frame), || Message::text("{}")).await;
assert_eq!(written.len(), 1, "the Close ended the loop");
# Ok(())
# }
```

Register the connection with a `WebSocketManager` before you start the
loop and remove it when the loop exits, so `broadcast` and `send_to_user`
only ever reach sockets that are being read.

## The manager: broadcast and per-user sends

`WebSocketManager` is a registry of live connections plus a `RoomManager`:

```rust
use toxi_realtime::{Message, WebSocketError, WebSocketManager};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let manager = WebSocketManager::new();

// connect opens a connection at the manager's capacity and registers it.
let (conn, _sub) = manager.connect(Some("alice".into())).await;
assert_eq!(manager.connection_count().await, 1);

manager.broadcast(Message::text("everyone")).await?;
manager.send_to_user("alice", Message::text("just you")).await?;

// A user with no connection is an error rather than a silent no-op.
let err = manager.send_to_user("bob", Message::text("hi")).await.unwrap_err();
assert!(matches!(err, WebSocketError::UserNotConnected(who) if who == "bob"));

manager.remove_connection(&conn.id).await;
assert_eq!(manager.connection_count().await, 0);
# Ok(())
# }
```

`remove_connection` also takes the connection out of every room it was in,
so you do not have to track that yourself.

Both `broadcast` and `send_to_user` snapshot the connection handles under
the read lock and release it before sending anything, so a slow delivery
never holds the registry while other tasks are trying to connect or
disconnect.

`broadcast` returns `WebSocketError::PartialSend { failed }` if any
connection could not be sent to, having tried all of them first. A failure
there means that connection has no live subscription, which is a write loop
that has exited and a connection that wants removing.

## Rooms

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
assert_eq!(rooms.room_member_count("lobby").await, 2);

rooms.broadcast_to_room("lobby", Message::text("hello room"), &manager).await?;

rooms.leave_room("lobby", &alice.id).await?;
assert_eq!(rooms.room_member_count("lobby").await, 1);
# Ok(())
# }
```

`join_room` creates the room if it is not there, so `create_room` is only
needed for a room you want to exist before anyone is in it.

**Rooms hold connection ids, not connections.** That is why
`broadcast_to_room` takes the manager: it reads the member ids from the
room and then looks each one up in the registry. An id in a room with no
connection behind it is skipped.

`leave_room` deletes the room once its last member leaves, so
`list_rooms()` shows only rooms with somebody in them and a long-running
server does not accumulate empty ones. A room is a `HashSet` of ids, so
joining twice is joining once.

`broadcast_to_room` is best effort: it does not report connections it could
not reach, where `WebSocketManager::broadcast` does.

## Pub/sub

A set of named broadcast channels carrying `Event`s, inside one process:

```rust
use serde_json::json;
use toxi_realtime::{Event, EventType, PubSub};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let pubsub = PubSub::new();

// Subscribe first. See below.
let mut sub = pubsub.subscribe("news").await;

let delivered = pubsub.publish("news", Event::message("news", json!({"body": "hi"}))).await?;
assert_eq!(delivered, 1, "publish returns the number of subscribers it reached");

let event = sub.recv().await?;
assert_eq!(event.channel, "news");
assert_eq!(event.event_type, EventType::Message);
assert_eq!(event.data["body"], "hi");
# Ok(())
# }
```

**Subscribe before you publish.** A broadcast channel delivers to the
receivers that exist when the message is sent, so an event published to a
channel nobody is listening to is not queued for a subscriber that arrives
later. It is reported as `RealtimeError::SendError`, naming the channel:

```rust
use serde_json::json;
use toxi_realtime::{Event, PubSub, RealtimeError};

# #[tokio::main]
# async fn main() {
let pubsub = PubSub::new();
let err = pubsub.publish("quiet", Event::message("quiet", json!({}))).await.unwrap_err();
assert!(matches!(err, RealtimeError::SendError(_)));
# }
```

So treat an error from `publish` as "nobody was listening" rather than as a
delivery failure, and decide per channel whether that is worth logging.

Channels buffer 100 events by default, and `PubSub::with_capacity` changes
it for channels created after the call. A channel is created on first use
by either `subscribe` or `publish`.

**`Subscriber::recv` reports a gap as an error**, unlike the WebSocket
`Subscription`:

```rust
use toxi_realtime::RealtimeError;

# fn handle(result: Result<toxi_realtime::Event, RealtimeError>) {
match result {
    Ok(_event) => {}
    // The subscriber fell behind; n events were overwritten.
    Err(RealtimeError::Lagged(_n)) => {}
    // Every Channel for this subscriber is gone.
    Err(RealtimeError::Disconnected) => {}
    Err(_) => {}
}
# }
# fn main() {}
```

`RealtimeError::Lagged(n)` is recoverable: the next `recv` returns the
oldest event still held. `RealtimeError::Disconnected` is the end.

The rest of the API: `channels()` lists the names, `subscriber_count(name)`
is `None` for a channel that does not exist and `Some(n)` for one that
does, and `remove_channel(name)` drops it, which disconnects its
subscribers once the last `Arc<Channel>` goes.

## Server-sent events

`SseEvent` formats the wire format. It does not open a connection or hold
a stream:

```rust
use toxi_realtime::SseEvent;

# fn main() {
let event = SseEvent::new("Hello")
    .id("42")
    .event("greeting")
    .retry(5000);

assert_eq!(
    event.to_sse_string(),
    "id: 42\nevent: greeting\nretry: 5000\ndata: Hello\n\n",
);

// Multi-line data becomes one data: line each, as the format requires.
let multi = SseEvent::new("one\ntwo");
assert_eq!(multi.to_sse_string(), "data: one\ndata: two\n\n");
# }
```

`SseEvent::json` serialises a value into the data field. The field order in
the output is id, event, retry, then data, and the blank line at the end is
what tells the browser the event is complete.

`SseConfig` carries a `keep_alive` of 30 seconds and a `retry` of 3000
milliseconds. `SseStream` holds one and gives it back through `config()`;
producing the bytes and writing them to a response is the application's,
so read `SseConfig` as the settings you are expected to honour rather than
as settings something here is applying for you.

[Docs](https://rust-toxi.dev/docs/toxi-realtime) ·
[Repo](https://github.com/toxi-rs/toxi-realtime) ·
[Changelog](https://github.com/toxi-rs/toxi-realtime/blob/main/CHANGELOG.md)
