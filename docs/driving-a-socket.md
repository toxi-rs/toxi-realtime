# Driving a real socket

This crate stops at the edge of the socket. Upgrading the request is
`toxi-core`'s `WebSocketUpgrade`, and the read and write loop over the
resulting `tokio_tungstenite` stream is yours. This is the shape of it.

See the [README](../README.md) for connections, subscriptions and
backpressure.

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
