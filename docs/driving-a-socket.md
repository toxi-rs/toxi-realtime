# Driving a real socket

Upgrading the request is done by `toxi-core`'s `WebSocketUpgrade`. The
read and write loop over the resulting `tokio_tungstenite` stream is yours,
and this page shows its shape.

Split the loop in two, so a slow write cannot block reads:
the read half takes frames off the socket and feeds
`Message::from_ws_frame` into your application (every text frame is
`Message::Text`; decode JSON with `decode_json`), and the write half takes
messages off the `Subscription` and writes `Message::to_ws_message` out.

Here is a complete write half. `write` stands for your socket sink:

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
