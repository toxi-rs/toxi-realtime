# toxi-realtime

WebSocket connections and rooms, an in-process pub/sub, and server-sent
events. The pieces Toxi uses to push to a browser.

```toml
[dependencies]
toxi-realtime = "4"
```

Through the facade it is the `realtime` feature, which left `default` in
4.0.0:

```toml
toxi = { version = "4", features = ["realtime"] }
```

```rust
use serde_json::json;
use toxi_realtime::{Event, PubSub};

let pubsub = PubSub::new();
let mut sub = pubsub.subscribe("news").await;
pubsub.publish("news", Event::message("news", json!({"body": "hi"}))).await?;
let event = sub.recv().await?;
```

`PubSub` is a set of tokio broadcast channels inside one process. It is not
a message bus: nothing crosses a process or machine boundary and nothing is
persisted. A channel buffers 100 events by default, and a subscriber that
falls further behind than that gets `RealtimeError::Lagged(n)` and skips the
n it missed, rather than slowing the publisher down. Put Redis or NATS
underneath if you run more than one instance.

`WebSocketManager` tracks live connections and the rooms they are in.
Upgrading a request is `toxi-core`'s `WebSocketUpgrade` extractor.

[Docs](https://rust-toxi.dev/docs/toxi-realtime) ·
[Repo](https://github.com/toxi-rs/toxi-realtime) ·
[Changelog](https://github.com/toxi-rs/toxi-realtime/blob/main/CHANGELOG.md)
