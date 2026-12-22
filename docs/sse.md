# Server-sent events

The one-way half of pushing to a browser: the server writes events down a
long-lived HTTP response and the browser's `EventSource` reads them. No
upgrade, no frames, and the browser reconnects on its own.

See the [README](../README.md) for WebSockets, which are the two-way half.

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
