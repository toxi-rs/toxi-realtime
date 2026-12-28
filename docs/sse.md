# Server-sent events

Server-sent events stream one way: the server writes events down a
long-lived HTTP response and the browser's `EventSource` reads them. The
browser reconnects on its own.

`SseEvent` produces the wire format. It does not open a connection:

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

`SseConfig` holds a `keep_alive` of 30 seconds and a `retry` of 3000
milliseconds, and `SseStream` gives it back through `config()`. These are
settings for your handler to apply; nothing in this crate writes to the
response for you.
