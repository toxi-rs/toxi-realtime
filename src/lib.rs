//! # Toxi Realtime
//!
//! The fan-out and the bookkeeping behind pushing to a browser: WebSocket
//! connections with rooms, an in-process pub/sub, and server-sent event
//! formatting.
//!
//! The [README] is the tutorial. This page is the map.
//!
//! [README]: https://github.com/toxi-rs/toxi-realtime/blob/main/README.md
//!
//! ## What this is not
//!
//! It is not the socket. Upgrading an HTTP request is `toxi-core`'s
//! `WebSocketUpgrade`, and the read and write loop over the resulting
//! stream is yours; [`Message::to_ws_message`] and
//! [`Message::from_ws_message`] cross between these types and
//! `tokio_tungstenite`'s.
//!
//! It is also entirely in process. [`PubSub`] is a set of tokio broadcast
//! channels and [`WebSocketManager`] is a map behind a lock, so nothing
//! crosses a process or machine boundary. Two instances behind a load
//! balancer do not see each other's messages. Put Redis or NATS
//! underneath if you run more than one.
//!
//! ## The pieces
//!
//! | Type | What it is |
//! |------|------------|
//! | [`WebSocketConnection`] | The sending half of one connection. |
//! | [`Subscription`] | The receiving half, which your write loop reads. |
//! | [`Received`] | A message, or notice that some were dropped. |
//! | [`Message`] | What travels: text, JSON, binary, ping, pong, close. |
//! | [`WebSocketManager`] | The registry of live connections, plus rooms. |
//! | [`websocket::RoomManager`] | Named groups of connection ids. |
//! | [`PubSub`] | Named broadcast channels carrying [`Event`]s. |
//! | [`SseEvent`] | Server-sent event formatting. |
//!
//! ## Backpressure in one paragraph
//!
//! A connection buffers [`DEFAULT_CHANNEL_CAPACITY`] messages, or whatever
//! [`WebSocketConnection::with_capacity`] was given. A client that stops
//! reading fills its buffer and loses the oldest messages; the sender is
//! never blocked, because one slow client must not stall the server. The
//! reader is told through [`Received::Lagged`], which is a variant of the
//! ordinary result rather than an error, so it cannot be ignored by
//! accident.
//!
//! ```rust
//! use toxi_realtime::{Message, Received, WebSocketConnection};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let (conn, mut sub) = WebSocketConnection::with_capacity(None, 4);
//! for i in 0..20 {
//!     conn.send(Message::text(format!("m{i}")))?;
//! }
//!
//! match sub.recv().await? {
//!     Received::Lagged { count } => assert_eq!(count, 16),
//!     Received::Message(m) => panic!("the gap went unreported: {m:?}"),
//! }
//! assert_eq!(sub.missed(), 16);
//! # Ok(())
//! # }
//! ```
//!
//! Note that [`pubsub::Subscriber::recv`] reports a gap the other way, as
//! [`RealtimeError::Lagged`].

/// Server-Sent Events support.
pub mod sse;
/// Publish/subscribe messaging.
pub mod pubsub;
/// Event types for realtime messaging.
pub mod event;
/// WebSocket support.
pub mod websocket;

/// Re-export of SSE types.
pub use sse::{SseEvent, SseStream, SseConfig};
/// Re-export of pub/sub types.
pub use pubsub::{PubSub, Subscriber, Channel};
/// Re-export of event types.
pub use event::{Event, EventType};
/// Re-export of WebSocket types.
pub use websocket::{
    Received, Subscription, WebSocketConnection, WebSocketError, WebSocketManager,
    Message, DEFAULT_CHANNEL_CAPACITY,
};
/// Re-export of the WebSocket stream type.
pub use tokio_tungstenite::WebSocketStream;

use thiserror::Error;

/// What can go wrong in the pub/sub side of the crate.
///
/// The WebSocket side has its own: [`WebSocketError`].
#[derive(Error, Debug)]
pub enum RealtimeError {
    /// No channel under that name.
    #[error("Channel not found: {0}")]
    ChannelNotFound(String),

    /// Every [`Channel`] feeding this subscriber is gone. The end.
    #[error("Subscriber disconnected")]
    Disconnected,

    /// The subscriber fell behind and the buffer overwrote `n` events.
    ///
    /// Recoverable: the next `recv` returns the oldest event still held.
    #[error("Subscriber lagged behind and missed {0} message(s)")]
    Lagged(u64),

    /// Nobody was subscribed to the channel, so the event went nowhere.
    ///
    /// A broadcast channel delivers to the receivers that exist when the
    /// event is sent, so this is "nobody was listening" rather than a
    /// delivery failure. Subscribe before you publish.
    #[error("Failed to send event: {0}")]
    SendError(String),

    /// An event payload would not serialise.
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

/// Convenience alias for realtime operation results.
pub type Result<T> = std::result::Result<T, RealtimeError>;

/// The README is compiled by `cargo test --doc`, so an example that stops
/// compiling fails the build rather than the reader.
#[cfg(doctest)]
mod prose {
    #[doc = include_str!("../README.md")]
    pub struct Readme;

    #[doc = include_str!("../docs/sse.md")]
    pub struct Sse;

    #[doc = include_str!("../docs/driving-a-socket.md")]
    pub struct DrivingASocket;
}
