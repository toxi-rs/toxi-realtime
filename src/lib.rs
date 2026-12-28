//! # Toxi Realtime
//!
//! Push messages to browsers: WebSocket connections with rooms and per-user
//! sends, an in-process pub/sub, and server-sent event formatting.
//!
//! ```rust
//! use toxi_realtime::{Message, Received, WebSocketManager};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let manager = WebSocketManager::new();
//! let (_conn, mut sub) = manager.connect(Some("alice".into())).await;
//!
//! manager.send_to_user("alice", Message::text("hi")).await?;
//!
//! match sub.recv().await? {
//!     Received::Message(msg) => assert_eq!(msg.as_text(), Some("hi")),
//!     Received::Lagged { count } => println!("missed {count}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Upgrading the HTTP request is `toxi-core`'s `WebSocketUpgrade`; the read
//! and write loop over the socket is yours, and
//! [`Message::to_ws_message`] and [`Message::from_ws_message`] convert to
//! and from `tokio_tungstenite` frames. Everything runs in one process, so
//! use Redis or NATS between instances if you run more than one.
//!
//! | Type | What it is |
//! |------|------------|
//! | [`WebSocketConnection`] | The sending half of one connection. |
//! | [`Subscription`] | The receiving half, which your write loop reads. |
//! | [`Received`] | A message, or a count of messages dropped. |
//! | [`Message`] | Text, JSON, binary, ping, pong or close. |
//! | [`WebSocketManager`] | Live connections, broadcast, per-user sends. |
//! | [`websocket::RoomManager`] | Named groups of connections. |
//! | [`PubSub`] | Named broadcast channels carrying [`Event`]s. |
//! | [`SseEvent`] | Server-sent event formatting. |
//!
//! A connection buffers [`DEFAULT_CHANNEL_CAPACITY`] messages. A client
//! that falls behind loses the oldest ones and gets [`Received::Lagged`]
//! on its next read. [`pubsub::Subscriber::recv`] reports the same thing
//! as [`RealtimeError::Lagged`].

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

    /// The event names a different channel from the one it was published
    /// to. Nothing is sent. Build the event with the channel's name.
    #[error("Event for channel `{event}` published to channel `{channel}`")]
    ChannelMismatch {
        /// The event's own `channel`.
        event: String,
        /// The channel it was published to.
        channel: String,
    },

    /// An event payload would not serialise.
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

/// Convenience alias for realtime operation results.
pub type Result<T> = std::result::Result<T, RealtimeError>;

// The README and docs pages are compiled as doctests.
#[cfg(doctest)]
mod prose {
    #[doc = include_str!("../README.md")]
    pub struct Readme;

    #[doc = include_str!("../docs/sse.md")]
    pub struct Sse;

    #[doc = include_str!("../docs/driving-a-socket.md")]
    pub struct DrivingASocket;

    #[doc = include_str!("../docs/backpressure.md")]
    pub struct Backpressure;
}
