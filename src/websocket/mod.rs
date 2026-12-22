//! WebSocket connections, the fan-out to them, and rooms.
//!
//! A [`WebSocketConnection`] is the sending half and a [`Subscription`] is
//! the receiving half; [`WebSocketConnection::new`] hands you both. The
//! socket itself is not here: see [`Message::to_ws_message`] for the
//! crossing into `tokio_tungstenite`.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use uuid::Uuid;

/// Room/channel management for WebSocket connections.
pub mod rooms;

/// Re-export of room types.
pub use rooms::{Room, RoomManager};

/// WebSocket message types.
///
/// Payloads are reference-counted so fan-out to many connections clones
/// pointers rather than deep-copying strings, JSON trees, and byte
/// buffers on every send.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Message {
    /// Text message
    Text { content: Arc<String> },
    /// JSON message
    Json { data: Arc<serde_json::Value> },
    /// Binary message
    Binary { data: Arc<Vec<u8>> },
    /// Ping
    Ping,
    /// Pong  
    Pong,
    /// Close connection
    Close,
}

impl Message {
    /// Create a text message.
    pub fn text(content: impl Into<String>) -> Self {
        Self::Text {
            content: Arc::new(content.into()),
        }
    }

    /// Create a JSON message.
    pub fn json(data: serde_json::Value) -> Self {
        Self::Json {
            data: Arc::new(data),
        }
    }

    /// Extract text content from either a Text variant or a Json variant
    /// that has a string `content` field or is a simple string.
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Message::Text { content } => Some(content.as_str()),
            Message::Json { data } => {
                if let Some(s) = data.as_str() {
                    Some(s)
                } else if let Some(s) = data.get("content").and_then(|v| v.as_str()) {
                    Some(s)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Convert to a `tungstenite::Message`.
    ///
    /// The socket write still copies once per connection; the saving is
    /// in fan-out, where the payload is shared instead of duplicated.
    pub fn to_ws_message(&self) -> Result<WsMessage> {
        match self {
            Message::Text { content } => Ok(WsMessage::Text(content.to_string())),
            Message::Json { data } => {
                let json_str = serde_json::to_string(&**data)?;
                Ok(WsMessage::Text(json_str))
            }
            Message::Binary { data } => Ok(WsMessage::Binary(data.to_vec())),
            Message::Ping => Ok(WsMessage::Ping(vec![])),
            Message::Pong => Ok(WsMessage::Pong(vec![])),
            Message::Close => Ok(WsMessage::Close(None)),
        }
    }

    /// Parse from a `tungstenite::Message`.
    pub fn from_ws_message(msg: WsMessage) -> Result<Self> {
        match msg {
            WsMessage::Text(text) => {
                // Try to parse as JSON first
                if let Ok(data) = serde_json::from_str(&text) {
                    Ok(Message::Json {
                        data: Arc::new(data),
                    })
                } else {
                    Ok(Message::Text {
                        content: Arc::new(text),
                    })
                }
            }
            WsMessage::Binary(data) => Ok(Message::Binary {
                data: Arc::new(data),
            }),
            WsMessage::Ping(_) => Ok(Message::Ping),
            WsMessage::Pong(_) => Ok(Message::Pong),
            WsMessage::Close(_) => Ok(Message::Close),
            _ => Err(WebSocketError::InvalidMessage),
        }
    }
}

/// How many messages a connection buffers for a reader that has fallen
/// behind, when nothing says otherwise.
///
/// The buffer is per connection and bounded on purpose: an unbounded one
/// turns one slow client into the server's memory problem. See
/// [`Subscription`] for what happens when a reader runs past the end of it.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 100;

/// What came off a [`Subscription`].
///
/// Lag is a variant rather than an error because it is not a failure: the
/// connection is fine and messages keep arriving. It is a separate variant
/// rather than nothing at all because dropping messages silently is the one
/// thing a realtime channel must never do quietly.
#[derive(Debug, Clone)]
pub enum Received {
    /// The next message.
    Message(Message),
    /// The reader fell `count` messages behind and the buffer overwrote
    /// them. Delivery resumes with the oldest message still held.
    Lagged {
        /// How many messages were dropped to catch up.
        count: u64,
    },
}

/// One connection's end of the fan-out.
///
/// A connection buffers at most [`DEFAULT_CHANNEL_CAPACITY`] messages, or
/// whatever [`WebSocketConnection::with_capacity`] was given. A reader that
/// does not keep up past that point loses the oldest messages, and
/// [`Subscription::recv`] says so with [`Received::Lagged`] before handing
/// over the next one it still has.
///
/// ```rust
/// use toxi_realtime::{Message, Received, Subscription};
///
/// async fn pump(mut sub: Subscription, snapshot: impl Fn() -> Message) -> u64 {
///     let mut sent = 0;
///     while let Ok(item) = sub.recv().await {
///         match item {
///             Received::Message(_msg) => sent += 1,
///             // The client is too slow for the stream. Resynchronise
///             // rather than carry on as if nothing happened.
///             Received::Lagged { count } => {
///                 eprintln!("{count} dropped, resending the snapshot");
///                 let _ = snapshot();
///             }
///         }
///     }
///     sent
/// }
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # use toxi_realtime::WebSocketConnection;
/// let (conn, sub) = WebSocketConnection::with_capacity(None, 16);
/// conn.send(Message::text("one"))?;
/// conn.send(Message::text("two"))?;
/// drop(conn);
///
/// // recv ends with WebSocketError::Closed once every sender is gone.
/// assert_eq!(pump(sub, || Message::text("{}")).await, 2);
/// # Ok(())
/// # }
/// ```
pub struct Subscription {
    rx: broadcast::Receiver<Message>,
    missed: u64,
}

impl Subscription {
    /// The next message, or notice that some were dropped.
    ///
    /// Errors only when the connection is gone.
    pub async fn recv(&mut self) -> Result<Received> {
        match self.rx.recv().await {
            Ok(message) => Ok(Received::Message(message)),
            Err(broadcast::error::RecvError::Lagged(count)) => {
                self.missed = self.missed.saturating_add(count);
                Ok(Received::Lagged { count })
            }
            Err(broadcast::error::RecvError::Closed) => Err(WebSocketError::Closed),
        }
    }

    /// The next message, treating a gap as something to count and carry on
    /// past. Use this only where losing messages is acceptable; prefer
    /// [`Self::recv`] and handle the gap.
    pub async fn next_message(&mut self) -> Result<Message> {
        loop {
            match self.recv().await? {
                Received::Message(message) => return Ok(message),
                // counted on the subscription; see missed()
                Received::Lagged { .. } => {}
            }
        }
    }

    /// How many messages this subscription has been told it missed.
    pub fn missed(&self) -> u64 {
        self.missed
    }

    /// The receiver underneath.
    pub fn into_inner(self) -> broadcast::Receiver<Message> {
        self.rx
    }
}

impl From<broadcast::Receiver<Message>> for Subscription {
    fn from(rx: broadcast::Receiver<Message>) -> Self {
        Self { rx, missed: 0 }
    }
}

/// The sending half of one connection.
///
/// ```rust
/// use toxi_realtime::{Message, Received, WebSocketConnection};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let (conn, mut sub) = WebSocketConnection::new(Some("u1".into()));
/// assert_eq!(conn.user_id.as_deref(), Some("u1"));
///
/// conn.send(Message::text("hello"))?;
/// match sub.recv().await? {
///     Received::Message(m) => assert_eq!(m.as_text(), Some("hello")),
///     Received::Lagged { count } => panic!("dropped {count}"),
/// }
/// # Ok(())
/// # }
/// ```
///
/// [`send`](Self::send) returning `Err` means nobody is listening, not
/// that a buffer filled up: the buffer never blocks and never refuses a
/// message. Once every [`Subscription`] has been dropped, `send` is
/// [`WebSocketError::SendError`], which is how you notice a connection
/// whose write loop has exited.
pub struct WebSocketConnection {
    /// Unique connection ID.
    pub id: String,
    /// Optional authenticated user ID.
    pub user_id: Option<String>,
    tx: broadcast::Sender<Message>,
}

impl WebSocketConnection {
    /// Create a new connection, returning a (connection, subscription) pair.
    ///
    /// Buffers [`DEFAULT_CHANNEL_CAPACITY`] messages per connection. A
    /// stream that bursts faster than a client reads wants more; see
    /// [`Self::with_capacity`].
    pub fn new(user_id: Option<String>) -> (Self, Subscription) {
        Self::with_capacity(user_id, DEFAULT_CHANNEL_CAPACITY)
    }

    /// The same, with the per-connection buffer sized by the caller.
    ///
    /// Pick it from the worst burst the application produces rather than
    /// from the steady rate: the buffer only has to cover the gap between a
    /// burst arriving and a client draining it. Every slot costs one
    /// message's memory per connection, so a large number across many
    /// connections is a real figure.
    ///
    /// A capacity of zero is raised to one, which is what the channel
    /// underneath requires.
    pub fn with_capacity(user_id: Option<String>, capacity: usize) -> (Self, Subscription) {
        let (tx, rx) = broadcast::channel(capacity.max(1));
        let id = Uuid::new_v4().to_string();

        (
            Self {
                id,
                user_id,
                tx,
            },
            Subscription::from(rx),
        )
    }

    /// Send a message to this connection.
    ///
    /// Returns once the message is in the connection's buffer, not once the
    /// client has it. A client that is not reading loses the oldest
    /// messages rather than slowing the sender down, and its
    /// [`Subscription`] is told how many.
    pub fn send(&self, message: Message) -> Result<()> {
        self.tx.send(message)
            .map_err(|_| WebSocketError::SendError)?;
        Ok(())
    }

    /// Another subscription to the same connection.
    pub fn subscribe(&self) -> Subscription {
        Subscription::from(self.tx.subscribe())
    }
}

/// The registry of live connections, plus the rooms they are in.
///
/// ```rust
/// use toxi_realtime::{Message, WebSocketManager};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let manager = WebSocketManager::new();
/// let (conn, _sub) = manager.connect(Some("alice".into())).await;
/// assert_eq!(manager.connection_count().await, 1);
///
/// manager.broadcast(Message::text("everyone")).await?;
/// manager.send_to_user("alice", Message::text("just you")).await?;
///
/// // Takes it out of every room it was in, too.
/// manager.remove_connection(&conn.id).await;
/// assert_eq!(manager.connection_count().await, 0);
/// # Ok(())
/// # }
/// ```
///
/// [`broadcast`](Self::broadcast) and [`send_to_user`](Self::send_to_user)
/// snapshot the connection handles under the read lock and release it
/// before sending, so a slow delivery never holds the registry while other
/// tasks are connecting or disconnecting.
pub struct WebSocketManager {
    connections: Arc<RwLock<HashMap<String, Arc<WebSocketConnection>>>>,
    room_manager: Arc<RoomManager>,
    capacity: usize,
}

impl WebSocketManager {
    /// Create a new `WebSocketManager`.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_CHANNEL_CAPACITY)
    }

    /// The same, with the per-connection buffer every connection this
    /// manager opens will get. See [`WebSocketConnection::with_capacity`].
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            connections: Arc::new(RwLock::new(HashMap::new())),
            room_manager: Arc::new(RoomManager::new()),
            capacity: capacity.max(1),
        }
    }

    /// Open a connection sized by this manager and register it.
    pub async fn connect(&self, user_id: Option<String>) -> (Arc<WebSocketConnection>, Subscription) {
        let (conn, subscription) = WebSocketConnection::with_capacity(user_id, self.capacity);
        let conn = Arc::new(conn);
        self.add_connection(conn.clone()).await;
        (conn, subscription)
    }

    /// The per-connection buffer size this manager hands out.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Register a new connection.
    pub async fn add_connection(&self, conn: Arc<WebSocketConnection>) {
        let mut connections = self.connections.write().await;
        connections.insert(conn.id.clone(), conn);
    }

    /// Remove a connection and clean up room membership.
    pub async fn remove_connection(&self, conn_id: &str) {
        let mut connections = self.connections.write().await;
        connections.remove(conn_id);
        
        // Remove from all rooms
        self.room_manager.remove_from_all_rooms(conn_id).await;
    }

    /// Broadcast a message to all connected clients.
    ///
    /// Connection handles are snapshotted under the read lock and the lock
    /// is released before sending, since delivery fans out per connection
    /// and must never hold the registry lock while dispatching.
    pub async fn broadcast(&self, message: Message) -> Result<()> {
        let targets: Vec<Arc<WebSocketConnection>> =
            self.connections.read().await.values().cloned().collect();
        let mut failed = 0usize;
        for conn in &targets {
            if conn.send(message.clone()).is_err() {
                failed += 1;
            }
        }
        if failed > 0 {
            return Err(WebSocketError::PartialSend { failed });
        }
        Ok(())
    }

    /// Send a message to all connections for a given user.
    ///
    /// Matching handles are collected under the read lock and delivery
    /// happens after release, for the same reason documented on
    /// `broadcast`.
    pub async fn send_to_user(&self, user_id: &str, message: Message) -> Result<()> {
        let targets: Vec<Arc<WebSocketConnection>> = self
            .connections
            .read()
            .await
            .values()
            .filter(|conn| conn.user_id.as_deref() == Some(user_id))
            .cloned()
            .collect();
        if targets.is_empty() {
            return Err(WebSocketError::UserNotConnected(user_id.to_string()));
        }
        for conn in &targets {
            conn.send(message.clone())?;
        }
        Ok(())
    }

    /// Get a reference to the room manager.
    pub fn room_manager(&self) -> Arc<RoomManager> {
        self.room_manager.clone()
    }

    /// Number of active websocket connections.
    pub async fn connection_count(&self) -> usize {
        self.connections.read().await.len()
    }
}

impl Default for WebSocketManager {
    fn default() -> Self {
        Self::new()
    }
}

/// What can go wrong on the WebSocket side of the crate.
#[derive(Debug, thiserror::Error)]
pub enum WebSocketError {
    /// Nobody is subscribed to this connection any more.
    ///
    /// Not a full buffer: the buffer never refuses a message. This is a
    /// connection whose write loop has exited.
    #[error("Failed to send message")]
    SendError,

    /// A broadcast reached some connections and not others.
    ///
    /// Every connection was tried first. `failed` is how many had no live
    /// subscription, and each of those wants removing.
    #[error("Failed to send message to {failed} connection(s)")]
    PartialSend { failed: usize },

    /// A `tungstenite` frame this crate has no variant for.
    #[error("Invalid message format")]
    InvalidMessage,

    /// A JSON payload would not serialise.
    #[error("JSON serialization error: {0}")]
    JsonError(#[from] serde_json::Error),

    /// No room under that name. Rooms are deleted when the last member
    /// leaves, so a room that existed a moment ago may not now.
    #[error("Room not found")]
    RoomNotFound,

    /// That user has no connection registered with this manager.
    #[error("No active connection found for user `{0}`")]
    UserNotConnected(String),

    /// Every [`WebSocketConnection`] feeding this [`Subscription`] is
    /// gone. The end of the stream, and the signal to exit a write loop.
    #[error("Connection closed")]
    Closed,
}

/// Convenience alias for WebSocket operation results.
pub type Result<T> = std::result::Result<T, WebSocketError>;

#[cfg(test)]
mod tests;
