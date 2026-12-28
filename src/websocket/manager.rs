//! The registry of live connections and the fan-out to them.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use super::{
    Message, Result, RoomManager, Subscription, WebSocketConnection, WebSocketError,
    DEFAULT_CHANNEL_CAPACITY,
};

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
    pub(super) connections: Arc<RwLock<HashMap<String, Arc<WebSocketConnection>>>>,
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
    /// Every live connection gets it. A connection whose subscription is
    /// gone is removed from the manager and its rooms along the way, and
    /// does not stop the others. `UserNotConnected` when the user has no
    /// live connection left.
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
        let mut delivered = 0usize;
        let mut dead = Vec::new();
        for conn in &targets {
            match conn.send(message.clone()) {
                Ok(()) => delivered += 1,
                Err(_) => dead.push(conn.id.as_str()),
            }
        }
        // nobody reads these any more
        for id in dead {
            self.remove_connection(id).await;
        }
        if delivered == 0 {
            return Err(WebSocketError::UserNotConnected(user_id.to_string()));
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

