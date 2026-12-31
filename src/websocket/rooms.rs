//! Named groups of connection ids.
//!
//! A [`Room`] holds ids, not connections, which is why
//! [`RoomManager::broadcast_to_room`] takes the
//! [`WebSocketManager`](super::WebSocketManager): it reads the ids from
//! the room and looks each one up in the registry.
//!
//! A room is deleted when its last member leaves, so `list_rooms` shows
//! only rooms with somebody in them and a long-running server does not
//! accumulate empty ones.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::RwLock;
use super::{Message, Result, WebSocketError};

/// A room/channel for grouping WebSocket connections
pub struct Room {
    /// Room name.
    pub name: String,
    members: HashSet<String>,
}

impl Room {
    /// Create a new room with the given name.
    pub fn new(name: String) -> Self {
        Self {
            name,
            members: HashSet::new(),
        }
    }

    /// Add a connection to the room.
    pub fn add_member(&mut self, conn_id: String) {
        self.members.insert(conn_id);
    }

    /// Remove a connection from the room.
    pub fn remove_member(&mut self, conn_id: &str) {
        self.members.remove(conn_id);
    }

    /// Get the set of member connection IDs.
    pub fn members(&self) -> &HashSet<String> {
        &self.members
    }

    /// Return the number of members in the room.
    pub fn member_count(&self) -> usize {
        self.members.len()
    }
}

/// What [`RoomManager::broadcast_to_room_report`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RoomDelivery {
    /// Connections the message went into the buffer of.
    pub delivered: usize,
    /// Ids of connections with no live subscription left.
    pub failed: Vec<String>,
}

/// Every room, and who is in it.
///
/// ```rust
/// use toxi_realtime::{Message, WebSocketManager};
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let manager = WebSocketManager::new();
/// let rooms = manager.room_manager();
///
/// let (alice, _a) = manager.connect(Some("alice".into())).await;
/// rooms.join_room("lobby", alice.id.clone()).await?;
/// assert_eq!(rooms.room_member_count("lobby").await, 1);
///
/// rooms.broadcast_to_room("lobby", Message::text("hi"), &manager).await?;
///
/// rooms.leave_room("lobby", &alice.id).await?;
/// assert!(rooms.list_rooms().await.is_empty(), "an empty room is deleted");
/// # Ok(())
/// # }
/// ```
pub struct RoomManager {
    rooms: Arc<RwLock<HashMap<String, Room>>>,
}

impl RoomManager {
    /// Create a new `RoomManager`.
    pub fn new() -> Self {
        Self {
            rooms: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Create a new room if it does not already exist.
    pub async fn create_room(&self, name: String) -> Result<()> {
        let mut rooms = self.rooms.write().await;
        // Single lookup through the entry API; the previous form probed
        // the map twice and cloned the name for the key and the room.
        rooms
            .entry(name.clone())
            .or_insert_with_key(|key| Room::new(key.clone()));
        Ok(())
    }

    /// Add a connection to a room, creating the room if needed.
    pub async fn join_room(&self, room_name: &str, conn_id: String) -> Result<()> {
        let mut rooms = self.rooms.write().await;

        // Create room if it doesn't exist. `or_insert_with_key` reuses
        // the owned entry key instead of allocating a second copy.
        let room = rooms
            .entry(room_name.to_owned())
            .or_insert_with_key(|key| Room::new(key.clone()));

        room.add_member(conn_id);
        Ok(())
    }

    /// Remove a connection from a room, deleting the room if empty.
    pub async fn leave_room(&self, room_name: &str, conn_id: &str) -> Result<()> {
        let mut rooms = self.rooms.write().await;
        
        if let Some(room) = rooms.get_mut(room_name) {
            room.remove_member(conn_id);
            
            // Remove empty rooms
            if room.member_count() == 0 {
                rooms.remove(room_name);
            }
        }
        
        Ok(())
    }

    /// Remove a connection from every room, deleting empty rooms.
    pub async fn remove_from_all_rooms(&self, conn_id: &str) {
        let mut rooms = self.rooms.write().await;
        
        // Remove from all rooms
        rooms.retain(|_, room| {
            room.remove_member(conn_id);
            room.member_count() > 0
        });
    }

    /// Send a message to every member of a room.
    ///
    /// Every member is tried. If any had no live subscription (its write
    /// loop has exited), the result is
    /// [`WebSocketError::PartialSend`] with how many, the same as
    /// [`WebSocketManager::broadcast`](super::WebSocketManager::broadcast).
    /// An id in the room with no connection registered is skipped. For the
    /// ids that failed, use [`broadcast_to_room_report`](Self::broadcast_to_room_report).
    ///
    /// Member IDs and connection handles are snapshotted under short-lived
    /// read locks before any delivery. The previous implementation held the
    /// rooms lock across the loop while acquiring the connections lock per
    /// member, which both serialized dispatch and ordered locks rooms
    /// before connections, opposite to `remove_connection`, with the
    /// consequence that concurrent broadcast and disconnect could deadlock.
    pub async fn broadcast_to_room(&self, room_name: &str, message: Message, manager: &super::WebSocketManager) -> Result<()> {
        let report = self.broadcast_to_room_report(room_name, message, manager).await?;
        match report.failed.len() {
            0 => Ok(()),
            failed => Err(WebSocketError::PartialSend { failed }),
        }
    }

    /// [`broadcast_to_room`](Self::broadcast_to_room), returning who got it
    /// and who did not.
    ///
    /// `Err` only for a room that does not exist. A failed connection has
    /// no live subscription; remove it with
    /// [`WebSocketManager::remove_connection`](super::WebSocketManager::remove_connection).
    ///
    /// ```rust
    /// use toxi_realtime::{Message, WebSocketManager};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let manager = WebSocketManager::new();
    /// let rooms = manager.room_manager();
    /// let (alive, _sub) = manager.connect(None).await;
    /// let (gone, sub) = manager.connect(None).await;
    /// rooms.join_room("lobby", alive.id.clone()).await?;
    /// rooms.join_room("lobby", gone.id.clone()).await?;
    /// drop(sub); // its write loop ended
    ///
    /// let report = rooms.broadcast_to_room_report("lobby", Message::text("hi"), &manager).await?;
    /// assert_eq!(report.delivered, 1);
    /// for id in &report.failed {
    ///     manager.remove_connection(id).await;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn broadcast_to_room_report(
        &self,
        room_name: &str,
        message: Message,
        manager: &super::WebSocketManager,
    ) -> Result<RoomDelivery> {
        let member_ids: Vec<String> = {
            let rooms = self.rooms.read().await;
            match rooms.get(room_name) {
                Some(room) => room.members().iter().cloned().collect(),
                None => return Err(WebSocketError::RoomNotFound),
            }
        };

        let targets: Vec<Arc<super::WebSocketConnection>> = {
            let connections = manager.connections.read().await;
            member_ids
                .iter()
                .filter_map(|id| connections.get(id).cloned())
                .collect()
        };

        let mut report = RoomDelivery::default();
        for conn in &targets {
            match conn.send(message.clone()) {
                Ok(()) => report.delivered += 1,
                Err(_) => report.failed.push(conn.id.clone()),
            }
        }
        Ok(report)
    }

    /// Get the list of connection IDs in a room.
    pub async fn get_room_members(&self, room_name: &str) -> Result<Vec<String>> {
        let rooms = self.rooms.read().await;
        
        if let Some(room) = rooms.get(room_name) {
            Ok(room.members().iter().cloned().collect())
        } else {
            Err(WebSocketError::RoomNotFound)
        }
    }

    /// List all room names.
    pub async fn list_rooms(&self) -> Vec<String> {
        let rooms = self.rooms.read().await;
        rooms.keys().cloned().collect()
    }

    /// Get number of members in a room.
    pub async fn room_member_count(&self, room_name: &str) -> usize {
        let rooms = self.rooms.read().await;
        rooms.get(room_name).map(|r| r.member_count()).unwrap_or(0)
    }

    /// Get total number of members across all rooms.
    pub async fn total_members(&self) -> usize {
        let rooms = self.rooms.read().await;
        rooms.values().map(Room::member_count).sum()
    }
}

impl Default for RoomManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::RoomManager;

    #[tokio::test]
    async fn room_metrics_track_members() {
        let rooms = RoomManager::new();
        rooms.join_room("r1", "c1".to_string()).await.expect("join");
        rooms.join_room("r1", "c2".to_string()).await.expect("join");
        rooms.join_room("r2", "c3".to_string()).await.expect("join");

        assert_eq!(rooms.room_member_count("r1").await, 2);
        assert_eq!(rooms.room_member_count("missing").await, 0);
        assert_eq!(rooms.total_members().await, 3);
    }
}
