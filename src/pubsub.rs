//! Named broadcast channels carrying [`Event`]s, inside one process.
//!
//! ```rust
//! use serde_json::json;
//! use toxi_realtime::{Event, PubSub};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let pubsub = PubSub::new();
//! let mut sub = pubsub.subscribe("news").await;
//!
//! let delivered = pubsub
//!     .publish("news", Event::message("news", json!({"body": "hi"})))
//!     .await?;
//! assert_eq!(delivered, 1);
//!
//! let event = sub.recv().await?;
//! assert_eq!(event.data["body"], "hi");
//! # Ok(())
//! # }
//! ```
//!
//! # Subscribe before you publish
//!
//! A broadcast channel delivers to the receivers that exist when the event
//! is sent. An event published to a channel nobody is listening to is not
//! queued for a subscriber that arrives later: `publish` returns `Ok(0)`
//! and the event is gone. Check the count if a channel with no listeners
//! is worth knowing about.
//!
//! # Nothing leaves this process
//!
//! Two instances behind a load balancer do not see each other's events,
//! and nothing is persisted. Put Redis or NATS underneath if you run more
//! than one.

use crate::{Event, RealtimeError, Result};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

/// One named channel, and its subscribers.
///
/// Created on first use by [`PubSub::channel`], [`PubSub::subscribe`] or
/// [`PubSub::publish`], at the manager's default capacity of 100 events.
pub struct Channel {
    name: String,
    sender: broadcast::Sender<Event>,
}

impl Channel {
    /// Create a new channel
    pub fn new(name: impl Into<String>, capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self {
            name: name.into(),
            sender,
        }
    }

    /// Get the channel name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Send an event, returning how many subscribers it reached.
    ///
    /// `Ok(0)` when nobody is subscribed: the event is dropped, which is
    /// what a broadcast channel does, and is not a delivery failure.
    /// [`RealtimeError::ChannelMismatch`] when `event.channel` is not this
    /// channel's name; nothing is sent.
    pub fn publish(&self, event: Event) -> Result<usize> {
        check_channel(&self.name, &event)?;
        Ok(self.sender.send(event).unwrap_or(0))
    }

    /// Subscribe to the channel
    pub fn subscribe(&self) -> Subscriber {
        Subscriber {
            receiver: self.sender.subscribe(),
        }
    }

    /// Get the number of active subscribers
    pub fn subscriber_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

/// One subscriber's end of a [`Channel`].
pub struct Subscriber {
    receiver: broadcast::Receiver<Event>,
}

impl Subscriber {
    /// The next event.
    ///
    /// Note that a gap is reported here as an error, unlike the WebSocket
    /// [`Subscription`](crate::Subscription), which makes it a variant of
    /// the ordinary result:
    ///
    /// - [`RealtimeError::Lagged(n)`](crate::RealtimeError::Lagged): the
    ///   buffer overwrote `n` events. Recoverable; the next call returns
    ///   the oldest event still held.
    /// - [`RealtimeError::Disconnected`](crate::RealtimeError::Disconnected):
    ///   every [`Channel`] feeding this subscriber is gone. The end.
    pub async fn recv(&mut self) -> Result<Event> {
        match self.receiver.recv().await {
            Ok(event) => Ok(event),
            Err(broadcast::error::RecvError::Closed) => Err(RealtimeError::Disconnected),
            Err(broadcast::error::RecvError::Lagged(n)) => Err(RealtimeError::Lagged(n)),
        }
    }
}

/// Every channel, created on demand.
///
/// ```rust
/// use toxi_realtime::PubSub;
///
/// # #[tokio::main]
/// # async fn main() {
/// // 100 events per channel unless told otherwise.
/// let pubsub = PubSub::new().with_capacity(1024);
///
/// let _sub = pubsub.subscribe("news").await;
/// assert_eq!(pubsub.subscriber_count("news").await, Some(1));
/// assert_eq!(pubsub.subscriber_count("absent").await, None);
/// assert_eq!(pubsub.channels().await, vec!["news".to_string()]);
/// # }
/// ```
pub struct PubSub {
    channels: Arc<RwLock<HashMap<String, Arc<Channel>>>>,
    default_capacity: usize,
}

impl PubSub {
    /// Create a new pub/sub manager
    pub fn new() -> Self {
        Self {
            channels: Arc::new(RwLock::new(HashMap::new())),
            default_capacity: 100,
        }
    }

    /// The event buffer every channel created after this call will get.
    ///
    /// Channels that already exist keep the size they were made with.
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.default_capacity = capacity;
        self
    }

    /// Create or get a channel
    pub async fn channel(&self, name: &str) -> Arc<Channel> {
        let channels = self.channels.read().await;
        if let Some(channel) = channels.get(name) {
            return channel.clone();
        }
        drop(channels);

        let mut channels = self.channels.write().await;
        channels
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(Channel::new(name, self.default_capacity)))
            .clone()
    }

    /// Publish an event to a channel, returning how many subscribers it
    /// reached.
    ///
    /// `event.channel` must be `channel_name`, or the call fails with
    /// [`RealtimeError::ChannelMismatch`], sends nothing and creates no
    /// channel. [`publish_message`](Self::publish_message) builds a
    /// matching event for you.
    pub async fn publish(&self, channel_name: &str, event: Event) -> Result<usize> {
        check_channel(channel_name, &event)?;
        let channel = self.channel(channel_name).await;
        channel.publish(event)
    }

    /// Publish a message event using channel name as the event channel.
    pub async fn publish_message(
        &self,
        channel_name: &str,
        data: serde_json::Value,
    ) -> Result<usize> {
        let event = Event::message(channel_name, data);
        self.publish(channel_name, event).await
    }

    /// Subscribe to a channel
    pub async fn subscribe(&self, channel_name: &str) -> Subscriber {
        let channel = self.channel(channel_name).await;
        channel.subscribe()
    }

    /// Forget a channel.
    ///
    /// Its subscribers are disconnected once the last `Arc<Channel>` goes,
    /// which may be after this returns if something else still holds one.
    pub async fn remove_channel(&self, name: &str) {
        let mut channels = self.channels.write().await;
        channels.remove(name);
    }

    /// List all channel names
    pub async fn channels(&self) -> Vec<String> {
        let channels = self.channels.read().await;
        channels.keys().cloned().collect()
    }

    /// Get current subscriber count for an existing channel.
    pub async fn subscriber_count(&self, channel_name: &str) -> Option<usize> {
        let channels = self.channels.read().await;
        channels.get(channel_name).map(|channel| channel.subscriber_count())
    }
}

fn check_channel(channel: &str, event: &Event) -> Result<()> {
    if event.channel == channel {
        return Ok(());
    }
    Err(RealtimeError::ChannelMismatch {
        event: event.channel.clone(),
        channel: channel.to_string(),
    })
}

impl Default for PubSub {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventType;

    #[tokio::test]
    async fn publishing_to_an_empty_channel_delivers_to_nobody() {
        let pubsub = PubSub::new();
        let delivered = pubsub
            .publish("quiet", Event::message("quiet", serde_json::json!({})))
            .await
            .expect("nobody listening is not a failure to deliver");
        assert_eq!(delivered, 0);
    }

    #[tokio::test]
    async fn a_channel_that_loses_its_last_subscriber_keeps_taking_events() {
        let pubsub = PubSub::new();
        {
            let _sub = pubsub.subscribe("news").await;
        }
        assert_eq!(pubsub.subscriber_count("news").await, Some(0));
        assert_eq!(
            pubsub
                .publish_message("news", serde_json::json!({}))
                .await
                .expect("the channel is still there"),
            0
        );
    }

    #[tokio::test]
    async fn test_pubsub() {
        let pubsub = PubSub::new();
        
        // Subscribe first
        let mut sub = pubsub.subscribe("test").await;
        
        // Publish
        let event = Event::new(
            EventType::Message,
            "test",
            serde_json::json!({"hello": "world"}),
        );
        
        let count = pubsub.publish("test", event.clone()).await.unwrap();
        assert_eq!(count, 1);
        
        // Receive
        let received = sub.recv().await.unwrap();
        assert_eq!(received.id, event.id);
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let pubsub = PubSub::new();
        
        let mut sub1 = pubsub.subscribe("test").await;
        let mut sub2 = pubsub.subscribe("test").await;
        
        let event = Event::message("test", serde_json::json!({}));
        let count = pubsub.publish("test", event).await.unwrap();
        
        assert_eq!(count, 2);
        
        let r1 = sub1.recv().await;
        let r2 = sub2.recv().await;
        
        assert!(r1.is_ok());
        assert!(r2.is_ok());
    }

    #[tokio::test]
    async fn an_event_for_another_channel_is_refused() {
        let pubsub = PubSub::new();
        let mut sub = pubsub.subscribe("news").await;
        let err = pubsub
            .publish("news", Event::message("sports", serde_json::json!({})))
            .await
            .unwrap_err();
        assert!(
            matches!(err, RealtimeError::ChannelMismatch { ref event, ref channel }
                if event == "sports" && channel == "news"),
            "{err}"
        );
        // nothing reached the subscriber, and no "sports" channel appeared
        assert!(sub.receiver.try_recv().is_err());
        assert_eq!(pubsub.channels().await, vec!["news".to_string()]);

        // the channel itself checks too
        let channel = pubsub.channel("news").await;
        assert!(channel.publish(Event::message("sports", serde_json::json!({}))).is_err());
        assert_eq!(channel.publish(Event::message("news", serde_json::json!({}))).unwrap(), 1);
    }

    #[tokio::test]
    async fn test_subscriber_count() {
        let pubsub = PubSub::new();
        let _sub = pubsub.subscribe("counted").await;
        assert_eq!(pubsub.subscriber_count("counted").await, Some(1));
        assert_eq!(pubsub.subscriber_count("missing").await, None);
    }
}
