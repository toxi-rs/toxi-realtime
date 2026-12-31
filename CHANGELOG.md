# Changelog: `toxi-realtime`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-realtime](https://github.com/toxi-rs/toxi-realtime/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## Unreleased

### Added

- `RoomManager::broadcast_to_room_report` returns a `RoomDelivery`: how many connections got the message and the ids of those whose write loop has ended.
- `Message::from_ws_frame` reads a socket frame in one shape: every text frame is `Message::Text`, JSON or not. `Message::decode_json::<T>()` decodes a `Text` or `Json` message, so a protocol speaking JSON in text frames handles one variant. `Message::json(value)` still goes out as one text frame of JSON.

### Changed

- `RoomManager::broadcast_to_room` tries every member and returns `WebSocketError::PartialSend { failed }` when some had no live subscription, like `WebSocketManager::broadcast`.

## 4.0.0 - 2026-12-20

WebSocket and pub/sub with bounded per-connection buffers, and readers that know when they fell behind.

### Added

- `WebSocketConnection::with_capacity` and `WebSocketManager::with_capacity` set the per-connection message buffer. The default, `DEFAULT_CHANNEL_CAPACITY`, is 100.
- `WebSocketManager::connect` opens a connection at the manager's capacity and registers it in one call.
- `Subscription` and `Received`. `Received::Lagged { count }` tells a reader how many messages it missed, and `Subscription::missed` is the running total. `Subscription::next_message` skips gaps, and `into_inner` returns the raw `broadcast::Receiver`.
- `WebSocketError::Closed`, returned by `Subscription::recv` once the connection is gone.

### Fixed

- `PubSub::publish` and `Channel::publish` return `Ok(0)` when a channel has no subscribers, instead of an error.
- A client that falls behind is now told how many messages it missed.
- `WebSocketManager::send_to_user` delivers to every live connection the user has. Connections whose subscription is gone are removed from the manager and their rooms instead of stopping the send, and `UserNotConnected` is returned only when no live connection is left.

### Changed

- **Breaking:** `WebSocketConnection::new` returns `(Self, Subscription)` instead of `(Self, broadcast::Receiver<Message>)`. Use `Subscription::into_inner()` to get the receiver. See [BREAKING-4.0.0.md](https://github.com/toxi-rs/toxi/blob/main/BREAKING-4.0.0.md).
- **Breaking:** `RealtimeError::SendError` is removed, since `publish` no longer fails when nobody is subscribed. Delete match arms that name it.
- **Breaking:** `PubSub::publish` and `Channel::publish` refuse an event whose `channel` differs from the channel it is published to, with the new `RealtimeError::ChannelMismatch { event, channel }`. Nothing is sent and no channel is created. An exhaustive `match` on `RealtimeError` needs an arm for it.
- **Breaking:** `RealtimeError::ChannelNotFound` is removed. No call returns it: `publish` and `subscribe` create a channel on first use, and `subscriber_count` answers `None` for a channel that does not exist. Delete match arms that name it.
- **Breaking:** `WebSocketError` has a new `Closed` variant. An exhaustive `match` needs an arm for it or a `_`.
- Dropped the unused `tokio-stream`, `futures` and `async-trait` dependencies.
- Moved to the 4 series with the rest of the framework.
- The minimum supported Rust version is now 1.89.

## 3.2.1 - 2026-12-17

- Homepage and documentation links point at the site. No code change.

## 3.2.0 - 2026-09-28

- **toxi-realtime** (`3.2.0`): room join and create use one lookup and
  one name allocation through the entry API.
- **toxi-realtime** (`3.2.0`): `Message` payloads are reference-counted
  (`Arc<String>`, `Arc<Value>`, `Arc<Vec<u8>>`), so fan-out clones
  pointers instead of duplicating payloads. Constructors keep their
  shapes; pattern matches observe `Arc` payloads.

## 3.1.3 - 2026-09-25

- **toxi-realtime** (`3.1.3`): fan-out snapshots connection handles before
  delivery instead of sending under the registry lock; room broadcast no
  longer orders locks opposite to disconnect handling.

## 3.1.2 - 2026-07-31

- **toxi-realtime**: bumped to `3.1.2` (no API changes, version sync).
