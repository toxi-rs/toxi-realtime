# Changelog: `toxi-realtime`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-realtime](https://github.com/toxi-rs/toxi-realtime/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-20

### Added

- `WebSocketConnection::with_capacity` and `WebSocketManager::with_capacity`, so the per-connection message buffer is the application's to size. `DEFAULT_CHANNEL_CAPACITY` is 100, which is what it has always been, and `WebSocketManager::connect` opens a connection at the manager's size and registers it in one call.
- `Subscription`, what a connection now hands back, and `Received`, what comes off it. `Received::Lagged { count }` says how many messages the buffer overwrote while the reader was behind, and `Subscription::missed` is the running total. `Subscription::next_message` is there for the cases where losing messages is acceptable, and `into_inner` gives back the raw `broadcast::Receiver`.
- `WebSocketError::Closed`, which is what `Subscription::recv` returns once the connection is gone.

### Fixed

- `Channel::publish`, and `PubSub::publish` and `publish_message` over it, returned `Err(RealtimeError::SendError)` when the channel had no subscribers. That reads as a delivery failure and it is not one: a broadcast channel delivers to the receivers that exist when the event is sent, so nobody listening means the event is dropped, which is the designed behaviour. It returns `Ok(0)` now, and the count is what tells a caller nobody was there.

- A client that stopped reading lost messages with nothing to say so. Measured against a socket that read nothing: 400 posted, 268 arrived, ids 140 to 271 gone and one lag notice for the lot. The buffer was a hardcoded `broadcast::channel(100)` with no way to change it, and the gap reached the application as a `RecvError` it was free to ignore. The buffer is configurable now and the gap is a variant of the ordinary result rather than an error, so it cannot be skipped past without a decision. The same run with a 1024 slot buffer: 400 posted, 400 arrived, 0 missing.

### Changed

- **Breaking:** `RealtimeError::SendError` is gone. It was only ever produced by `publish` on a channel with no subscribers, which is no longer an error, so nothing could return it. A `match` over `RealtimeError` loses an arm.
- `tokio-stream`, `futures` and `async-trait` are gone from the manifest. Nothing in the crate referred to any of them, so all three were compiled into every build that depends on toxi-realtime for nothing.
- **Breaking:** `WebSocketConnection::new` returns `(Self, Subscription)` where it returned `(Self, broadcast::Receiver<Message>)`. `Subscription::into_inner()` gives the receiver back for code that wants it unchanged. See BREAKING-4.0.0.md.

### Changed

- **Breaking:** moved to the 4 series with the rest of the framework. No API
  change in this crate. The whole set shares one major version so a 4.x
  facade never pulls a 3.x part.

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
