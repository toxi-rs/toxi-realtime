# Changelog: `toxi-realtime`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-realtime](https://github.com/toxi-rs/toxi-realtime/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-20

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
