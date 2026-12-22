Sans-IO Home Assistant WebSocket protocol state machine (`Session`).

Owns handshake, message ids, pending requests, subscription restoration, resync, and backoff without performing I/O.

- `mod.rs` - `Session` struct, transport lifecycle, handshake, disconnect handling, and unit tests
- `types.rs` - `ConnectionState`, `Action`, `Reply`, `PendingSubscription`, `SessionEvents`, and internal state types
- `commands.rs` - embedder RPC/subscription APIs and online/offline command dispatch
- `dispatch.rs` - incoming frame routing, result/event handling, and subscription restoration
- `housekeeping.rs` - pending request expiration, restored-subscription retries, and keep-alive pings
- `helpers.rs` - pure protocol helpers (state parsing, version check, backoff, resync change detection)
