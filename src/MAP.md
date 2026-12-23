Library crate root for `ha-core-client`.

Owns the sans-IO protocol state machine, Tokio WebSocket client/runner, typed state/event/trigger models, and helpers.

- `lib.rs` - crate root, module declarations, and public re-exports
- `client/` - `HAClient` and `WeakClient` handle methods over the runner actor
- `config.rs` - `ClientConfig` builder, timeouts, TLS, and redacted debug output
- `connection.rs` - WebSocket connection opening, URL validation, and initial handshake driver
- `error.rs` - crate `Error`, `Result`, and Home Assistant error code/translation types
- `protocol.rs` - Home Assistant WebSocket wire-format message encoding and decoding
- `queue.rs` - per-subscription bounded queue with state merging and lag tracking
- `runner.rs` - Tokio WebSocket transport actor and per-subscription callback workers
- `session/` - sans-IO protocol state machine (handshake, subscriptions, pending requests, resync, backoff)
- `source.rs` - typed `Source<T>` subscription definitions and event conversion
- `stream.rs` - `EventStream<T>` adapter exposing subscriptions as async streams
- `subscription.rs` - `Subscription` handles, drop guards, callback types, and internal runner commands
- `target.rs` - `Target` and `TargetExclude` selectors for entities, devices, areas, floors, and labels
- `triggers/` - typed Home Assistant trigger builders and duration serialization
- `context_helpers/` - domain-specific `HAClient` service-call helper methods
- `events/` - typed events, states, context, service calls, and entity attribute sets
- `state/` - typed Home Assistant domain state enums, device classes, and string-enum macros
