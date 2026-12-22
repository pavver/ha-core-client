Typed Home Assistant event, state, context, service-call, and attribute models.

Owns wire-resilient deserialization of states, events, and domain attribute sets.

- `mod.rs` - event module exports, `Update<T>`, `BusEvent`, and `TriggerFired`
- `attributes.rs` - domain-typed `AttributeSet` enum and per-domain attribute structs with untyped fallback
- `context.rs` - `Context` metadata with flexible string/object deserialization
- `helpers.rs` - internal serde deserialization helpers for permissive HA payloads
- `service.rs` - `ServiceCall` event payload model
- `state.rs` - `State`, `StateChange`, and `HistoricalState` wire/domain models
