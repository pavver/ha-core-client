Typed Home Assistant trigger definitions, builder APIs, and duration wire serialization.

Owns the `Trigger` enum, platform structs, fluent builders, and `HH:MM:SS` duration formatting.

- `mod.rs` - `Trigger` enum, `From`/id macros, `ha_duration` wire serializer, and unit tests
- `types.rs` - trigger platform structs and match/event enums
- `builders.rs` - fluent builder methods for each trigger platform struct
