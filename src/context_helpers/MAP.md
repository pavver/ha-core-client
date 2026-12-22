Domain-specific `HAClient` service-call helpers (gated behind the `runtime` feature).

Owns ergonomic `impl HAClient` convenience wrappers over `call_service`; does not own protocol or state types.

- `mod.rs` - exposes domain helper submodules and shared coded-service helper
- `alarm.rs` - `alarm_control_panel` service helpers
- `climate.rs` - `climate` service helpers
- `cover.rs` - `cover` service helpers
- `homeassistant.rs` - shared `homeassistant` and common domain service helpers
- `input.rs` - `input_*` helper entity service helpers
- `lock.rs` - `lock` service helpers
