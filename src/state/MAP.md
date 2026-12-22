Typed Home Assistant state values, domains, services, device classes, and enum macros.

Owns open-ended `string_enum!` types and closed `strum` state enums; does not own event payloads.

- `mod.rs` - state module exports, `HaState`, and top-level state enums
- `alarm.rs` - `AlarmState` closed enum for alarm control panels
- `automation.rs` - automation state enums
- `climate.rs` - `HvacMode` and climate-specific state enums
- `common.rs` - common shared state enums (binary, domains, services, units)
- `cover.rs` - `CoverState` closed enum for covers
- `device_class.rs` - entity `DeviceClass` open string enum
- `device_tracker.rs` - device tracker state enums
- `fan.rs` - fan state and mode enums
- `light.rs` - light state and color mode enums
- `lock.rs` - `LockState` closed enum for locks
- `macros.rs` - `string_enum!` macro for open-ended HA string enums with `Other(String)` fallback
- `media_player.rs` - media player state enums
- `number.rs` - number entity state enums
- `state_class.rs` - sensor `StateClass` open string enum
