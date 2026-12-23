Typed Home Assistant state values, domains, services, device classes, and enum macros.

Owns open-ended `string_enum!` types and closed `strum` state enums; does not own event payloads.

- `mod.rs` - state module exports, `HaState`, `Domain`, and `Service` enums
- `alarm.rs` - `AlarmState` closed enum for alarm control panels
- `automation.rs` - `RunMode` enum for automation execution modes
- `climate.rs` - `HvacMode` and climate-specific mode/action enums
- `common.rs` - `UnitOfMeasurement` open string enum
- `cover.rs` - `CoverState` closed enum for covers
- `device_class.rs` - entity `DeviceClass` open string enum
- `device_tracker.rs` - `SourceType` open string enum for device trackers
- `fan.rs` - `FanDirection` closed enum for fan rotation direction
- `light.rs` - `ColorMode` open string enum for light color modes
- `lock.rs` - `LockState` closed enum for locks
- `macros.rs` - `string_enum!` macro for open-ended HA string enums with `Other(String)` fallback
- `media_player.rs` - `RepeatMode` closed enum for media player repeat modes
- `number.rs` - `NumberMode` closed enum for number entity input modes
- `state_class.rs` - sensor `StateClass` open string enum
