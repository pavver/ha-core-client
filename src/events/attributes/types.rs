use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use crate::events::helpers::de_helpers::deserialize_optional_rfc3339_string as ts;
use crate::state::automation::RunMode;
use crate::state::device_tracker::SourceType;
use crate::state::fan::FanDirection;
use crate::state::light::ColorMode;
use crate::state::media_player::RepeatMode;
use crate::state::number::NumberMode;
use crate::state::climate::{FanMode, HvacAction, HvacMode, PresetMode, SwingMode};
use crate::state::common::UnitOfMeasurement;
use crate::state::device_class::DeviceClass;
use crate::state::state_class::StateClass;

/// Attributes of a `climate` entity. The current HVAC mode is the entity's state.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[non_exhaustive]
pub struct ClimateAttributes {
    pub friendly_name: Option<String>,
    /// Modes the entity supports. Values this library does not know are left out.
    #[serde(default, deserialize_with = "known_values")]
    pub hvac_modes: Option<Vec<HvacMode>>,
    pub hvac_action: Option<HvacAction>,
    pub current_temperature: Option<f64>,
    pub current_humidity: Option<f64>,
    /// Target temperature; `None` in `heat_cool` mode, which uses the range below.
    pub temperature: Option<f64>,
    pub target_temp_low: Option<f64>,
    pub target_temp_high: Option<f64>,
    pub target_temp_step: Option<f64>,
    pub min_temp: Option<f64>,
    pub max_temp: Option<f64>,
    pub fan_mode: Option<FanMode>,
    pub fan_modes: Option<Vec<FanMode>>,
    pub preset_mode: Option<PresetMode>,
    pub preset_modes: Option<Vec<PresetMode>>,
    pub swing_mode: Option<SwingMode>,
    pub swing_modes: Option<Vec<SwingMode>>,
    /// Every other attribute (`supported_features`, integration-specific keys, …).
    #[serde(flatten)]
    pub rest: Map<String, Value>,
}

/// Attributes of any entity without a dedicated type.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[non_exhaustive]
pub struct GenericAttributes {
    pub friendly_name: Option<String>,
    pub unit_of_measurement: Option<UnitOfMeasurement>,
    pub device_class: Option<DeviceClass>,
    pub state_class: Option<StateClass>,
    #[serde(flatten)]
    pub rest: Map<String, Value>,
}

/// Defines a typed attribute struct: the listed fields plus `friendly_name`, `icon` and a
/// flattened `rest` with every other key, and the lookup used by `AttributeSet::get`.
macro_rules! attribute_struct {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            $( $(#[$fmeta:meta])* pub $field:ident : $ty:ty ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Default, Deserialize, Serialize)]
        #[non_exhaustive]
        pub struct $name {
            pub friendly_name: Option<String>,
            pub icon: Option<String>,
            $( $(#[$fmeta])* pub $field: $ty, )*
            /// Every other attribute (integration-specific keys, `restored`, …).
            #[serde(flatten)]
            pub rest: Map<String, Value>,
        }

        typed_fields!($name { friendly_name, icon, $($field),* } icon);
    };
}

/// What every variant offers, so `AttributeSet` can dispatch without a match per method.
pub(super) trait Attrs {
    fn friendly_name(&self) -> Option<&str>;
    fn icon(&self) -> Option<&str>;
    fn rest(&self) -> &Map<String, Value>;
    /// One typed field serialized by its Home Assistant key, without serializing the rest.
    fn typed(&self, key: &str) -> Option<Value>;
}

macro_rules! typed_fields {
    // Structs without an `icon` field find it in `rest`.
    (@icon $s:ident) => { $s.rest.get("icon").and_then(Value::as_str) };
    (@icon $s:ident icon) => { $s.icon.as_deref() };
    ($ty:ty { $($field:ident),* $(,)? } $($icon:ident)?) => {
        impl Attrs for $ty {
            fn friendly_name(&self) -> Option<&str> {
                self.friendly_name.as_deref()
            }
            fn icon(&self) -> Option<&str> {
                typed_fields!(@icon self $($icon)?)
            }
            fn rest(&self) -> &Map<String, Value> {
                &self.rest
            }
            fn typed(&self, key: &str) -> Option<Value> {
                match key {
                    $( stringify!($field) => serde_json::to_value(&self.$field).ok(), )*
                    _ => None,
                }
            }
        }
    };
}

typed_fields!(ClimateAttributes {
    friendly_name, hvac_modes, hvac_action, current_temperature, current_humidity, temperature,
    target_temp_low, target_temp_high, target_temp_step, min_temp, max_temp, fan_mode, fan_modes,
    preset_mode, preset_modes, swing_mode, swing_modes,
});
typed_fields!(GenericAttributes { friendly_name, unit_of_measurement, device_class, state_class });

attribute_struct! {
    /// Attributes of a `sensor` entity.
    pub struct SensorAttributes {
        pub unit_of_measurement: Option<UnitOfMeasurement>,
        pub device_class: Option<DeviceClass>,
        pub state_class: Option<StateClass>,
        /// Allowed states of an `enum` sensor.
        pub options: Option<Vec<String>>,
        #[serde(default, deserialize_with = "ts")]
        pub last_reset: Option<DateTime<Utc>>,
    }
}

attribute_struct! {
    /// Attributes of a `binary_sensor` entity.
    pub struct BinarySensorAttributes {
        pub device_class: Option<DeviceClass>,
    }
}

attribute_struct! {
    /// Attributes of a `light` entity. Color attributes are present only while the light is on.
    /// Shape from Home Assistant's source, not captured from a live instance.
    pub struct LightAttributes {
        pub color_mode: Option<ColorMode>,
        pub supported_color_modes: Option<Vec<ColorMode>>,
        /// 0 to 255.
        pub brightness: Option<u8>,
        pub color_temp_kelvin: Option<u32>,
        pub min_color_temp_kelvin: Option<u32>,
        pub max_color_temp_kelvin: Option<u32>,
        pub hs_color: Option<(f64, f64)>,
        pub xy_color: Option<(f64, f64)>,
        pub rgb_color: Option<(u8, u8, u8)>,
        pub rgbw_color: Option<(u8, u8, u8, u8)>,
        pub rgbww_color: Option<(u8, u8, u8, u8, u8)>,
        pub effect: Option<String>,
        pub effect_list: Option<Vec<String>>,
        pub supported_features: Option<u32>,
    }
}

attribute_struct! {
    /// Attributes of a `cover` entity. Shape from Home Assistant's source, not captured.
    pub struct CoverAttributes {
        /// 0 (closed) to 100 (open).
        pub current_position: Option<u8>,
        pub current_tilt_position: Option<u8>,
        pub device_class: Option<DeviceClass>,
        pub supported_features: Option<u32>,
    }
}

attribute_struct! {
    /// Attributes of a `fan` entity. Shape from Home Assistant's source, not captured.
    pub struct FanAttributes {
        pub percentage: Option<u8>,
        pub percentage_step: Option<f64>,
        pub preset_mode: Option<String>,
        pub preset_modes: Option<Vec<String>>,
        pub oscillating: Option<bool>,
        pub direction: Option<FanDirection>,
        pub supported_features: Option<u32>,
    }
}

attribute_struct! {
    /// Attributes of a `media_player` entity. Shape from Home Assistant's source, not captured.
    pub struct MediaPlayerAttributes {
        /// 0.0 to 1.0.
        pub volume_level: Option<f64>,
        pub is_volume_muted: Option<bool>,
        pub media_content_id: Option<String>,
        pub media_content_type: Option<String>,
        /// Seconds.
        pub media_duration: Option<f64>,
        /// Seconds.
        pub media_position: Option<f64>,
        #[serde(default, deserialize_with = "ts")]
        pub media_position_updated_at: Option<DateTime<Utc>>,
        pub media_title: Option<String>,
        pub media_artist: Option<String>,
        pub media_album_name: Option<String>,
        pub app_name: Option<String>,
        pub source: Option<String>,
        pub sound_mode: Option<String>,
        pub source_list: Option<Vec<String>>,
        pub sound_mode_list: Option<Vec<String>>,
        pub shuffle: Option<bool>,
        pub repeat: Option<RepeatMode>,
        pub entity_picture: Option<String>,
        pub supported_features: Option<u32>,
    }
}

attribute_struct! {
    /// Attributes of a `number` or `input_number` entity.
    pub struct NumberAttributes {
        pub min: Option<f64>,
        pub max: Option<f64>,
        pub step: Option<f64>,
        pub mode: Option<NumberMode>,
        pub unit_of_measurement: Option<UnitOfMeasurement>,
        pub editable: Option<bool>,
    }
}

attribute_struct! {
    /// Attributes of a `select` or `input_select` entity. The current option is the state.
    pub struct SelectAttributes {
        #[serde(default)]
        pub options: Vec<String>,
        pub editable: Option<bool>,
    }
}

attribute_struct! {
    /// Attributes of an `update` entity.
    pub struct UpdateAttributes {
        pub installed_version: Option<String>,
        pub latest_version: Option<String>,
        pub skipped_version: Option<String>,
        pub release_summary: Option<String>,
        pub release_url: Option<String>,
        pub title: Option<String>,
        /// Older Home Assistant sent a percentage here; a non-zero number reads as `true`.
        #[serde(default, deserialize_with = "bool_or_number")]
        pub in_progress: Option<bool>,
        pub update_percentage: Option<f64>,
        pub auto_update: Option<bool>,
        pub display_precision: Option<u32>,
        pub device_class: Option<DeviceClass>,
        pub entity_picture: Option<String>,
        pub supported_features: Option<u32>,
    }
}

/// Wind direction of a `weather` entity: degrees from most integrations, a compass point
/// (`"NNE"`) from some.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum WindBearing {
    Degrees(f64),
    Compass(String),
}

attribute_struct! {
    /// Attributes of a `weather` entity. The condition (`cloudy`, …) is the state.
    pub struct WeatherAttributes {
        pub temperature: Option<f64>,
        pub apparent_temperature: Option<f64>,
        pub dew_point: Option<f64>,
        pub humidity: Option<f64>,
        pub pressure: Option<f64>,
        pub wind_speed: Option<f64>,
        pub wind_gust_speed: Option<f64>,
        pub wind_bearing: Option<WindBearing>,
        pub cloud_coverage: Option<f64>,
        pub uv_index: Option<f64>,
        pub visibility: Option<f64>,
        pub ozone: Option<f64>,
        pub temperature_unit: Option<UnitOfMeasurement>,
        pub pressure_unit: Option<UnitOfMeasurement>,
        pub wind_speed_unit: Option<UnitOfMeasurement>,
        pub visibility_unit: Option<UnitOfMeasurement>,
        pub precipitation_unit: Option<UnitOfMeasurement>,
        pub attribution: Option<String>,
        pub supported_features: Option<u32>,
    }
}

attribute_struct! {
    /// Attributes of the `sun` entity.
    pub struct SunAttributes {
        #[serde(default, deserialize_with = "ts")]
        pub next_dawn: Option<DateTime<Utc>>,
        #[serde(default, deserialize_with = "ts")]
        pub next_dusk: Option<DateTime<Utc>>,
        #[serde(default, deserialize_with = "ts")]
        pub next_midnight: Option<DateTime<Utc>>,
        #[serde(default, deserialize_with = "ts")]
        pub next_noon: Option<DateTime<Utc>>,
        #[serde(default, deserialize_with = "ts")]
        pub next_rising: Option<DateTime<Utc>>,
        #[serde(default, deserialize_with = "ts")]
        pub next_setting: Option<DateTime<Utc>>,
        pub elevation: Option<f64>,
        pub azimuth: Option<f64>,
        pub rising: Option<bool>,
    }
}

attribute_struct! {
    /// Attributes of a `person` entity.
    pub struct PersonAttributes {
        pub latitude: Option<f64>,
        pub longitude: Option<f64>,
        pub gps_accuracy: Option<f64>,
        pub source: Option<String>,
        pub user_id: Option<String>,
        pub id: Option<String>,
        #[serde(default)]
        pub device_trackers: Vec<String>,
        #[serde(default)]
        pub in_zones: Vec<String>,
        pub editable: Option<bool>,
        pub entity_picture: Option<String>,
    }
}

attribute_struct! {
    /// Attributes of a `device_tracker` entity.
    pub struct DeviceTrackerAttributes {
        pub latitude: Option<f64>,
        pub longitude: Option<f64>,
        pub gps_accuracy: Option<f64>,
        pub altitude: Option<f64>,
        pub course: Option<f64>,
        pub speed: Option<f64>,
        pub vertical_accuracy: Option<f64>,
        pub battery_level: Option<f64>,
        pub source_type: Option<SourceType>,
        #[serde(default)]
        pub in_zones: Vec<String>,
    }
}

attribute_struct! {
    /// Attributes of a `zone` entity.
    pub struct ZoneAttributes {
        pub latitude: Option<f64>,
        pub longitude: Option<f64>,
        /// Meters.
        pub radius: Option<f64>,
        pub passive: Option<bool>,
        #[serde(default)]
        pub persons: Vec<String>,
        pub editable: Option<bool>,
    }
}

attribute_struct! {
    /// Attributes of an `automation` entity.
    pub struct AutomationAttributes {
        pub id: Option<String>,
        #[serde(default, deserialize_with = "ts")]
        pub last_triggered: Option<DateTime<Utc>>,
        pub mode: Option<RunMode>,
        /// Runs in progress.
        pub current: Option<u32>,
        /// Most parallel runs allowed.
        pub max: Option<u32>,
    }
}

/// `bool`, or a number (older Home Assistant: update progress) where non-zero means `true`.
fn bool_or_number<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    match Option::<Value>::deserialize(deserializer)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(b)),
        Some(Value::Number(n)) => Ok(Some(n.as_f64().is_some_and(|f| f != 0.0))),
        Some(other) => Err(serde::de::Error::custom(format!("expected bool or number, got {other}"))),
    }
}


/// A list of a closed enum, skipping values it does not know (a newer Home Assistant).
fn known_values<'de, D, T>(deserializer: D) -> Result<Option<Vec<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: for<'a> Deserialize<'a>,
{
    let values = Option::<Vec<Value>>::deserialize(deserializer)?;
    Ok(values.map(|values| values.into_iter().filter_map(|v| T::deserialize(v).ok()).collect()))
}

