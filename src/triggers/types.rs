use std::time::Duration;

use chrono::TimeDelta;
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

use super::ha_duration;
use crate::state::HaState;
use crate::target::Target;

/// What a `to`/`from` option of a [`StateTrigger`] matches.
#[derive(Debug, Clone, PartialEq)]
pub enum StateMatch {
    /// Any state, but not attribute-only changes (sent as `null`, `~` in YAML).
    Any,
    /// One state.
    One(HaState),
    /// Any of several states.
    AnyOf(Vec<HaState>),
}

impl Serialize for StateMatch {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            StateMatch::Any => s.serialize_none(),
            StateMatch::One(state) => state.serialize(s),
            StateMatch::AnyOf(states) => states.serialize(s),
        }
    }
}

/// Threshold of a [`NumericStateTrigger`]: a number or the entity id of a numeric entity.
#[derive(Serialize, Debug, Clone, PartialEq)]
#[serde(untagged)]
pub enum Threshold {
    Value(f64),
    Entity(String),
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct StateTrigger {
    pub entity_id: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<StateMatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<StateMatch>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub not_to: Vec<HaState>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub not_from: Vec<HaState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "ha_duration::serialize_opt")]
    pub r#for: Option<Duration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribute: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct NumericStateTrigger {
    pub entity_id: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub above: Option<Threshold>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub below: Option<Threshold>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_template: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "ha_duration::serialize_opt")]
    pub r#for: Option<Duration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribute: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct SunTrigger {
    pub event: SunEvent,
    /// Offset from the sun event; negative values fire before it
    /// (e.g. `TimeDelta::minutes(-30)` is 30 minutes before sunset).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "ha_duration::serialize_opt_signed")]
    pub offset: Option<TimeDelta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, strum::AsRefStr, Clone, Copy)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum SunEvent {
    Sunrise,
    Sunset,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct TimeTrigger {
    pub at: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Default, Clone)]
#[non_exhaustive]
pub struct TimePatternTrigger {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hours: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minutes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seconds: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct TemplateTrigger {
    pub value_template: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "ha_duration::serialize_opt")]
    pub r#for: Option<Duration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct ZoneTrigger {
    pub entity_id: String,
    pub zone: String,
    pub event: ZoneEvent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, strum::AsRefStr, Default, Clone, Copy)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ZoneEvent {
    #[default]
    Enter,
    Leave,
}

/// A bus event of one or several types.
#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct EventTrigger {
    pub event_type: Vec<String>,
    /// Data the event must contain.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_data: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct HomeAssistantTrigger {
    pub event: HomeAssistantEvent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, strum::AsRefStr, Clone, Copy)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum HomeAssistantEvent {
    Start,
    Shutdown,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct MqttTrigger {
    pub topic: String,
    /// The payload a message must have (after `value_template`); any message if unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_template: Option<String>,
    /// Payload encoding (`utf-8` by default; empty for raw bytes).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qos: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct WebhookTrigger {
    pub webhook_id: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub allowed_methods: Vec<WebhookMethod>,
    /// `false` also accepts requests from outside the local network.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, strum::AsRefStr, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
#[strum(serialize_all = "UPPERCASE")]
pub enum WebhookMethod {
    Post,
    Put,
    Get,
    Head,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct CalendarTrigger {
    pub entity_id: String,
    pub event: CalendarEvent,
    /// Negative values fire before the event start/end.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "ha_duration::serialize_opt_signed")]
    pub offset: Option<TimeDelta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Debug, strum::AsRefStr, Clone, Copy)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum CalendarEvent {
    Start,
    End,
}

#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct TagTrigger {
    pub tag_id: Vec<String>,
    /// Only scans by these devices; any device if empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub device_id: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// A voice/text command (sentence trigger). Sentences may use templates like `[it's ]party time`.
#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct ConversationTrigger {
    pub command: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Options for a [`ButtonPressedTrigger`] (Home Assistant 2026.12+).
#[derive(Serialize, Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ButtonPressedOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub press_count: Option<u32>,
}

/// Fires when a targeted button or event entity is pressed (Home Assistant 2026.12+,
/// `trigger: button.pressed`).
#[derive(Serialize, Debug, Clone)]
#[non_exhaustive]
pub struct ButtonPressedTrigger {
    pub target: Target,
    #[serde(skip_serializing_if = "ButtonPressedOptions::is_empty")]
    pub options: ButtonPressedOptions,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

