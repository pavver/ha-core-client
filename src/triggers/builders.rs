use std::time::Duration;

use chrono::TimeDelta;
use serde::Serialize;
use serde_json::Value;

use super::types::*;
use crate::state::HaState;
use crate::target::Target;

fn strings<I, S>(items: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    items.into_iter().map(Into::into).collect()
}

fn states<I, S>(items: I) -> Vec<HaState>
where
    I: IntoIterator<Item = S>,
    S: Into<HaState>,
{
    items.into_iter().map(Into::into).collect()
}

impl StateTrigger {
    /// Fires on every change of `entity_id` (state or attributes) until narrowed down.
    pub fn new(entity_id: impl Into<String>) -> Self {
        Self::entities([entity_id.into()])
    }

    /// Watches several entities.
    pub fn entities<I, S>(entity_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            entity_id: strings(entity_ids),
            to: None,
            from: None,
            not_to: Vec::new(),
            not_from: Vec::new(),
            r#for: None,
            attribute: None,
            id: None,
        }
    }

    /// Adds an entity to watch.
    pub fn and_entity(mut self, entity_id: impl Into<String>) -> Self {
        self.entity_id.push(entity_id.into());
        self
    }

    /// Fires when the entity changes to this state.
    pub fn to(mut self, state: impl Into<HaState>) -> Self {
        self.to = Some(StateMatch::One(state.into()));
        self
    }

    /// Fires when the entity changes to any of these states.
    pub fn to_any_of<I, S>(mut self, states_: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<HaState>,
    {
        self.to = Some(StateMatch::AnyOf(states(states_)));
        self
    }

    /// Fires on every state change, but not on attribute-only changes (`to: null`).
    pub fn to_any_state(mut self) -> Self {
        self.to = Some(StateMatch::Any);
        self
    }

    pub fn from(mut self, state: impl Into<HaState>) -> Self {
        self.from = Some(StateMatch::One(state.into()));
        self
    }

    pub fn from_any_of<I, S>(mut self, states_: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<HaState>,
    {
        self.from = Some(StateMatch::AnyOf(states(states_)));
        self
    }

    /// Requires some previous state, ignoring attribute-only changes (`from: null`).
    pub fn from_any_state(mut self) -> Self {
        self.from = Some(StateMatch::Any);
        self
    }

    /// Fires on changes to any state except these.
    pub fn not_to<I, S>(mut self, states_: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<HaState>,
    {
        self.not_to = states(states_);
        self
    }

    /// Fires on changes from any state except these.
    pub fn not_from<I, S>(mut self, states_: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<HaState>,
    {
        self.not_from = states(states_);
        self
    }

    /// Fires only after the new state has held for `duration`.
    pub fn for_duration(mut self, duration: Duration) -> Self {
        self.r#for = Some(duration);
        self
    }

    /// Watches this attribute instead of the state.
    pub fn attribute(mut self, attribute: impl Into<String>) -> Self {
        self.attribute = Some(attribute.into());
        self
    }
}

impl NumericStateTrigger {
    /// Needs [`above`](Self::above) and/or [`below`](Self::below).
    pub fn new(entity_id: impl Into<String>) -> Self {
        Self::entities([entity_id.into()])
    }

    /// Watches several entities.
    pub fn entities<I, S>(entity_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            entity_id: strings(entity_ids),
            above: None,
            below: None,
            value_template: None,
            r#for: None,
            attribute: None,
            id: None,
        }
    }

    /// Adds an entity to watch.
    pub fn and_entity(mut self, entity_id: impl Into<String>) -> Self {
        self.entity_id.push(entity_id.into());
        self
    }

    pub fn above(mut self, value: f64) -> Self {
        self.above = Some(Threshold::Value(value));
        self
    }

    /// The lower threshold is the state of another (numeric) entity.
    pub fn above_entity(mut self, entity_id: impl Into<String>) -> Self {
        self.above = Some(Threshold::Entity(entity_id.into()));
        self
    }

    pub fn below(mut self, value: f64) -> Self {
        self.below = Some(Threshold::Value(value));
        self
    }

    /// The upper threshold is the state of another (numeric) entity.
    pub fn below_entity(mut self, entity_id: impl Into<String>) -> Self {
        self.below = Some(Threshold::Entity(entity_id.into()));
        self
    }

    /// Template that computes the value to compare (instead of the state/attribute).
    pub fn value_template(mut self, template: impl Into<String>) -> Self {
        self.value_template = Some(template.into());
        self
    }

    pub fn for_duration(mut self, duration: Duration) -> Self {
        self.r#for = Some(duration);
        self
    }

    pub fn attribute(mut self, attribute: impl Into<String>) -> Self {
        self.attribute = Some(attribute.into());
        self
    }
}

impl SunTrigger {
    pub fn new(event: SunEvent) -> Self {
        Self { event, offset: None, id: None }
    }

    /// Negative values fire before the sun event.
    pub fn offset(mut self, offset: TimeDelta) -> Self {
        self.offset = Some(offset);
        self
    }
}

impl TimeTrigger {
    /// `at` is a time like `"07:30"` or `"07:30:00"`, an `input_datetime` entity id (a
    /// time-only helper fires daily) or the entity id of a timestamp sensor.
    pub fn new(at: impl Into<String>) -> Self {
        Self { at: vec![at.into()], id: None }
    }

    /// Adds another time (same formats as [`new`](Self::new)).
    pub fn and_at(mut self, at: impl Into<String>) -> Self {
        self.at.push(at.into());
        self
    }
}

impl TimePatternTrigger {
    /// Starts empty; set at least one of hours, minutes, seconds (e.g. `minutes("/5")`).
    pub fn new() -> Self {
        Self::default()
    }

    pub fn hours(mut self, pattern: impl Into<String>) -> Self {
        self.hours = Some(pattern.into());
        self
    }

    pub fn minutes(mut self, pattern: impl Into<String>) -> Self {
        self.minutes = Some(pattern.into());
        self
    }

    pub fn seconds(mut self, pattern: impl Into<String>) -> Self {
        self.seconds = Some(pattern.into());
        self
    }
}

impl TemplateTrigger {
    pub fn new(value_template: impl Into<String>) -> Self {
        Self { value_template: value_template.into(), r#for: None, id: None }
    }

    pub fn for_duration(mut self, duration: Duration) -> Self {
        self.r#for = Some(duration);
        self
    }
}

impl ZoneTrigger {
    pub fn new(entity_id: impl Into<String>, zone: impl Into<String>, event: ZoneEvent) -> Self {
        Self { entity_id: entity_id.into(), zone: zone.into(), event, id: None }
    }
}

impl EventTrigger {
    pub fn new(event_type: impl Into<String>) -> Self {
        Self::any_of([event_type.into()])
    }

    /// Fires on events of any of these types.
    pub fn any_of<I, S>(event_types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self { event_type: strings(event_types), event_data: None, id: None }
    }

    /// Only events whose data contains these fields.
    ///
    /// Fails with [`Error::InvalidInput`](crate::Error::InvalidInput) if `data` does not
    /// serialize to a JSON object.
    pub fn event_data(mut self, data: impl Serialize) -> crate::Result<Self> {
        match serde_json::to_value(data) {
            Ok(Value::Object(map)) => {
                self.event_data = Some(map);
                Ok(self)
            }
            Ok(other) => Err(crate::Error::InvalidInput(format!("event_data must be a JSON object, got {other}"))),
            Err(e) => Err(crate::Error::InvalidInput(format!("event_data does not serialize: {e}"))),
        }
    }
}

impl HomeAssistantTrigger {
    pub fn new(event: HomeAssistantEvent) -> Self {
        Self { event, id: None }
    }
}

impl MqttTrigger {
    pub fn new(topic: impl Into<String>) -> Self {
        Self { topic: topic.into(), payload: None, value_template: None, encoding: None, qos: None, id: None }
    }

    pub fn payload(mut self, payload: impl Into<String>) -> Self {
        self.payload = Some(payload.into());
        self
    }

    /// Template applied to the message before it is compared with the payload
    /// (`value_json` gives access to a JSON message).
    pub fn value_template(mut self, template: impl Into<String>) -> Self {
        self.value_template = Some(template.into());
        self
    }

    pub fn encoding(mut self, encoding: impl Into<String>) -> Self {
        self.encoding = Some(encoding.into());
        self
    }

    /// Quality of service, 0 to 2.
    pub fn qos(mut self, qos: u8) -> Self {
        self.qos = Some(qos);
        self
    }
}

impl WebhookTrigger {
    pub fn new(webhook_id: impl Into<String>) -> Self {
        Self { webhook_id: webhook_id.into(), allowed_methods: Vec::new(), local_only: None, id: None }
    }

    /// Accepted HTTP methods (Home Assistant's default is `POST` and `PUT`).
    pub fn allowed_methods(mut self, methods: impl IntoIterator<Item = WebhookMethod>) -> Self {
        self.allowed_methods = methods.into_iter().collect();
        self
    }

    /// `false` accepts requests from outside the local network.
    pub fn local_only(mut self, local_only: bool) -> Self {
        self.local_only = Some(local_only);
        self
    }
}

impl CalendarTrigger {
    pub fn new(entity_id: impl Into<String>, event: CalendarEvent) -> Self {
        Self { entity_id: entity_id.into(), event, offset: None, id: None }
    }

    /// Negative values fire before the event start/end.
    pub fn offset(mut self, offset: TimeDelta) -> Self {
        self.offset = Some(offset);
        self
    }
}

impl TagTrigger {
    pub fn new(tag_id: impl Into<String>) -> Self {
        Self { tag_id: vec![tag_id.into()], device_id: Vec::new(), id: None }
    }

    /// Adds another tag.
    pub fn and_tag(mut self, tag_id: impl Into<String>) -> Self {
        self.tag_id.push(tag_id.into());
        self
    }

    /// Only scans by this device (adds to the list of accepted devices).
    pub fn device(mut self, device_id: impl Into<String>) -> Self {
        self.device_id.push(device_id.into());
        self
    }
}

impl ConversationTrigger {
    pub fn new(command: impl Into<String>) -> Self {
        Self { command: vec![command.into()], id: None }
    }

    /// Adds another sentence.
    pub fn and_command(mut self, command: impl Into<String>) -> Self {
        self.command.push(command.into());
        self
    }
}

impl ButtonPressedOptions {
    pub(super) fn is_empty(&self) -> bool {
        self.press_count.is_none()
    }
}

impl ButtonPressedTrigger {
    /// Triggers when a button or event entity matching `target` is pressed
    /// (Home Assistant 2026.12+).
    pub fn new(target: impl Into<Target>) -> Self {
        Self { target: target.into(), options: ButtonPressedOptions::default(), id: None }
    }

    /// Number of rapid presses required (e.g. `2` for double press, `3` for triple press).
    /// Omit for Home Assistant's default single press.
    pub fn press_count(mut self, count: u32) -> Self {
        self.options.press_count = Some(count);
        self
    }
}

