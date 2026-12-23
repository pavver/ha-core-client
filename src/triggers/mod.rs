mod builders;
mod types;

pub use types::*;

use std::time::Duration;

use chrono::TimeDelta;
use serde::Serialize;

/// One trigger of any supported platform. Build it from a platform struct (`.into()`).
///
/// The platform structs are `#[non_exhaustive]`: construct them with `new` and the builder
/// methods. Every platform has an [`id`](StateTrigger::id) to tell triggers apart when
/// several are subscribed together (see [`TriggerFired::id`](crate::TriggerFired::id)).
#[derive(Serialize, Debug, Clone)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "trigger")]
#[non_exhaustive]
pub enum Trigger {
    State(StateTrigger),
    NumericState(NumericStateTrigger),
    Sun(SunTrigger),
    Time(TimeTrigger),
    TimePattern(TimePatternTrigger),
    Template(TemplateTrigger),
    Zone(ZoneTrigger),
    Event(EventTrigger),
    #[serde(rename = "homeassistant")]
    HomeAssistant(HomeAssistantTrigger),
    Mqtt(MqttTrigger),
    Webhook(WebhookTrigger),
    Calendar(CalendarTrigger),
    Tag(TagTrigger),
    Conversation(ConversationTrigger),
    #[serde(rename = "button.pressed")]
    ButtonPressed(ButtonPressedTrigger),
}

macro_rules! into_trigger {
    ($($platform:ident => $variant:ident),* $(,)?) => {
        $(impl From<$platform> for Trigger {
            fn from(t: $platform) -> Self {
                Trigger::$variant(t)
            }
        })*
    };
}

into_trigger! {
    StateTrigger => State,
    NumericStateTrigger => NumericState,
    SunTrigger => Sun,
    TimeTrigger => Time,
    TimePatternTrigger => TimePattern,
    TemplateTrigger => Template,
    ZoneTrigger => Zone,
    EventTrigger => Event,
    HomeAssistantTrigger => HomeAssistant,
    MqttTrigger => Mqtt,
    WebhookTrigger => Webhook,
    CalendarTrigger => Calendar,
    TagTrigger => Tag,
    ConversationTrigger => Conversation,
    ButtonPressedTrigger => ButtonPressed,
}

macro_rules! trigger_id {
    ($($platform:ident),* $(,)?) => {
        $(impl $platform {
            /// Names the trigger; it comes back as [`TriggerFired::id`](crate::TriggerFired::id).
            pub fn id(mut self, id: impl Into<String>) -> Self {
                self.id = Some(id.into());
                self
            }
        })*
    };
}

trigger_id! {
    StateTrigger, NumericStateTrigger, SunTrigger, TimeTrigger, TimePatternTrigger, TemplateTrigger,
    ZoneTrigger, EventTrigger, HomeAssistantTrigger, MqttTrigger, WebhookTrigger, CalendarTrigger,
    TagTrigger, ConversationTrigger, ButtonPressedTrigger,
}

/// Home Assistant time periods: `HH:MM:SS` or `HH:MM:SS.ffffff`, optionally negative.
mod ha_duration {
    use super::*;
    use serde::Serializer;

    pub(super) fn format(negative: bool, secs: u64, micros: u32) -> String {
        let sign = if negative { "-" } else { "" };
        let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
        if micros == 0 {
            format!("{sign}{h:02}:{m:02}:{s:02}")
        } else {
            format!("{sign}{h:02}:{m:02}:{s:02}.{micros:06}")
        }
    }

    pub fn serialize_opt<S: Serializer>(d: &Option<Duration>, s: S) -> Result<S::Ok, S::Error> {
        match d {
            Some(d) => s.serialize_str(&format(false, d.as_secs(), d.subsec_micros())),
            None => s.serialize_none(),
        }
    }

    pub fn serialize_opt_signed<S: Serializer>(d: &Option<TimeDelta>, s: S) -> Result<S::Ok, S::Error> {
        match d {
            Some(d) => {
                let abs = d.abs();
                let micros = (abs.subsec_nanos() / 1000) as u32;
                s.serialize_str(&format(*d < TimeDelta::zero(), abs.num_seconds() as u64, micros))
            }
            None => s.serialize_none(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::HaState;
    use crate::state::lock::LockState;
    use serde_json::{Value, json};

    fn wire(t: impl Into<Trigger>) -> Value {
        serde_json::to_value(t.into()).unwrap()
    }

    #[test]
    fn state_trigger_wire_format() {
        let t = StateTrigger::new("lock.front")
            .to(HaState::On)
            .from(HaState::Lock(LockState::Locked))
            .for_duration(Duration::from_secs(90));
        assert_eq!(
            wire(t),
            json!({"trigger": "state", "entity_id": ["lock.front"], "to": "on", "from": "locked", "for": "00:01:30"})
        );
    }

    #[test]
    fn state_trigger_matchers() {
        // Custom states keep their case (an `input_select` option `Home` is not `home`).
        assert_eq!(
            wire(StateTrigger::new("input_select.mode").to("Home").from("Open")),
            json!({"trigger": "state", "entity_id": ["input_select.mode"], "to": "Home", "from": "Open"})
        );
        assert_eq!(
            wire(StateTrigger::new("sensor.a").and_entity("sensor.b").id("s")),
            json!({"trigger": "state", "entity_id": ["sensor.a", "sensor.b"], "id": "s"})
        );
        assert_eq!(
            wire(StateTrigger::entities(["a.x", "a.y"]).to_any_of(["off", "unavailable"]).from_any_of([HaState::On])),
            json!({"trigger": "state", "entity_id": ["a.x", "a.y"], "to": ["off", "unavailable"], "from": ["on"]})
        );
        // `null` is sent, not omitted: any state change, but not attribute-only changes.
        let t = wire(StateTrigger::new("sensor.a").to_any_state().from_any_state());
        assert_eq!(t, json!({"trigger": "state", "entity_id": ["sensor.a"], "to": null, "from": null}));
        assert!(t.as_object().unwrap().contains_key("to"));
        assert_eq!(
            wire(StateTrigger::new("sensor.a").not_to(["unavailable", "unknown"]).not_from(["unknown"]).attribute("x")),
            json!({"trigger": "state", "entity_id": ["sensor.a"], "not_to": ["unavailable", "unknown"],
                   "not_from": ["unknown"], "attribute": "x"})
        );
    }

    #[test]
    fn numeric_state_wire_format() {
        assert_eq!(
            wire(NumericStateTrigger::new("sensor.t").above(20.5).attribute("temperature")),
            json!({"trigger": "numeric_state", "entity_id": ["sensor.t"], "above": 20.5, "attribute": "temperature"})
        );
        assert_eq!(
            wire(
                NumericStateTrigger::entities(["sensor.a", "sensor.b"])
                    .above_entity("input_number.max")
                    .below(30.0)
                    .value_template("{{ state.state | float }}")
                    .for_duration(Duration::from_secs(60))
            ),
            json!({"trigger": "numeric_state", "entity_id": ["sensor.a", "sensor.b"], "above": "input_number.max",
                   "below": 30.0, "value_template": "{{ state.state | float }}", "for": "00:01:00"})
        );
        assert_eq!(
            wire(NumericStateTrigger::new("sensor.t").and_entity("sensor.u").below_entity("sensor.limit")),
            json!({"trigger": "numeric_state", "entity_id": ["sensor.t", "sensor.u"], "below": "sensor.limit"})
        );
    }

    #[test]
    fn time_based_wire_format() {
        assert_eq!(wire(TimeTrigger::new("07:30")), json!({"trigger": "time", "at": ["07:30"]}));
        assert_eq!(
            wire(TimeTrigger::new("07:30:00").and_at("input_datetime.alarm").id("morning")),
            json!({"trigger": "time", "at": ["07:30:00", "input_datetime.alarm"], "id": "morning"})
        );
        assert_eq!(wire(TimePatternTrigger::new().minutes("/5")), json!({"trigger": "time_pattern", "minutes": "/5"}));
        assert_eq!(
            wire(TimePatternTrigger::new().hours("1").seconds("/30").id("p")),
            json!({"trigger": "time_pattern", "hours": "1", "seconds": "/30", "id": "p"})
        );
        assert_eq!(
            wire(SunTrigger::new(SunEvent::Sunset).offset(TimeDelta::minutes(-30)).id("dusk")),
            json!({"trigger": "sun", "event": "sunset", "offset": "-00:30:00", "id": "dusk"})
        );
        assert_eq!(wire(SunTrigger::new(SunEvent::Sunrise)), json!({"trigger": "sun", "event": "sunrise"}));
    }

    #[test]
    fn template_and_zone_wire_format() {
        assert_eq!(
            wire(TemplateTrigger::new("{{ true }}").id("t")),
            json!({"trigger": "template", "value_template": "{{ true }}", "id": "t"})
        );
        assert_eq!(
            wire(ZoneTrigger::new("person.a", "zone.home", ZoneEvent::Leave).id("z")),
            json!({"trigger": "zone", "entity_id": "person.a", "zone": "zone.home", "event": "leave", "id": "z"})
        );
    }

    #[test]
    fn event_wire_format() {
        assert_eq!(wire(EventTrigger::new("my_event")), json!({"trigger": "event", "event_type": ["my_event"]}));
        let t = EventTrigger::any_of(["a", "b"]).event_data(json!({"command": "play"})).unwrap().id("e");
        assert_eq!(
            wire(t),
            json!({"trigger": "event", "event_type": ["a", "b"], "event_data": {"command": "play"}, "id": "e"})
        );
        assert!(matches!(EventTrigger::new("a").event_data(json!([1])), Err(crate::Error::InvalidInput(_))));
    }

    #[test]
    fn homeassistant_wire_format() {
        assert_eq!(
            wire(HomeAssistantTrigger::new(HomeAssistantEvent::Shutdown)),
            json!({"trigger": "homeassistant", "event": "shutdown"})
        );
        assert_eq!(
            wire(HomeAssistantTrigger::new(HomeAssistantEvent::Start).id("boot")),
            json!({"trigger": "homeassistant", "event": "start", "id": "boot"})
        );
    }

    #[test]
    fn mqtt_wire_format() {
        assert_eq!(wire(MqttTrigger::new("a/b")), json!({"trigger": "mqtt", "topic": "a/b"}));
        assert_eq!(
            wire(MqttTrigger::new("a/b").payload("on").value_template("{{ value_json.state }}").encoding("utf-8").qos(1).id("m")),
            json!({"trigger": "mqtt", "topic": "a/b", "payload": "on", "value_template": "{{ value_json.state }}",
                   "encoding": "utf-8", "qos": 1, "id": "m"})
        );
    }

    #[test]
    fn webhook_wire_format() {
        assert_eq!(wire(WebhookTrigger::new("hook")), json!({"trigger": "webhook", "webhook_id": "hook"}));
        assert_eq!(
            wire(WebhookTrigger::new("hook").allowed_methods([WebhookMethod::Post, WebhookMethod::Get]).local_only(false).id("w")),
            json!({"trigger": "webhook", "webhook_id": "hook", "allowed_methods": ["POST", "GET"],
                   "local_only": false, "id": "w"})
        );
    }

    #[test]
    fn calendar_wire_format() {
        assert_eq!(
            wire(CalendarTrigger::new("calendar.work", CalendarEvent::Start)),
            json!({"trigger": "calendar", "entity_id": "calendar.work", "event": "start"})
        );
        assert_eq!(
            wire(CalendarTrigger::new("calendar.work", CalendarEvent::End).offset(TimeDelta::minutes(-15)).id("c")),
            json!({"trigger": "calendar", "entity_id": "calendar.work", "event": "end", "offset": "-00:15:00", "id": "c"})
        );
    }

    #[test]
    fn tag_and_conversation_wire_format() {
        assert_eq!(wire(TagTrigger::new("A7-6B")), json!({"trigger": "tag", "tag_id": ["A7-6B"]}));
        assert_eq!(
            wire(TagTrigger::new("A7-6B").and_tag("04-B1").device("dev1").id("t")),
            json!({"trigger": "tag", "tag_id": ["A7-6B", "04-B1"], "device_id": ["dev1"], "id": "t"})
        );
        assert_eq!(
            wire(ConversationTrigger::new("[it's ]party time")),
            json!({"trigger": "conversation", "command": ["[it's ]party time"]})
        );
        assert_eq!(
            wire(ConversationTrigger::new("a").and_command("b").id("c")),
            json!({"trigger": "conversation", "command": ["a", "b"], "id": "c"})
        );
    }

    #[test]
    fn durations() {
        let t = TemplateTrigger::new("{{ true }}").for_duration(Duration::from_millis(100_500_250));
        assert_eq!(wire(t)["for"], "27:55:00.250000");

        let sun = |offset: Option<TimeDelta>| {
            let t = SunTrigger::new(SunEvent::Sunset);
            wire(offset.map_or(t.clone(), |o| t.offset(o)))
        };
        assert_eq!(sun(Some(TimeDelta::minutes(-30)))["offset"], "-00:30:00");
        assert_eq!(sun(Some(TimeDelta::milliseconds(-1500)))["offset"], "-00:00:01.500000");
        assert_eq!(sun(Some(TimeDelta::zero()))["offset"], "00:00:00");
        assert_eq!(sun(Some(TimeDelta::seconds(3661)))["offset"], "01:01:01");
        assert!(sun(None).get("offset").is_none());
    }

    #[test]
    fn button_pressed_wire_format() {
        use crate::target::Target;
        assert_eq!(
            wire(ButtonPressedTrigger::new("event.living_room_button")),
            json!({"trigger": "button.pressed", "target": {"entity_id": ["event.living_room_button"]}})
        );
        assert_eq!(
            wire(
                ButtonPressedTrigger::new(Target::area("living_room").exclude_entity("event.ignored"))
                    .press_count(2)
                    .id("double")
            ),
            json!({
                "trigger": "button.pressed",
                "target": {"area_id": ["living_room"], "exclude": {"entity_id": ["event.ignored"]}},
                "options": {"press_count": 2},
                "id": "double"
            })
        );
    }
}
