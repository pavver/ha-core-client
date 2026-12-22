use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Utc};
use log::debug;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::HAClient;
use crate::events::HistoricalState;
use crate::session::parse_states;
use crate::state::{Domain, Service};
use crate::subscription::Command;
use crate::{Error, HaErrorCode, Result, State, Target, events, protocol};

impl HAClient {
    /// Fetches the current state of a specific entity.
    ///
    /// Fails with [`Error::Ha`] (code `not_found`) if the entity does not exist.
    pub async fn get_state(&self, entity_id: &str) -> Result<State> {
        debug!("Requesting state for entity: {}", entity_id);
        self.call_waiting(|responder| Command::GetStateOnce { entity_id: entity_id.to_string(), responder }).await
    }

    /// Fetches the current state of all entities.
    ///
    /// Entities whose state cannot be parsed are skipped with a warning.
    pub async fn get_states(&self) -> Result<Vec<State>> {
        debug!("Requesting all states");
        let result = self.request(protocol::get_states()).await?;
        parse_states(&result)
    }

    /// Fetches the history of states for a specific entity within a time range.
    ///
    /// Entries that cannot be parsed are skipped with a warning.
    pub async fn get_history(
        &self,
        entity_id: &str,
        start_time: DateTime<Utc>,
        end_time: DateTime<Utc>,
        significant_changes_only: bool,
    ) -> Result<Vec<HistoricalState>> {
        let request = protocol::history_during_period(entity_id, start_time, end_time, significant_changes_only);
        let result = self.request(request).await?;
        Ok(parse_history(&result, entity_id)?)
    }

    /// Finds the state of an entity at a specific point in time in the past.
    ///
    /// This method queries the history API within a `lookback` window
    /// ending at `timestamp` and returns the latest state recorded
    /// at or before that timestamp.
    pub async fn get_state_at_time(
        &self,
        entity_id: &str,
        timestamp: DateTime<Utc>,
        lookback: TimeDelta,
    ) -> Result<State> {
        let history = self.get_history(entity_id, timestamp - lookback, timestamp, true).await?;
        history
            .into_iter()
            .filter(|state| state.last_updated <= timestamp)
            .max_by_key(|state| state.last_updated)
            .map(Into::into)
            .ok_or_else(|| Error::ha(
                HaErrorCode::NotFound,
                format!("No state for '{entity_id}' in the window ending at {timestamp}"),
            ))
    }

    // --- Services ---

    /// Calls a Home Assistant service.
    ///
    /// `domain` and `service` accept typed values or plain strings. `target` is anything that
    /// converts into a [`Target`]: `()` for none, an entity id, a list of entity ids, or a
    /// `Target` built for areas, devices, floors and labels. `data` is any value that serializes
    /// to a JSON object (`()` for no service data); anything else fails with
    /// [`Error::InvalidInput`].
    ///
    /// ```no_run
    /// # use ha_core_client::{HAClient, Target, state::{Domain, Service}};
    /// # use serde_json::json;
    /// # async fn example(client: HAClient) -> ha_core_client::Result<()> {
    /// client.call_service("light", "turn_on", "light.kitchen", json!({"brightness": 120})).await?;
    /// client.call_service(Domain::HomeAssistant, Service::Reload, (), ()).await?;
    /// client.call_service("light", "turn_off", Target::area("kitchen").and_entity("light.porch"), ()).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn call_service(
        &self,
        domain: impl Into<Domain>,
        service: impl Into<Service>,
        target: impl Into<Target>,
        data: impl Serialize,
    ) -> Result<()> {
        self.service_call(domain.into(), service.into(), target.into(), data, false).await.map(drop)
    }

    /// Calls a service that returns data (e.g. `weather.get_forecasts`) and decodes its
    /// `response` into `R`. A missing response decodes from `null` (`Value::Null`, or `None`
    /// for an `Option`).
    ///
    /// ```no_run
    /// # use ha_core_client::HAClient;
    /// # use serde_json::{json, Value};
    /// # async fn example(client: HAClient) -> ha_core_client::Result<()> {
    /// let forecast: Value = client
    ///     .call_service_with_response("weather", "get_forecasts", "weather.home", json!({"type": "daily"}))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn call_service_with_response<R: DeserializeOwned>(
        &self,
        domain: impl Into<Domain>,
        service: impl Into<Service>,
        target: impl Into<Target>,
        data: impl Serialize,
    ) -> Result<R> {
        let result = self.service_call(domain.into(), service.into(), target.into(), data, true).await?;
        let wrapper: ServiceResponse = serde_json::from_str(result.get())?;
        Ok(serde_json::from_str(wrapper.response.map_or("null", RawValue::get))?)
    }

    /// Sends any WebSocket command and decodes its `result` into `R` (`Value` gives it
    /// raw). An escape hatch for commands this crate has no method for.
    ///
    /// `request` must serialize to a JSON object with a string `type` and without `id`
    /// (ids are assigned by the client); otherwise [`Error::InvalidInput`]. So are `auth`,
    /// `unsubscribe_events` (use [`unsubscribe`](Self::unsubscribe)) and commands that
    /// create a subscription (`subscribe_*`, `render_template`; use
    /// [`Source::raw`](crate::Source::raw)). A `result` that does not fit `R` fails with
    /// [`Error::Decode`]; an error reply from Home Assistant with [`Error::Ha`].
    ///
    /// ```no_run
    /// # use ha_core_client::HAClient;
    /// # use serde_json::{json, Value};
    /// # async fn example(client: HAClient) -> ha_core_client::Result<()> {
    /// let config = client.command::<Value>(json!({"type": "get_config"})).await?;
    /// client
    ///     .command::<Value>(json!({
    ///         "type": "fire_event",
    ///         "event_type": "my_event",
    ///         "event_data": {"answer": 42},
    ///     }))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn command<R: DeserializeOwned>(&self, request: impl Serialize) -> Result<R> {
        let result = self.request(protocol::user_command(request)?).await?;
        Ok(serde_json::from_str(result.get())?)
    }

    async fn service_call(
        &self,
        domain: Domain,
        service: Service,
        target: Target,
        data: impl Serialize,
        return_response: bool,
    ) -> Result<Box<RawValue>> {
        debug!("Calling service: {}.{} for target: {:?}", domain, service, target);
        let request = protocol::service_request(&domain, &service, &target, data, return_response)?;
        self.request(request).await
    }

}

#[derive(Deserialize)]
struct ServiceResponse<'a> {
    #[serde(borrow, default)]
    response: Option<&'a RawValue>,
}

/// Parses the `history_during_period` result for `entity_id`, skipping entries that do
/// not parse, so one bad record does not lose the whole history.
fn parse_history(result: &RawValue, entity_id: &str) -> serde_json::Result<Vec<HistoricalState>> {
    let mut by_entity: HashMap<String, Vec<Box<RawValue>>> = serde_json::from_str(result.get())?;
    Ok(by_entity
        .remove(entity_id)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|item| {
            serde_json::from_str::<events::state::HistoricalStateWire>(item.get())
                .inspect_err(|e| log::warn!("Skipping unparsable history entry of {entity_id}: {e}"))
                .ok()
        })
        .map(|wire| wire.into_state(entity_id))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_skips_bad_entries() {
        let result = serde_json::value::to_raw_value(&serde_json::json!({"sensor.t": [
            {"s": "1", "a": {}, "lu": 100.0},
            {"s": "2", "lu": "not a timestamp"},
            {"s": "3", "lu": 300.0}
        ]})).unwrap();
        let states: Vec<_> = parse_history(&result, "sensor.t").unwrap().into_iter().map(|h| h.state).collect();
        assert_eq!(states, ["1", "3"]);
        assert!(parse_history(&serde_json::value::to_raw_value(&serde_json::json!({})).unwrap(), "sensor.t").unwrap().is_empty());
    }
}
