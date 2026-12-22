use std::time::Duration;

use serde_json::Value;
use serde_json::value::RawValue;

use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::events::State;

/// Parses a `get_states` result, skipping entities that do not parse.
pub(crate) fn parse_states(result: &RawValue) -> Result<Vec<State>> {
    let Ok(items) = serde_json::from_str::<Vec<Box<RawValue>>>(result.get()) else {
        return Err(Error::Protocol("get_states did not return a list".into()));
    };
    Ok(items
        .into_iter()
        .filter_map(|item| {
            serde_json::from_str::<State>(item.get())
                .inspect_err(|e| log::warn!("Skipping entity with unparsable state: {e}"))
                .ok()
        })
        .collect())
}

/// Oldest supported Home Assistant release: triggers use the `trigger` key (2024.10).
pub(super) const MIN_HA_VERSION: (u32, u32) = (2024, 10);

/// Whether a version like `2026.9.4` (or `2024.10.0b1`) is supported. Unparsable
/// versions (dev builds) are assumed to be.
pub(super) fn is_supported(version: &str) -> bool {
    let mut parts = version.split('.').map(|p| p.parse::<u32>());
    match (parts.next(), parts.next()) {
        (Some(Ok(year)), Some(Ok(month))) => (year, month) >= MIN_HA_VERSION,
        _ => true,
    }
}

/// Timestamps are compared with 1ms tolerance because `subscribe_entities` sends them as floats.
const TIMESTAMP_TOLERANCE: chrono::TimeDelta = chrono::TimeDelta::milliseconds(1);

/// Whether the current update to `new` is already reflected by `last`: the same update or,
/// with `or_older`, any update not newer than `last`.
pub(super) fn covered(last: Option<&State>, new: Option<&State>, or_older: bool) -> bool {
    let (Some(last), Some(new)) = (last, new) else { return false };
    let newer_by = new.last_updated - last.last_updated;
    if or_older {
        newer_by <= TIMESTAMP_TOLERANCE
    } else {
        last.state == new.state && newer_by.abs() <= TIMESTAMP_TOLERANCE
    }
}

/// How long a session must last for the reconnect backoff to start over: the longest
/// backoff delay, at most a minute.
pub(super) fn stable_session(config: &ClientConfig) -> Duration {
    config.reconnect_max_delay.min(Duration::from_secs(60))
}

/// Housekeeping granularity: fine enough for the configured timeouts, at most 1s.
pub(crate) fn tick_period(config: &ClientConfig) -> Duration {
    [config.request_timeout, config.ping_interval, config.pong_timeout]
        .into_iter()
        .map(|d| d / 4)
        .fold(Duration::from_secs(1), Duration::min)
        .max(Duration::from_millis(10))
}

/// Exponential backoff with ±20% jitter.
pub(super) fn backoff(config: &ClientConfig, attempt: u32) -> Duration {
    let base = config
        .reconnect_min_delay
        .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1).min(16)))
        .min(config.reconnect_max_delay);
    // `RandomState` is randomly seeded per instance: a dependency-free random number,
    // unlike the clock, whose resolution can be as coarse as 100ns or 1µs.
    let random = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), attempt);
    let jitter = 0.8 + 0.4 * (random % 1000) as f64 / 1000.0;
    base.mul_f64(jitter)
}

/// Reads `entity_id` from a `subscribe_entities` initial event (`{"a": {entity: compressed}}`).
pub(super) fn read_compressed(payload: &Value, entity_id: &str) -> serde_json::Result<Option<State>> {
    payload
        .get("a")
        .and_then(|a| a.get(entity_id))
        .map(|compressed| State::from_compressed(entity_id, compressed))
        .transpose()
}

/// Whether the entity differs from the last known state (`Some(None)`: known not to
/// exist). Without a baseline (`None`) nothing is reported.
pub(super) fn changed(last: Option<Option<&State>>, current: Option<&State>) -> bool {
    match last {
        None => false,
        Some(None) => current.is_some(),
        Some(Some(last)) => !covered(Some(last), current, false),
    }
}

