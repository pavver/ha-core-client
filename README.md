# Home Assistant Core Client (ha-core-client)

[![CI](https://github.com/pavver/ha-core-client/actions/workflows/ci.yml/badge.svg)](https://github.com/pavver/ha-core-client/actions/workflows/ci.yml)

A strongly-typed, ergonomic, and resilient asynchronous Rust client for the Home Assistant WebSocket API.

## Key Features

*   **Resilient connection**: reconnects with exponential backoff after network failures or Home Assistant restarts, restores all subscriptions, and detects dead connections with `ping`/`pong`.
*   **Honest failures**: a wrong URL or token is reported by `connect`; requests time out instead of hanging; rejected subscriptions return Home Assistant's error message. All errors are a typed `ha_core_client::Error`.
*   **Strongly typed, but tolerant**: enums for domains, services, states and attributes, each with an `Other(String)` fallback so values added by integrations or newer Home Assistant versions never break parsing.
*   **Server-side filtering**: `subscribe_entity` receives only that entity's changes, not every state change in the house.
*   **Ordered callbacks**: callbacks of one subscription run one after another, in event order; each receives an `HAClient` handle to make further calls.
*   **Triggers**: State, Numeric State, Sun (with negative offsets), Time, Time Pattern, Template, Zone, Event, Home Assistant, MQTT, Webhook, Calendar, Tag, Conversation (with builders), several triggers per subscription, plus raw JSON for any other platform.
*   **Templates**: subscribe to a template rendered by Home Assistant, and detect sensors that stopped reporting (`watch_silence`) without polling.
*   **History**: entity history and the state at a past point in time.

*   **Sans-IO core**: the protocol logic is a synchronous `Session` with no network or runtime, so it can run where Tokio cannot (for example in a WebAssembly component); see [Sans-IO use](#sans-io-use).

## Supported Home Assistant versions

Home Assistant **2024.10 or newer**: triggers are sent with the `trigger` key (older versions only accept `platform`).
API schemas and typed triggers are audited and kept up to date through **Home Assistant 2026.12** (`ha_core_client::HA_API_VERSION`).

## Quick Start

```toml
[dependencies]
ha-core-client = { git = "https://github.com/pavver/ha-core-client", tag = "v0.4.0" }
tokio = { version = "1", features = ["full"] }
anyhow = "1"
```

Pin a release tag ([releases](https://github.com/pavver/ha-core-client/releases)); `master` may contain breaking changes.

```rust
use ha_core_client::{HAClient, Update};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Fails right away on a wrong URL or token; later disconnects are retried.
    let client = HAClient::connect("ws://192.168.1.100:8123/api/websocket", "YOUR_TOKEN").await?;

    client.subscribe_entity("binary_sensor.motion", |client, update| async move {
        if let Update::Event(change) = update {
            if change.new_state.is_some_and(|state| state.state == "on") {
                client.turn_on("light.hallway").await?;
            }
        }
        Ok(())
    }).await?;

    let temperature = client.get_state("sensor.temperature").await?;
    println!("Current temperature: {}", temperature.state);

    tokio::signal::ctrl_c().await?;
    client.stop().await;
    Ok(())
}
```

Keep at least one `HAClient` handle alive: when every handle is dropped, the client shuts down. A callback receives its own handle while it runs; if it needs one outside that, capture a `WeakClient` (`client.downgrade()`, `weak.upgrade()`) so the subscription does not keep the client alive.

Entity attributes are typed by domain (`light`, `cover`, `fan`, `media_player`, `sensor`, `climate`, `weather`, `person`, …); anything else, or attributes that do not match the schema, comes as `Generic`. Use the `as_*` accessors and `get`/`get_as` for any key:

```rust,ignore
let state = client.get_state("light.kitchen").await?;
if let Some(light) = state.attributes.as_light() {
    println!("brightness: {:?}, color mode: {:?}", light.brightness, light.color_mode);
}
let battery: Option<u8> = state.attributes.get_as("battery_level");
```

Callbacks return `ha_core_client::CallbackResult` (`Result<(), Box<dyn Error + Send + Sync>>`): end with `Ok(())`, and `?` works on any error type, including `anyhow::Error`. Returned errors are logged.

## Configuration

`HAClient::connect_with(ClientConfig)` tunes timeouts:

```rust
use std::time::Duration;
use ha_core_client::{ClientConfig, HAClient};

let config = ClientConfig::new("wss://ha.example.com/api/websocket", "TOKEN")
    .connect_timeout(Duration::from_secs(10))   // default 10s
    .request_timeout(Duration::from_secs(10))   // default 30s
    .ping_interval(Duration::from_secs(30))     // default 30s
    .pong_timeout(Duration::from_secs(10))      // default 10s
    .reconnect_delay(Duration::from_secs(1), Duration::from_secs(60)) // backoff bounds
    .subscription_queue_size(1024)              // events waiting per subscription
    .slow_callback_warning(Duration::from_secs(5)) // log callbacks that run this long
    .max_message_size(64 << 20)                 // largest accepted message, default 64 MiB
    .wait_for_connection(Duration::from_secs(5)); // requests wait this long for a down connection, default 0 (fail fast)
let client = HAClient::connect_with(config).await?;
```

TLS for `wss://` uses `native-tls` by default; enable the `rustls-tls` feature (with `default-features = false`) to use rustls instead. For a private CA or self-signed certificate, build a connector with your own `native-tls`/`rustls` dependency and pass it with `ClientConfig::tls_connector(TlsConnector::NativeTls(..))`.

`HAClient::connect_lazy(config)` does not wait for the first connection: it returns at once and connects in the background (state `Connecting`, then `Reconnecting` with backoff). Await `client.connected()` if you need the connection, e.g. to start a service before Home Assistant is up.

## Connection State

```rust
use ha_core_client::ConnectionState;

let mut states = client.watch_connection_state();
while states.changed().await.is_ok() {
    match &*states.borrow() {
        ConnectionState::Connecting => println!("connecting (first connection)"),
        ConnectionState::Connected => println!("connected"),
        ConnectionState::Reconnecting { attempt } => println!("reconnecting (attempt {attempt})"),
        ConnectionState::AuthFailed(reason) => println!("token rejected: {reason}"),
        _ => break,
    }
}
```

Every subscription callback is also told about the connection, in order with its data:

```rust
use ha_core_client::{SubscriptionStatus, Update};

client.subscribe_entity("sensor.power", |client, update| async move {
    match update {
        Update::Event(change) => { /* change.new_state: the new state */ }
        Update::Status { status: SubscriptionStatus::Interrupted, .. } => { /* data may be stale now */ }
        Update::Status { status: SubscriptionStatus::Restored, .. } => { /* live again */ }
        Update::Status { subscription, status: SubscriptionStatus::Rejected { message, .. } } => {
            eprintln!("subscription {} dropped by Home Assistant: {message}", subscription.id());
        }
        _ => {}
    }
    Ok(())
}).await?;
```

Each subscription kind delivers its own type (`StateChange`, `TriggerFired`, `BusEvent`, `TemplateUpdate<T>`, …) wrapped in `Update<T>`. Instead of a callback you can consume a subscription as a `Stream`, with the same updates in the same order:

```rust
use futures_util::StreamExt;
use ha_core_client::{Source, Update};

let mut stream = client.stream(Source::entity("sensor.power")).await?;
while let Some(update) = stream.next().await {
    if let Update::Event(change) = update { /* ... */ }
}
```

Dropping the stream unsubscribes; it ends after the subscription's last status (`Closed`, `Unsubscribed`, `Rejected`). It holds an `HAClient`, so it keeps the client running, like a `SubscriptionGuard`.

Callbacks of one subscription run one after another. If a callback falls behind, `subscribe_entity` merges the waiting state changes into one (from the last delivered state to the newest), and other subscriptions drop their oldest events beyond `subscription_queue_size` (`Source::entity(..).without_merging()` makes an entity subscription do the same, keeping every change); the callback is told with `SubscriptionStatus::Lagged { dropped }`. To process events concurrently, `tokio::spawn` inside the callback.

After a reconnect, `subscribe_entity` re-reads the entity: if it changed while disconnected, one `StateChange` (last known → current state) arrives right before `Restored`, and live changes follow only after it. A handler can also `client.unsubscribe(subscription)` on `Interrupted`, which works while offline.

`unsubscribe` ends with `SubscriptionStatus::Unsubscribed`; `stop()` waits (up to 5s) for callbacks to handle what is queued, ending with `Closed`.

While reconnecting, requests fail fast with `Error::NotConnected` (unless `wait_for_connection` is set; then they wait for the connection up to that long and fail with it if it is not back, never having been sent), but new subscriptions are accepted: they start as `Interrupted` and are sent once the connection is back. After a reconnect, triggers are re-created in Home Assistant, so a pending `for` countdown starts over. If Home Assistant rejects the token during a reconnect, the client stops with `ConnectionState::AuthFailed` instead of retrying (repeated failed logins can get the client's IP banned).

## API Overview

### Core `HAClient` Methods

*   `connect(url, token)` / `connect_with(config)`: connects and authenticates.
*   `stop()`, `closed()`, `connection_state()`, `watch_connection_state()`.
*   `get_state(entity_id)`, `get_states()`.
*   `get_history(entity_id, start, end, significant_changes_only)`.
*   `get_state_at_time(entity_id, timestamp, lookback)`.
*   `call_service(domain, service, target, data)`: domains and services can be enums or strings; `target` is `()`, an entity id, a list of ids or a `Target` (areas, devices, floors, labels); `data` is `()` or anything serializing to a JSON object.
    ```rust
    client.call_service("light", "turn_on", "light.kitchen", json!({"brightness": 120})).await?;
    client.call_service(Domain::HomeAssistant, Service::Reload, (), ()).await?;
    client.call_service("light", "turn_off", Target::area("kitchen").and_entity("light.porch"), ()).await?;
    ```
*   `call_service_with_response::<R>(...)`: for services that return data, such as `weather.get_forecasts`; the `response` is decoded into `R` (`serde_json::Value` works).
*   `command::<R>(json!({"type": "get_config"}))`: any WebSocket command this crate has no method for; the `result` is decoded into `R` (`Value` works). `subscribe_raw(json!({"type": "subscribe_events", "event_type": "x"}), callback)` (or `Source::raw`) is the same for subscriptions and delivers raw event payloads.
*   Errors from Home Assistant carry a typed `HaErrorCode` (`Error::Ha { code, message, translation }`, `SubscriptionStatus::Rejected`), with `Other(String)` for unknown codes. `translation` (`HaErrorTranslation`) is set when Home Assistant sends a `translation_key`. State, event and trigger `context` is a typed `Context` (`id`, `parent_id`, `user_id`).

### Subscriptions

*   `subscribe_entity(entity_id, callback)`: state/attribute changes of one entity, as `StateChange`.
*   `subscribe_entity_with(entity_id, EntityChanges::State, callback)`: only changes of the state itself, skipping attribute-only updates. (A sensor re-reporting an unchanged value is never delivered: Home Assistant does not send such reports over the WebSocket API.)
*   `watch_silence("sensor.outdoor", Duration::from_secs(1800), callback)`: `Silence { entity_id, silent }` when a sensor has not reported (even an unchanged value) for longer than the given time, and when it reports again. Checked in Home Assistant, with no polling.
*   `subscribe_template("{{ states('sensor.x') | float * 2 }}", callback)`: `TemplateUpdate::Rendered(Value)` with the current result and on every change, `RenderError` if a render fails. `subscribe_template_as::<f64>(template, callback)` decodes the result into `T` (`DecodeError` if it does not fit).
*   `subscribe_events(event_type, callback)`: raw `BusEvent`s (with `data_as::<T>()`). `subscribe_state_changes(callback)`: every state change in the system as `StateChange`. `subscribe_service_calls(callback)`: `ServiceCall`.
*   `subscribe(Source, callback)` / `stream(Source)`: the general forms the methods above are shortcuts for (`Source::entity`, `Source::trigger`, `Source::template_as::<T>`, …).
*   `subscribe_trigger(trigger, callback)`: a trigger built with `StateTrigger`, `NumericStateTrigger`, `SunTrigger`, `TimeTrigger`, `TimePatternTrigger`, `TemplateTrigger`, `ZoneTrigger`, `EventTrigger`, `HomeAssistantTrigger`, `MqttTrigger`, `WebhookTrigger`, `CalendarTrigger`, `TagTrigger`, `ConversationTrigger` or `ButtonPressedTrigger` (`triggers` module; construct with `new` and builders), as `TriggerFired`:
    ```rust
    client.subscribe_trigger(StateTrigger::new("binary_sensor.door").to(HaState::On).for_duration(Duration::from_secs(60)), callback).await?;
    client.subscribe_trigger(TimePatternTrigger::new().minutes("/5"), callback).await?;
    ```
*   `subscribe_triggers([a, b], callback)`: several triggers in one subscription; name each with `.id("..")` and tell them apart with `TriggerFired::id()`. `Source::triggers(..).variables(json!({..}))?` also sets trigger variables.
*   `subscribe_trigger_raw(json!({"trigger": "mqtt", "topic": "x"}), callback)`: any other platform (see [TRIGGERS_OVERVIEW.md](TRIGGERS_OVERVIEW.md)).
*   `unsubscribe(subscription)`, or `subscription.guard(&client)` to unsubscribe on drop.

### Domain Helpers

Helpers take `impl Into<Target>`: an entity id (`"light.x"`), a list of ids, or `Target::area("kitchen")`, …

*   **General**: `turn_on`, `turn_off`, `toggle` (any domain; entity ids of one domain call that domain's service, anything else `homeassistant.<service>`).
*   **Climate**: `set_hvac_mode`, `set_temperature`, `set_temperature_range`, `set_fan_mode`, `set_preset_mode`, `set_swing_mode`.
*   **Alarm**: `alarm_disarm`, `alarm_arm_home`, `alarm_arm_away`, `alarm_arm_night`, `alarm_arm_vacation`.
*   **Cover**: `open_cover`, `close_cover`, `stop_cover`, `set_cover_position`, `set_cover_tilt_position`.
*   **Lock**: `lock`, `unlock`.
*   **Input**: `set_number`, `set_text`, `select_option` (`input_*` or `number`/`text`/`select` entities).

## Sans-IO use

The default `runtime` feature provides `HAClient` (Tokio and a WebSocket). Without it
(`default-features = false`) only the sans-IO core remains: `Session`, plus the state, event and
trigger types. It does no I/O and never reads the clock; the host opens the WebSocket, passes in
what happens and the current time, and writes out what the session queues:

```rust
use std::time::Instant;
use ha_core_client::{Action, ClientConfig, Session, Source};

let mut session = Session::new(ClientConfig::for_session("TOKEN"));
let mut pending = session.subscribe(Instant::now(), Source::entity("light.kitchen"));
let mut events = None;

// Once per tick (say every 100 ms), plus whenever a frame arrives:
let now = Instant::now();
while let Some(action) = session.poll_action(now) {
    match action {
        Action::Connect => { /* open the WebSocket, then session.on_connected(now) */ }
        Action::Close => { /* drop the socket */ }
        _ => {}
    }
}
// on a text frame:          session.on_frame(now, &text);
// on a socket error/close:  session.on_disconnected(now, "reason");
session.tick(now);
while let Some(frame) = session.poll_transmit() { /* write it to the socket */ }

events = events.or_else(|| pending.poll().and_then(Result::ok));
for update in events.iter_mut().flat_map(|e| e.drain()) { /* Update::Event / Update::Status */ }
```

Requests (`get_states`, `call_service`, `command`, ...) return a `Reply` to poll on a later tick.
It builds for `wasm32-wasip2` with `cargo build --no-default-features --target wasm32-wasip2`.
See `ARCHITECTURE.md` for details.

## Development

```bash
cargo test                       # unit tests + end-to-end tests against a mock Home Assistant
cargo build --no-default-features --target wasm32-wasip2   # sans-IO core only
cargo run --example demo         # read-only tour against a real instance
```

The demo reads `HA_URL`, `HA_TOKEN` and optionally `DEMO_ENTITY` from `config.json` (copy `config.example.json`; `config.json` is git-ignored).

See [CHANGELOG.md](CHANGELOG.md) for the migration guides from 0.1 and 0.2.

## License

[Mozilla Public License 2.0](LICENSE) (`MPL-2.0`). You can use the crate in projects under any license, including closed-source ones. Modified files of the crate itself must stay under MPL-2.0 and be made available in source form when you distribute them.

Versions up to and including 0.3.0 were released under GPL-3.0-only.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Pull requests are accepted only under its contribution terms, which allow the maintainer to relicense contributions.
