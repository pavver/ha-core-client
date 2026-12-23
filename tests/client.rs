#![cfg(feature = "runtime")]
//! End-to-end tests against a scripted mock of the Home Assistant WebSocket API.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use ha_core_client::events::{BusEvent, Silence, State, StateChange, TemplateErrorLevel, TemplateUpdate, TriggerFired};
use ha_core_client::state::{Domain, Service};
use ha_core_client::triggers::{TemplateTrigger, TimePatternTrigger};
use ha_core_client::{
    CallbackResult, ClientConfig, ConnectionState, EntityChanges, Error, EventStream, HAClient, HaErrorCode, Source, SubscriptionStatus, Target,
    Update,
};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const TOKEN: &str = "test-token";
const WAIT: Duration = Duration::from_secs(5);

struct MockHa {
    listener: TcpListener,
    url: String,
}

impl MockHa {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/api/websocket", listener.local_addr().unwrap());
        Self { listener, url }
    }

    fn config(&self) -> ClientConfig {
        ClientConfig::new(&self.url, TOKEN).reconnect_delay(Duration::from_millis(10), Duration::from_millis(50))
    }

    /// Accepts a connection and reads the client's `auth` message.
    async fn accept_unauthed(&self) -> Conn {
        let (tcp, _) = tokio::time::timeout(WAIT, self.listener.accept()).await.expect("no connection").unwrap();
        let mut conn = Conn { ws: tokio_tungstenite::accept_async(tcp).await.unwrap(), last_id: 0 };
        conn.send(json!({"type": "auth_required", "ha_version": "2026.9.4"})).await;
        let auth = conn.recv().await;
        assert_eq!(auth, json!({"type": "auth", "access_token": TOKEN}));
        conn
    }

    async fn accept(&self) -> Conn {
        let mut conn = self.accept_unauthed().await;
        conn.send(json!({"type": "auth_ok", "ha_version": "2026.9.4"})).await;
        conn
    }

    async fn connect(&self, config: ClientConfig) -> (HAClient, Conn) {
        let (client, conn) = tokio::join!(HAClient::connect_with(config), self.accept());
        (client.unwrap(), conn)
    }
}

struct Conn {
    ws: WebSocketStream<TcpStream>,
    last_id: u64,
}

impl Conn {
    /// Next JSON message from the client. Asserts that ids strictly increase,
    /// as Home Assistant requires.
    async fn recv(&mut self) -> Value {
        loop {
            let msg = tokio::time::timeout(WAIT, self.ws.next()).await.expect("client sent nothing");
            match msg.expect("connection closed").unwrap() {
                Message::Text(text) => {
                    let v: Value = serde_json::from_str(&text).unwrap();
                    if let Some(id) = v["id"].as_u64() {
                        assert!(id > self.last_id, "id {id} not greater than {}", self.last_id);
                        self.last_id = id;
                    }
                    return v;
                }
                Message::Close(_) => panic!("client closed the connection"),
                _ => continue,
            }
        }
    }

    async fn recv_type(&mut self, msg_type: &str) -> Value {
        let v = self.recv().await;
        assert_eq!(v["type"], msg_type, "unexpected message {v}");
        v
    }

    async fn send(&mut self, v: Value) {
        self.ws.send(Message::Text(v.to_string().into())).await.unwrap();
    }

    async fn ok(&mut self, id: &Value, result: Value) {
        self.send(json!({"id": id, "type": "result", "success": true, "result": result})).await;
    }

    async fn event(&mut self, id: &Value, event: Value) {
        self.send(json!({"id": id, "type": "event", "event": event})).await;
    }

    /// Waits for the client to close the connection.
    async fn expect_close(&mut self) {
        loop {
            match tokio::time::timeout(WAIT, self.ws.next()).await.expect("client did not close") {
                None | Some(Ok(Message::Close(_))) | Some(Err(_)) => return,
                Some(Ok(_)) => continue,
            }
        }
    }
}

fn state(entity_id: &str, state: &str) -> Value {
    json!({
        "entity_id": entity_id, "state": state, "attributes": {"friendly_name": "Test"},
        "last_changed": "2026-10-28T14:45:09.185007+00:00",
        "last_reported": "2026-10-28T14:45:09.185007+00:00",
        "last_updated": "2026-10-28T14:45:09.185007+00:00",
        "context": {"id": "01X", "parent_id": null, "user_id": null}
    })
}

fn entity_trigger_event(entity_id: &str, from: &str, to: &str) -> Value {
    json!({
        "variables": {"trigger": {
            "id": "0", "idx": "0", "alias": null, "platform": "state", "entity_id": entity_id,
            "from_state": state(entity_id, from), "to_state": state(entity_id, to),
            "for": null, "attribute": null, "description": format!("state of {entity_id}")
        }},
        "context": {"id": "01X", "parent_id": null, "user_id": null}
    })
}

/// Describes an update as a short string: `"old->new"` for state changes, the status otherwise.
trait Describe {
    fn describe(&self) -> String;
}

impl<T: Describe> Describe for Update<T> {
    fn describe(&self) -> String {
        match self {
            Update::Event(event) => event.describe(),
            Update::Status { status, .. } => format!("{status:?}"),
            _ => "unknown update".to_string(),
        }
    }
}

impl Describe for StateChange {
    fn describe(&self) -> String {
        let s = |st: &Option<State>| st.as_ref().map_or("-".to_string(), |s| s.state.clone());
        format!("{}->{}", s(&self.old_state), s(&self.new_state))
    }
}

impl Describe for TriggerFired {
    fn describe(&self) -> String {
        format!("trigger {}", self.trigger["n"])
    }
}

impl Describe for TemplateUpdate {
    fn describe(&self) -> String {
        match self {
            TemplateUpdate::Rendered(result) => format!("TemplateRendered {{ result: {result:?} }}"),
            TemplateUpdate::RenderError { message, level } => {
                format!("TemplateError {{ message: {message:?}, level: {:?} }}", level.as_str())
            }
            _ => "unknown template update".to_string(),
        }
    }
}

impl Describe for Silence {
    fn describe(&self) -> String {
        format!("{self:?}")
    }
}

/// A callback forwarding `describe` of each update to a channel.
fn collector<T: Describe + Send + 'static>() -> (
    impl Fn(HAClient, Update<T>) -> std::future::Ready<CallbackResult> + Send + Sync + 'static,
    mpsc::UnboundedReceiver<String>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    (move |_, update: Update<T>| std::future::ready(tx.send(update.describe()).map_err(Into::into)), rx)
}

/// Answers a one-shot `subscribe_entities` read (`msg`) of `entity_id`.
async fn answer_read(conn: &mut Conn, msg: &Value, entity_id: &str, state: &str, last_updated: f64) {
    assert_eq!(msg["entity_ids"], json!([entity_id]));
    conn.ok(&msg["id"], Value::Null).await;
    conn.event(&msg["id"], json!({"a": {entity_id: {"s": state, "a": {}, "c": "01X", "lc": last_updated, "lu": last_updated}}}))
        .await;
}

/// Receives the client's one-shot read of `entity_id`, answers it, and expects the cleanup.
async fn answer_state_read(conn: &mut Conn, entity_id: &str, state: &str, last_updated: f64) {
    let msg = conn.recv_type("subscribe_entities").await;
    answer_read(conn, &msg, entity_id, state, last_updated).await;
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
}

/// Receives the client's single read of all restored entity subscriptions, expects it to
/// list exactly the `reads` entities (sorted), answers it and expects the cleanup.
async fn answer_batch_read(conn: &mut Conn, reads: &[(&str, &str, f64)]) {
    let msg = conn.recv_type("subscribe_entities").await;
    let ids: Vec<&str> = reads.iter().map(|(id, ..)| *id).collect();
    assert_eq!(msg["entity_ids"], json!(ids));
    conn.ok(&msg["id"], Value::Null).await;
    let states: serde_json::Map<String, Value> = reads
        .iter()
        .map(|(id, state, lu)| (id.to_string(), json!({"s": state, "a": {}, "c": "01X", "lc": lu, "lu": lu})))
        .collect();
    conn.event(&msg["id"], json!({"a": states})).await;
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
}

/// Closes the server side of `conn` and returns the client's next, fully connected session.
async fn reconnect(ha: &MockHa, client: &HAClient, mut conn: Conn) -> Conn {
    conn.ws.close(None).await.unwrap();
    wait_state(client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;
    let conn = ha.accept().await;
    wait_state(client, |s| *s == ConnectionState::Connected).await;
    conn
}

/// Subscribes to `entity_id`, acknowledges on the mock side and answers the baseline
/// state read with `state` (`"1"`, last updated at t=100).
async fn subscribe_collecting(client: &HAClient, conn: &mut Conn, entity_id: &str) -> (mpsc::UnboundedReceiver<String>, Value) {
    let (callback, rx) = collector();
    let sub = {
        let client = client.clone();
        let entity_id = entity_id.to_string();
        tokio::spawn(async move { client.subscribe_entity(&entity_id, callback).await })
    };
    let msg = conn.recv_type("subscribe_trigger").await;
    assert_eq!(msg["trigger"], json!({"trigger": "state", "entity_id": entity_id}));
    conn.ok(&msg["id"], Value::Null).await;
    // `subscribe_entity` completes only once the entity is known to exist.
    answer_state_read(conn, entity_id, "1", 100.0).await;
    sub.await.unwrap().unwrap();
    (rx, msg["id"].clone())
}

/// Subscribes to a trigger and acknowledges it on the mock side.
async fn subscribe_trigger_collecting(client: &HAClient, conn: &mut Conn) -> mpsc::UnboundedReceiver<String> {
    let (callback, rx) = collector();
    let sub = {
        let client = client.clone();
        tokio::spawn(async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await })
    };
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();
    rx
}

/// Sends `get_states` and answers it, asserting it is the next message the client sends.
async fn round_trip(client: &HAClient, conn: &mut Conn) {
    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    let msg = conn.recv_type("get_states").await;
    conn.ok(&msg["id"], json!([])).await;
    req.await.unwrap().unwrap();
}

async fn wait_state(client: &HAClient, pred: impl Fn(&ConnectionState) -> bool) {
    let mut rx = client.watch_connection_state();
    tokio::time::timeout(WAIT, rx.wait_for(|s| pred(s))).await.expect("state not reached").unwrap();
}

async fn recv_within<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(WAIT, rx.recv()).await.expect("nothing received").unwrap()
}

#[tokio::test]
async fn invalid_token_is_reported_by_connect() {
    let ha = MockHa::start().await;
    let server = async {
        let mut conn = ha.accept_unauthed().await;
        conn.send(json!({"type": "auth_invalid", "message": "Invalid access token or password"})).await;
    };
    let (result, _) = tokio::join!(HAClient::connect_with(ha.config()), server);
    assert!(matches!(result, Err(Error::Auth(m)) if m.contains("Invalid access token")));
}

#[tokio::test]
async fn trigger_events_are_delivered_in_order() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    // The callback sleeps longer for earlier events; order must still be preserved.
    // (Trigger events are never merged, unlike entity state changes.)
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .subscribe_trigger(TimePatternTrigger::new().seconds("/5"), move |_, event| {
                    let tx = tx.clone();
                    async move {
                        let Update::Event(t) = event else {
                            return Err(format!("unexpected event {event:?}").into());
                        };
                        let n = t.trigger["n"].as_u64().unwrap();
                        tokio::time::sleep(Duration::from_millis(30 / n)).await;
                        tx.send(n).unwrap();
                        Ok(())
                    }
                })
                .await
        })
    };
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    for n in 1..=3 {
        conn.event(&msg["id"], time_pattern_event(n)).await;
    }
    for n in 1..=3 {
        assert_eq!(recv_within(&mut rx).await, n);
    }
}

#[tokio::test]
async fn rejected_subscription_returns_ha_error() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let sub = {
        let client = client.clone();
        tokio::spawn(async move {
            client.subscribe_trigger(TemplateTrigger::new("{{ invalid"), |_, _| async { Ok(()) }).await
        })
    };
    let msg = conn.recv_type("subscribe_trigger").await;
    assert_eq!(msg["trigger"]["trigger"], "template");
    conn.send(json!({"id": msg["id"], "type": "result", "success": false,
        "error": {"code": "invalid_format", "message": "invalid template"}}))
        .await;
    let err = sub.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Ha { ref code, .. } if *code == HaErrorCode::InvalidFormat), "{err:?}");
}

#[tokio::test]
async fn raw_trigger_must_be_an_object() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let result = client.subscribe_trigger_raw(json!(["mqtt"]), |_, _| async { Ok(()) }).await;
    assert!(matches!(result, Err(Error::InvalidInput(_))), "{result:?}");
    // Nothing was sent.
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn reconnect_after_server_close_restores_subscriptions() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (mut rx_a, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    let (mut rx_b, _) = subscribe_collecting(&client, &mut conn, "sensor.b").await;

    // Home Assistant restarting: a clean close frame.
    conn.ws.close(None).await.unwrap();
    drop(conn);
    assert_eq!(recv_within(&mut rx_a).await, "Interrupted");
    assert_eq!(recv_within(&mut rx_b).await, "Interrupted");
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;

    let mut conn = ha.accept().await;
    // Fresh, increasing ids on the new connection, in creation order.
    let first = conn.recv_type("subscribe_trigger").await;
    let second = conn.recv_type("subscribe_trigger").await;
    assert_eq!(first["id"], 1);
    assert_eq!(first["trigger"]["entity_id"], "sensor.a");
    assert_eq!(second["trigger"]["entity_id"], "sensor.b");
    conn.ok(&first["id"], Value::Null).await;
    conn.ok(&second["id"], Value::Null).await;
    wait_state(&client, |s| *s == ConnectionState::Connected).await;

    // The states are re-read at once: `a` did not change, `b` changed while disconnected.
    answer_batch_read(&mut conn, &[("sensor.a", "1", 100.0), ("sensor.b", "2", 200.0)]).await;
    assert_eq!(recv_within(&mut rx_a).await, "Restored");
    assert_eq!(recv_within(&mut rx_b).await, "1->2");
    assert_eq!(recv_within(&mut rx_b).await, "Restored");

    conn.event(&second["id"], entity_trigger_event("sensor.b", "2", "3")).await;
    conn.event(&first["id"], entity_trigger_event("sensor.a", "1", "4")).await;
    assert_eq!(recv_within(&mut rx_b).await, "2->3");
    assert_eq!(recv_within(&mut rx_a).await, "1->4");

    // Requests work again on the new connection.
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn restored_entity_subscriptions_share_one_state_read() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (mut rx_a1, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    let (mut rx_b, _) = subscribe_collecting(&client, &mut conn, "sensor.b").await;
    let mut rx_t = subscribe_trigger_collecting(&client, &mut conn).await;
    let (mut rx_a2, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    conn.ws.close(None).await.unwrap();
    for rx in [&mut rx_a1, &mut rx_b, &mut rx_a2] {
        assert_eq!(recv_within(rx).await, "Interrupted");
    }
    assert_eq!(recv_within(&mut rx_t).await, "Interrupted");

    let mut conn = ha.accept().await;
    let mut ids = Vec::new();
    for _ in 0..4 {
        let sub = conn.recv_type("subscribe_trigger").await;
        ids.push(sub["id"].clone());
    }
    // The trigger is restored on its own ack; the read waits for the last entity ack.
    conn.ok(&ids[2], Value::Null).await;
    assert_eq!(recv_within(&mut rx_t).await, "Restored");
    for id in [&ids[0], &ids[1], &ids[3]] {
        conn.ok(id, Value::Null).await;
    }
    // One read lists each entity once; `a` changed meanwhile, `b` did not.
    answer_batch_read(&mut conn, &[("sensor.a", "5", 300.0), ("sensor.b", "1", 100.0)]).await;
    for rx in [&mut rx_a1, &mut rx_a2] {
        assert_eq!(recv_within(rx).await, "1->5");
        assert_eq!(recv_within(rx).await, "Restored");
    }
    assert_eq!(recv_within(&mut rx_b).await, "Restored");
    // Nothing else was sent.
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn rejected_entity_resubscription_does_not_block_the_state_read() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (mut rx_a, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    let (mut rx_b, _) = subscribe_collecting(&client, &mut conn, "sensor.b").await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx_a).await, "Interrupted");
    assert_eq!(recv_within(&mut rx_b).await, "Interrupted");

    let mut conn = ha.accept().await;
    let first = conn.recv_type("subscribe_trigger").await;
    let second = conn.recv_type("subscribe_trigger").await;
    conn.ok(&first["id"], Value::Null).await;
    conn.send(json!({"id": second["id"], "type": "result", "success": false,
        "error": {"code": "not_found", "message": "gone"}}))
        .await;
    answer_batch_read(&mut conn, &[("sensor.a", "1", 100.0)]).await;
    assert_eq!(recv_within(&mut rx_a).await, "Restored");
    assert_eq!(recv_within(&mut rx_b).await, r#"Rejected { code: NotFound, message: "gone" }"#);
}

#[tokio::test]
async fn state_read_timeout_after_reconnect_still_restores() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::from_millis(300));
    let (client, mut conn) = ha.connect(config).await;
    let (mut rx_a, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    let (mut rx_b, _) = subscribe_collecting(&client, &mut conn, "sensor.b").await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx_a).await, "Interrupted");
    assert_eq!(recv_within(&mut rx_b).await, "Interrupted");

    let mut conn = ha.accept().await;
    let first = conn.recv_type("subscribe_trigger").await;
    let second = conn.recv_type("subscribe_trigger").await;
    conn.ok(&first["id"], Value::Null).await;
    conn.ok(&second["id"], Value::Null).await;
    // The read is never answered.
    let read = conn.recv_type("subscribe_entities").await;
    assert_eq!(read["entity_ids"], json!(["sensor.a", "sensor.b"]));
    assert_eq!(recv_within(&mut rx_a).await, "Restored");
    assert_eq!(recv_within(&mut rx_b).await, "Restored");
    assert_eq!(client.connection_state(), ConnectionState::Connected);
    conn.event(&first["id"], entity_trigger_event("sensor.a", "1", "2")).await;
    assert_eq!(recv_within(&mut rx_a).await, "1->2");
}

#[tokio::test]
async fn removed_entity_is_reported_after_reconnect() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (mut rx, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    let sub = conn.recv_type("subscribe_trigger").await;
    conn.ok(&sub["id"], Value::Null).await;
    let read = conn.recv_type("subscribe_entities").await;
    conn.ok(&read["id"], Value::Null).await;
    conn.event(&read["id"], json!({"a": {}})).await;
    assert_eq!(recv_within(&mut rx).await, "1->-");
    assert_eq!(recv_within(&mut rx).await, "Restored");
}

#[tokio::test]
async fn entity_added_back_while_disconnected_is_reported() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (mut rx, sub_id) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    let mut removed = entity_trigger_event("sensor.a", "1", "1");
    removed["variables"]["trigger"]["to_state"] = Value::Null;
    conn.event(&sub_id, removed).await;
    assert_eq!(recv_within(&mut rx).await, "1->-");
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    let sub = conn.recv_type("subscribe_trigger").await;
    conn.ok(&sub["id"], Value::Null).await;
    answer_state_read(&mut conn, "sensor.a", "2", 200.0).await;
    assert_eq!(recv_within(&mut rx).await, "-->2");
    assert_eq!(recv_within(&mut rx).await, "Restored");
}

#[tokio::test]
async fn unconfirmed_resubscription_is_retried_without_reconnecting() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::from_millis(300));
    let (client, mut conn) = ha.connect(config).await;
    let mut rx_a = subscribe_trigger_collecting(&client, &mut conn).await;
    let mut rx_b = subscribe_trigger_collecting(&client, &mut conn).await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx_a).await, "Interrupted");
    assert_eq!(recv_within(&mut rx_b).await, "Interrupted");

    let mut conn = ha.accept().await;
    let first = conn.recv_type("subscribe_trigger").await;
    let second = conn.recv_type("subscribe_trigger").await;
    conn.ok(&second["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx_b).await, "Restored");

    // `first` is never confirmed: it is sent again on the same connection.
    let retry = conn.recv_type("subscribe_trigger").await;
    assert_eq!(retry["trigger"], first["trigger"]);
    conn.ok(&retry["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx_a).await, "Restored");
    assert_eq!(client.connection_state(), ConnectionState::Connected);

    // A late answer to the first request creates a duplicate in Home Assistant,
    // which is cancelled at once, without waiting for an event.
    conn.ok(&first["id"], Value::Null).await;
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], first["id"]);
    conn.event(&retry["id"], time_pattern_event(2)).await;
    conn.event(&second["id"], time_pattern_event(3)).await;
    assert_eq!(recv_within(&mut rx_a).await, "trigger 2");
    assert_eq!(recv_within(&mut rx_b).await, "trigger 3");
}

#[tokio::test]
async fn unconfirmed_entity_resubscription_does_not_block_the_others() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::from_millis(300));
    let (client, mut conn) = ha.connect(config).await;
    let (mut rx_a, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    let (mut rx_b, _) = subscribe_collecting(&client, &mut conn, "sensor.b").await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx_a).await, "Interrupted");
    assert_eq!(recv_within(&mut rx_b).await, "Interrupted");

    let mut conn = ha.accept().await;
    let first = conn.recv_type("subscribe_trigger").await;
    let second = conn.recv_type("subscribe_trigger").await;
    conn.ok(&second["id"], Value::Null).await;
    conn.event(&second["id"], entity_trigger_event("sensor.b", "2", "3")).await;
    // `first` is not confirmed in time: the read of `sensor.b` goes ahead without it,
    // followed by the retry of `first`.
    let read = conn.recv_type("subscribe_entities").await;
    let retry = conn.recv_type("subscribe_trigger").await;
    assert_eq!(retry["trigger"], first["trigger"]);
    answer_read(&mut conn, &read, "sensor.b", "2", 200.0).await;
    assert_eq!(conn.recv_type("unsubscribe_events").await["subscription"], read["id"]);
    assert_eq!(recv_within(&mut rx_b).await, "1->2");
    assert_eq!(recv_within(&mut rx_b).await, "Restored");
    assert_eq!(recv_within(&mut rx_b).await, "2->3");

    conn.ok(&retry["id"], Value::Null).await;
    answer_batch_read(&mut conn, &[("sensor.a", "1", 100.0)]).await;
    assert_eq!(recv_within(&mut rx_a).await, "Restored");
    assert_eq!(client.connection_state(), ConnectionState::Connected);
}

#[tokio::test]
async fn trigger_subscriptions_get_interrupted_and_restored() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let mut rx = subscribe_trigger_collecting(&client, &mut conn).await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    let sub = conn.recv_type("subscribe_trigger").await;
    conn.ok(&sub["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx).await, "Restored");
}

#[tokio::test]
async fn rejected_resubscription_is_reported_and_dropped() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let mut rx = subscribe_trigger_collecting(&client, &mut conn).await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    let sub = conn.recv_type("subscribe_trigger").await;
    conn.send(json!({"id": sub["id"], "type": "result", "success": false,
        "error": {"code": "invalid_format", "message": "integration not loaded"}}))
        .await;
    assert_eq!(
        recv_within(&mut rx).await,
        r#"Rejected { code: InvalidFormat, message: "integration not loaded" }"#
    );

    // Gone for good: not re-sent after the next reconnect either.
    wait_state(&client, |s| *s == ConnectionState::Connected).await;
    let mut conn = reconnect(&ha, &client, conn).await;
    round_trip(&client, &mut conn).await;
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn handler_can_unsubscribe_while_interrupted() {
    let ha = MockHa::start().await;
    let config = ha.config().reconnect_delay(Duration::from_millis(300), Duration::from_millis(300));
    let (client, mut conn) = ha.connect(config).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .subscribe_trigger(TimePatternTrigger::new().seconds("/5"), move |client, event| {
                    let tx = tx.clone();
                    async move {
                        if let Update::Status { subscription, status: SubscriptionStatus::Interrupted } = event {
                            tx.send(client.unsubscribe(subscription).await.is_ok()).unwrap();
                        }
                        Ok(())
                    }
                })
                .await
        })
    };
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    conn.ws.close(None).await.unwrap();
    assert!(recv_within(&mut rx).await, "unsubscribe while offline failed");

    // Nothing is restored on the new connection.
    let mut conn = ha.accept().await;
    wait_state(&client, |s| *s == ConnectionState::Connected).await;
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn subscriptions_are_closed_on_stop() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let mut rx = subscribe_trigger_collecting(&client, &mut conn).await;
    client.stop().await;
    assert_eq!(recv_within(&mut rx).await, "Closed");
}

#[tokio::test]
async fn blocked_write_triggers_reconnect() {
    let ha = MockHa::start().await;
    let config = ha.config().pong_timeout(Duration::from_millis(300)).request_timeout(Duration::from_secs(30));
    // The mock never reads from this connection, so the client's socket buffer fills up.
    let (client, _stalled) = ha.connect(config).await;

    let payload = json!({ "blob": "x".repeat(1 << 20) });
    for _ in 0..64 {
        let client = client.clone();
        let payload = payload.clone();
        tokio::spawn(async move { client.call_service("test", "noop", (), payload).await });
    }
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;
    let mut conn = ha.accept().await;
    wait_state(&client, |s| *s == ConnectionState::Connected).await;
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn connection_dropped_right_after_auth_keeps_backing_off() {
    let ha = MockHa::start().await;
    // A session must last 5s (the longest delay) to count as stable.
    let config = ha.config().reconnect_delay(Duration::from_millis(10), Duration::from_secs(5));
    let (client, mut conn) = ha.connect(config).await;
    for attempt in 1..=3 {
        conn.ws.close(None).await.unwrap();
        wait_state(&client, |s| *s == ConnectionState::Reconnecting { attempt }).await;
        conn = ha.accept().await;
        wait_state(&client, |s| *s == ConnectionState::Connected).await;
    }

    // After a session that stayed up (50ms here), the next reconnect starts over.
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    for (stay_up, attempt) in [(false, 1), (false, 2), (true, 1)] {
        if stay_up {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        conn.ws.close(None).await.unwrap();
        wait_state(&client, |s| *s == ConnectionState::Reconnecting { attempt }).await;
        conn = ha.accept().await;
        wait_state(&client, |s| *s == ConnectionState::Connected).await;
    }
}

#[tokio::test]
async fn unlimited_timeouts_are_accepted() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::MAX).ping_interval(Duration::MAX).pong_timeout(Duration::MAX);
    let (client, mut conn) = ha.connect(config).await;
    round_trip(&client, &mut conn).await;
    assert_eq!(client.connection_state(), ConnectionState::Connected);
}

#[tokio::test]
async fn requests_fail_fast_while_disconnected() {
    let ha = MockHa::start().await;
    let config = ha.config().reconnect_delay(Duration::from_secs(30), Duration::from_secs(30));
    let (client, mut conn) = ha.connect(config).await;
    conn.ws.close(None).await.unwrap();
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;

    assert!(matches!(client.get_states().await, Err(Error::NotConnected)));
    assert!(matches!(client.turn_on("light.a").await, Err(Error::NotConnected)));
}

#[tokio::test]
async fn get_states_skips_bad_entities_from_raw_result() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    let msg = conn.recv_type("get_states").await;
    let mut bad = state("sensor.bad", "1");
    bad["last_changed"] = json!(5);
    conn.ok(&msg["id"], json!([state("sensor.ok", "1"), bad])).await;
    let states = req.await.unwrap().unwrap();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].entity_id, "sensor.ok");
}

#[tokio::test]
async fn in_flight_request_fails_when_connection_drops() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    conn.recv_type("get_states").await;
    conn.ws.close(None).await.unwrap();
    assert!(matches!(req.await.unwrap(), Err(Error::ConnectionLost)));
}

#[tokio::test]
async fn unanswered_request_times_out() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::from_millis(300));
    let (client, mut conn) = ha.connect(config).await;
    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    conn.recv_type("get_states").await;
    let result = tokio::time::timeout(WAIT, req).await.unwrap().unwrap();
    assert!(matches!(result, Err(Error::Timeout)), "{result:?}");
}

/// A `render_template` event as Home Assistant sends it (captured from 2026.9).
fn rendered(result: Value) -> Value {
    json!({"result": result, "listeners": {"all": false, "entities": ["sensor.outdoor"], "domains": [], "time": true}})
}

#[tokio::test]
async fn subscribe_entity_times_out_as_a_whole() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::from_secs(1));
    let (client, mut conn) = ha.connect(config).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_entity("sensor.a", |_, _| async { Ok(()) }).await }
    });
    // Each step answers within the request timeout (ack at 0.6s, read at 1.4s),
    // both together do not.
    let trigger = conn.recv_type("subscribe_trigger").await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    conn.ok(&trigger["id"], Value::Null).await;
    let read = conn.recv_type("subscribe_entities").await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    answer_read(&mut conn, &read, "sensor.a", "1", 100.0).await;
    let result = tokio::time::timeout(WAIT, sub).await.unwrap().unwrap();
    assert!(matches!(result, Err(Error::Timeout)), "{result:?}");
    // The trigger Home Assistant created is cancelled, and so is the late read.
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], trigger["id"]);
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], read["id"]);
}

#[tokio::test]
async fn template_render_before_the_ack_is_delivered() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx) = collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_template("{{ 1 + 1 }}", callback).await }
    });
    let msg = conn.recv_type("render_template").await;
    assert_eq!(msg["template"], "{{ 1 + 1 }}");
    assert_eq!(msg["report_errors"], true);
    // Home Assistant may send the first render ahead of the result.
    conn.event(&msg["id"], rendered(json!(2))).await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();
    assert_eq!(recv_within(&mut rx).await, "TemplateRendered { result: Number(2) }");
    // It was not mistaken for an unknown subscription and cancelled.
    round_trip(&client, &mut conn).await;

    conn.event(&msg["id"], json!({"error": "ZeroDivisionError: division by zero", "level": "ERROR"})).await;
    assert_eq!(
        recv_within(&mut rx).await,
        r#"TemplateError { message: "ZeroDivisionError: division by zero", level: "ERROR" }"#
    );

    // After a reconnect the current result follows `Restored`.
    let mut conn = reconnect(&ha, &client, conn).await;
    let msg = conn.recv_type("render_template").await;
    conn.event(&msg["id"], rendered(json!(2))).await;
    conn.ok(&msg["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx).await, "Interrupted");
    assert_eq!(recv_within(&mut rx).await, "Restored");
    assert_eq!(recv_within(&mut rx).await, "TemplateRendered { result: Number(2) }");
}

#[tokio::test]
async fn watch_silence_reports_silent_and_back() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let invalid = client.watch_silence("sensor.x }}{{ 1", Duration::from_secs(60), collector().0).await;
    assert!(matches!(invalid, Err(Error::InvalidInput(_))), "{invalid:?}");

    let (callback, mut rx) = collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.watch_silence("sensor.outdoor", Duration::from_secs(1800), callback).await }
    });
    let msg = conn.recv_type("render_template").await;
    let template = msg["template"].as_str().unwrap();
    assert!(template.contains("states.sensor['outdoor']"), "{template}");
    assert!(template.contains("last_reported).total_seconds() > 1800"), "{template}");
    conn.ok(&msg["id"], Value::Null).await;
    conn.event(&msg["id"], rendered(json!(false))).await;
    sub.await.unwrap().unwrap();
    conn.event(&msg["id"], rendered(json!(true))).await;
    conn.event(&msg["id"], rendered(json!(false))).await;
    for silent in [false, true, false] {
        assert_eq!(recv_within(&mut rx).await, format!(r#"Silence {{ entity_id: "sensor.outdoor", silent: {silent} }}"#));
    }
}

#[tokio::test]
async fn get_state_reads_compressed_state() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_state("switch.pump").await }
    });
    let msg = conn.recv_type("subscribe_entities").await;
    assert_eq!(msg["entity_ids"], json!(["switch.pump"]));
    conn.ok(&msg["id"], Value::Null).await;
    // Changed by a user, so the context is an object rather than a bare id.
    conn.event(&msg["id"], json!({"a": {"switch.pump": {
        "s": "off", "a": {"friendly_name": "Pump"},
        "c": {"id": "01M", "parent_id": null, "user_id": "abc"}, "lc": 1792706118.1
    }}}))
    .await;
    let state = req.await.unwrap().unwrap();
    assert_eq!(state.state, "off");
    assert_eq!(state.context.user_id.as_deref(), Some("abc"));
    // The one-shot subscription is cleaned up.
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);

    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_state("sensor.missing").await }
    });
    let msg = conn.recv_type("subscribe_entities").await;
    conn.ok(&msg["id"], Value::Null).await;
    conn.event(&msg["id"], json!({"a": {}})).await;
    assert!(matches!(req.await.unwrap(), Err(Error::Ha { code, .. }) if code == HaErrorCode::NotFound));
}

#[tokio::test]
async fn service_calls_use_wire_names_and_target() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let calls = tokio::spawn({
        let client = client.clone();
        async move {
            client.turn_on("fan.bedroom").await?;
            client.call_service(Domain::HomeAssistant, Service::Reload, (), ()).await?;
            client.open_cover(Target::area("kitchen")).await?;
            client.turn_on(["light.a", "switch.b"]).await?;
            client.call_service_with_response::<Value>("weather", "get_forecasts", "weather.home", json!({"type": "daily"})).await
        }
    });

    let m = conn.recv_type("call_service").await;
    assert_eq!((m["domain"].as_str(), m["service"].as_str()), (Some("fan"), Some("turn_on")));
    assert_eq!(m["target"], json!({"entity_id": ["fan.bedroom"]}));
    conn.ok(&m["id"], json!({"context": {}, "response": null})).await;

    let m = conn.recv_type("call_service").await;
    assert_eq!(m["domain"], "homeassistant");
    assert!(m.get("target").is_none());
    conn.ok(&m["id"], json!({"context": {}, "response": null})).await;

    // A helper accepts any target kind.
    let m = conn.recv_type("call_service").await;
    assert_eq!((m["domain"].as_str(), m["service"].as_str()), (Some("cover"), Some("open_cover")));
    assert_eq!(m["target"], json!({"area_id": ["kitchen"]}));
    conn.ok(&m["id"], json!({"context": {}, "response": null})).await;

    // Entities of mixed domains go through `homeassistant`.
    let m = conn.recv_type("call_service").await;
    assert_eq!((m["domain"].as_str(), m["service"].as_str()), (Some("homeassistant"), Some("turn_on")));
    assert_eq!(m["target"], json!({"entity_id": ["light.a", "switch.b"]}));
    conn.ok(&m["id"], json!({"context": {}, "response": null})).await;

    let m = conn.recv_type("call_service").await;
    assert_eq!(m["return_response"], true);
    conn.ok(&m["id"], json!({"context": {}, "response": {"weather.home": {"forecast": []}}})).await;

    let response = calls.await.unwrap().unwrap();
    assert_eq!(response, json!({"weather.home": {"forecast": []}}));

    assert!(matches!(client.turn_on("not-an-entity").await, Err(Error::InvalidInput(_))));
}

#[tokio::test]
async fn service_call_targets_and_data_validation() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client.call_service("light", "turn_off", Target::area("kitchen").and_entity("light.a"), ()).await?;
            client.call_service_with_response::<Value>("test", "plain", (), ()).await
        }
    });
    let m = conn.recv_type("call_service").await;
    assert_eq!(m["target"], json!({"entity_id": ["light.a"], "area_id": ["kitchen"]}));
    assert!(m.get("service_data").is_none());
    conn.ok(&m["id"], json!({"context": {}, "response": null})).await;
    let m = conn.recv_type("call_service").await;
    conn.ok(&m["id"], json!({"context": {}})).await;
    assert_eq!(call.await.unwrap().unwrap(), Value::Null);

    // Non-object data is rejected before anything is sent.
    let err = client.call_service("test", "noop", (), json!(5)).await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
    // Nothing was sent: the next message on the wire is the following call.
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.call_service_with_response::<Option<u32>>("test", "next", (), ()).await }
    });
    let m = conn.recv_type("call_service").await;
    assert_eq!(m["service"], "next");
    conn.ok(&m["id"], json!({"context": {}, "response": null})).await;
    assert_eq!(call.await.unwrap().unwrap(), None);
}

#[tokio::test]
async fn missing_pong_triggers_reconnect() {
    let ha = MockHa::start().await;
    let config = ha.config().ping_interval(Duration::from_millis(100)).pong_timeout(Duration::from_millis(200));
    let (client, mut conn) = ha.connect(config).await;

    let ping = conn.recv_type("ping").await;
    assert!(ping["id"].is_u64());
    // Never answer: the client must give up on this connection and reconnect.
    let mut conn2 = ha.accept().await;
    wait_state(&client, |s| *s == ConnectionState::Connected).await;

    // A connection that answers pings stays up.
    let ping = conn2.recv_type("ping").await;
    conn2.send(json!({"id": ping["id"], "type": "pong"})).await;
    let ping = conn2.recv_type("ping").await;
    conn2.send(json!({"id": ping["id"], "type": "pong"})).await;
    assert_eq!(client.connection_state(), ConnectionState::Connected);
    drop(conn);
}

#[tokio::test]
async fn auth_failure_on_reconnect_is_terminal() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    conn.ws.close(None).await.unwrap();

    let mut conn = ha.accept_unauthed().await;
    conn.send(json!({"type": "auth_invalid", "message": "token revoked"})).await;
    let state = tokio::time::timeout(WAIT, client.closed()).await.unwrap();
    assert_eq!(state, ConnectionState::AuthFailed("token revoked".into()));
    assert!(matches!(client.get_states().await, Err(Error::Stopped)));

    // No further attempts.
    assert!(tokio::time::timeout(Duration::from_millis(300), ha.listener.accept()).await.is_err());
}

#[tokio::test]
async fn stop_closes_the_connection() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let other_handle = client.clone();

    tokio::time::timeout(WAIT, client.stop()).await.unwrap();
    conn.expect_close().await;
    assert_eq!(other_handle.connection_state(), ConnectionState::Stopped);
    assert!(matches!(other_handle.get_states().await, Err(Error::Stopped)));
}

#[tokio::test]
async fn dropping_all_handles_stops_the_client() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    drop(client);
    conn.expect_close().await;
}

#[tokio::test]
async fn late_events_of_expired_get_state_are_unsubscribed() {
    let ha = MockHa::start().await;
    let config = ha.config().request_timeout(Duration::from_millis(200));
    let (client, mut conn) = ha.connect(config).await;

    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_state("sensor.slow").await }
    });
    let msg = conn.recv_type("subscribe_entities").await;
    assert!(matches!(req.await.unwrap(), Err(Error::Timeout)));

    // Home Assistant answers late; the client cancels the orphaned subscription once.
    conn.ok(&msg["id"], Value::Null).await;
    conn.event(&msg["id"], json!({"a": {}})).await;
    conn.event(&msg["id"], json!({"c": {}})).await;
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);

    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    // The next message is the new request, not a second unsubscribe.
    let next = conn.recv_type("get_states").await;
    conn.ok(&next["id"], json!([])).await;
    assert!(req.await.unwrap().unwrap().is_empty());
}

type BoxedFuture = std::pin::Pin<Box<dyn std::future::Future<Output = CallbackResult> + Send>>;

/// A callback that records each event as soon as it starts, then waits for a permit,
/// so the test controls when the subscription catches up.
fn gated_collector<T: Describe + Send + 'static>() -> (
    impl Fn(HAClient, Update<T>) -> BoxedFuture + Send + Sync + 'static,
    mpsc::UnboundedReceiver<String>,
    std::sync::Arc<tokio::sync::Semaphore>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let callback = {
        let gate = gate.clone();
        move |_: HAClient, event: Update<T>| {
            let (tx, gate) = (tx.clone(), gate.clone());
            Box::pin(async move {
                tx.send(event.describe())?;
                gate.acquire().await?.forget();
                Ok(())
            }) as BoxedFuture
        }
    };
    (callback, rx, gate)
}

fn time_pattern_event(n: u32) -> Value {
    json!({"variables": {"trigger": {"platform": "time_pattern", "n": n}}, "context": null})
}

#[tokio::test]
async fn slow_entity_callback_gets_merged_state_changes() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx, gate) = gated_collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_entity("sensor.power", callback).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    answer_state_read(&mut conn, "sensor.power", "0", 100.0).await;
    sub.await.unwrap().unwrap();

    // The callback takes the first change and blocks on it...
    conn.event(&msg["id"], entity_trigger_event("sensor.power", "0", "1")).await;
    assert_eq!(recv_within(&mut rx).await, "0->1");
    // ...while four more arrive. Once this answer arrives, they have all been queued.
    for n in 2..=5 {
        conn.event(&msg["id"], entity_trigger_event("sensor.power", &(n - 1).to_string(), &n.to_string())).await;
    }
    round_trip(&client, &mut conn).await;

    gate.add_permits(10);
    assert_eq!(recv_within(&mut rx).await, "Lagged { dropped: 3 }");
    assert_eq!(recv_within(&mut rx).await, "1->5");
}

#[tokio::test]
async fn without_merging_delivers_every_change_to_a_slow_callback() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx, gate) = gated_collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe(Source::entity("sensor.power").without_merging(), callback).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    answer_state_read(&mut conn, "sensor.power", "0", 100.0).await;
    sub.await.unwrap().unwrap();

    conn.event(&msg["id"], entity_trigger_event("sensor.power", "0", "1")).await;
    assert_eq!(recv_within(&mut rx).await, "0->1");
    for n in 2..=5 {
        conn.event(&msg["id"], entity_trigger_event("sensor.power", &(n - 1).to_string(), &n.to_string())).await;
    }
    round_trip(&client, &mut conn).await;

    gate.add_permits(10);
    for expected in ["1->2", "2->3", "3->4", "4->5"] {
        assert_eq!(recv_within(&mut rx).await, expected);
    }
}

#[tokio::test]
async fn slow_trigger_callback_drops_oldest_events_but_not_statuses() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config().subscription_queue_size(3)).await;
    let (callback, mut rx, gate) = gated_collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    conn.event(&msg["id"], time_pattern_event(1)).await;
    assert_eq!(recv_within(&mut rx).await, "trigger 1");
    for n in 2..=6 {
        conn.event(&msg["id"], time_pattern_event(n)).await;
    }
    round_trip(&client, &mut conn).await;

    // A status while the queue is full is kept.
    conn.ws.close(None).await.unwrap();
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;

    gate.add_permits(10);
    let mut got = Vec::new();
    for _ in 0..5 {
        got.push(recv_within(&mut rx).await);
    }
    assert_eq!(got, ["Lagged { dropped: 2 }", "trigger 4", "trigger 5", "trigger 6", "Interrupted"]);
}

mod slow_callback_log {
    use super::*;
    use std::sync::Mutex;

    static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

    struct Capture;
    impl log::Log for Capture {
        fn enabled(&self, m: &log::Metadata) -> bool {
            m.level() <= log::Level::Warn
        }
        fn log(&self, r: &log::Record) {
            if self.enabled(r.metadata()) {
                LINES.lock().unwrap().push(r.args().to_string());
            }
        }
        fn flush(&self) {}
    }

    #[tokio::test]
    async fn slow_callback_is_reported() {
        let _ = log::set_logger(&Capture);
        log::set_max_level(log::LevelFilter::Warn);

        let ha = MockHa::start().await;
        let config = ha.config().slow_callback_warning(Duration::from_millis(300));
        let (client, mut conn) = ha.connect(config).await;
        let (callback, mut rx, gate) = gated_collector();
        let sub = tokio::spawn({
            let client = client.clone();
            async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await }
        });
        let msg = conn.recv_type("subscribe_trigger").await;
        conn.ok(&msg["id"], Value::Null).await;
        let sub_id = sub.await.unwrap().unwrap().id();

        conn.event(&msg["id"], time_pattern_event(1)).await;
        assert_eq!(recv_within(&mut rx).await, "trigger 1");
        conn.event(&msg["id"], time_pattern_event(2)).await;
        round_trip(&client, &mut conn).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        gate.add_permits(10);
        assert_eq!(recv_within(&mut rx).await, "trigger 2");

        let lines = LINES.lock().unwrap().clone();
        let prefix = format!("Callback of subscription {sub_id} has been running for 300ms; 1 event(s) waiting");
        assert!(lines.contains(&prefix), "{lines:?}");
        assert!(lines.iter().any(|l| l.starts_with(&format!("Slow callback of subscription {sub_id} finished after"))));
    }
}

#[tokio::test]
async fn subscribing_to_a_missing_entity_fails() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_entity("sensor.temprature", |_, _| async { Ok(()) }).await }
    });
    let trigger = conn.recv_type("subscribe_trigger").await;
    conn.ok(&trigger["id"], Value::Null).await;
    let read = conn.recv_type("subscribe_entities").await;
    conn.ok(&read["id"], Value::Null).await;
    conn.event(&read["id"], json!({"a": {}})).await;

    let err = sub.await.unwrap().unwrap_err();
    assert!(matches!(&err, Error::Ha { code, .. } if *code == HaErrorCode::NotFound), "{err:?}");
    // Both server-side subscriptions are cleaned up.
    let mut unsubscribed = vec![
        conn.recv_type("unsubscribe_events").await["subscription"].clone(),
        conn.recv_type("unsubscribe_events").await["subscription"].clone(),
    ];
    unsubscribed.sort_by_key(|v| v.as_u64());
    assert_eq!(unsubscribed, [trigger["id"].clone(), read["id"].clone()]);
}

#[tokio::test]
async fn subscribing_while_disconnected_waits_for_the_connection() {
    let ha = MockHa::start().await;
    let config = ha.config().reconnect_delay(Duration::from_millis(300), Duration::from_millis(300));
    let (client, mut conn) = ha.connect(config).await;
    conn.ws.close(None).await.unwrap();
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;

    let (callback, mut rx) = collector();
    let sub = client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await;
    assert!(sub.is_ok(), "{sub:?}");
    assert_eq!(recv_within(&mut rx).await, "Interrupted");
    // Requests still fail fast.
    assert!(matches!(client.get_states().await, Err(Error::NotConnected)));

    let mut conn = ha.accept().await;
    let msg = conn.recv_type("subscribe_trigger").await;
    assert_eq!(msg["trigger"]["trigger"], "time_pattern");
    conn.ok(&msg["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx).await, "Restored");
    conn.event(&msg["id"], time_pattern_event(1)).await;
    assert_eq!(recv_within(&mut rx).await, "trigger 1");
}

#[tokio::test]
async fn stop_fails_in_flight_requests_with_stopped() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    conn.recv_type("get_states").await;
    client.stop().await;
    assert!(matches!(req.await.unwrap(), Err(Error::Stopped)));
}

/// `last_updated` of [`state`], as `subscribe_entities` sends it.
fn state_timestamp() -> f64 {
    let t = chrono::DateTime::parse_from_rfc3339("2026-10-28T14:45:09.185007+00:00").unwrap();
    t.timestamp_micros() as f64 / 1e6
}

#[tokio::test]
async fn abandoned_subscribe_is_cancelled() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx) = collector();
    let sub = {
        let client = client.clone();
        tokio::spawn(async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await })
    };
    let msg = conn.recv_type("subscribe_trigger").await;
    // The caller gives up (e.g. its own timeout) before Home Assistant answers.
    sub.abort();
    assert!(sub.await.unwrap_err().is_cancelled());

    conn.ok(&msg["id"], Value::Null).await;
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
    conn.ok(&unsub["id"], Value::Null).await;
    // The callback never runs and nothing is restored after a reconnect.
    conn.event(&msg["id"], time_pattern_event(1)).await;
    let mut conn = reconnect(&ha, &client, conn).await;
    round_trip(&client, &mut conn).await;
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn request_abandoned_while_queued_is_not_sent() {
    use futures_util::FutureExt;
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    // Queued, then given up before the runner picks it up (single-threaded runtime).
    assert!(client.call_service("light", "turn_on", "light.a", ()).now_or_never().is_none());
    assert!(client.get_state("light.a").now_or_never().is_none());
    // The next message is the round trip's `get_states`: neither request was sent.
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn orphan_ids_are_forgotten_once_unsubscribed() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_state("switch.pump").await }
    });
    let msg = conn.recv_type("subscribe_entities").await;
    answer_read(&mut conn, &msg, "switch.pump", "on", 100.0).await;
    req.await.unwrap().unwrap();
    let unsub = conn.recv_type("unsubscribe_events").await;
    // An event still in flight is ignored...
    conn.event(&msg["id"], json!({"c": {}})).await;
    conn.ok(&unsub["id"], Value::Null).await;
    round_trip(&client, &mut conn).await;
    // ...but once Home Assistant confirmed, the id is no longer tracked: an (impossible)
    // later event is treated as unknown and cancelled again.
    conn.event(&msg["id"], json!({"c": {}})).await;
    let again = conn.recv_type("unsubscribe_events").await;
    assert_eq!(again["subscription"], msg["id"]);
}

#[tokio::test]
async fn events_during_restore_wait_for_the_state_read() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (mut rx, _) = subscribe_collecting(&client, &mut conn, "sensor.a").await;
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    let sub = conn.recv_type("subscribe_trigger").await;
    conn.ok(&sub["id"], Value::Null).await;
    let read = conn.recv_type("subscribe_entities").await;
    // A live change arrives before the re-read: it changed 1 -> 2 while disconnected, then 2 -> 3.
    conn.event(&sub["id"], entity_trigger_event("sensor.a", "2", "3")).await;
    answer_read(&mut conn, &read, "sensor.a", "3", state_timestamp()).await;
    // One change spanning what was missed, then `Restored`; the held 2 -> 3 is covered by it.
    assert_eq!(recv_within(&mut rx).await, "1->3");
    assert_eq!(recv_within(&mut rx).await, "Restored");

    // The same update again (re-read and trigger raced) is not repeated.
    conn.event(&sub["id"], entity_trigger_event("sensor.a", "2", "3")).await;
    let mut later = entity_trigger_event("sensor.a", "3", "4");
    later["variables"]["trigger"]["to_state"]["last_updated"] = "2026-10-28T14:46:00+00:00".into();
    conn.event(&sub["id"], later).await;
    assert_eq!(recv_within(&mut rx).await, "3->4");
}

#[tokio::test]
async fn subscribe_in_flight_during_disconnect_is_kept() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx) = collector();
    let sub = {
        let client = client.clone();
        tokio::spawn(async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await })
    };
    conn.recv_type("subscribe_trigger").await;
    conn.ws.close(None).await.unwrap();
    // Same as subscribing while disconnected.
    assert!(sub.await.unwrap().is_ok());
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx).await, "Restored");
}

#[tokio::test]
async fn unsubscribe_is_reported_to_the_callback() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx) = collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    let sub = sub.await.unwrap().unwrap();

    let unsubscribe = tokio::spawn({
        let client = client.clone();
        async move { client.unsubscribe(sub).await }
    });
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
    conn.ok(&unsub["id"], Value::Null).await;
    unsubscribe.await.unwrap().unwrap();
    assert_eq!(recv_within(&mut rx).await, "Unsubscribed");
}

#[tokio::test]
async fn subscription_of_another_client_is_rejected() {
    let ha = MockHa::start().await;
    let (client_a, mut conn_a) = ha.connect(ha.config()).await;
    let (client_b, mut conn_b) = ha.connect(ha.config()).await;
    let (callback, _rx) = collector();
    let sub = tokio::spawn({
        let client = client_a.clone();
        async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await }
    });
    let msg = conn_a.recv_type("subscribe_trigger").await;
    conn_a.ok(&msg["id"], Value::Null).await;
    let sub = sub.await.unwrap().unwrap();
    let mut rx_b = subscribe_trigger_collecting(&client_b, &mut conn_b).await;

    // Both have id 1; `client_b` must not cancel its own subscription for it.
    let result = client_b.unsubscribe(sub.clone()).await;
    assert!(matches!(result, Err(Error::InvalidInput(_))), "{result:?}");
    drop(sub.guard(&client_b));
    round_trip(&client_b, &mut conn_b).await;
    assert!(rx_b.try_recv().is_err());
}

#[tokio::test]
async fn dropping_a_guard_unsubscribes() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), |_, _| async { Ok(()) }).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    let guard = sub.await.unwrap().unwrap().guard(&client);
    drop(guard);
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
}

#[tokio::test]
async fn stop_waits_for_queued_callbacks() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_trigger(TimePatternTrigger::new().seconds("/5"), move |_, event| {
                    let tx = tx.clone();
                    async move {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        tx.send(event.describe())?;
                        Ok(())
                    }
                })
                .await
        }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();
    conn.event(&msg["id"], time_pattern_event(1)).await;
    round_trip(&client, &mut conn).await;

    tokio::time::timeout(WAIT, client.stop()).await.unwrap();
    assert_eq!(rx.try_recv().unwrap(), "trigger 1");
    assert_eq!(rx.try_recv().unwrap(), "Closed");
}

#[tokio::test]
async fn stop_from_a_callback_does_not_wait_for_itself() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_trigger(TimePatternTrigger::new().seconds("/5"), move |client, event| {
                    let tx = tx.clone();
                    async move {
                        if let Update::Event(_) = event {
                            client.stop().await;
                            tx.send(())?;
                        }
                        Ok(())
                    }
                })
                .await
        }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();
    conn.event(&msg["id"], time_pattern_event(1)).await;
    // Well within the 5s `stop()` would otherwise wait.
    tokio::time::timeout(Duration::from_secs(2), rx.recv()).await.unwrap().unwrap();
}

#[tokio::test]
async fn callbacks_accept_std_and_anyhow_errors() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_trigger(TimePatternTrigger::new().seconds("/5"), |client, _| async move {
                    use anyhow::Context;
                    client.turn_on("light.a").await?;
                    let n: u32 = "x".parse().context("parsing")?;
                    let _: u32 = "y".parse()?;
                    let _ = n;
                    Ok(())
                })
                .await
        }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();
}

#[tokio::test]
async fn state_only_entity_subscription_skips_attribute_updates() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (callback, mut rx) = collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_entity_with("sensor.a", EntityChanges::State, callback).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    // Home Assistant filters attribute-only changes itself...
    assert_eq!(msg["trigger"], json!({"trigger": "state", "entity_id": "sensor.a", "to": null}));
    conn.ok(&msg["id"], Value::Null).await;
    answer_state_read(&mut conn, "sensor.a", "1", 100.0).await;
    sub.await.unwrap().unwrap();

    // ...and the client does too, for whatever still keeps the state.
    conn.event(&msg["id"], entity_trigger_event("sensor.a", "1", "1")).await;
    conn.event(&msg["id"], entity_trigger_event("sensor.a", "1", "2")).await;
    assert_eq!(recv_within(&mut rx).await, "1->2");

    // Only an attribute changed while disconnected: no `StateChanged` before `Restored`.
    conn.ws.close(None).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");
    let mut conn = ha.accept().await;
    let sub = conn.recv_type("subscribe_trigger").await;
    conn.ok(&sub["id"], Value::Null).await;
    let read = conn.recv_type("subscribe_entities").await;
    answer_read(&mut conn, &read, "sensor.a", "2", 500.0).await;
    assert_eq!(recv_within(&mut rx).await, "Restored");
}

/// The next update of a stream, described.
async fn next_described<T: Describe>(stream: &mut EventStream<T>) -> String {
    tokio::time::timeout(WAIT, stream.next()).await.expect("stream yielded nothing").expect("stream ended").describe()
}

#[tokio::test]
async fn entity_stream_delivers_changes_and_statuses() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.stream(Source::entity("sensor.a")).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    answer_state_read(&mut conn, "sensor.a", "1", 100.0).await;
    let mut stream = sub.await.unwrap().unwrap();

    conn.event(&msg["id"], entity_trigger_event("sensor.a", "1", "2")).await;
    assert_eq!(next_described(&mut stream).await, "1->2");

    // Changed while disconnected: reported before `Restored`.
    conn.ws.close(None).await.unwrap();
    assert_eq!(next_described(&mut stream).await, "Interrupted");
    let mut conn = ha.accept().await;
    let resub = conn.recv_type("subscribe_trigger").await;
    conn.ok(&resub["id"], Value::Null).await;
    let read = conn.recv_type("subscribe_entities").await;
    answer_read(&mut conn, &read, "sensor.a", "3", 200.0).await;
    conn.recv_type("unsubscribe_events").await;
    assert_eq!(next_described(&mut stream).await, "2->3");
    assert_eq!(next_described(&mut stream).await, "Restored");

    conn.event(&resub["id"], entity_trigger_event("sensor.a", "3", "4")).await;
    assert_eq!(next_described(&mut stream).await, "3->4");
    assert_eq!(stream.subscription().id(), 1);
}

#[tokio::test]
async fn stream_subscribed_while_offline_gets_interrupted_first() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config().reconnect_delay(Duration::from_millis(300), Duration::from_millis(300))).await;
    conn.ws.close(None).await.unwrap();
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;
    let mut stream = client.stream(Source::trigger(TimePatternTrigger::new().seconds("/5"))).await.unwrap();
    assert_eq!(next_described(&mut stream).await, "Interrupted");
    let mut conn = ha.accept().await;
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    assert_eq!(next_described(&mut stream).await, "Restored");
    conn.event(&msg["id"], time_pattern_event(1)).await;
    assert_eq!(next_described(&mut stream).await, "trigger 1");
}

#[tokio::test]
async fn dropping_a_stream_unsubscribes() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.stream(Source::trigger(TimePatternTrigger::new().seconds("/5"))).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    let stream = sub.await.unwrap().unwrap();
    drop(stream);
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
}

#[tokio::test]
async fn stream_unsubscribe_ends_the_stream() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.stream(Source::trigger(TimePatternTrigger::new().seconds("/5"))).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    let stream = sub.await.unwrap().unwrap();
    let unsubscribe = tokio::spawn(stream.unsubscribe());
    let unsub = conn.recv_type("unsubscribe_events").await;
    assert_eq!(unsub["subscription"], msg["id"]);
    conn.ok(&unsub["id"], Value::Null).await;
    unsubscribe.await.unwrap().unwrap();
}

#[tokio::test]
async fn stream_ends_after_stop() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.stream(Source::trigger(TimePatternTrigger::new().seconds("/5"))).await }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    let mut stream = sub.await.unwrap().unwrap();

    // `stop()` does not wait for streams, which are not workers.
    tokio::time::timeout(WAIT, client.stop()).await.unwrap();
    assert_eq!(next_described(&mut stream).await, "Closed");
    assert!(tokio::time::timeout(WAIT, stream.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn template_as_decodes_or_reports() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_template_as::<f64, _, _>("{{ states('sensor.a') }}", move |_, update| {
                    let tx = tx.clone();
                    async move {
                        if let Update::Event(update) = update {
                            tx.send(update)?;
                        }
                        Ok(())
                    }
                })
                .await
        }
    });
    let msg = conn.recv_type("render_template").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    conn.event(&msg["id"], rendered(json!(2.5))).await;
    assert!(matches!(recv_within(&mut rx).await, TemplateUpdate::Rendered(v) if v == 2.5));
    conn.event(&msg["id"], rendered(json!("x"))).await;
    assert!(matches!(
        recv_within(&mut rx).await,
        TemplateUpdate::DecodeError { ref result, ref error } if result == "x" && !error.is_empty()
    ));
    conn.event(&msg["id"], json!({"error": "ZeroDivisionError: division by zero", "level": "ERROR"})).await;
    assert!(matches!(
        recv_within(&mut rx).await,
        TemplateUpdate::RenderError { ref message, ref level }
            if message.contains("ZeroDivisionError") && *level == TemplateErrorLevel::Error
    ));
}

#[tokio::test]
async fn state_changes_and_bus_events_are_typed() {
    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct MyData {
        x: u32,
    }
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let (callback, mut changes) = collector();
    let sub = tokio::spawn({
        let client = client.clone();
        async move { client.subscribe_state_changes(callback).await }
    });
    let changed = conn.recv_type("subscribe_events").await;
    assert_eq!(changed["event_type"], "state_changed");
    conn.ok(&changed["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    let (tx, mut bus) = mpsc::unbounded_channel();
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_events("my_event", move |_, update| {
                    let tx = tx.clone();
                    async move {
                        if let Update::Event(event) = update {
                            tx.send(event)?;
                        }
                        Ok(())
                    }
                })
                .await
        }
    });
    let custom = conn.recv_type("subscribe_events").await;
    assert_eq!(custom["event_type"], "my_event");
    conn.ok(&custom["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    conn.event(
        &changed["id"],
        json!({"event_type": "state_changed", "data": {
            "entity_id": "sensor.a", "old_state": state("sensor.a", "1"), "new_state": state("sensor.a", "2")}}),
    )
    .await;
    assert_eq!(recv_within(&mut changes).await, "1->2");

    conn.event(
        &custom["id"],
        json!({"event_type": "my_event", "data": {"x": 7}, "origin": "LOCAL",
            "time_fired": "2026-10-28T14:45:09.185007+00:00",
            "context": {"id": "01X", "parent_id": null, "user_id": null}}),
    )
    .await;
    let event: BusEvent = recv_within(&mut bus).await;
    assert_eq!(event.event_type, "my_event");
    assert_eq!(event.data_as::<MyData>().unwrap(), MyData { x: 7 });
    assert_eq!(event.origin.as_deref(), Some("LOCAL"));
    assert!(event.time_fired.is_some());
}

#[tokio::test]
async fn service_calls_are_typed() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_service_calls(move |_, update| {
                    let tx = tx.clone();
                    async move {
                        tx.send(update)?;
                        Ok(())
                    }
                })
                .await
        }
    });
    let msg = conn.recv_type("subscribe_events").await;
    assert_eq!(msg["event_type"], "call_service");
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();
    conn.event(
        &msg["id"],
        json!({"event_type": "call_service", "data": {"domain": "light", "service": "turn_on", "service_data": {"entity_id": "light.a"}}}),
    )
    .await;
    let call = recv_within(&mut rx).await.into_event().unwrap();
    assert_eq!(call.domain, Domain::Light);
    assert_eq!(call.service, Service::TurnOn);
    assert_eq!(call.service_data["entity_id"], "light.a");
}

#[tokio::test]
async fn weak_client_does_not_keep_the_client_alive() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let weak = client.downgrade();
    assert!(weak.upgrade().is_some());
    let sub = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .subscribe_trigger(TimePatternTrigger::new().seconds("/5"), move |_, _| {
                    let weak = weak.clone();
                    async move {
                        let _ = weak.upgrade();
                        Ok(())
                    }
                })
                .await
        }
    });
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    let weak = client.downgrade();
    let mut state = client.watch_connection_state();
    drop(client);
    tokio::time::timeout(WAIT, state.wait_for(|s| *s == ConnectionState::Stopped)).await.expect("client kept running").unwrap();
    assert!(weak.upgrade().is_none());
    conn.expect_close().await;
}

#[tokio::test]
async fn connect_lazy_returns_at_once_and_connects_later() {
    let ha = MockHa::start().await;
    let client = HAClient::connect_lazy(ha.config()).unwrap();
    assert_eq!(client.connection_state(), ConnectionState::Connecting);
    assert!(matches!(client.get_states().await, Err(Error::NotConnected)));

    let (callback, mut rx) = collector();
    client.subscribe_trigger(TimePatternTrigger::new().seconds("/5"), callback).await.unwrap();
    assert_eq!(recv_within(&mut rx).await, "Interrupted");

    let mut conn = ha.accept().await;
    tokio::time::timeout(WAIT, client.connected()).await.expect("not connected").unwrap();
    assert_eq!(client.connection_state(), ConnectionState::Connected);
    let msg = conn.recv_type("subscribe_trigger").await;
    conn.ok(&msg["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx).await, "Restored");
    round_trip(&client, &mut conn).await;
}

#[tokio::test]
async fn connect_lazy_retries_a_failed_first_attempt() {
    let ha = MockHa::start().await;
    let client = HAClient::connect_lazy(ha.config()).unwrap();
    // Close the first attempt before the handshake.
    let (tcp, _) = ha.listener.accept().await.unwrap();
    drop(tcp);
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { attempt: 1 })).await;
    let _conn = ha.accept().await;
    tokio::time::timeout(WAIT, client.connected()).await.expect("not connected").unwrap();
}

#[tokio::test]
async fn connect_lazy_reports_a_rejected_token() {
    let ha = MockHa::start().await;
    let client = HAClient::connect_lazy(ha.config()).unwrap();
    let mut conn = ha.accept_unauthed().await;
    conn.send(json!({"type": "auth_invalid", "message": "Invalid access token"})).await;
    let err = tokio::time::timeout(WAIT, client.connected()).await.expect("no result").unwrap_err();
    assert!(matches!(&err, Error::Auth(message) if message == "Invalid access token"), "{err:?}");
    assert!(matches!(client.connection_state(), ConnectionState::AuthFailed(_)));
}

#[tokio::test]
async fn connect_lazy_rejects_http_urls() {
    let err = HAClient::connect_lazy(ClientConfig::new("http://localhost:8123", TOKEN)).err().unwrap();
    assert!(matches!(err, Error::InvalidInput(_)), "{err:?}");
}

#[tokio::test]
async fn connected_fails_after_stop() {
    let ha = MockHa::start().await;
    let client = HAClient::connect_lazy(ha.config()).unwrap();
    client.stop().await;
    assert!(matches!(client.connected().await, Err(Error::Stopped)));
}

#[tokio::test]
async fn requests_wait_for_the_connection() {
    let ha = MockHa::start().await;
    let config = ha.config().wait_for_connection(Duration::from_secs(2)).reconnect_delay(Duration::from_millis(200), Duration::from_millis(200));
    let (client, mut conn) = ha.connect(config).await;
    conn.ws.close(None).await.unwrap();
    wait_state(&client, |s| matches!(s, ConnectionState::Reconnecting { .. })).await;

    let req = tokio::spawn({
        let client = client.clone();
        async move { client.get_states().await }
    });
    let mut conn = ha.accept().await;
    let msg = conn.recv_type("get_states").await;
    conn.ok(&msg["id"], json!([state("light.a", "on")])).await;
    let states = req.await.unwrap().unwrap();
    assert_eq!(states.len(), 1);
}

#[tokio::test]
async fn waiting_for_the_connection_is_bounded() {
    let ha = MockHa::start().await;
    let config = ha.config().wait_for_connection(Duration::from_millis(300));
    let client = HAClient::connect_lazy(config).unwrap();
    // The mock never accepts, so the connection never comes up.
    let started = std::time::Instant::now();
    assert!(matches!(client.get_states().await, Err(Error::NotConnected)));
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(250) && elapsed < Duration::from_secs(2), "{elapsed:?}");
}

impl Describe for Value {
    fn describe(&self) -> String {
        self.to_string()
    }
}

#[tokio::test]
async fn command_sends_the_request_and_decodes_the_result() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let call = tokio::spawn({
        let client = client.clone();
        async move {
            let config = client.command::<Value>(json!({"type": "get_config", "extra": [1]})).await;
            let wrong = client.command::<Vec<u32>>(json!({"type": "get_config"})).await;
            let denied = client.command::<Value>(json!({"type": "fire_event", "event_type": "x"})).await;
            (config, wrong, denied)
        }
    });
    let msg = conn.recv_type("get_config").await;
    assert_eq!(msg, json!({"id": msg["id"], "type": "get_config", "extra": [1]}));
    conn.ok(&msg["id"], json!({"location_name": "Home"})).await;
    let msg = conn.recv_type("get_config").await;
    conn.ok(&msg["id"], json!({"location_name": "Home"})).await;
    let msg = conn.recv_type("fire_event").await;
    conn.send(json!({"id": msg["id"], "type": "result", "success": false,
        "error": {"code": "unauthorized", "message": "admin only"}}))
        .await;

    let (config, wrong, denied) = call.await.unwrap();
    assert_eq!(config.unwrap(), json!({"location_name": "Home"}));
    assert!(matches!(wrong, Err(Error::Decode(_))), "{wrong:?}");
    assert!(matches!(denied, Err(Error::Ha { ref code, .. }) if *code == HaErrorCode::Unauthorized), "{denied:?}");

    for bad in [json!({"type": "subscribe_events"}), json!({"type": "auth"}), json!({"type": "x", "id": 1}), json!({})] {
        assert!(matches!(client.command::<Value>(bad).await, Err(Error::InvalidInput(_))));
    }
}

#[tokio::test]
async fn raw_source_delivers_payloads_and_is_resubscribed() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;

    let (callback, mut rx) = collector();
    let request = json!({"type": "subscribe_events", "event_type": "my_event"});
    let sub = tokio::spawn({
        let client = client.clone();
        let request = request.clone();
        async move { client.subscribe_raw(request, callback).await }
    });
    let msg = conn.recv_type("subscribe_events").await;
    assert_eq!(msg, json!({"id": msg["id"], "type": "subscribe_events", "event_type": "my_event"}));
    conn.ok(&msg["id"], Value::Null).await;
    sub.await.unwrap().unwrap();

    conn.event(&msg["id"], json!({"event_type": "my_event", "data": {"n": 1}})).await;
    assert_eq!(recv_within(&mut rx).await, r#"{"data":{"n":1},"event_type":"my_event"}"#);

    conn.ws.close(None).await.unwrap();
    drop(conn);
    assert_eq!(recv_within(&mut rx).await, "Interrupted");
    let mut conn = ha.accept().await;
    let again = conn.recv_type("subscribe_events").await;
    assert_eq!(again["id"], 1);
    assert_eq!(again["event_type"], "my_event");
    conn.ok(&again["id"], Value::Null).await;
    assert_eq!(recv_within(&mut rx).await, "Restored");
    conn.event(&again["id"], json!({"n": 2})).await;
    assert_eq!(recv_within(&mut rx).await, r#"{"n":2}"#);

    assert!(matches!(Source::raw(json!({"event_type": "x"})), Err(Error::InvalidInput(_))));
}

#[tokio::test]
async fn get_history_and_state_at_time() {
    let ha = MockHa::start().await;
    let (client, mut conn) = ha.connect(ha.config()).await;
    let start = chrono::DateTime::from_timestamp(1_793_187_500, 0).unwrap();
    let end = chrono::DateTime::from_timestamp(1_793_187_600, 0).unwrap();

    let call = tokio::spawn({
        let client = client.clone();
        async move {
            let hist = client.get_history("sensor.temp", start, end, true).await;
            let at = client.get_state_at_time("sensor.temp", end, chrono::TimeDelta::minutes(5)).await;
            let missing = client.get_state_at_time("sensor.empty", end, chrono::TimeDelta::minutes(5)).await;
            (hist, at, missing)
        }
    });

    let msg = conn.recv_type("history/history_during_period").await;
    assert_eq!(msg["entity_ids"], json!(["sensor.temp"]));
    assert_eq!(msg["significant_changes_only"], json!(true));
    conn.ok(
        &msg["id"],
        json!({
            "sensor.temp": [
                {"s": "20.5", "a": {"unit_of_measurement": "°C"}, "lu": 1793187510.0},
                {"s": "21.0", "a": {}, "lu": 1793187550.0}
            ]
        }),
    )
    .await;

    let msg2 = conn.recv_type("history/history_during_period").await;
    assert_eq!(msg2["start_time"], json!(end - chrono::TimeDelta::minutes(5)));
    assert_eq!(msg2["significant_changes_only"], json!(true));
    conn.ok(
        &msg2["id"],
        json!({
            "sensor.temp": [
                {"s": "20.5", "a": {}, "lu": 1793187550.0},
                {"s": "21.0", "a": {}, "lu": 1793187600.0}
            ]
        }),
    )
    .await;

    let msg3 = conn.recv_type("history/history_during_period").await;
    conn.ok(&msg3["id"], json!({})).await;

    let (hist, at, missing) = call.await.unwrap();
    let hist = hist.unwrap();
    assert_eq!(hist.len(), 2);
    assert_eq!(hist[0].state, "20.5");
    assert_eq!(hist[1].state, "21.0");
    assert_eq!(at.unwrap().state, "21.0");
    assert!(matches!(missing, Err(Error::Ha { code: HaErrorCode::NotFound, .. })));
    drop(ha);
}
