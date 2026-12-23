//! The sans-IO core: [`Session`] holds all protocol state and performs no I/O.
//!
//! A `Session` owns the Home Assistant WebSocket protocol: authentication, message ids,
//! subscriptions with their re-subscription and state resync after a reconnect, request
//! bookkeeping, keep-alive pings and the reconnect backoff. It never touches a socket and
//! never reads the clock: the embedder (the host) opens the WebSocket, feeds it what
//! happens and writes out what it asks for. `HAClient`
//! is exactly such an embedder, built on Tokio; the same core runs where there is no
//! runtime, for instance inside a WebAssembly component that is called once per tick.
//!
//! # The embedder's loop
//!
//! ```
//! use std::time::Instant;
//! use ha_core_client::{Action, ClientConfig, Session, Source, Update};
//!
//! let mut session = Session::new(ClientConfig::for_session("TOKEN"));
//! let now = Instant::now();
//! let mut pending = session.subscribe(now, Source::entity("light.kitchen"));
//! let mut events = None;
//!
//! // One iteration per tick (or per I/O event). The host owns the socket.
//! while let Some(action) = session.poll_action(now) {
//!     match action {
//!         Action::Connect => { /* open the WebSocket, then: session.on_connected(now) */ }
//!         Action::Close => { /* drop the socket */ }
//!         _ => {}
//!     }
//! }
//! // For each received text frame:       session.on_frame(now, &text);
//! // When the socket fails or closes:    session.on_disconnected(now, "reason");
//! session.tick(now);
//! while let Some(frame) = session.poll_transmit() {
//!     // Write `frame` to the socket; on a write error call `on_disconnected`.
//!     # let _ = frame;
//! }
//! if events.is_none() {
//!     if let Some(Ok(established)) = pending.poll() {
//!         events = Some(established);
//!     }
//! }
//! if let Some(events) = &mut events {
//!     for update in events.drain() {
//!         match update {
//!             Update::Event(change) => println!("{} changed", change.entity_id),
//!             Update::Status { status, .. } => println!("subscription status: {status:?}"),
//!             _ => {}
//!         }
//!     }
//! }
//! ```
//!
//! Times are passed in (`now: Instant`, any monotonic clock the host has), so the core is
//! deterministic and testable. Every call is cheap and never blocks.
//!
//! Results that `HAClient` returns from `async` methods come back as [`Reply`] (one-shot
//! requests) or [`PendingSubscription`] / [`SessionEvents`] (subscriptions), which the
//! embedder polls on a later tick. Subscription statuses (`Interrupted`, `Restored`,
//! `Rejected`, `Lagged`, ...) arrive in order with the data events, as
//! [`Update::Status`], exactly as they do for callbacks and streams.


mod commands;
mod dispatch;
mod helpers;
mod housekeeping;
mod types;

#[cfg(feature = "runtime")]
pub(crate) use helpers::{parse_states, tick_period};
pub use types::{Action, ConnectionState, PendingSubscription, Reply, SessionEvents};

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use serde_json::Value;

use crate::config::ClientConfig;
use crate::error::Error;
use crate::events::SubscriptionStatus;
use crate::protocol::{self, Incoming};
use helpers::{MIN_HA_VERSION, backoff, is_supported, stable_session};
use types::{HandshakeStage, Pending, PendingKind, Phase, SubEntry, reply};

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

/// The sans-IO Home Assistant client core. See the [module documentation](crate::session).
pub struct Session {
    config: ClientConfig,
    /// Unique per session, so that a [`Subscription`] of another session is recognised.
    client_id: u64,
    phase: Phase,
    state: ConnectionState,
    /// Reconnect attempts since the last session that stayed up.
    attempt: u32,
    connected_at: Option<Instant>,
    /// Why the last connection attempt failed, for the caller that awaits it.
    connect_error: Option<Error>,
    /// Frames to write to the transport, in order.
    outbox: VecDeque<String>,
    actions: VecDeque<Action>,

    subs: BTreeMap<u64, SubEntry>,
    next_sub_id: u64,

    // Per-connection state; reset by `end_session`.
    next_msg_id: u64,
    pending: HashMap<u64, Pending>,
    routes: HashMap<u64, u64>,
    /// Server-side subscriptions we unsubscribed from; late events for them are ignored.
    orphans: HashSet<u64>,
    /// Requests that create a server-side subscription and timed out unanswered. Should
    /// Home Assistant still accept one, it is unsubscribed at once, not only at its first
    /// event (a rarely firing trigger would otherwise stay until the connection ends).
    expired_subscribes: HashSet<u64>,
    /// Entity subscriptions whose re-subscription is not yet answered.
    restoring: BTreeSet<u64>,
    /// Entity subscriptions re-subscribed and waiting (their events held) for the batched
    /// state read, which is sent once `restoring` is empty.
    restore_acked: Vec<u64>,
    last_rx: Option<Instant>,
    ping: Option<(u64, Instant)>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("state", &self.state)
            .field("subscriptions", &self.subs.len())
            .field("pending", &self.pending.len())
            .finish()
    }
}

impl Session {
    /// Creates a session that wants to connect right away: the first [`poll_action`]
    /// returns [`Action::Connect`]. `config.url` is not used; only the token and the
    /// timeouts are (see [`ClientConfig::for_session`]).
    ///
    /// [`poll_action`]: Self::poll_action
    pub fn new(config: ClientConfig) -> Self {
        Self {
            config,
            client_id: NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            phase: Phase::Disconnected { connect_at: None },
            state: ConnectionState::Connecting,
            attempt: 0,
            connected_at: None,
            connect_error: None,
            outbox: VecDeque::new(),
            actions: VecDeque::new(),
            subs: BTreeMap::new(),
            next_sub_id: 1,
            next_msg_id: 1,
            pending: HashMap::new(),
            routes: HashMap::new(),
            orphans: HashSet::new(),
            expired_subscribes: HashSet::new(),
            restoring: BTreeSet::new(),
            restore_acked: Vec::new(),
            last_rx: None,
            ping: None,
        }
    }

    pub(crate) fn client_id(&self) -> u64 {
        self.client_id
    }

    pub(crate) fn config(&self) -> &ClientConfig {
        &self.config
    }

    // --- Transport interface ---

    /// The current connection state.
    pub fn connection_state(&self) -> ConnectionState {
        self.state.clone()
    }

    /// Whether a transport is in use: authenticating or connected.
    pub(crate) fn has_transport(&self) -> bool {
        matches!(self.phase, Phase::Handshake { .. } | Phase::Connected)
    }

    /// Whether authentication is done and requests can be sent.
    pub fn is_connected(&self) -> bool {
        matches!(self.phase, Phase::Connected)
    }

    /// What the embedder must do with the transport next, if anything. Call it in a loop
    /// until it returns `None`, on every tick.
    pub fn poll_action(&mut self, now: Instant) -> Option<Action> {
        if let Some(action) = self.actions.pop_front() {
            return Some(action);
        }
        if let Phase::Disconnected { connect_at } = self.phase {
            if connect_at.is_none_or(|at| now >= at) {
                self.phase = Phase::Connecting { deadline: now + self.config.connect_timeout };
                return Some(Action::Connect);
            }
        }
        None
    }

    /// The next time the session needs a call to [`tick`](Self::tick) or
    /// [`poll_action`](Self::poll_action) even if nothing happens, or `None` if it is idle.
    /// A host that is called regularly (every 100 ms, say) may ignore it.
    pub fn next_wakeup(&self) -> Option<Instant> {
        match &self.phase {
            Phase::Disconnected { connect_at } => *connect_at,
            Phase::Connecting { deadline } | Phase::Handshake { deadline, .. } => Some(*deadline),
            Phase::Terminal => None,
            Phase::Connected => {
                let deadlines = self.pending.values().map(|p| p.deadline);
                let ping = match self.ping {
                    Some((_, sent)) => Some(sent + self.config.pong_timeout),
                    None => self.last_rx.map(|rx| rx + self.config.ping_interval),
                };
                deadlines.chain(ping).min()
            }
        }
    }

    /// The transport is open (the WebSocket handshake is done). Authentication follows
    /// from the frames Home Assistant sends.
    pub fn on_connected(&mut self, now: Instant) {
        match self.phase {
            Phase::Disconnected { .. } | Phase::Connecting { .. } => {
                self.outbox.clear();
                self.phase = Phase::Handshake {
                    stage: HandshakeStage::AwaitAuthRequired,
                    deadline: now + self.config.connect_timeout,
                };
            }
            _ => log::debug!("Ignoring on_connected: no connection is being established"),
        }
    }

    /// The transport failed or closed: a failed connect, a `Close` frame, a read or write
    /// error. Ignored if the session has already ended that connection. Everything in
    /// flight fails with [`Error::ConnectionLost`], subscriptions become `Interrupted`
    /// and the reconnect is scheduled with backoff.
    pub fn on_disconnected(&mut self, now: Instant, reason: &str) {
        self.connection_ended(now, reason, false);
    }

    /// Any traffic that is not a text frame (ping, pong, binary) counts as a sign of life.
    pub fn on_activity(&mut self, now: Instant) {
        if self.is_connected() {
            self.last_rx = Some(now);
        }
    }

    /// A text frame arrived from Home Assistant.
    pub fn on_frame(&mut self, now: Instant, text: &str) {
        match &self.phase {
            Phase::Handshake { .. } => self.handshake_frame(now, text),
            Phase::Connected => {
                self.last_rx = Some(now);
                self.handle_text(now, text);
            }
            _ => log::debug!("Ignoring a frame received while not connected"),
        }
    }

    /// Time passes: expires overdue requests, sends keep-alive pings, gives up on a
    /// connect that takes too long. Call it regularly; every 100 ms to 1 s is plenty (a
    /// quarter of the shortest configured timeout, at most 1 s, is what `HAClient` uses).
    pub fn tick(&mut self, now: Instant) {
        match self.phase {
            Phase::Connecting { deadline } | Phase::Handshake { deadline, .. } if now >= deadline => {
                self.connection_ended(now, "timed out connecting", true);
            }
            Phase::Connected => self.housekeeping(now),
            _ => {}
        }
    }

    /// The next frame to write to the WebSocket, in order. Call it until it returns `None`.
    /// If a write fails, call [`on_disconnected`](Self::on_disconnected): the rest is
    /// discarded with the connection.
    pub fn poll_transmit(&mut self) -> Option<String> {
        self.outbox.pop_front()
    }

    /// Stops the session for good: in-flight requests fail with [`Error::Stopped`] and
    /// subscriptions end with [`SubscriptionStatus::Closed`]. The state becomes
    /// [`ConnectionState::Stopped`]; a pending [`Action::Close`] tells the host to drop the socket.
    pub fn stop(&mut self, _now: Instant) {
        if matches!(self.phase, Phase::Terminal) {
            return;
        }
        if !matches!(self.phase, Phase::Disconnected { .. }) {
            self.actions.push_back(Action::Close);
        }
        self.end_session(false);
        self.finish(ConnectionState::Stopped);
    }

    /// The error of the last failed connection attempt, if the caller wants it (the first
    /// connect of `HAClient` reports it instead of retrying).
    #[cfg_attr(not(feature = "runtime"), allow(dead_code))]
    pub(crate) fn take_connect_error(&mut self) -> Option<Error> {
        self.connect_error.take()
    }

    fn set_state(&mut self, state: ConnectionState) {
        self.state = state;
    }

    /// Ends the session for good: every subscription gets `Closed`.
    fn finish(&mut self, state: ConnectionState) {
        let ids: Vec<u64> = self.subs.keys().copied().collect();
        for sub_id in ids {
            // Dropping the entry ends its consumer once queued events are handled.
            self.close_subscription(sub_id, SubscriptionStatus::Closed);
        }
        self.outbox.clear();
        self.phase = Phase::Terminal;
        self.set_state(state);
        log::info!("Home Assistant client stopped.");
    }

    // --- Connection lifecycle ---

    /// The connection (or the attempt to make one) is over. `close`: the host must drop its
    /// socket (the session ended it, the host did not notice).
    pub(super) fn connection_ended(&mut self, now: Instant, reason: &str, close: bool) {
        match self.phase {
            Phase::Connected => {
                // The backoff starts over only after a session that stayed up, so a connection
                // that Home Assistant drops right after `auth_ok` keeps backing off.
                if self.connected_at.is_some_and(|at| now.duration_since(at) >= stable_session(&self.config)) {
                    self.attempt = 0;
                }
                self.end_session(true);
                log::warn!("Connection to Home Assistant lost: {reason}");
            }
            Phase::Connecting { .. } | Phase::Handshake { .. } => {
                log::warn!("Connection attempt to Home Assistant failed: {reason}");
            }
            Phase::Disconnected { .. } | Phase::Terminal => return,
        }
        self.outbox.clear();
        if close {
            self.actions.push_back(Action::Close);
        }
        self.attempt += 1;
        self.set_state(ConnectionState::Reconnecting { attempt: self.attempt });
        let delay = backoff(&self.config, self.attempt);
        log::info!("Reconnecting in {delay:?} (attempt {})...", self.attempt);
        self.phase = Phase::Disconnected { connect_at: Some(now + delay) };
    }

    /// A failed handshake: remembered for the caller, then handled like any lost connection.
    fn handshake_failed(&mut self, now: Instant, error: Error) {
        let reason = error.to_string();
        self.connect_error = Some(error);
        self.connection_ended(now, &reason, true);
    }

    fn handshake_frame(&mut self, now: Instant, text: &str) {
        let msg: Incoming = match serde_json::from_str(text) {
            Ok(msg) => msg,
            Err(e) => return self.handshake_failed(now, Error::Protocol(format!("invalid handshake message: {e}"))),
        };
        let Phase::Handshake { stage, .. } = &self.phase else { return };
        match stage {
            HandshakeStage::AwaitAuthRequired => self.handle_auth_required(now, &msg),
            HandshakeStage::AwaitAuthOk => self.handle_auth_response(now, msg),
        }
    }

    fn handle_auth_required(&mut self, now: Instant, msg: &Incoming) {
        if msg.msg_type != "auth_required" {
            let error = Error::Protocol(format!("expected 'auth_required', got '{}'", msg.msg_type));
            return self.handshake_failed(now, error);
        }
        // The token is never logged.
        self.outbox.push_back(protocol::auth(&self.config.token));
        if let Phase::Handshake { stage, .. } = &mut self.phase {
            *stage = HandshakeStage::AwaitAuthOk;
        }
    }

    fn handle_auth_response(&mut self, now: Instant, msg: Incoming) {
        match msg.msg_type.as_str() {
            "auth_ok" => {
                log::info!("Connected and authenticated to Home Assistant");
                if let Some(version) = msg.ha_version.as_deref().filter(|v| !is_supported(v)) {
                    log::warn!(
                        "Home Assistant {version} is older than {}.{}; trigger subscriptions will be rejected.",
                        MIN_HA_VERSION.0, MIN_HA_VERSION.1
                    );
                }
                self.start_session(now);
            }
            "auth_invalid" => {
                let message = msg.message.unwrap_or_else(|| "invalid access token".into());
                // Retrying a rejected token only risks an IP ban.
                log::error!("Home Assistant rejected the access token: {message}. Giving up.");
                self.connect_error = Some(Error::Auth(message.clone()));
                self.actions.push_back(Action::Close);
                self.finish(ConnectionState::AuthFailed(message));
            }
            other => {
                let error = Error::Protocol(format!("expected 'auth_ok' or 'auth_invalid', got '{other}'"));
                self.handshake_failed(now, error);
            }
        }
    }

    /// Authentication succeeded: ids restart, subscriptions are re-sent.
    fn start_session(&mut self, now: Instant) {
        self.phase = Phase::Connected;
        self.connected_at = Some(now);
        self.connect_error = None;
        self.next_msg_id = 1;
        self.last_rx = Some(now);
        self.ping = None;
        self.resubscribe(now);
        self.set_state(ConnectionState::Connected);
    }

    /// Fails everything that was in flight on the connection that just ended and,
    /// if `interrupt`, tells every subscription that it is interrupted.
    /// `interrupt` is false for a deliberate stop: requests then fail with `Stopped`
    /// and subscriptions get `Closed` (in `finish`) instead of `Interrupted`.
    fn end_session(&mut self, interrupt: bool) {
        let pending: Vec<Pending> = self.pending.drain().map(|(_, p)| p).collect();
        for pending in pending {
            self.fail_pending_on_disconnect(pending, interrupt);
        }
        self.routes.clear();
        self.orphans.clear();
        self.expired_subscribes.clear();
        self.restoring.clear();
        self.restore_acked.clear();
        self.ping = None;
        self.reset_subs_on_disconnect(interrupt);
    }

    fn fail_pending_on_disconnect(&mut self, pending: Pending, interrupt: bool) {
        let error = || if interrupt { Error::ConnectionLost } else { Error::Stopped };
        match pending.kind {
            PendingKind::Request(r) => reply(r, Err(error())),
            PendingKind::StateOnce { responder, .. } => reply(responder, Err(error())),
            PendingKind::Subscribe { sub_id, responder: Some(r) }
            | PendingKind::Resync { sub_id, responder: Some(r), .. } => {
                if interrupt {
                    // As if it had been made while disconnected: restored on the next connection.
                    self.confirm(sub_id, r);
                } else {
                    self.remove_subscription(sub_id);
                    reply(r, Err(Error::Stopped));
                }
            }
            // The server-side subscription ended with the connection.
            PendingKind::Unsubscribe { responder: Some(r), .. } => reply(r, Ok(Value::Null)),
            PendingKind::Subscribe { responder: None, .. }
            | PendingKind::Resync { .. }
            | PendingKind::ResyncBatch { .. }
            | PendingKind::Unsubscribe { .. } => {}
        }
    }

    fn reset_subs_on_disconnect(&mut self, interrupt: bool) {
        for entry in self.subs.values_mut() {
            entry.ha_id = None;
            // The next re-read reports everything that changed since `last_state`.
            entry.held = None;
            entry.early.clear();
            if interrupt && !entry.interrupted {
                entry.interrupted = true;
                entry.events.push_status(SubscriptionStatus::Interrupted);
            }
        }
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use crate::error::HaErrorCode;
    use crate::events::{State, StateChange, Update};
    use crate::source::Source;
    use helpers::{changed, covered};
    use serde_json::json;

    #[test]
    fn backoff_grows_and_caps() {
        let cfg = ClientConfig::new("ws://x", "t").reconnect_delay(Duration::from_secs(1), Duration::from_secs(60));
        let within = |d: Duration, base: f64| d.as_secs_f64() >= base * 0.8 && d.as_secs_f64() <= base * 1.2;
        assert!(within(backoff(&cfg, 1), 1.0));
        assert!(within(backoff(&cfg, 3), 4.0));
        assert!(within(backoff(&cfg, 30), 60.0));
        // Jittered: repeated delays for the same attempt differ and span above 0.85x base.
        let delays: std::collections::HashSet<Duration> = (0..50).map(|_| backoff(&cfg, 3)).collect();
        assert!(delays.len() > 1);
        assert!(delays.iter().any(|d| d.as_secs_f64() > 4.0 * 0.85));
    }

    #[test]
    fn huge_durations_do_not_overflow() {
        let cfg = ClientConfig::new("ws://x", "t")
            .request_timeout(Duration::MAX)
            .ping_interval(Duration::MAX)
            .pong_timeout(Duration::MAX)
            .reconnect_delay(Duration::MAX, Duration::MAX);
        let _ = Instant::now() + cfg.request_timeout;
        let _ = backoff(&cfg, u32::MAX);
        assert_eq!(tick_period(&cfg), Duration::from_secs(1));
        let short = ClientConfig::new("ws://x", "t").request_timeout(Duration::from_millis(400));
        assert_eq!(tick_period(&short), Duration::from_millis(100));
    }

    #[test]
    fn change_detection() {
        let s = |state: &str, lu: f64| State::from_compressed("sensor.x", &json!({"s": state, "lc": lu, "lu": lu})).unwrap();
        assert!(!changed(None, Some(&s("1", 1.0))));
        assert!(changed(Some(Some(&s("1", 1.0))), None));
        assert!(changed(Some(Some(&s("1", 1.0))), Some(&s("2", 1.0))));
        assert!(changed(Some(Some(&s("1", 1.0))), Some(&s("1", 2.0))));
        assert!(!changed(Some(Some(&s("1", 1.0000004))), Some(&s("1", 1.0))));
        // Removed, then re-added while disconnected.
        assert!(changed(Some(None), Some(&s("1", 1.0))));
        assert!(!changed(Some(None), None));
    }

    #[test]
    fn coverage_of_held_and_duplicate_changes() {
        let s = |state: &str, lu: f64| State::from_compressed("sensor.x", &json!({"s": state, "lc": lu, "lu": lu})).unwrap();
        // Same update seen twice (including at exact 1 ms timestamp tolerance).
        assert!(covered(Some(&s("2", 5.0)), Some(&s("2", 5.0)), false));
        assert!(covered(Some(&s("2", 5.0)), Some(&s("2", 5.001)), false));
        // A newer update with the same state (e.g. attributes changed) is not a duplicate.
        assert!(!covered(Some(&s("2", 5.0)), Some(&s("2", 6.0)), false));
        // Held events older than or within 1 ms of the re-read are covered by it; newer ones are not.
        assert!(covered(Some(&s("3", 5.0)), Some(&s("2", 4.0)), true));
        assert!(covered(Some(&s("3", 5.0)), Some(&s("2", 5.001)), true));
        assert!(!covered(Some(&s("3", 5.0)), Some(&s("4", 6.0)), true));
        assert!(!covered(None, Some(&s("1", 1.0)), true));
    }

    // --- Session without a network: a scripted Home Assistant ---

    /// Drives a `Session` the way a host would, with a manual clock and a fake server.
    struct Host {
        session: Session,
        now: Instant,
    }

    impl Host {
        fn new() -> Self {
            let config = ClientConfig::for_session("TOKEN").reconnect_delay(Duration::from_secs(1), Duration::from_secs(1));
            Self { session: Session::new(config), now: Instant::now() }
        }

        fn advance(&mut self, by: Duration) {
            self.now += by;
            self.session.tick(self.now);
        }

        /// Everything the session wants to write, as JSON.
        fn sent(&mut self) -> Vec<Value> {
            std::iter::from_fn(|| self.session.poll_transmit()).map(|f| serde_json::from_str(&f).unwrap()).collect()
        }

        fn recv(&mut self, frame: Value) {
            self.session.on_frame(self.now, &frame.to_string());
        }

        /// Connect + authenticate.
        fn connect(&mut self) {
            assert_eq!(self.session.poll_action(self.now), Some(Action::Connect));
            assert_eq!(self.session.poll_action(self.now), None);
            self.session.on_connected(self.now);
            assert!(self.sent().is_empty(), "the server speaks first");
            self.recv(json!({"type": "auth_required", "ha_version": "2026.10.0"}));
            assert_eq!(self.sent(), [json!({"type": "auth", "access_token": "TOKEN"})]);
            self.recv(json!({"type": "auth_ok", "ha_version": "2026.10.0"}));
            assert_eq!(self.session.connection_state(), ConnectionState::Connected);
        }

        fn result(&mut self, id: u64, result: Value) {
            self.recv(json!({"id": id, "type": "result", "success": true, "result": result}));
        }
    }

    fn compressed_state(entity_id: &str, state: &str, updated: f64) -> Value {
        json!({"a": {entity_id: {"s": state, "a": {}, "c": "01X", "lc": updated, "lu": updated}}})
    }

    fn entity_trigger_event(entity_id: &str, from: &str, to: &str) -> Value {
        let state = |s: &str| json!({
            "entity_id": entity_id, "state": s, "attributes": {},
            "last_changed": "2026-10-28T14:45:09.185007+00:00",
            "last_reported": "2026-10-28T14:45:09.185007+00:00",
            "last_updated": "2026-10-28T14:45:09.185007+00:00",
            "context": {"id": "01X", "parent_id": null, "user_id": null}
        });
        json!({"variables": {"trigger": {
            "id": "0", "idx": "0", "alias": null, "platform": "state", "entity_id": entity_id,
            "from_state": state(from), "to_state": state(to), "for": null, "attribute": null,
        }}, "context": {"id": "01X", "parent_id": null, "user_id": null}})
    }

    fn describe(update: Update<StateChange>) -> String {
        match update {
            Update::Event(change) => format!("{}->{}", change.old_state.map_or("-".into(), |s| s.state), change.new_state.map_or("-".into(), |s| s.state)),
            Update::Status { status, .. } => format!("{status:?}"),
        }
    }

    #[test]
    fn handshake_request_and_result() {
        let mut host = Host::new();
        assert_eq!(host.session.connection_state(), ConnectionState::Connecting);
        host.connect();

        let mut states = host.session.get_states(host.now);
        assert_eq!(host.sent(), [json!({"id": 1, "type": "get_states"})]);
        assert!(states.poll().is_none());
        host.result(1, json!([
            {"entity_id": "light.a", "state": "on", "attributes": {},
             "last_changed": "2026-10-28T14:45:09+00:00", "last_updated": "2026-10-28T14:45:09+00:00",
             "context": {"id": "01X", "parent_id": null, "user_id": null}}
        ]));
        let states = states.poll().unwrap().unwrap();
        assert_eq!(states.len(), 1);
        assert_eq!(states[0].entity_id, "light.a");

        let mut call = host.session.call_service(host.now, "light", "turn_on", "light.a", json!({"brightness": 5})).unwrap();
        assert_eq!(host.sent(), [json!({
            "id": 2, "type": "call_service", "domain": "light", "service": "turn_on",
            "service_data": {"brightness": 5}, "target": {"entity_id": ["light.a"]}
        })]);
        host.recv(json!({"id": 2, "type": "result", "success": false,
            "error": {"code": "not_found", "message": "nope"}}));
        assert!(matches!(call.poll(), Some(Err(Error::Ha { code: HaErrorCode::NotFound, .. }))));
        assert!(call.poll().is_none(), "a reply yields its result once");
    }

    #[test]
    fn requests_fail_while_offline_and_on_timeout() {
        let mut host = Host::new();
        let mut early = host.session.get_states(host.now);
        assert!(matches!(early.poll(), Some(Err(Error::NotConnected))));

        host.connect();
        let mut slow = host.session.get_states(host.now);
        host.sent();
        assert!(slow.poll().is_none());
        host.advance(Duration::from_secs(31));
        assert!(matches!(slow.poll(), Some(Err(Error::Timeout))));
    }

    #[test]
    fn subscription_gets_state_changes_and_is_restored_after_reconnect() {
        let mut host = Host::new();
        host.connect();

        let mut pending = host.session.subscribe(host.now, Source::entity("light.a"));
        let sent = host.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["id"], 1);
        assert_eq!(sent[0]["type"], "subscribe_trigger");
        assert!(pending.poll().is_none());

        // Acknowledged: the baseline is read before the caller learns of the subscription.
        host.result(1, Value::Null);
        assert_eq!(host.sent(), [json!({"id": 2, "type": "subscribe_entities", "entity_ids": ["light.a"]})]);
        assert!(pending.poll().is_none());
        host.result(2, Value::Null);
        host.recv(json!({"id": 2, "type": "event", "event": compressed_state("light.a", "off", 1.0)}));
        assert_eq!(host.sent(), [json!({"id": 3, "type": "unsubscribe_events", "subscription": 2})]);
        host.result(3, Value::Null);
        let mut events = pending.poll().unwrap().unwrap();

        host.recv(json!({"id": 1, "type": "event", "event": entity_trigger_event("light.a", "off", "on")}));
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["off->on"]);

        // The connection drops: the subscription learns of it, requests fail.
        let mut inflight = host.session.get_states(host.now);
        host.sent();
        host.session.on_disconnected(host.now, "test");
        assert!(matches!(inflight.poll(), Some(Err(Error::ConnectionLost))));
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Interrupted"]);
        assert_eq!(host.session.connection_state(), ConnectionState::Reconnecting { attempt: 1 });
        assert_eq!(host.session.poll_action(host.now), None, "backoff first");
        host.now += Duration::from_secs(2);
        host.connect();

        // Ids restart; everything is sent again, in order.
        let sent = host.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!((sent[0]["id"].clone(), sent[0]["type"].clone()), (json!(1), json!("subscribe_trigger")));
        assert!(events.drain().next().is_none(), "not restored before the state is re-read");
        host.result(1, Value::Null);
        assert_eq!(host.sent(), [json!({"id": 2, "type": "subscribe_entities", "entity_ids": ["light.a"]})]);
        host.result(2, Value::Null);
        // It changed while we were away.
        host.recv(json!({"id": 2, "type": "event", "event": compressed_state("light.a", "off", 5.0)}));
        assert_eq!(host.sent(), [json!({"id": 3, "type": "unsubscribe_events", "subscription": 2})]);
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["on->off", "Restored"]);

        // Unsubscribing ends the stream with its last status.
        let subscription = events.subscription().clone();
        let mut reply = host.session.unsubscribe(host.now, &subscription).unwrap();
        assert_eq!(host.sent(), [json!({"id": 4, "type": "unsubscribe_events", "subscription": 1})]);
        host.result(4, Value::Null);
        assert!(matches!(reply.poll(), Some(Ok(()))));
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Unsubscribed"]);
        assert!(events.is_finished());
    }

    #[test]
    fn subscribing_offline_starts_interrupted_and_a_rejected_restore_is_reported() {
        let mut host = Host::new();
        let mut pending = host.session.subscribe(host.now, Source::state_changes());
        let mut events = pending.poll().unwrap().unwrap();
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Interrupted"]);

        host.connect();
        assert_eq!(host.sent()[0]["type"], "subscribe_events");
        host.recv(json!({"id": 1, "type": "result", "success": false,
            "error": {"code": "invalid_format", "message": "bad"}}));
        let statuses: Vec<_> = events.drain().map(describe).collect();
        assert_eq!(statuses.len(), 1);
        assert!(statuses[0].starts_with("Rejected"), "{statuses:?}");
        assert!(events.is_finished());
    }

    #[test]
    fn invalid_token_is_terminal() {
        let mut host = Host::new();
        let mut pending = host.session.subscribe(host.now, Source::state_changes());
        let mut events = pending.poll().unwrap().unwrap();
        events.drain().for_each(drop);

        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.session.on_connected(host.now);
        host.recv(json!({"type": "auth_required"}));
        host.sent();
        host.recv(json!({"type": "auth_invalid", "message": "Invalid access token"}));
        assert_eq!(host.session.connection_state(), ConnectionState::AuthFailed("Invalid access token".into()));
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));
        host.now += Duration::from_secs(3600);
        assert_eq!(host.session.poll_action(host.now), None, "never retried");
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Closed"]);
        let mut late = host.session.get_states(host.now);
        assert!(matches!(late.poll(), Some(Err(Error::Stopped))));
    }

    #[test]
    fn keep_alive_and_missing_pong() {
        let mut host = Host::new();
        host.connect();
        host.advance(Duration::from_secs(29));
        assert!(host.sent().is_empty());
        host.advance(Duration::from_secs(2));
        assert_eq!(host.sent(), [json!({"id": 1, "type": "ping"})]);
        host.recv(json!({"id": 1, "type": "pong"}));
        host.advance(Duration::from_secs(1));
        assert!(host.sent().is_empty());

        // The next ping is never answered: the session ends the connection itself.
        host.advance(Duration::from_secs(30));
        assert_eq!(host.sent(), [json!({"id": 2, "type": "ping"})]);
        host.advance(Duration::from_secs(11));
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));
        assert_eq!(host.session.connection_state(), ConnectionState::Reconnecting { attempt: 1 });
    }

    #[test]
    fn failed_attempts_back_off_and_a_slow_handshake_times_out() {
        let mut host = Host::new();
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.session.on_disconnected(host.now, "refused");
        assert_eq!(host.session.connection_state(), ConnectionState::Reconnecting { attempt: 1 });
        assert_eq!(host.session.poll_action(host.now), None);
        assert!(host.session.next_wakeup().is_some());

        host.now += Duration::from_secs(2);
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.session.on_connected(host.now);
        // The server never sends `auth_required`.
        host.advance(Duration::from_secs(11));
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));
        assert_eq!(host.session.connection_state(), ConnectionState::Reconnecting { attempt: 2 });
        // A repeated report of the same failure changes nothing.
        host.session.on_disconnected(host.now, "closed");
        assert_eq!(host.session.connection_state(), ConnectionState::Reconnecting { attempt: 2 });
    }

    #[test]
    fn stop_closes_subscriptions_and_fails_requests() {
        let mut host = Host::new();
        host.connect();
        let mut pending = host.session.subscribe(host.now, Source::state_changes());
        host.sent();
        host.result(1, Value::Null);
        let mut events = pending.poll().unwrap().unwrap();
        let mut inflight = host.session.get_states(host.now);
        host.session.stop(host.now);
        assert!(matches!(inflight.poll(), Some(Err(Error::Stopped))));
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Closed"]);
        assert_eq!(host.session.connection_state(), ConnectionState::Stopped);
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));
        assert!(host.sent().is_empty());
    }

    #[test]
    fn version_check() {
        assert!(is_supported("2026.9.4"));
        assert!(is_supported("2024.10.0"));
        assert!(!is_supported("2024.9.3"));
        assert!(!is_supported("2023.12.1"));
        assert!(is_supported("dev"));
    }

    #[test]
    fn next_wakeup_covers_every_phase() {
        let config = ClientConfig::for_session("TOKEN").request_timeout(Duration::from_secs(5));
        let mut host = Host { session: Session::new(config), now: Instant::now() };
        // Initial Disconnected(connect_at: None)
        assert_eq!(host.session.next_wakeup(), None);
        // Connecting deadline
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        assert_eq!(host.session.next_wakeup(), Some(host.now + Duration::from_secs(10)));
        // Handshake deadline
        host.session.on_connected(host.now);
        assert_eq!(host.session.next_wakeup(), Some(host.now + Duration::from_secs(10)));
        // Connected: ping interval wakeup
        host.recv(json!({"type": "auth_required"}));
        host.sent();
        host.recv(json!({"type": "auth_ok"}));
        assert_eq!(host.session.next_wakeup(), Some(host.now + Duration::from_secs(30)));
        // Connected with pending request (shorter deadline than ping)
        let _req = host.session.get_states(host.now);
        assert_eq!(host.session.next_wakeup(), Some(host.now + Duration::from_secs(5)));
        // Connected with active ping (pong timeout)
        host.result(1, json!([]));
        host.advance(Duration::from_secs(30));
        assert_eq!(host.session.next_wakeup(), Some(host.now + Duration::from_secs(10)));
        // Terminal: no wakeup
        host.session.stop(host.now);
        assert_eq!(host.session.next_wakeup(), None);
    }

    #[test]
    fn handshake_rejects_bad_json_and_unexpected_frames() {
        let mut host = Host::new();
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.session.on_connected(host.now);
        host.session.on_frame(host.now, "not-json");
        assert!(matches!(host.session.take_connect_error(), Some(Error::Protocol(_))));
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));

        let mut host = Host::new();
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.session.on_connected(host.now);
        host.recv(json!({"type": "unexpected"}));
        assert!(matches!(host.session.take_connect_error(), Some(Error::Protocol(_))));

        let mut host = Host::new();
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.session.on_connected(host.now);
        host.recv(json!({"type": "auth_required"}));
        host.sent();
        host.recv(json!({"type": "something_else"}));
        assert!(matches!(host.session.take_connect_error(), Some(Error::Protocol(_))));
    }

    #[test]
    fn resync_errors_and_malformed_connected_frames_are_handled() {
        let mut host = Host::new();
        host.connect();
        // Malformed JSON, missing id, unknown message type are ignored without disconnecting.
        host.session.on_frame(host.now, "not-json");
        host.recv(json!({"type": "result"}));
        host.recv(json!({"id": 99, "type": "unknown_kind"}));
        assert!(host.session.is_connected());

        // StateOnce rejected by HA
        let mut state_req = host.session.get_state(host.now, "light.kitchen");
        let sent = host.sent();
        let id = sent[0]["id"].as_u64().unwrap();
        host.recv(json!({"id": id, "type": "result", "success": false, "error": {"code": "unknown_error", "message": "boom"}}));
        assert!(matches!(state_req.poll(), Some(Err(Error::Ha { .. }))));

        // Initial Resync rejected by HA still confirms subscription (with unknown baseline)
        let mut sub_req = host.session.subscribe(host.now, Source::entity("light.kitchen"));
        let sent = host.sent();
        let sub_msg_id = sent[0]["id"].as_u64().unwrap();
        host.result(sub_msg_id, Value::Null);
        let sent = host.sent();
        let resync_id = sent[0]["id"].as_u64().unwrap();
        host.recv(json!({"id": resync_id, "type": "result", "success": false, "error": {"code": "unknown_error", "message": "fail"}}));
        let mut events = sub_req.poll().unwrap().unwrap();

        // ResyncBatch rejected by HA after reconnect still delivers Restored
        host.session.on_disconnected(host.now, "drop");
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Interrupted"]);
        host.now += Duration::from_secs(2);
        host.connect();
        let sent = host.sent();
        let resub_id = sent[0]["id"].as_u64().unwrap();
        host.result(resub_id, Value::Null);
        let sent = host.sent();
        let batch_id = sent[0]["id"].as_u64().unwrap();
        host.recv(json!({"id": batch_id, "type": "result", "success": false, "error": {"code": "unknown_error", "message": "batch fail"}}));
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Restored"]);

        // Disconnect while StateOnce and Unsubscribe are in flight
        let mut inflight_state = host.session.get_state(host.now, "light.kitchen");
        let mut inflight_unsub = host.session.unsubscribe(host.now, events.subscription()).unwrap();
        host.sent();
        host.session.on_disconnected(host.now, "drop2");
        assert!(matches!(inflight_state.poll(), Some(Err(Error::ConnectionLost))));
        assert!(matches!(inflight_unsub.poll(), Some(Ok(()))));
    }

    #[test]
    fn boundary_deadlines_and_interrupted_flag_transitions() {
        let config = ClientConfig::for_session("TOKEN")
            .connect_timeout(Duration::from_secs(10))
            .request_timeout(Duration::from_secs(5))
            .ping_interval(Duration::from_secs(30))
            .pong_timeout(Duration::from_secs(10))
            .reconnect_delay(Duration::from_secs(1), Duration::from_secs(1));
        let mut host = Host { session: Session::new(config), now: Instant::now() };

        // Exact connect timeout boundary (`now == deadline`)
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));
        host.advance(Duration::from_secs(10));
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));
        assert_eq!(host.session.connection_state(), ConnectionState::Reconnecting { attempt: 1 });

        // Exact reconnect_at boundary (`now == connect_at`)
        let wake = host.session.next_wakeup().unwrap();
        host.now = wake;
        assert_eq!(host.session.poll_action(host.now), Some(Action::Connect));

        // Offline subscribe starts interrupted; connecting & restoring resets interrupted so a
        // second disconnect emits Interrupted again; held event older than resync is dropped.
        let mut pending = host.session.subscribe(host.now, Source::entity("light.a"));
        let mut events = pending.poll().unwrap().unwrap();
        assert!(pending.poll().is_none());
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Interrupted"]);

        host.session.on_connected(host.now);
        host.recv(json!({"type": "auth_required"}));
        host.sent();
        host.recv(json!({"type": "auth_ok"}));
        let sent = host.sent();
        let resub_id = sent[0]["id"].as_u64().unwrap();
        host.result(resub_id, Value::Null);
        let sent = host.sent();
        let batch_id = sent[0]["id"].as_u64().unwrap();
        host.result(batch_id, Value::Null);
        // Send an older live event while held (lu=4.0 < resync lu=10.0)
        host.recv(json!({"id": resub_id, "type": "event", "event": {
            "variables": {"trigger": {
                "entity_id": "light.a",
                "from_state": {"entity_id": "light.a", "state": "off", "attributes": {}, "last_changed": "1970-01-01T00:00:03Z", "last_updated": "1970-01-01T00:00:03Z"},
                "to_state": {"entity_id": "light.a", "state": "on", "attributes": {}, "last_changed": "1970-01-01T00:00:04Z", "last_updated": "1970-01-01T00:00:04Z"}
            }}
        }}));
        host.recv(json!({"id": batch_id, "type": "event", "event": compressed_state("light.a", "off", 10.0)}));
        // Older held event is suppressed by `or_older: true`; only Restored arrives.
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Restored"]);

        // Exact request timeout boundary (`deadline == now`)
        let mut req = host.session.get_states(host.now);
        host.sent();
        host.advance(Duration::from_secs(5));
        assert!(matches!(req.poll(), Some(Err(Error::Timeout))));

        // Exact pong timeout boundary (`duration_since == pong_timeout`)
        host.advance(Duration::from_secs(25));
        assert_eq!(host.sent()[0]["type"], "ping");
        host.advance(Duration::from_secs(10));
        assert_eq!(host.session.poll_action(host.now), Some(Action::Close));
        assert_eq!(events.drain().map(describe).collect::<Vec<_>>(), ["Interrupted"]);
    }
}
