use std::time::Instant;

use serde::Serialize;
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::sync::oneshot;

use super::Session;
use super::helpers::parse_states;
use super::types::{Pending, PendingKind, PendingSubscription, Phase, Reply, reply};
use crate::error::{Error, Result};
use crate::events::{State, SubscriptionStatus};
use crate::protocol::{self, Request};
use crate::source::Source;
use crate::state::{Domain, Service};
use crate::subscription::{Command, Delivery, Subscription};
use crate::target::Target;

impl Session {
    // --- Commands ---

    /// Handles a command from a user handle: sends it if connected, answers it from the
    /// offline rules otherwise.
    pub(crate) fn handle_command(&mut self, now: Instant, cmd: Command) {
        match self.phase {
            Phase::Connected => self.handle_online_command(now, cmd),
            Phase::Terminal => Self::reject_command(cmd),
            _ => self.handle_offline_command(cmd),
        }
    }

    fn reject_command(cmd: Command) {
        match cmd {
            Command::Request { responder, .. } => drop(responder.send(Err(Error::Stopped))),
            Command::GetStateOnce { responder, .. } => drop(responder.send(Err(Error::Stopped))),
            Command::Subscribe { responder, .. } => drop(responder.send(Err(Error::Stopped))),
            Command::Unsubscribe { responder, .. } => drop(responder.send(Ok(Value::Null))),
        }
    }

    fn handle_offline_command(&mut self, cmd: Command) {
        match cmd {
            Command::Request { responder, .. } => drop(responder.send(Err(Error::NotConnected))),
            Command::GetStateOnce { responder, .. } => drop(responder.send(Err(Error::NotConnected))),
            // Kept and sent with the others once reconnected; starts out `Interrupted`.
            Command::Subscribe { kind, request, delivery, responder } => {
                let sub_id = self.add_subscription(kind, request, delivery);
                self.confirm(sub_id, responder);
                if let Some(entry) = self.subs.get_mut(&sub_id) {
                    entry.interrupted = true;
                    entry.events.push_status(SubscriptionStatus::Interrupted);
                }
            }
            Command::Unsubscribe { id, responder } => {
                self.close_subscription(id, SubscriptionStatus::Unsubscribed);
                reply(responder, Ok(Value::Null));
            }
        }
    }

    /// Queues `request` with the next message id. The pending entry is registered
    /// first so that `end_session` can fail it if the connection is lost before the answer.
    pub(super) fn send(&mut self, now: Instant, request: Request, kind: PendingKind) {
        let deadline = now + self.config.request_timeout;
        self.send_until(request, kind, deadline);
    }

    /// Like [`send`](Self::send), with the deadline of an earlier step of the same operation.
    pub(super) fn send_until(&mut self, request: Request, kind: PendingKind, deadline: Instant) {
        let id = self.next_msg_id;
        self.next_msg_id += 1;
        self.pending.insert(id, Pending { kind, deadline });
        self.send_raw(id, request);
    }

    /// Queues one message for the transport. Writing it is the host's job (and the host
    /// bounds the write: a write that never completes is a dead connection).
    pub(super) fn send_raw(&mut self, id: u64, request: Request) {
        let text = protocol::with_id(id, request);
        log::trace!(">>> {text}");
        self.outbox.push_back(text);
    }

    /// Unsubscribes from a server-side subscription we no longer route.
    pub(super) fn unsubscribe_orphan(&mut self, now: Instant, ha_id: u64) {
        self.unsubscribe_server(now, ha_id, None);
    }

    pub(super) fn unsubscribe_server(&mut self, now: Instant, ha_id: u64, responder: Option<oneshot::Sender<Result<Value>>>) {
        // Events already in flight for it are ignored until Home Assistant confirms.
        self.orphans.insert(ha_id);
        self.send(now, protocol::unsubscribe(ha_id), PendingKind::Unsubscribe { ha_id, responder });
    }

    fn handle_online_command(&mut self, now: Instant, cmd: Command) {
        match cmd {
            // The caller gave up while the command was queued: it has reported a timeout, so the
            // request must not take effect afterwards (a service call would run unseen).
            Command::Request { responder, .. } if responder.is_closed() => {}
            Command::GetStateOnce { responder, .. } if responder.is_closed() => {}
            Command::Request { request, responder } => {
                self.send(now, request, PendingKind::Request(responder));
            }
            Command::GetStateOnce { entity_id, responder } => {
                let request = protocol::subscribe_entities(&[&entity_id]);
                self.send(now, request, PendingKind::StateOnce { entity_id, responder });
            }
            // The caller gave up while the command was queued.
            Command::Subscribe { responder, .. } if responder.is_closed() => {}
            Command::Subscribe { kind, request, delivery, responder } => {
                let sub_id = self.add_subscription(kind, request.clone(), delivery);
                self.send(now, request, PendingKind::Subscribe { sub_id, responder: Some(responder) });
            }
            Command::Unsubscribe { id, responder } => {
                match self.close_subscription(id, SubscriptionStatus::Unsubscribed) {
                    Some(ha_id) => self.unsubscribe_server(now, ha_id, Some(responder)),
                    // Not yet acknowledged: `handle_result` unsubscribes once the ack arrives.
                    None => reply(responder, Ok(Value::Null)),
                }
            }
        }
        self.send_restore_read(now);
    }

    // --- Requests and subscriptions for the embedder ---

    /// Sends any WebSocket command and returns its raw `result` later. An escape hatch for
    /// commands this crate has no method for. `request` must serialize to a JSON object
    /// with a string `type` and without `id`; it must not be `auth`, `unsubscribe_events`
    /// or create a subscription (use [`subscribe`](Self::subscribe) with
    /// [`Source::raw`]); otherwise [`Error::InvalidInput`]. Decode the result with
    /// `serde_json::from_str(raw.get())`.
    pub fn command(&mut self, now: Instant, request: impl Serialize) -> Result<Reply<Box<RawValue>>> {
        Ok(self.request(now, protocol::user_command(request)?))
    }

    fn request(&mut self, now: Instant, request: Request) -> Reply<Box<RawValue>> {
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::Request { request, responder });
        Reply::new(rx, Ok)
    }

    /// Fetches the state of all entities (entities whose state cannot be parsed are skipped).
    pub fn get_states(&mut self, now: Instant) -> Reply<Vec<State>> {
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::Request { request: protocol::get_states(), responder });
        Reply::new(rx, |raw: Box<RawValue>| parse_states(&raw))
    }

    /// Fetches the state of one entity; [`Error::Ha`] with code `not_found` if it does not exist.
    pub fn get_state(&mut self, now: Instant, entity_id: &str) -> Reply<State> {
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::GetStateOnce { entity_id: entity_id.to_string(), responder });
        Reply::new(rx, Ok)
    }

    /// Fetches the services of all domains (`get_services`) as JSON.
    pub fn get_services(&mut self, now: Instant) -> Reply<Value> {
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::Request { request: serde_json::json!({"type": "get_services"}), responder });
        Reply::new(rx, |raw: Box<RawValue>| Ok(serde_json::from_str(raw.get())?))
    }

    /// Calls a Home Assistant service; see `HAClient::call_service` for the arguments.
    /// [`Error::InvalidInput`] if `data` is not a JSON object (or `()`).
    pub fn call_service(
        &mut self,
        now: Instant,
        domain: impl Into<Domain>,
        service: impl Into<Service>,
        target: impl Into<Target>,
        data: impl Serialize,
    ) -> Result<Reply<()>> {
        let request = protocol::service_request(&domain.into(), &service.into(), &target.into(), data, false)?;
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::Request { request, responder });
        Ok(Reply::new(rx, |_: Box<RawValue>| Ok(())))
    }

    /// Subscribes to `source`. Works while offline too: the subscription is accepted at once,
    /// starts `Interrupted` and is sent after the next connection. See [`PendingSubscription`].
    pub fn subscribe<T>(&mut self, now: Instant, source: Source<T>) -> PendingSubscription<T> {
        let Source { kind, request, convert } = source;
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::Subscribe { kind, request, delivery: Delivery::Stream, responder });
        PendingSubscription { rx, convert, done: false }
    }

    /// Cancels a subscription. Events already queued are still delivered, followed by
    /// [`SubscriptionStatus::Unsubscribed`]. [`Error::InvalidInput`] for a subscription of
    /// another session.
    pub fn unsubscribe(&mut self, now: Instant, subscription: &Subscription) -> Result<Reply<()>> {
        if subscription.client != self.client_id {
            return Err(Error::InvalidInput(format!("subscription {} belongs to another client", subscription.id)));
        }
        let (responder, rx) = oneshot::channel();
        self.handle_command(now, Command::Unsubscribe { id: subscription.id, responder });
        Ok(Reply::new(rx, |_: Value| Ok(())))
    }
}

