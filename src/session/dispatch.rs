use std::collections::BTreeSet;
use std::time::Instant;

use serde_json::Value;
use serde_json::value::RawValue;

use super::Session;
use super::helpers::{changed, read_compressed};
use super::types::{Pending, PendingKind, SubEntry, SubscribeResponder, null_result, reply};
use crate::error::{Error, HaErrorCode, Result};
use crate::events::{StateChange, SubEvent, SubscriptionStatus};
use crate::protocol::{self, Incoming, Request};
use crate::queue;
use crate::subscription::{Delivery, EntityChanges, SubKind, Subscribed, Subscription};

impl Session {
    /// Delivers `Restored`, followed by the events held during the state re-read.
    pub(super) fn restored(&mut self, sub_id: u64) {
        let Some(entry) = self.subs.get_mut(&sub_id) else { return };
        entry.interrupted = false;
        entry.events.push_status(SubscriptionStatus::Restored);
        for event in entry.held.take().unwrap_or_default() {
            entry.push_entity_event(event, true);
        }
    }

    /// Registers a subscription and starts its consumer. Not yet sent to Home Assistant.
    pub(super) fn add_subscription(&mut self, kind: SubKind, request: Request, delivery: Delivery) -> u64 {
        let sub_id = self.next_sub_id;
        self.next_sub_id += 1;
        let filter = match kind {
            SubKind::EntityState { changes, merge, .. } => {
                queue::Filter { merge, state_only: changes == EntityChanges::State }
            }
            _ => queue::Filter::NONE,
        };
        let subscription = Subscription { id: sub_id, client: self.client_id };
        let (events, rx) = queue::channel(subscription, self.config.subscription_queue_size, filter);
        let stream_rx = match delivery {
            Delivery::Worker(start) => {
                start(rx);
                None
            }
            Delivery::Stream => Some(rx),
        };
        let entry = SubEntry {
            kind,
            request,
            events,
            stream_rx,
            ha_id: None,
            interrupted: false,
            last_state: None,
            held: None,
            early: Vec::new(),
        };
        self.subs.insert(sub_id, entry);
        sub_id
    }

    /// Hands the subscription to its caller. If the caller stopped waiting (timed out or
    /// dropped the future), nobody could ever unsubscribe it, so it is removed; the
    /// returned Home Assistant id, if any, must then be unsubscribed.
    pub(super) fn confirm(&mut self, sub_id: u64, responder: SubscribeResponder) -> Option<u64> {
        let rx = self.subs.get_mut(&sub_id).and_then(|entry| entry.stream_rx.take());
        let subscription = Subscription { id: sub_id, client: self.client_id };
        if responder.send(Ok(Subscribed { subscription, rx })).is_ok() {
            return None;
        }
        log::debug!("Subscription {sub_id} was abandoned by its caller; removing it");
        self.remove_subscription(sub_id)
    }

    /// A subscription that left no longer takes part in the batched state read.
    fn forget_restore(&mut self, sub_id: u64) {
        self.restoring.remove(&sub_id);
        self.restore_acked.retain(|id| *id != sub_id);
    }

    /// Removes a subscription that was never handed out: queued events are discarded and
    /// the callback is not told. Returns its Home Assistant id.
    pub(super) fn remove_subscription(&mut self, sub_id: u64) -> Option<u64> {
        let entry = self.subs.remove(&sub_id)?;
        self.forget_restore(sub_id);
        entry.events.discard();
        let ha_id = entry.ha_id?;
        self.routes.remove(&ha_id);
        Some(ha_id)
    }

    /// Removes a subscription after queueing `status` as its last event.
    /// Returns its Home Assistant id.
    pub(super) fn close_subscription(&mut self, sub_id: u64, status: SubscriptionStatus) -> Option<u64> {
        let entry = self.subs.remove(&sub_id)?;
        self.forget_restore(sub_id);
        entry.events.push_status(status);
        let ha_id = entry.ha_id?;
        self.routes.remove(&ha_id);
        Some(ha_id)
    }

    /// Re-sends every subscription, in creation order, with fresh ids.
    pub(super) fn resubscribe(&mut self, now: Instant) {
        let subs: Vec<(u64, Request)> = self.subs.iter().map(|(id, s)| (*id, s.request.clone())).collect();
        if !subs.is_empty() {
            log::info!("Restoring {} subscription(s)...", subs.len());
        }
        self.restoring = self
            .subs
            .iter()
            .filter(|(_, s)| matches!(s.kind, SubKind::EntityState { .. }))
            .map(|(id, _)| *id)
            .collect();
        self.restore_acked.clear();
        for (sub_id, request) in subs {
            self.send(now, request, PendingKind::Subscribe { sub_id, responder: None });
        }
    }

    /// Once every entity subscription has been re-subscribed (or has left), reads the
    /// current state of all of them with one `subscribe_entities`.
    pub(super) fn send_restore_read(&mut self, now: Instant) {
        if !self.restoring.is_empty() || self.restore_acked.is_empty() {
            return;
        }
        let sub_ids = std::mem::take(&mut self.restore_acked);
        // Several subscriptions may watch the same entity.
        let entity_ids: BTreeSet<&str> = sub_ids
            .iter()
            .filter_map(|id| match &self.subs.get(id)?.kind {
                SubKind::EntityState { entity_id, .. } => Some(entity_id.as_str()),
                _ => None,
            })
            .collect();
        let request = protocol::subscribe_entities(&entity_ids.into_iter().collect::<Vec<_>>());
        self.send(now, request, PendingKind::ResyncBatch { sub_ids });
    }

    pub(super) fn handle_text(&mut self, now: Instant, text: &str) {
        log::trace!("<<< {text}");
        let msg: Incoming = match serde_json::from_str(text) {
            Ok(msg) => msg,
            Err(e) => {
                log::warn!("Ignoring unparsable message from Home Assistant: {e}");
                return;
            }
        };
        let Some(id) = msg.id else {
            log::debug!("Ignoring message without id: {}", msg.msg_type);
            return;
        };
        match msg.msg_type.as_str() {
            "result" => self.handle_result(now, id, decode_result_outcome(msg)),
            "event" => self.handle_event(now, id, msg.event.unwrap_or(Value::Null)),
            "pong" => {
                if self.ping.is_some_and(|(ping_id, _)| ping_id == id) {
                    self.ping = None;
                }
            }
            other => log::debug!("Ignoring message of type '{other}'"),
        }
    }

    fn handle_result(&mut self, now: Instant, id: u64, outcome: Result<Box<RawValue>>) {
        self.process_result(now, id, outcome);
        // The result may have been the last outstanding re-subscription.
        self.send_restore_read(now);
    }

    fn process_result(&mut self, now: Instant, id: u64, outcome: Result<Box<RawValue>>) {
        let Some(pending) = self.pending.remove(&id) else {
            return self.handle_unknown_result(now, id, outcome.is_ok());
        };
        match pending.kind {
            PendingKind::Request(r) => reply(r, outcome),
            PendingKind::Unsubscribe { ha_id, responder } => {
                self.handle_unsubscribe_result(ha_id, responder, outcome);
            }
            PendingKind::Subscribe { sub_id, responder } => {
                self.handle_subscribe_result(now, id, sub_id, responder, pending.deadline, outcome);
            }
            // Acknowledged; the state arrives as the first event.
            kind @ (PendingKind::StateOnce { .. } | PendingKind::Resync { .. } | PendingKind::ResyncBatch { .. })
                if outcome.is_ok() =>
            {
                self.pending.insert(id, Pending { kind, deadline: pending.deadline });
            }
            kind => self.handle_resync_error(now, kind, outcome.err()),
        }
    }

    fn handle_unknown_result(&mut self, now: Instant, id: u64, succeeded: bool) {
        if self.expired_subscribes.remove(&id) && succeeded && !self.orphans.contains(&id) {
            log::debug!("Late acknowledgement of expired subscription request {id}; unsubscribing");
            return self.unsubscribe_orphan(now, id);
        }
        log::debug!("Result for unknown or expired request id {id}");
    }

    fn handle_unsubscribe_result(
        &mut self,
        ha_id: u64,
        responder: Option<tokio::sync::oneshot::Sender<Result<Value>>>,
        outcome: Result<Box<RawValue>>,
    ) {
        // Home Assistant sends nothing more for it after this answer.
        self.orphans.remove(&ha_id);
        match (responder, outcome) {
            (Some(r), outcome) => reply(r, outcome.map(|_| Value::Null)),
            (None, Err(e)) => log::debug!("Unsubscribing {ha_id} failed: {e}"),
            (None, Ok(_)) => {}
        }
    }

    fn handle_subscribe_result(
        &mut self,
        now: Instant,
        id: u64,
        sub_id: u64,
        responder: Option<SubscribeResponder>,
        deadline: Instant,
        outcome: Result<Box<RawValue>>,
    ) {
        match outcome {
            Ok(_) => self.subscription_acknowledged(now, id, sub_id, responder, deadline),
            Err(e) => self.subscription_rejected(sub_id, responder, e),
        }
    }

    fn subscription_rejected(&mut self, sub_id: u64, responder: Option<SubscribeResponder>, err: Error) {
        match responder {
            Some(r) => {
                self.remove_subscription(sub_id);
                reply(r, Err(err));
            }
            None => {
                log::error!("Home Assistant rejected re-subscription {sub_id}: {err}. Dropping it.");
                let (code, message) = match err {
                    Error::Ha { code, message, .. } => (code, message),
                    other => (HaErrorCode::UnknownError, other.to_string()),
                };
                self.close_subscription(sub_id, SubscriptionStatus::Rejected { code, message });
            }
        }
    }

    fn handle_resync_error(&mut self, now: Instant, kind: PendingKind, err: Option<Error>) {
        match kind {
            PendingKind::StateOnce { responder, .. } => {
                if let Some(e) = err {
                    reply(responder, Err(e));
                }
            }
            PendingKind::Resync { sub_id, responder } => {
                if let Some(e) = err {
                    log::warn!("Could not read the state of subscription {sub_id}: {e}");
                }
                if let Some(ha_id) = self.resync_failed(sub_id, false, responder) {
                    self.unsubscribe_orphan(now, ha_id);
                }
            }
            PendingKind::ResyncBatch { sub_ids } => {
                if let Some(e) = err {
                    log::warn!("Could not read the state of the restored entity subscriptions: {e}");
                }
                for sub_id in sub_ids {
                    self.restored(sub_id);
                }
            }
            _ => {}
        }
    }

    /// Completes a state read that produced no usable state. The subscription itself
    /// is active; only the baseline is unknown. Returns a Home Assistant id to unsubscribe.
    fn resync_failed(
        &mut self,
        sub_id: u64,
        restoring: bool,
        responder: Option<SubscribeResponder>,
    ) -> Option<u64> {
        let abandoned = responder.and_then(|r| self.confirm(sub_id, r));
        if restoring {
            self.restored(sub_id);
        }
        abandoned
    }

    fn subscription_acknowledged(
        &mut self,
        now: Instant,
        ha_id: u64,
        sub_id: u64,
        responder: Option<SubscribeResponder>,
        deadline: Instant,
    ) {
        let restoring = responder.is_none();
        let Some(entry) = self.subs.get_mut(&sub_id) else {
            // Unsubscribed while the ack was in flight.
            return self.unsubscribe_orphan(now, ha_id);
        };
        entry.ha_id = Some(ha_id);
        let read = match &entry.kind {
            SubKind::EntityState { entity_id, .. } => Some(protocol::subscribe_entities(&[entity_id])),
            _ => None,
        };
        let early = std::mem::take(&mut entry.early);
        if read.is_some() && restoring {
            // Live events wait until the batched re-read tells what was missed meanwhile.
            entry.held = Some(early);
            self.routes.insert(ha_id, sub_id);
            self.restoring.remove(&sub_id);
            self.restore_acked.push(sub_id);
            return;
        } else if read.is_some() {
            // The baseline read that follows already includes them.
        } else {
            entry.early = early;
        }
        self.routes.insert(ha_id, sub_id);
        match read {
            // Read the entity's state: the baseline now, or what changed while disconnected.
            // Within the subscribe's deadline, so that the caller's timeout covers both steps.
            Some(request) => {
                let kind = PendingKind::Resync { sub_id, responder };
                self.send_until(request, kind, deadline);
            }
            None => self.finish_non_entity_subscribe(now, sub_id, restoring, responder),
        }
    }

    fn finish_non_entity_subscribe(
        &mut self,
        now: Instant,
        sub_id: u64,
        restoring: bool,
        responder: Option<SubscribeResponder>,
    ) {
        if let Some(ha_id) = responder.and_then(|r| self.confirm(sub_id, r)) {
            self.unsubscribe_orphan(now, ha_id);
        }
        if restoring {
            self.restored(sub_id);
        }
        if let Some(entry) = self.subs.get_mut(&sub_id) {
            for event in std::mem::take(&mut entry.early) {
                entry.events.push(event);
            }
        }
    }

    fn handle_event(&mut self, now: Instant, id: u64, payload: Value) {
        if let Some(payload) = self.handle_pending_event(now, id, payload) {
            self.route_subscription_event(now, id, payload);
        }
    }

    /// Handles an event belonging to an in-flight pending request. Returns `Some(payload)`
    /// when the event is not consumed by a pending entry and should be routed normally.
    fn handle_pending_event(&mut self, now: Instant, id: u64, payload: Value) -> Option<Value> {
        match self.pending.get(&id).map(|p| &p.kind) {
            Some(PendingKind::StateOnce { .. }) => {
                if let Some(Pending { kind: PendingKind::StateOnce { entity_id, responder }, .. }) =
                    self.pending.remove(&id)
                {
                    reply(responder, decode_state_once(&payload, &entity_id));
                    self.unsubscribe_orphan(now, id);
                }
                None
            }
            Some(PendingKind::Resync { .. }) => {
                if let Some(Pending { kind: PendingKind::Resync { sub_id, responder }, .. }) = self.pending.remove(&id)
                {
                    if let Some(dropped) = self.apply_resync(sub_id, false, responder, &payload) {
                        self.unsubscribe_orphan(now, dropped);
                    }
                    self.unsubscribe_orphan(now, id);
                }
                None
            }
            Some(PendingKind::ResyncBatch { .. }) => {
                if let Some(Pending { kind: PendingKind::ResyncBatch { sub_ids }, .. }) = self.pending.remove(&id) {
                    for sub_id in sub_ids {
                        self.apply_resync(sub_id, true, None, &payload);
                    }
                    self.unsubscribe_orphan(now, id);
                }
                None
            }
            Some(&PendingKind::Subscribe { sub_id, .. }) => {
                if let Some(entry) = self.subs.get_mut(&sub_id) {
                    let event = entry.kind.convert(payload);
                    entry.early.push(event);
                }
                None
            }
            _ => Some(payload),
        }
    }

    fn route_subscription_event(&mut self, now: Instant, id: u64, payload: Value) {
        let Some(sub_id) = self.routes.get(&id).copied() else {
            // E.g. a subscription whose request timed out but which Home Assistant
            // created anyway. Cancel it once so it stops sending events.
            if !self.orphans.contains(&id) {
                log::debug!("Event for unknown subscription id {id}; unsubscribing");
                self.unsubscribe_orphan(now, id);
            }
            return;
        };
        let Some(entry) = self.subs.get_mut(&sub_id) else { return };
        let event = entry.kind.convert(payload);
        if let Some(held) = &mut entry.held {
            held.push(event);
        } else {
            entry.push_entity_event(event, false);
        }
    }

    /// Handles the state read for an entity subscription: records the baseline, and after
    /// a reconnect reports a change that happened while disconnected, then `Restored`.
    ///
    /// On the initial subscribe (`responder` set), a missing entity fails the subscription.
    /// A returned Home Assistant subscription id (of a failed or abandoned subscription)
    /// must be unsubscribed.
    fn apply_resync(
        &mut self,
        sub_id: u64,
        restoring: bool,
        responder: Option<SubscribeResponder>,
        payload: &Value,
    ) -> Option<u64> {
        let entry = self.subs.get_mut(&sub_id)?;
        let SubKind::EntityState { entity_id, .. } = &entry.kind else { return None };
        let entity_id = entity_id.clone();
        let current = match read_compressed(payload, &entity_id) {
            Ok(state) => state,
            Err(e) => {
                log::warn!("Could not parse the state of {entity_id}: {e}");
                return self.resync_failed(sub_id, restoring, responder);
            }
        };
        if let Some(r) = responder {
            if current.is_none() {
                let ha_id = self.remove_subscription(sub_id);
                let message = format!("Entity '{entity_id}' not found");
                reply(r, Err(Error::ha(HaErrorCode::NotFound, message)));
                return ha_id;
            }
            entry.last_state = Some(current);
            return self.confirm(sub_id, r);
        }
        let missed = restoring && changed(entry.last_state.as_ref().map(Option::as_ref), current.as_ref());
        let old_state = entry.last_state.replace(current.clone()).flatten();
        if missed {
            entry.events.push(SubEvent::StateChanged(Box::new(StateChange { entity_id, old_state, new_state: current })));
        }
        if restoring {
            self.restored(sub_id);
        }
        None
    }
}

fn decode_result_outcome(msg: Incoming) -> Result<Box<RawValue>> {
    if msg.success == Some(true) {
        Ok(msg.result.unwrap_or_else(null_result))
    } else {
        Err(msg
            .error
            .map(Error::from)
            .unwrap_or_else(|| Error::Protocol("request failed without an error message".into())))
    }
}

fn decode_state_once(payload: &Value, entity_id: &str) -> Result<crate::events::State> {
    match read_compressed(payload, entity_id) {
        Ok(Some(state)) => Ok(state),
        Ok(None) => Err(Error::ha(HaErrorCode::NotFound, format!("Entity '{entity_id}' not found"))),
        Err(e) => Err(Error::from(e)),
    }
}
