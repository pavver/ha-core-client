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
            "result" => {
                let outcome = if msg.success == Some(true) {
                    Ok(msg.result.unwrap_or_else(null_result))
                } else {
                    Err(msg.error.map(Error::from).unwrap_or_else(|| {
                        Error::Protocol("request failed without an error message".into())
                    }))
                };
                self.handle_result(now, id, outcome)
            }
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
            if self.expired_subscribes.remove(&id) && outcome.is_ok() && !self.orphans.contains(&id) {
                log::debug!("Late acknowledgement of expired subscription request {id}; unsubscribing");
                return self.unsubscribe_orphan(now, id);
            }
            log::debug!("Result for unknown or expired request id {id}");
            return;
        };
        match pending.kind {
            PendingKind::Request(r) => reply(r, outcome),
            PendingKind::Unsubscribe { ha_id, responder } => {
                // Home Assistant sends nothing more for it after this answer.
                self.orphans.remove(&ha_id);
                match (responder, outcome) {
                    (Some(r), outcome) => reply(r, outcome.map(|_| Value::Null)),
                    (None, Err(e)) => log::debug!("Unsubscribing {ha_id} failed: {e}"),
                    (None, Ok(_)) => {}
                }
            }
            PendingKind::Subscribe { sub_id, responder } => match outcome {
                Ok(_) => self.subscription_acknowledged(now, id, sub_id, responder, pending.deadline),
                Err(e) => match responder {
                    Some(r) => {
                        self.remove_subscription(sub_id);
                        reply(r, Err(e));
                    }
                    None => {
                        log::error!("Home Assistant rejected re-subscription {sub_id}: {e}. Dropping it.");
                        let (code, message) = match e {
                            Error::Ha { code, message, .. } => (code, message),
                            other => (HaErrorCode::UnknownError, other.to_string()),
                        };
                        self.close_subscription(sub_id, SubscriptionStatus::Rejected { code, message });
                    }
                },
            },
            // Acknowledged; the state arrives as the first event.
            kind @ (PendingKind::StateOnce { .. } | PendingKind::Resync { .. } | PendingKind::ResyncBatch { .. })
                if outcome.is_ok() =>
            {
                self.pending.insert(id, Pending { kind, deadline: pending.deadline });
            }
            PendingKind::StateOnce { responder, .. } => {
                if let Err(e) = outcome {
                    reply(responder, Err(e));
                }
            }
            PendingKind::Resync { sub_id, responder } => {
                if let Err(e) = outcome {
                    log::warn!("Could not read the state of subscription {sub_id}: {e}");
                }
                if let Some(ha_id) = self.resync_failed(sub_id, false, responder) {
                    self.unsubscribe_orphan(now, ha_id);
                }
            }
            PendingKind::ResyncBatch { sub_ids } => {
                if let Err(e) = outcome {
                    log::warn!("Could not read the state of the restored entity subscriptions: {e}");
                }
                for sub_id in sub_ids {
                    self.restored(sub_id);
                }
            }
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
            None => {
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
        }
    }

    fn handle_event(&mut self, now: Instant, id: u64, payload: Value) {
        match self.pending.get(&id).map(|p| &p.kind) {
            Some(PendingKind::StateOnce { .. }) => {
                let Some(Pending { kind: PendingKind::StateOnce { entity_id, responder }, .. }) =
                    self.pending.remove(&id)
                else {
                    unreachable!()
                };
                let state = match read_compressed(&payload, &entity_id) {
                    Ok(Some(state)) => Ok(state),
                    Ok(None) => Err(Error::ha(HaErrorCode::NotFound, format!("Entity '{entity_id}' not found"))),
                    Err(e) => Err(Error::from(e)),
                };
                reply(responder, state);
                return self.unsubscribe_orphan(now, id);
            }
            Some(PendingKind::Resync { .. }) => {
                let Some(Pending { kind: PendingKind::Resync { sub_id, responder }, .. }) = self.pending.remove(&id)
                else {
                    unreachable!()
                };
                if let Some(dropped) = self.apply_resync(sub_id, false, responder, &payload) {
                    self.unsubscribe_orphan(now, dropped);
                }
                return self.unsubscribe_orphan(now, id);
            }
            Some(PendingKind::ResyncBatch { .. }) => {
                let Some(Pending { kind: PendingKind::ResyncBatch { sub_ids }, .. }) = self.pending.remove(&id) else {
                    unreachable!()
                };
                for sub_id in sub_ids {
                    self.apply_resync(sub_id, true, None, &payload);
                }
                return self.unsubscribe_orphan(now, id);
            }
            Some(&PendingKind::Subscribe { sub_id, .. }) => {
                if let Some(entry) = self.subs.get_mut(&sub_id) {
                    let event = entry.kind.convert(payload);
                    entry.early.push(event);
                }
                return;
            }
            _ => {}
        }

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

    /// Expires timed-out requests and checks the connection with `ping`.
    pub(super) fn housekeeping(&mut self, now: Instant) {
        let expired: Vec<u64> = self.pending.iter().filter(|(_, p)| p.deadline <= now).map(|(id, _)| *id).collect();
        let mut retry = Vec::new();
        let mut abandoned = Vec::new();
        for id in expired {
            let Some(pending) = self.pending.remove(&id) else { continue };
            if !matches!(pending.kind, PendingKind::Request(_) | PendingKind::Unsubscribe { .. }) {
                self.expired_subscribes.insert(id);
            }
            match pending.kind {
                PendingKind::Request(r) => reply(r, Err(Error::Timeout)),
                PendingKind::StateOnce { responder, .. } => reply(responder, Err(Error::Timeout)),
                PendingKind::Subscribe { sub_id, responder: Some(r) } => {
                    self.remove_subscription(sub_id);
                    reply(r, Err(Error::Timeout));
                }
                // Retried on this connection rather than by reconnecting, which would
                // interrupt every other subscription too. Should Home Assistant still
                // accept the old request, it is unsubscribed (`expired_subscribes`).
                // The batched state read of the other restored entity subscriptions does not
                // wait for it: it gets its own once acknowledged.
                PendingKind::Subscribe { sub_id, responder: None } => {
                    self.restoring.remove(&sub_id);
                    retry.push(sub_id);
                }
                PendingKind::Resync { sub_id, responder: Some(r), .. } => {
                    abandoned.extend(self.remove_subscription(sub_id));
                    reply(r, Err(Error::Timeout));
                }
                PendingKind::Resync { responder: None, .. } => {}
                PendingKind::ResyncBatch { sub_ids } => {
                    for sub_id in sub_ids {
                        self.restored(sub_id);
                    }
                }
                PendingKind::Unsubscribe { responder, .. } => {
                    if let Some(r) = responder {
                        reply(r, Err(Error::Timeout));
                    }
                }
            }
        }
        for ha_id in abandoned {
            self.unsubscribe_orphan(now, ha_id);
        }
        // A removed subscription may have been the last one the batched read waited for.
        self.send_restore_read(now);
        for sub_id in retry {
            let Some(entry) = self.subs.get_mut(&sub_id) else { continue };
            log::warn!("Home Assistant did not confirm restored subscription {sub_id} in time; retrying");
            entry.early.clear();
            let request = entry.request.clone();
            self.send(now, request, PendingKind::Subscribe { sub_id, responder: None });
        }

        let config = &self.config;
        let last_rx = self.last_rx.unwrap_or(now);
        match self.ping {
            Some((_, sent)) if now.duration_since(sent) >= config.pong_timeout => {
                let reason = format!("no pong within {:?}", config.pong_timeout);
                self.connection_ended(now, &reason, true);
            }
            None if now.duration_since(last_rx) >= config.ping_interval => {
                let id = self.next_msg_id;
                self.next_msg_id += 1;
                self.ping = Some((id, now));
                self.send_raw(id, protocol::ping());
            }
            _ => {}
        }
    }

}
