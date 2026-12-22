use std::time::Instant;

use super::Session;
use super::types::{PendingKind, reply};
use crate::error::Error;
use crate::protocol;

impl Session {
    /// Expires timed-out requests and checks the connection with `ping`.
    pub(super) fn housekeeping(&mut self, now: Instant) {
        self.expire_pending(now);
        self.check_keepalive(now);
    }

    fn expire_pending(&mut self, now: Instant) {
        let expired: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(id, _)| *id)
            .collect();
        let mut retry = Vec::new();
        let mut abandoned = Vec::new();
        for id in expired {
            self.expire_one(id, &mut retry, &mut abandoned);
        }
        for ha_id in abandoned {
            self.unsubscribe_orphan(now, ha_id);
        }
        // A removed subscription may have been the last one the batched read waited for.
        self.send_restore_read(now);
        self.retry_restored_subs(now, retry);
    }

    fn expire_one(&mut self, id: u64, retry: &mut Vec<u64>, abandoned: &mut Vec<u64>) {
        let Some(pending) = self.pending.remove(&id) else { return };
        if !matches!(pending.kind, PendingKind::Request(_) | PendingKind::Unsubscribe { .. }) {
            self.expired_subscribes.insert(id);
        }
        self.expire_pending_kind(pending.kind, retry, abandoned);
    }

    fn expire_pending_kind(&mut self, kind: PendingKind, retry: &mut Vec<u64>, abandoned: &mut Vec<u64>) {
        match kind {
            PendingKind::Request(r) => reply(r, Err(Error::Timeout)),
            PendingKind::StateOnce { responder, .. } => reply(responder, Err(Error::Timeout)),
            PendingKind::Subscribe { sub_id, responder: Some(r) } => {
                self.remove_subscription(sub_id);
                reply(r, Err(Error::Timeout));
            }
            PendingKind::Subscribe { sub_id, responder: None } => {
                self.restoring.remove(&sub_id);
                retry.push(sub_id);
            }
            PendingKind::Resync { sub_id, responder: Some(r), .. } => {
                abandoned.extend(self.remove_subscription(sub_id));
                reply(r, Err(Error::Timeout));
            }
            PendingKind::ResyncBatch { sub_ids } => sub_ids.into_iter().for_each(|id| self.restored(id)),
            PendingKind::Unsubscribe { responder: Some(r), .. } => reply(r, Err(Error::Timeout)),
            PendingKind::Resync { responder: None, .. } | PendingKind::Unsubscribe { responder: None, .. } => {}
        }
    }

    fn retry_restored_subs(&mut self, now: Instant, retry: Vec<u64>) {
        for sub_id in retry {
            let Some(entry) = self.subs.get_mut(&sub_id) else { continue };
            log::warn!("Home Assistant did not confirm restored subscription {sub_id} in time; retrying");
            entry.early.clear();
            let request = entry.request.clone();
            self.send(now, request, PendingKind::Subscribe { sub_id, responder: None });
        }
    }

    fn check_keepalive(&mut self, now: Instant) {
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
