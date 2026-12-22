use std::time::Instant;

use serde_json::Value;
use serde_json::value::RawValue;
use tokio::sync::oneshot;

use super::helpers::covered;
use crate::error::{Error, Result};
use crate::events::{State, SubEvent, Update};
use crate::protocol::Request;
use crate::queue::{QueueRx, QueueTx, TryRecvError};
use crate::source::into_update;
use crate::subscription::{SubKind, Subscribed, Subscription};

/// Connection status of an `HAClient`, see `HAClient::watch_connection_state`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionState {
    /// The first connection has not been established yet (`HAClient::connect_lazy`).
    /// Requests fail with [`Error::NotConnected`]; subscriptions are accepted and start
    /// `Interrupted`. A failed first attempt continues as `Reconnecting`.
    Connecting,
    /// Connected and authenticated. After a reconnect, subscriptions are re-sent at this
    /// point; each one is active again once it reports [`SubscriptionStatus::Restored`].
    Connected,
    /// The connection was lost; requests fail with [`Error::NotConnected`] until it is back.
    /// `attempt` counts reconnects since the last session that stayed up (for the longest
    /// backoff delay, at most a minute), so a connection that keeps dropping right after
    /// connecting backs off instead of retrying at the shortest delay.
    Reconnecting { attempt: u32 },
    /// Home Assistant rejected the token (while connecting or reconnecting). Terminal.
    AuthFailed(String),
    /// The client was stopped. Terminal.
    Stopped,
}

impl ConnectionState {
    /// `true` for states the client never leaves.
    pub fn is_terminal(&self) -> bool {
        matches!(self, ConnectionState::AuthFailed(_) | ConnectionState::Stopped)
    }
}


/// What the embedder must do with the transport, from [`Session::poll_action`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Action {
    /// Open a WebSocket to Home Assistant, then call [`Session::on_connected`] (or
    /// [`Session::on_disconnected`] if opening fails). Returned when the first connection
    /// is due, and again after each backoff delay.
    Connect,
    /// Drop the current WebSocket (or abandon the attempt to open one). The session has
    /// already treated the connection as ended and schedules the reconnect itself, so
    /// there is no need to call [`Session::on_disconnected`] afterwards (it is harmless).
    /// Always handled before the next [`Action::Connect`].
    Close,
}

pub(super) enum HandshakeStage {
    /// Waiting for Home Assistant's `auth_required`.
    AwaitAuthRequired,
    /// `auth` sent; waiting for `auth_ok` or `auth_invalid`.
    AwaitAuthOk,
}

pub(super) enum Phase {
    /// No transport. `connect_at` is when the next connect is due; `None`: now.
    Disconnected { connect_at: Option<Instant> },
    /// `Action::Connect` was handed out; waiting for `on_connected`.
    Connecting { deadline: Instant },
    Handshake { stage: HandshakeStage, deadline: Instant },
    Connected,
    /// Stopped or authentication failed. Never left.
    Terminal,
}

/// Answers a `Subscribe` command once the subscription is established.
pub(super) type SubscribeResponder = oneshot::Sender<Result<Subscribed>>;

pub(super) struct SubEntry {
    pub(super) kind: SubKind,
    pub(super) request: Request,
    /// Feeds the subscription's consumer (a worker task or a [`SessionEvents`]).
    pub(super) events: QueueTx,
    /// The receiving end of a stream subscription, until `confirm` hands it to the caller.
    pub(super) stream_rx: Option<QueueRx>,
    /// Message id of the subscription on the current connection, once acknowledged.
    pub(super) ha_id: Option<u64>,
    /// `Interrupted` was delivered and `Restored` not yet.
    pub(super) interrupted: bool,
    /// Last state seen by an entity subscription, to detect changes missed while disconnected.
    /// `None` until known; `Some(None)` while the entity does not exist (it was removed).
    pub(super) last_state: Option<Option<State>>,
    /// Events of an entity subscription that arrive while its state is re-read after a
    /// reconnect. Delivered after `Restored`, without those the re-read already covers.
    pub(super) held: Option<Vec<SubEvent>>,
    /// Events that arrived before Home Assistant acknowledged the subscription (it sends a
    /// template's first render this way). Delivered once the subscription is confirmed.
    pub(super) early: Vec<SubEvent>,
}

pub(super) fn null_result() -> Box<RawValue> {
    Box::<RawValue>::default()
}

pub(super) fn reply<T>(tx: oneshot::Sender<T>, val: T) {
    if tx.send(val).is_err() {
        log::trace!("Caller dropped response channel before reply");
    }
}

pub(super) enum PendingKind {
    Request(oneshot::Sender<Result<Box<RawValue>>>),
    /// `responder` is `None` for re-subscriptions after a reconnect.
    Subscribe {
        sub_id: u64,
        responder: Option<SubscribeResponder>,
    },
    /// `subscribe_entities` used to read one state; answered by the first event.
    StateOnce {
        entity_id: String,
        responder: oneshot::Sender<Result<State>>,
    },
    /// Reads the baseline state of an entity subscription made while connected.
    /// `responder` is answered only after this read, so a missing entity is an error.
    Resync {
        sub_id: u64,
        responder: Option<SubscribeResponder>,
    },
    /// One `subscribe_entities` for all entity subscriptions restored after a reconnect;
    /// reports what each missed, then `Restored`.
    ResyncBatch {
        sub_ids: Vec<u64>,
    },
    /// `unsubscribe_events` of `ha_id`; `responder` is `None` for internal cleanups.
    Unsubscribe {
        ha_id: u64,
        responder: Option<oneshot::Sender<Result<Value>>>,
    },
}

pub(super) struct Pending {
    pub(super) kind: PendingKind,
    pub(super) deadline: Instant,
}

/// The result of a one-shot request, available later. Poll it on a following tick.
///
/// Dropping a `Reply` before the request was handed to the session cancels it; once sent,
/// the answer is simply discarded.
#[must_use = "poll the reply to learn the result"]
pub struct Reply<T> {
    poll: Box<dyn FnMut() -> Option<Result<T>> + Send>,
    pub(super) done: bool,
}

impl<T> Reply<T> {
    pub(super) fn new<R: Send + 'static>(
        mut rx: oneshot::Receiver<Result<R>>,
        map: impl Fn(R) -> Result<T> + Send + 'static,
    ) -> Self {
        let poll = move || match rx.try_recv() {
            Ok(result) => Some(result.and_then(&map)),
            Err(oneshot::error::TryRecvError::Empty) => None,
            // The session ended without answering.
            Err(oneshot::error::TryRecvError::Closed) => Some(Err(Error::Stopped)),
        };
        Self { poll: Box::new(poll), done: false }
    }

    /// The result, once there is one (`None`: not yet). Each reply yields its result once;
    /// polling again returns `None`.
    ///
    /// Failures are the same as for the `async` client: [`Error::NotConnected`] if the
    /// session is not connected, [`Error::Timeout`] after the request timeout,
    /// [`Error::ConnectionLost`] if the connection drops first, [`Error::Ha`] for an error
    /// reply, [`Error::Stopped`] after [`Session::stop`].
    pub fn poll(&mut self) -> Option<Result<T>> {
        if self.done {
            return None;
        }
        let result = (self.poll)();
        self.done = result.is_some();
        result
    }
}

impl<T> std::fmt::Debug for Reply<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reply").field("done", &self.done).finish()
    }
}

/// A subscription that Home Assistant has not acknowledged yet, from [`Session::subscribe`].
///
/// Keep it until [`poll`](Self::poll) yields; dropping it earlier abandons the
/// subscription (it is removed and, if already sent, cancelled).
#[must_use = "poll to learn whether the subscription was established"]
pub struct PendingSubscription<T> {
    pub(super) rx: oneshot::Receiver<Result<Subscribed>>,
    pub(super) convert: fn(SubEvent) -> Option<T>,
    pub(super) done: bool,
}

impl<T> PendingSubscription<T> {
    /// The established subscription, or why it failed (`None`: not acknowledged yet).
    /// While the session is offline the subscription is accepted at once, starting
    /// `Interrupted`, and is sent after the next connection.
    pub fn poll(&mut self) -> Option<Result<SessionEvents<T>>> {
        if self.done {
            return None;
        }
        let result = match self.rx.try_recv() {
            Ok(Ok(Subscribed { subscription, rx: Some(rx) })) => Ok(SessionEvents { subscription, rx, convert: self.convert }),
            Ok(Ok(Subscribed { rx: None, .. })) => Err(Error::Stopped),
            Ok(Err(e)) => Err(e),
            Err(oneshot::error::TryRecvError::Empty) => return None,
            Err(oneshot::error::TryRecvError::Closed) => Err(Error::Stopped),
        };
        self.done = true;
        Some(result)
    }
}

/// The updates of an established subscription, drained synchronously.
///
/// Yields data events and status changes ([`Update::Status`]: `Interrupted`, `Restored`,
/// `Rejected`, `Lagged`, `Unsubscribed`, `Closed`) in order, like a callback would receive
/// them. Merging and the queue limit work as for callbacks
/// ([`ClientConfig::subscription_queue_size`]). It does not unsubscribe when dropped: call
/// [`Session::unsubscribe`].
pub struct SessionEvents<T> {
    subscription: Subscription,
    rx: QueueRx,
    pub(super) convert: fn(SubEvent) -> Option<T>,
}

impl<T> SessionEvents<T> {
    /// The subscription, for [`Session::unsubscribe`].
    pub fn subscription(&self) -> &Subscription {
        &self.subscription
    }

    /// The next update, or `None` if nothing is waiting right now.
    pub fn try_next(&mut self) -> Option<Update<T>> {
        loop {
            match self.rx.try_recv() {
                Ok(event) => {
                    if let Some(update) = into_update(self.convert, event, self.subscription.id) {
                        return Some(update);
                    }
                }
                Err(TryRecvError::Empty | TryRecvError::Closed) => return None,
            }
        }
    }

    /// An iterator over the updates waiting now.
    pub fn drain(&mut self) -> impl Iterator<Item = Update<T>> + '_ {
        std::iter::from_fn(move || self.try_next())
    }

    /// `true` once the subscription ended (`Closed`, `Unsubscribed` or `Rejected` was
    /// delivered) and everything was drained: nothing will ever arrive.
    pub fn is_finished(&self) -> bool {
        self.rx.is_finished()
    }
}


impl SubEntry {
    /// Queues an event, tracking `last_state` for entity subscriptions. A state change
    /// that `last_state` already includes is skipped: the same update (seen by both the
    /// state re-read and the trigger) or, with `or_older`, an earlier one.
    pub(super) fn push_entity_event(&mut self, event: SubEvent, or_older: bool) {
        if let (SubKind::EntityState { .. }, SubEvent::StateChanged(change)) = (&self.kind, &event) {
            if covered(self.last_state.as_ref().and_then(Option::as_ref), change.new_state.as_ref(), or_older) {
                return;
            }
            self.last_state = Some(change.new_state.clone());
        }
        self.events.push(event);
    }
}

