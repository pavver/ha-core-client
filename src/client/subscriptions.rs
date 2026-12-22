use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use log::debug;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use super::HAClient;
use crate::events::{BusEvent, ServiceCall, Silence, StateChange, TemplateUpdate, TriggerFired, Update};
use crate::runner::Worker;
use crate::source::into_update;
use crate::subscription::{Command, Delivery, EventCallback};
#[cfg(doc)]
use crate::SubscriptionStatus;
use crate::{CallbackResult, EntityChanges, Error, EventStream, Result, Source, Subscription, triggers};

impl HAClient {
    // --- Subscriptions ---

    /// Subscribes to `source` and runs `callback` for each [`Update`]: data events as
    /// [`Update::Event`], changes of the subscription itself (connection lost, restored, …)
    /// as [`Update::Status`]. Callbacks of one subscription run one after another, in order.
    /// The convenience methods (`subscribe_entity`, `subscribe_trigger`, …) are shortcuts.
    ///
    /// While the client is reconnecting, subscribing succeeds right away: the subscription
    /// starts with `SubscriptionStatus::Interrupted` and is sent once the connection is back
    /// (`Restored`, or `Rejected` if Home Assistant refuses it). The existence check of
    /// `subscribe_entity` is skipped in that case.
    ///
    /// A callback keeps whatever it captures alive for as long as the subscription exists.
    /// It receives its own [`HAClient`] while it runs, so it does not need to capture one; if
    /// it must call Home Assistant from elsewhere, capture a [`WeakClient`], otherwise
    /// dropping the last user handle no longer stops the client.
    pub async fn subscribe<T, F, Fut>(&self, source: Source<T>, callback: F) -> Result<Subscription>
    where
        T: Send + 'static,
        F: Fn(HAClient, Update<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        debug!("Subscribing: {}", source.request);
        let Source { kind, request, convert } = source;
        // The conversion runs in the subscription's worker, not in the runner.
        let callback: EventCallback = Arc::new(move |client, event, sub_id| match into_update(convert, event, sub_id) {
            Some(update) => Box::pin(callback(client, update)),
            None => Box::pin(std::future::ready(Ok(()))),
        });
        let weak_tx = self.cmd_tx.downgrade();
        let shared = self.shared.clone();
        let delivery = Delivery::Worker(Box::new(move |rx| {
            tokio::spawn(Worker::new(rx, callback, weak_tx, shared).run());
        }));
        let subscribed = self.call(|responder| Command::Subscribe { kind, request, delivery, responder }).await?;
        Ok(subscribed.subscription)
    }

    /// Subscribes to `source` and returns its updates as a [`Stream`](futures_util::Stream),
    /// instead of running a callback. Behaves like [`subscribe`](Self::subscribe) otherwise.
    ///
    /// ```no_run
    /// # use ha_core_client::{HAClient, Source, Update};
    /// # use futures_util::StreamExt;
    /// # async fn example(client: HAClient) -> ha_core_client::Result<()> {
    /// let mut stream = client.stream(Source::entity("sensor.temperature")).await?;
    /// while let Some(update) = stream.next().await {
    ///     if let Update::Event(change) = update {
    ///         println!("{} -> {:?}", change.entity_id, change.new_state.map(|s| s.state));
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The stream holds a handle to the client (so it keeps it running) and unsubscribes when
    /// dropped. See [`EventStream`].
    pub async fn stream<T: Send + 'static>(&self, source: Source<T>) -> Result<EventStream<T>> {
        debug!("Subscribing (stream): {}", source.request);
        let Source { kind, request, convert } = source;
        let subscribed =
            self.call(|responder| Command::Subscribe { kind, request, delivery: Delivery::Stream, responder }).await?;
        let rx = subscribed.rx.ok_or(Error::Stopped)?;
        Ok(EventStream::new(self.clone(), subscribed.subscription, rx, convert))
    }

    /// Subscribes to changes of one entity (state and attributes).
    ///
    /// The callback receives [`StateChange`]s. Filtering happens in Home Assistant,
    /// so only this entity's changes are transferred. Callbacks of one subscription run
    /// one after another, in order.
    ///
    /// Fails with [`Error::Ha`] (code `not_found`) if the entity does not exist, which
    /// catches typos. To wait for an entity that does not exist yet, use
    /// [`subscribe_trigger`](Self::subscribe_trigger) with a [`StateTrigger`](triggers::StateTrigger) instead.
    ///
    /// After a reconnect the entity's state is re-read: if it changed while disconnected,
    /// the callback gets one `StateChange` from the last known to the current state,
    /// followed by [`Update::Status`] with [`SubscriptionStatus::Restored`].
    ///
    /// Same as [`subscribe_entity_with`](Self::subscribe_entity_with) with [`EntityChanges::Any`].
    pub async fn subscribe_entity<F, Fut>(&self, entity_id: &str, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<StateChange>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::entity(entity_id), callback).await
    }

    /// Like [`subscribe_entity`](Self::subscribe_entity), choosing which updates arrive:
    /// [`EntityChanges::State`] for changes of the state only, [`EntityChanges::Any`] for
    /// attribute updates too.
    pub async fn subscribe_entity_with<F, Fut>(
        &self,
        entity_id: &str,
        changes: EntityChanges,
        callback: F,
    ) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<StateChange>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::entity_with(entity_id, changes), callback).await
    }

    /// Subscribes to every state change in the system (the `state_changed` bus event).
    /// Prefer [`subscribe_entity`](Self::subscribe_entity) for single entities: this one
    /// transfers all of them, and has no existence check, resync after reconnects or merging.
    pub async fn subscribe_state_changes<F, Fut>(&self, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<StateChange>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::state_changes(), callback).await
    }

    /// Subscribes to bus events of one type (custom events, …), delivered as [`BusEvent`]s.
    ///
    /// `state_changed` and `call_service` are not special-cased here; use
    /// [`subscribe_state_changes`](Self::subscribe_state_changes) and
    /// [`subscribe_service_calls`](Self::subscribe_service_calls) for typed events.
    pub async fn subscribe_events<F, Fut>(&self, event_type: &str, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<BusEvent>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::events(event_type), callback).await
    }

    /// Subscribes to all `call_service` events on the Home Assistant event bus.
    pub async fn subscribe_service_calls<F, Fut>(&self, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<ServiceCall>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::service_calls(), callback).await
    }

    /// Subscribes to a Home Assistant trigger. The callback receives [`TriggerFired`]s.
    ///
    /// Accepts a [`triggers::Trigger`] or any of its platform structs, e.g.
    /// `StateTrigger::new("binary_sensor.door").to(HaState::On).for_duration(..)`.
    ///
    /// Fails with [`Error::Ha`] if Home Assistant rejects the trigger configuration.
    pub async fn subscribe_trigger<F, Fut>(
        &self,
        trigger: impl Into<triggers::Trigger>,
        callback: F,
    ) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<TriggerFired>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::trigger(trigger), callback).await
    }

    /// Subscribes to several triggers at once; any of them fires the callback. Give each
    /// platform an `.id(..)` and read [`TriggerFired::id`] to tell them apart.
    ///
    /// Fails with [`Error::Ha`] if Home Assistant rejects a trigger configuration.
    pub async fn subscribe_triggers<I, T, F, Fut>(&self, triggers: I, callback: F) -> Result<Subscription>
    where
        I: IntoIterator<Item = T>,
        T: Into<triggers::Trigger>,
        F: Fn(HAClient, Update<TriggerFired>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::triggers(triggers), callback).await
    }

    /// Subscribes to a trigger given as raw JSON, for trigger platforms and options
    /// not modelled by [`triggers::Trigger`].
    ///
    /// Fails with [`Error::InvalidInput`] if `trigger` is not a JSON object.
    pub async fn subscribe_trigger_raw<F, Fut>(&self, trigger: Value, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<TriggerFired>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::trigger_raw(trigger)?, callback).await
    }

    /// Subscribes with an arbitrary subscribe-style command; the callback receives each
    /// `event` payload unchanged. See [`Source::raw`] for the rules `request` must follow.
    ///
    /// Fails with [`Error::InvalidInput`] if `request` is not acceptable.
    pub async fn subscribe_raw<F, Fut>(&self, request: Value, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::raw(request)?, callback).await
    }

    /// Subscribes to a template rendered by Home Assistant. The callback receives
    /// [`TemplateUpdate::Rendered`] with the current result right after subscribing, then
    /// each time the result changes, and [`TemplateUpdate::RenderError`] if a later render fails.
    ///
    /// Home Assistant re-renders when a referenced entity changes, and at the start of
    /// every minute if the template uses `now()`. Results are parsed like in automations
    /// (`"{{ 1 + 1 }}"` gives the number `2`). A syntax error fails the subscription with
    /// [`Error::Ha`]; a render that fails (`{{ 1 / 0 }}`) arrives as `RenderError`.
    ///
    /// After a reconnect the template is rendered again, so the current result follows
    /// [`SubscriptionStatus::Restored`], also if it did not change.
    pub async fn subscribe_template<F, Fut>(&self, template: &str, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<TemplateUpdate>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::template(template), callback).await
    }

    /// Like [`subscribe_template`](Self::subscribe_template), decoding each result into `T`
    /// (`f64`, `bool`, `String`, a struct, …). A result that does not fit arrives as
    /// [`TemplateUpdate::DecodeError`].
    pub async fn subscribe_template_as<T, F, Fut>(&self, template: &str, callback: F) -> Result<Subscription>
    where
        T: DeserializeOwned + Send + 'static,
        F: Fn(HAClient, Update<TemplateUpdate<T>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::template_as::<T>(template), callback).await
    }

    /// Watches whether an entity keeps reporting: the callback receives [`Silence`]
    /// with `silent: true` once it has not reported for longer than `max_silence`, and
    /// `silent: false` when it reports again. The current value arrives right after
    /// subscribing and after every reconnect (following `Restored`).
    ///
    /// A report counts even if the value did not change (`last_reported`), which a state
    /// subscription cannot see. The check runs in Home Assistant, on its clock, when the
    /// entity changes and at the start of every minute, so `silent: true` comes up to a
    /// minute late, and so does `silent: false` when the entity resumes with an unchanged
    /// value. An entity that does not exist (or was removed) is silent.
    ///
    /// Fails with [`Error::InvalidInput`] for a malformed entity id.
    pub async fn watch_silence<F, Fut>(&self, entity_id: &str, max_silence: Duration, callback: F) -> Result<Subscription>
    where
        F: Fn(HAClient, Update<Silence>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = CallbackResult> + Send + 'static,
    {
        self.subscribe(Source::silence(entity_id, max_silence)?, callback).await
    }

    /// Cancels a subscription. Events already queued for its callback are still delivered,
    /// followed by [`SubscriptionStatus::Unsubscribed`].
    ///
    /// Fails with [`Error::InvalidInput`] for a subscription of another client.
    pub async fn unsubscribe(&self, subscription: Subscription) -> Result<()> {
        debug!("Unsubscribing from subscription ID: {}", subscription.id);
        self.check_owner(&subscription)?;
        let id = subscription.id;
        self.call(|responder| Command::Unsubscribe { id, responder }).await.map(drop)
    }

    /// Unsubscribes without waiting, for `SubscriptionGuard::drop`.
    pub(crate) fn unsubscribe_detached(&self, subscription: Subscription) {
        if let Err(e) = self.check_owner(&subscription) {
            log::warn!("Not unsubscribing: {e}");
            return;
        }
        let id = subscription.id;
        // Nobody waits for the answer.
        let (responder, _) = oneshot::channel();
        match self.cmd_tx.try_send(Command::Unsubscribe { id, responder }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(cmd)) => match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    let cmd_tx = self.cmd_tx.clone();
                    runtime.spawn(async move { cmd_tx.send(cmd).await });
                }
                Err(_) => log::warn!("Could not unsubscribe subscription {id}: command queue is full"),
            },
            // The client is stopped; its subscriptions are gone already.
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    /// Ids are per client, so another client's subscription would cancel an unrelated one.
    fn check_owner(&self, subscription: &Subscription) -> Result<()> {
        if subscription.client == self.shared.client_id {
            Ok(())
        } else {
            Err(Error::InvalidInput(format!("subscription {} belongs to another client", subscription.id)))
        }
    }
}

