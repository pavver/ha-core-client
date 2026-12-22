mod requests;
mod subscriptions;

use std::sync::Arc;
use std::time::Duration;

use log::debug;
use serde_json::value::RawValue;
use tokio::sync::{mpsc, oneshot, watch};

use crate::runner::{self, Runner, Shared};
use crate::session::{ConnectionState, Session};
use crate::subscription::Command;
use crate::{ClientConfig, Error, Result, connection, protocol};
#[cfg(doc)]
use crate::{EventStream, SubscriptionGuard};

/// How long [`HAClient::stop`] waits for callbacks to handle their queued events.
const STOP_CALLBACKS_TIMEOUT: Duration = Duration::from_secs(5);

/// The handle for interacting with the Home Assistant WebSocket API.
///
/// `HAClient` is cheap to clone; every clone talks to the same background task,
/// which owns the connection, reconnects with backoff and restores subscriptions.
/// The task stops when [`stop`](Self::stop) is called or when every handle is dropped.
/// Handles captured by callbacks count too; callbacks don't need to capture one, since
/// they receive their own handle while they run. A callback that needs a handle outside of
/// its own run should capture a [`WeakClient`] ([`downgrade`](Self::downgrade)), so that
/// dropping all user handles still stops the client. An [`EventStream`] and a
/// [`SubscriptionGuard`] hold a handle too.
#[derive(Clone)]
pub struct HAClient {
    pub(crate) cmd_tx: mpsc::Sender<Command>,
    pub(crate) shared: Arc<Shared>,
}

/// A handle that does not keep the client running, from [`HAClient::downgrade`].
#[derive(Clone)]
pub struct WeakClient {
    cmd_tx: mpsc::WeakSender<Command>,
    shared: Arc<Shared>,
}

impl WeakClient {
    /// The client, or `None` if every [`HAClient`] handle is gone (the client is stopping).
    pub fn upgrade(&self) -> Option<HAClient> {
        self.cmd_tx.upgrade().map(|cmd_tx| HAClient { cmd_tx, shared: self.shared.clone() })
    }
}

impl HAClient {
    /// Connects and authenticates with default settings.
    ///
    /// The first connection is not retried: a wrong URL or token is reported here
    /// (as [`Error::Connection`] or [`Error::Auth`]). Later disconnects are retried
    /// automatically. A URL that is not `ws://` or `wss://` (e.g. `http://host:8123`)
    /// fails with [`Error::InvalidInput`].
    pub async fn connect(url: impl Into<String>, token: impl Into<String>) -> Result<Self> {
        Self::connect_with(ClientConfig::new(url, token)).await
    }

    /// Connects and authenticates with custom settings. See [`connect`](Self::connect).
    pub async fn connect_with(config: ClientConfig) -> Result<Self> {
        connection::check_url(&config.url)?;
        let mut session = Session::new(config.clone());
        // The first attempt starts at once.
        let now = tokio::time::Instant::now().into_std();
        if session.poll_action(now).is_none() { log::debug!("session did not request initial connect"); }
        let ws = connection::connect_and_auth(&mut session).await?;

        Ok(Self::spawn(config, session, Some(ws)))
    }

    /// Creates the client without waiting for the first connection; must be called inside
    /// a Tokio runtime.
    ///
    /// The background task starts connecting at once, in [`ConnectionState::Connecting`]; a
    /// failed attempt is retried with backoff like a lost connection. Until connected,
    /// requests fail with [`Error::NotConnected`] (see
    /// [`ClientConfig::wait_for_connection`]) and subscriptions are accepted, start
    /// `Interrupted` and are restored once connected. Use [`connected`](Self::connected) to
    /// wait for the connection. A wrong token ends in `AuthFailed`. Only a URL that is not
    /// `ws://` or `wss://` fails here, with [`Error::InvalidInput`].
    pub fn connect_lazy(config: ClientConfig) -> Result<Self> {
        connection::check_url(&config.url)?;
        Ok(Self::spawn(config.clone(), Session::new(config), None))
    }

    fn spawn(config: ClientConfig, session: Session, ws: Option<connection::WsStream>) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel(256);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (state_tx, _) = watch::channel(session.connection_state());
        let (workers, _) = watch::channel(0);
        let shared = Arc::new(Shared { client_id: session.client_id(), config, shutdown_tx, state_tx, workers });

        let runner = Runner::new(session, shared.clone());
        tokio::spawn(runner.run(ws, cmd_rx, shutdown_rx));

        Self { cmd_tx, shared }
    }

    /// Waits until the client is connected. There is no timeout of its own; wrap it in
    /// [`tokio::time::timeout`] if needed.
    ///
    /// Fails with [`Error::Auth`] if Home Assistant rejected the token, or
    /// [`Error::Stopped`] if the client was stopped.
    pub async fn connected(&self) -> Result<()> {
        let mut rx = self.watch_connection_state();
        let state = rx
            .wait_for(|s| *s == ConnectionState::Connected || s.is_terminal())
            .await
            .map(|s| s.clone())
            .unwrap_or(ConnectionState::Stopped);
        match state {
            ConnectionState::AuthFailed(message) => Err(Error::Auth(message)),
            ConnectionState::Stopped => Err(Error::Stopped),
            _ => Ok(()),
        }
    }

    /// A handle that does not keep the client running. Capture it in callbacks instead of an
    /// `HAClient`, which would keep the client alive for as long as the subscription exists.
    pub fn downgrade(&self) -> WeakClient {
        WeakClient { cmd_tx: self.cmd_tx.downgrade(), shared: self.shared.clone() }
    }

    /// The current connection state.
    pub fn connection_state(&self) -> ConnectionState {
        self.shared.state_tx.borrow().clone()
    }

    /// A receiver that is notified on every connection state change.
    pub fn watch_connection_state(&self) -> watch::Receiver<ConnectionState> {
        self.shared.state_tx.subscribe()
    }

    /// Waits until the client reaches a terminal state and returns it.
    pub async fn closed(&self) -> ConnectionState {
        let mut rx = self.watch_connection_state();
        let state = rx.wait_for(ConnectionState::is_terminal).await.map(|s| s.clone());
        state.unwrap_or(ConnectionState::Stopped)
    }

    /// Stops the background task (closing the connection) and waits for it to finish.
    /// Affects every clone of this handle.
    ///
    /// Then waits (up to 5s) until the callbacks have handled the events already queued,
    /// ending with [`SubscriptionStatus::Closed`]. Called from inside a callback, it
    /// does not wait for callbacks, since that would wait for itself.
    pub async fn stop(&self) {
        debug!("Stopping HAClient...");
        self.shared.shutdown_tx.send_replace(true);
        self.closed().await;
        if runner::in_callback() {
            return;
        }
        let mut workers = self.shared.workers.subscribe();
        if tokio::time::timeout(STOP_CALLBACKS_TIMEOUT, workers.wait_for(|n| *n == 0)).await.is_err() {
            log::warn!("Subscription callbacks still running {STOP_CALLBACKS_TIMEOUT:?} after stop; not waiting for them.");
        }
    }

    async fn call<T>(&self, make: impl FnOnce(oneshot::Sender<Result<T>>) -> Command) -> Result<T> {
        if self.connection_state().is_terminal() {
            return Err(Error::Stopped);
        }
        let (tx, rx) = oneshot::channel();
        // Covers waiting for room in the command queue too, e.g. while the runner is busy.
        // A little slack so that the runner's own expiry usually answers first.
        let timeout = self.shared.config.request_timeout.saturating_add(Duration::from_secs(1));
        let call = async {
            self.cmd_tx.send(make(tx)).await.map_err(|_| Error::Stopped)?;
            rx.await.map_err(|_| Error::Stopped)?
        };
        tokio::time::timeout(timeout, call).await.unwrap_or(Err(Error::Timeout))
    }

    /// Like [`call`](Self::call), but waits up to `wait_for_connection` for the connection
    /// instead of failing at once with `NotConnected`. Nothing is sent while it waits.
    async fn call_waiting<T>(&self, make: impl Fn(oneshot::Sender<Result<T>>) -> Command) -> Result<T> {
        let wait = self.shared.config.wait_for_connection;
        if wait.is_zero() {
            return self.call(make).await;
        }
        let deadline = tokio::time::Instant::now() + wait;
        let mut state = self.watch_connection_state();
        loop {
            let ready = tokio::time::timeout_at(deadline, state.wait_for(|s| *s == ConnectionState::Connected || s.is_terminal()));
            match ready.await {
                Err(_) => return Err(Error::NotConnected),
                Ok(Err(_)) => return Err(Error::Stopped),
                Ok(Ok(_)) => {}
            }
            match self.call(&make).await {
                // The connection dropped again before the runner got the request.
                Err(Error::NotConnected) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                result => return result,
            }
        }
    }

    async fn request(&self, request: protocol::Request) -> Result<Box<RawValue>> {
        self.call_waiting(|responder| Command::Request { request: request.clone(), responder }).await
    }

    // --- States ---

}
