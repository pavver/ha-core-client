use std::fmt;
use std::time::Duration;

/// Upper bound for every configured duration, so arithmetic on deadlines cannot overflow.
/// Larger values (e.g. `Duration::MAX` meaning "never") are clamped to this.
const MAX_DURATION: Duration = Duration::from_secs(365 * 24 * 3600);

/// Connection settings for [`HAClient::connect_with`](crate::HAClient::connect_with).
///
/// ```
/// use std::time::Duration;
/// use ha_core_client::ClientConfig;
///
/// let config = ClientConfig::new("ws://homeassistant.local:8123/api/websocket", "TOKEN")
///     .request_timeout(Duration::from_secs(10));
/// ```
#[derive(Clone)]
pub struct ClientConfig {
    pub(crate) url: String,
    pub(crate) token: String,
    pub(crate) connect_timeout: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) ping_interval: Duration,
    pub(crate) pong_timeout: Duration,
    pub(crate) reconnect_min_delay: Duration,
    pub(crate) reconnect_max_delay: Duration,
    pub(crate) subscription_queue_size: usize,
    pub(crate) slow_callback_warning: Duration,
    pub(crate) max_message_size: usize,
    pub(crate) wait_for_connection: Duration,
    #[cfg(feature = "runtime")]
    pub(crate) tls_connector: Option<crate::TlsConnector>,
}

impl ClientConfig {
    /// Creates a config with default timeouts.
    ///
    /// * `url` - WebSocket URL, e.g. `ws://localhost:8123/api/websocket`.
    /// * `token` - A Long-Lived Access Token generated in Home Assistant.
    pub fn new(url: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            token: token.into(),
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            ping_interval: Duration::from_secs(30),
            pong_timeout: Duration::from_secs(10),
            reconnect_min_delay: Duration::from_secs(1),
            reconnect_max_delay: Duration::from_secs(60),
            subscription_queue_size: 1024,
            slow_callback_warning: Duration::from_secs(5),
            max_message_size: 64 << 20,
            wait_for_connection: Duration::ZERO,
            #[cfg(feature = "runtime")]
            tls_connector: None,
        }
    }

    /// Timeout for establishing the connection and completing authentication. Default: 10s.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout.min(MAX_DURATION);
        self
    }

    /// How long a request waits for Home Assistant's answer before failing with
    /// [`Error::Timeout`](crate::Error::Timeout). Default: 30s.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout.min(MAX_DURATION);
        self
    }

    /// Idle time after which the client sends a `ping` to check the connection. Default: 30s.
    pub fn ping_interval(mut self, interval: Duration) -> Self {
        self.ping_interval = interval.min(MAX_DURATION);
        self
    }

    /// How long to wait for a `pong`, or for a single write to complete, before treating
    /// the connection as dead. Default: 10s.
    pub fn pong_timeout(mut self, timeout: Duration) -> Self {
        self.pong_timeout = timeout.min(MAX_DURATION);
        self
    }

    /// Bounds of the exponential reconnect backoff. Defaults: 1s and 60s.
    pub fn reconnect_delay(mut self, min: Duration, max: Duration) -> Self {
        self.reconnect_min_delay = min.min(MAX_DURATION);
        self.reconnect_max_delay = max.clamp(self.reconnect_min_delay, MAX_DURATION);
        self
    }

    /// Maximum number of events waiting for one subscription's callback. Default: 1024.
    ///
    /// Callbacks of a subscription run one at a time. When one falls behind, entity
    /// subscriptions merge consecutive state changes (so they never queue more than one;
    /// `Source::without_merging` turns this off), and other subscriptions drop their oldest events once this limit is reached. Either
    /// way the callback then receives `SubscriptionStatus::Lagged`. Status events are never
    /// dropped and don't count towards the limit.
    pub fn subscription_queue_size(mut self, size: usize) -> Self {
        self.subscription_queue_size = size.max(1);
        self
    }

    /// Logs a warning when a single callback runs longer than this. `Duration::ZERO`
    /// disables the warning. Default: 5s.
    pub fn slow_callback_warning(mut self, threshold: Duration) -> Self {
        self.slow_callback_warning = threshold.min(MAX_DURATION);
        self
    }

    /// Largest message accepted from Home Assistant, in bytes. Default: 64 MiB.
    ///
    /// Home Assistant sends each answer as a single WebSocket frame, so this also bounds
    /// frames. Raise it if `get_states` fails on a very large installation.
    pub fn max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes.max(1024);
        self
    }

    /// How long a request waits for the connection when it is down (connecting or
    /// reconnecting) before failing with [`Error::NotConnected`](crate::Error::NotConnected).
    /// Default: `Duration::ZERO`, which fails at once.
    ///
    /// Applies to request-style calls (`get_states`, `call_service`, ...), not to
    /// subscriptions, which are accepted while offline anyway. Nothing is sent while waiting,
    /// so `NotConnected` still means the request did not reach Home Assistant. The request
    /// timeout starts only once the request is handed over, so a call takes at most this plus
    /// the request timeout.
    pub fn wait_for_connection(mut self, wait: Duration) -> Self {
        self.wait_for_connection = wait.min(MAX_DURATION);
        self
    }

    /// Creates a config for the sans-IO [`Session`](crate::Session), which never connects
    /// itself and so needs no URL. Only the token and the timeouts matter.
    pub fn for_session(token: impl Into<String>) -> Self {
        Self::new("", token)
    }

    /// Uses a custom TLS connector for `wss://` URLs, e.g. to trust a private CA or a
    /// self-signed certificate. Default: the system trust store.
    ///
    /// ```ignore
    /// // With the default `native-tls` feature (and `native-tls` as a dependency):
    /// let cert = native_tls::Certificate::from_pem(&std::fs::read("ha-ca.pem")?)?;
    /// let tls = native_tls::TlsConnector::builder().add_root_certificate(cert).build()?;
    /// let config = ClientConfig::new("wss://ha.lan:8123/api/websocket", "TOKEN")
    ///     .tls_connector(ha_core_client::TlsConnector::NativeTls(tls));
    /// ```
    #[cfg(feature = "runtime")]
    pub fn tls_connector(mut self, connector: crate::TlsConnector) -> Self {
        self.tls_connector = Some(connector);
        self
    }
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("ClientConfig");
        f
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("ping_interval", &self.ping_interval)
            .field("pong_timeout", &self.pong_timeout)
            .field("reconnect_min_delay", &self.reconnect_min_delay)
            .field("reconnect_max_delay", &self.reconnect_max_delay)
            .field("subscription_queue_size", &self.subscription_queue_size)
            .field("slow_callback_warning", &self.slow_callback_warning)
            .field("max_message_size", &self.max_message_size)
            .field("wait_for_connection", &self.wait_for_connection);
        #[cfg(feature = "runtime")]
        f.field("tls_connector", &if self.tls_connector.is_some() { "custom" } else { "default" });
        f.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_token() {
        let cfg = ClientConfig::new("ws://x", "secret-token");
        let s = format!("{cfg:?}");
        assert!(!s.contains("secret-token"));
        assert!(s.contains("<redacted>"));
        #[cfg(feature = "runtime")]
        assert!(s.contains("tls_connector: \"default\""));
        assert!(s.contains("wait_for_connection: 0ns"));
        assert_eq!(cfg.reconnect_min_delay, Duration::from_secs(1));
        assert_eq!(cfg.subscription_queue_size(0).subscription_queue_size, 1);
    }
}
