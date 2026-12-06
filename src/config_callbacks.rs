//! Typed callbacks for librdkafka client notifications.

use std::{error::Error, sync::Arc};

use rdkafka::{
    ClientContext, Statistics, client::OAuthToken, config::RDKafkaLogLevel, error::KafkaError,
};

/// An OAuth token generator called synchronously by librdkafka.
pub type OAuthCallback = dyn Fn(Option<&str>) -> Result<OAuthToken, Box<dyn Error>> + Send + Sync;
/// A global client error callback.
pub type ErrorCallback = dyn Fn(KafkaError, &str) + Send + Sync;
/// A librdkafka diagnostic callback.
pub type LogCallback = dyn Fn(RDKafkaLogLevel, &str, &str) + Send + Sync;
/// A librdkafka statistics callback.
pub type StatisticsCallback = dyn Fn(Statistics) + Send + Sync;
/// A producer delivery callback on an application task.
pub type DeliveryCallback = dyn Fn(
        &crate::message::Message,
        &rdkafka::error::KafkaResult<rdkafka::producer::future_producer::Delivery>,
    ) + Send
    + Sync;

/// Client-wide callbacks. Native callbacks must return promptly and can run outside the application scope.
#[derive(Clone, Default)]
pub struct ConfigCallbacks {
    /// Client-wide error notification.
    pub error: Option<Arc<ErrorCallback>>,
    /// Client-wide logging notification.
    pub log: Option<Arc<LogCallback>>,
    /// Client statistics. Set `statistics.interval.ms` to enable it.
    pub statistics: Option<Arc<StatisticsCallback>>,
    /// OAuth bearer token refresh. Use a preloaded token from a separate credential provider.
    pub oauth: Option<Arc<OAuthCallback>>,
    /// Producer delivery notification, run on the task collecting the delivery report.
    pub delivery: Option<Arc<DeliveryCallback>>,
}

pub(crate) struct ClientCallbacks<const OAUTH: bool>(pub ConfigCallbacks);

impl<const OAUTH: bool> ClientContext for ClientCallbacks<OAUTH> {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = OAUTH;

    fn error(&self, error: KafkaError, reason: &str) {
        if let Some(callback) = &self.0.error {
            callback(error, reason);
        } else {
            tracing::warn!(%error, "Kafka client error");
        }
    }

    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        if let Some(callback) = &self.0.log {
            callback(level, facility, message);
        } else {
            // Trace-level diagnostics can contain client configuration.
            tracing::trace!(?level, facility, "{message}");
        }
    }

    fn stats(&self, statistics: Statistics) {
        if let Some(callback) = &self.0.statistics {
            callback(statistics);
        }
    }

    fn generate_oauth_token(&self, config: Option<&str>) -> Result<OAuthToken, Box<dyn Error>> {
        let callback = self
            .0
            .oauth
            .as_ref()
            .ok_or("OAuth token callback is missing")?;
        let token = callback(config).map_err(|_| "OAuth token callback failed")?;
        if token.token.contains('\0') || token.principal_name.contains('\0') {
            return Err("OAuth token or principal contains a NUL byte".into());
        }
        Ok(token)
    }
}
