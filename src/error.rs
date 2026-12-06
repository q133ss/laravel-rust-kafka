//! Errors returned by the Kafka integration.

use std::{collections::BTreeMap, error::Error, sync::Arc};

/// A Kafka operation result.
pub type Result<T> = std::result::Result<T, KafkaError>;

/// Structured fields that can travel with a dead-letter record.
pub trait ContextAware {
    /// Returns context fields.
    fn context(&self) -> &BTreeMap<String, String>;
}

/// An application error and its optional dead-letter metadata.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{source}")]
pub struct HandlerError {
    #[source]
    source: Arc<dyn Error + Send + Sync>,
    context: BTreeMap<String, String>,
    class: &'static str,
    code: i32,
}

impl HandlerError {
    /// Wraps an application error.
    pub fn new<E: Error + Send + Sync + 'static>(error: E) -> Self {
        Self {
            source: Arc::new(error),
            context: BTreeMap::new(),
            class: std::any::type_name::<E>(),
            code: 0,
        }
    }

    /// Sets the error class and code placed on a dead-letter record.
    pub fn with_identity(mut self, class: &'static str, code: i32) -> Self {
        self.class = class;
        self.code = code;
        self
    }

    /// Adds context fields to the error.
    pub fn with_context(mut self, context: BTreeMap<String, String>) -> Self {
        self.context = context;
        self
    }

    /// Returns the dead-letter error code.
    pub fn code(&self) -> i32 {
        self.code
    }

    /// Returns the error class used in dead-letter headers.
    pub fn class(&self) -> &'static str {
        self.class
    }
}

impl ContextAware for HandlerError {
    fn context(&self) -> &BTreeMap<String, String> {
        &self.context
    }
}

impl From<KafkaError> for HandlerError {
    fn from(error: KafkaError) -> Self {
        Self::new(error)
    }
}

/// Errors from transport, configuration, codecs, and message processing.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum KafkaError {
    /// A schema registry lookup or definition failed.
    #[cfg(feature = "avro")]
    #[error("Kafka schema registry error: {0}")]
    SchemaRegistry(String),
    /// An Avro datum could not be encoded.
    #[cfg(feature = "avro")]
    #[error("Avro serialization failed: {0}")]
    AvroSerializer(String),
    /// The bounded test recorder is full.
    #[error("Kafka fake capacity exceeded")]
    FakeCapacity,
    /// This operation needs a real broker.
    #[error("Kafka fake does not support {0}")]
    FakeUnsupported(&'static str),
    /// An offset operation requires an active consumer session.
    #[error("Kafka consumer is inactive")]
    ConsumerInactive,
    /// Another task already owns the consumer loop.
    #[error("Kafka consumer is already running")]
    ConsumerAlreadyRunning,
    /// A dead-letter topic requires at least one source topic.
    #[error("a dead-letter topic requires at least one source topic")]
    DlqWithoutTopics,
    /// The dead-letter record did not receive delivery confirmation.
    #[error("Kafka dead-letter delivery failed: {0}")]
    DlqDelivery(#[source] Box<KafkaError>),
    /// Processing stopped at a failed record.
    #[error("Kafka consumer stopped on failure: {0}")]
    ConsumerStopped(#[source] Box<HandlerError>),
    /// A Laravel operation failed.
    #[error("Laravel integration error: {0}")]
    Framework(String),
    /// The transaction operation can be retried explicitly.
    #[error("retryable Kafka transaction error: {0}")]
    TransactionRetry(#[source] Box<KafkaError>),
    /// Abort the active transaction before starting a new one.
    #[error("Kafka transaction requires abort: {0}")]
    TransactionAbort(#[source] Box<KafkaError>),
    /// The transaction operation failed permanently.
    #[error("fatal Kafka transaction error: {0}")]
    TransactionFatal(#[source] Box<KafkaError>),
    /// The Kafka client reported an error.
    #[error(transparent)]
    Client(#[from] rdkafka::error::KafkaError),
    /// A blocking operation could not be joined.
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    /// A configuration value is invalid.
    #[error("invalid Kafka configuration: {0}")]
    Configuration(String),
    /// A subscribed consumer requires a nonempty group ID.
    #[error("a subscribed Kafka consumer requires a nonempty group.id")]
    MissingGroupId,
    /// The configured identifier header is missing or invalid UTF-8.
    #[error("Kafka message ID is missing or invalid")]
    MessageIdNotSet,
    /// A JSON field operation requires an object.
    #[error("message body must be a JSON object")]
    BodyNotObject,
    /// A header cannot be represented on the wire.
    #[error("invalid Kafka header {name:?}: {reason}")]
    Header {
        /// Header name.
        name: String,
        /// Reason the header was rejected.
        reason: &'static str,
    },
    /// A message could not be encoded.
    #[error("message serialization failed: {0}")]
    Serialization(#[source] Box<dyn Error + Send + Sync>),
    /// A message could not be decoded.
    #[error("message deserialization failed: {0}")]
    Deserialization(#[source] Box<dyn Error + Send + Sync>),
}

impl From<std::convert::Infallible> for KafkaError {
    fn from(error: std::convert::Infallible) -> Self {
        match error {}
    }
}

impl KafkaError {
    /// Returns the librdkafka error code when the error comes from a broker client.
    pub fn client_code(&self) -> Option<rdkafka::types::RDKafkaErrorCode> {
        match self {
            Self::Client(error) => error.rdkafka_error_code(),
            _ => None,
        }
    }
}
