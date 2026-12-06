//! Global and per-client Kafka configuration.

use std::{fmt, str::FromStr};

use indexmap::IndexMap;
use laravel::config::{Env, Section};
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};

use crate::{KafkaError, Result};

/// Default header name for the message identifier.
pub const DEFAULT_MESSAGE_ID_KEY: &str = "laravel-kafka::message-id";

/// Producer-only options filtered out of consumer configurations.
pub const PRODUCER_ONLY: &[&str] = &[
    "transactional.id",
    "transaction.timeout.ms",
    "enable.idempotence",
    "enable.gapless.guarantee",
    "queue.buffering.max.messages",
    "queue.buffering.max.kbytes",
    "queue.buffering.max.ms",
    "linger.ms",
    "message.send.max.retries",
    "retries",
    "retry.backoff.ms",
    "queue.buffering.backpressure.threshold",
    "compression.codec",
    "compression.type",
    "batch.num.messages",
    "batch.size",
    "delivery.report.only.error",
    "dr_cb",
    "dr_msg_cb",
    "sticky.partitioning.linger.ms",
];

/// Consumer-only options filtered out of producer configurations.
pub const CONSUMER_ONLY: &[&str] = &[
    "partition.assignment.strategy",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "group.protocol.type",
    "coordinator.query.interval.ms",
    "max.poll.interval.ms",
    "enable.auto.commit",
    "auto.commit.interval.ms",
    "enable.auto.offset.store",
    "queued.min.messages",
    "queued.max.messages.kbytes",
    "fetch.wait.max.ms",
    "fetch.message.max.bytes",
    "max.partition.fetch.bytes",
    "fetch.max.bytes",
    "fetch.min.bytes",
    "fetch.error.backoff.ms",
    "offset.store.method",
    "isolation.level",
    "consume_cb",
    "rebalance_cb",
    "offset_commit_cb",
    "enable.partition.eof",
    "check.crcs",
    "allow.auto.create.topics",
    "auto.offset.reset",
];

/// String-valued librdkafka options in insertion order.
pub type ClientOptions = IndexMap<String, String>;

/// Global defaults. Load with `from_env` or construct directly for standalone use.
#[derive(Clone, Section)]
pub struct KafkaConfig {
    /// Comma-separated bootstrap broker addresses.
    #[env("KAFKA_BROKERS", default = "localhost:9092")]
    pub brokers: String,
    /// Transport security protocol.
    #[env("KAFKA_SECURITY_PROTOCOL", default = "PLAINTEXT")]
    pub security_protocol: String,
    /// SASL mechanism.
    #[env("KAFKA_MECHANISMS", default = "PLAINTEXT")]
    pub mechanisms: String,
    /// Optional SASL username.
    #[env("KAFKA_USERNAME")]
    pub username: Option<String>,
    /// Optional SASL password.
    #[env("KAFKA_PASSWORD")]
    pub password: Option<String>,
    /// Group used for topic subscriptions.
    #[env("KAFKA_CONSUMER_GROUP_ID", default = "group")]
    pub consumer_group_id: Option<String>,
    /// Consumer polling deadline, in milliseconds.
    #[env("KAFKA_CONSUMER_DEFAULT_TIMEOUT", default = 2000)]
    pub consumer_timeout_ms: u64,
    /// Cursor fallback for a partition with no valid committed offset.
    #[env("KAFKA_OFFSET_RESET", default = "latest")]
    pub offset_reset: String,
    /// Enable default post-processing commits.
    #[env("KAFKA_AUTO_COMMIT", default = true)]
    pub auto_commit: bool,
    /// Legacy PHP setting with no runtime effect.
    #[env("KAFKA_ERROR_SLEEP", default = 5)]
    pub sleep_on_error: u64,
    /// Legacy PHP setting with no runtime effect.
    #[env("KAFKA_PARTITION", default = 0)]
    pub partition: i32,
    /// Default producer compression codec. `none` works with every bundled
    /// librdkafka build; set `gzip`, `snappy`, `lz4`, or `zstd` when the linked
    /// librdkafka supports it.
    #[env("KAFKA_COMPRESSION_TYPE", default = "none")]
    pub compression: String,
    /// Enable verbose librdkafka diagnostics.
    #[env("KAFKA_DEBUG", default = false)]
    pub debug: bool,
    /// Cache store used to coordinate consumer restart.
    #[env(with = cache_store, default = "database")]
    pub cache_store: String,
    /// Message identifier header.
    #[env("MESSAGE_ID_KEY", default = DEFAULT_MESSAGE_ID_KEY.to_owned())]
    pub message_id_key: String,
    /// Delay between producer flush attempts, in milliseconds.
    #[env("KAFKA_FLUSH_RETRY_SLEEP_MS", default = 100)]
    pub flush_retry_sleep_ms: u64,
    /// Total number of producer flush attempts.
    #[env("KAFKA_FLUSH_RETRIES", default = 10)]
    pub flush_retries: u32,
    /// Deadline of one producer flush attempt, in milliseconds.
    #[env("KAFKA_FLUSH_TIMEOUT_MS", default = 1000)]
    pub flush_timeout_ms: u64,
    /// Delay between restart checks, in milliseconds.
    #[env("KAFKA_RESTART_INTERVAL_MS", default = 1000)]
    pub restart_interval_ms: u64,
}

fn cache_store(env: &Env) -> Option<String> {
    env.get("KAFKA_CACHE_STORE")
        .or_else(|| env.get("KAFKA_CACHE_DRIVER"))
        .or_else(|| env.get("CACHE_DRIVER"))
        .or_else(|| env.get("CACHE_STORE"))
}

impl KafkaConfig {
    /// Validates shared configuration without connecting to a broker.
    pub fn validate(&self) -> Result<()> {
        self.security_protocol.parse::<SecurityProtocol>()?;
        crate::message::validate_header_key(&self.message_id_key)?;
        if self.brokers.trim().is_empty()
            || self.consumer_timeout_ms == 0
            || self.flush_timeout_ms == 0
            || self.flush_retries == 0
            || self.restart_interval_ms == 0
        {
            return Err(KafkaError::Configuration(
                "brokers, consumer timeout, flush attempts, flush timeout and restart interval must be nonempty or positive".into(),
            ));
        }
        Ok(())
    }
}

/// Kafka transport protocols.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SecurityProtocol {
    /// Unencrypted transport.
    #[default]
    Plaintext,
    /// TLS transport.
    Ssl,
    /// SASL authentication without TLS.
    SaslPlaintext,
    /// SASL authentication over TLS.
    SaslSsl,
}

impl SecurityProtocol {
    /// Returns the librdkafka spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "PLAINTEXT",
            Self::Ssl => "SSL",
            Self::SaslPlaintext => "SASL_PLAINTEXT",
            Self::SaslSsl => "SASL_SSL",
        }
    }

    fn uses_sasl(self) -> bool {
        matches!(self, Self::SaslPlaintext | Self::SaslSsl)
    }
}

impl FromStr for SecurityProtocol {
    type Err = KafkaError;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_uppercase().as_str() {
            "PLAINTEXT" => Ok(Self::Plaintext),
            "SSL" => Ok(Self::Ssl),
            "SASL_PLAINTEXT" => Ok(Self::SaslPlaintext),
            "SASL_SSL" => Ok(Self::SaslSsl),
            _ => Err(KafkaError::Configuration(format!(
                "unknown security protocol {s:?}"
            ))),
        }
    }
}

/// SASL settings for one client.
#[derive(Clone)]
pub struct Sasl {
    username: String,
    password: String,
    mechanisms: String,
    protocol: SecurityProtocol,
}

impl Sasl {
    /// Sets credentials, mechanism and transport.
    pub fn new(
        username: impl Into<String>,
        password: impl Into<String>,
        mechanisms: impl Into<String>,
        protocol: SecurityProtocol,
    ) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            mechanisms: mechanisms.into(),
            protocol,
        }
    }
    /// Returns the configured username.
    pub fn username(&self) -> &str {
        &self.username
    }
    /// Returns the configured password.
    pub fn password(&self) -> &str {
        &self.password
    }
    /// Returns the configured mechanism.
    pub fn mechanisms(&self) -> &str {
        &self.mechanisms
    }
    /// Returns the security protocol.
    pub fn security_protocol(&self) -> SecurityProtocol {
        self.protocol
    }
}

impl fmt::Debug for Sasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sasl")
            .field("mechanisms", &self.mechanisms)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

/// Partition assignment strategies for consumer groups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebalanceStrategy {
    /// Range assignment.
    Range,
    /// Round-robin assignment.
    RoundRobin,
    /// Sticky assignment.
    Sticky,
    /// Incremental cooperative sticky assignment.
    CooperativeSticky,
}

impl RebalanceStrategy {
    /// Supported names for the assignment API.
    pub const VALUES: [&'static str; 4] = ["range", "roundrobin", "sticky", "cooperative-sticky"];

    /// Returns the librdkafka spelling.
    pub const fn as_str(self) -> &'static str {
        Self::VALUES[self as usize]
    }
}

impl FromStr for RebalanceStrategy {
    type Err = KafkaError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "range" => Ok(Self::Range),
            "roundrobin" => Ok(Self::RoundRobin),
            "sticky" => Ok(Self::Sticky),
            "cooperative-sticky" => Ok(Self::CooperativeSticky),
            _ => Err(KafkaError::Configuration(format!(
                "unknown rebalance strategy {value:?}. Valid strategies are {}",
                Self::VALUES.join(", ")
            ))),
        }
    }
}

/// Overrides shared by producer and consumer builders.
#[derive(Clone, Default)]
pub struct ConnectionConfig {
    /// Overrides the bootstrap brokers.
    pub brokers: Option<String>,
    /// Overrides the transport.
    pub security_protocol: Option<SecurityProtocol>,
    /// Explicit SASL credentials and transport.
    pub sasl: Option<Sasl>,
    /// Overrides the global debug setting.
    pub debug: Option<bool>,
    /// Options passed through to librdkafka.
    pub options: ClientOptions,
}

impl ConnectionConfig {
    fn base(&self, global: &KafkaConfig) -> Result<ClientOptions> {
        let brokers = self.brokers.as_ref().unwrap_or(&global.brokers).clone();
        let proto = self
            .security_protocol
            .unwrap_or(global.security_protocol.parse()?);
        let mut options = ClientOptions::from([
            ("metadata.broker.list".into(), brokers.clone()),
            ("bootstrap.servers".into(), brokers),
        ]);
        if proto != SecurityProtocol::Plaintext {
            options.insert("security.protocol".into(), proto.as_str().into());
        }
        if proto.uses_sasl() {
            options.insert("sasl.mechanisms".into(), global.mechanisms.clone());
            if let Some(username) = &global.username {
                options.insert("sasl.username".into(), username.clone());
            }
            if let Some(password) = &global.password {
                options.insert("sasl.password".into(), password.clone());
            }
        }
        if self.debug.unwrap_or(global.debug) {
            options.insert("debug".into(), "all".into());
            options.insert("log_level".into(), "7".into());
        }
        Ok(options)
    }

    fn apply_overrides(&self, options: &mut ClientOptions) {
        options.extend(self.options.clone());
        // Both keys designate one librdkafka setting. Keep their values identical
        // because ClientConfig does not apply the keys in insertion order.
        if let Some(brokers) = self
            .options
            .get("bootstrap.servers")
            .or_else(|| self.options.get("metadata.broker.list"))
        {
            options.insert("metadata.broker.list".into(), brokers.clone());
            options.insert("bootstrap.servers".into(), brokers.clone());
        }
        if let Some(sasl) = &self.sasl
            && sasl.protocol.uses_sasl()
        {
            options.insert("security.protocol".into(), sasl.protocol.as_str().into());
            options.insert("sasl.username".into(), sasl.username.clone());
            options.insert("sasl.password".into(), sasl.password.clone());
            options.insert("sasl.mechanisms".into(), sasl.mechanisms.clone());
        }
    }
}

/// Configuration used to create a producer client.
#[derive(Clone, Default)]
pub struct ProducerConfig {
    /// Shared connection settings.
    pub connection: ConnectionConfig,
}

impl ProducerConfig {
    /// Computes the producer's librdkafka options.
    pub fn client_options(&self, global: &KafkaConfig) -> Result<ClientOptions> {
        let mut options = self.connection.base(global)?;
        options.insert("compression.codec".into(), global.compression.clone());
        if self.connection.options.contains_key("compression.type") {
            options.shift_remove("compression.codec");
        }
        self.connection.apply_overrides(&mut options);
        options.retain(|key, _| !CONSUMER_ONLY.contains(&key.as_str()));
        Ok(options)
    }
}

/// Configuration used to create a consumer client.
#[derive(Clone, Default)]
pub struct ConsumerConfig {
    /// Shared connection settings.
    pub connection: ConnectionConfig,
    /// Overrides the global group, with `Some(None)` clearing it.
    pub group_id: Option<Option<String>>,
    /// Overrides the global commit mode.
    pub auto_commit: Option<bool>,
    /// Store offsets after processing, such as with retries, stop-on-failure or DLQ.
    pub store_after_processing: bool,
}

impl ConsumerConfig {
    /// Computes librdkafka options and validates subscription prerequisites.
    pub fn client_options(&self, global: &KafkaConfig, subscribing: bool) -> Result<ClientOptions> {
        let mut options = self.connection.base(global)?;
        let auto_commit = self.auto_commit.unwrap_or(global.auto_commit);
        options.insert("auto.offset.reset".into(), global.offset_reset.clone());
        options.insert("enable.auto.commit".into(), auto_commit.to_string());
        if let Some(group) = self.group_id.as_ref().unwrap_or(&global.consumer_group_id) {
            options.insert("group.id".into(), group.clone());
        }
        self.connection.apply_overrides(&mut options);
        if options
            .get("group.id")
            .is_some_and(|group| group.trim().is_empty())
        {
            options.shift_remove("group.id");
        }
        if subscribing && !options.contains_key("group.id") {
            return Err(KafkaError::MissingGroupId);
        }
        if self.auto_commit == Some(false) {
            options.insert("enable.auto.commit".into(), "false".into());
        }
        if self.store_after_processing {
            options.insert("enable.auto.offset.store".into(), "false".into());
        }
        options.retain(|key, _| !PRODUCER_ONLY.contains(&key.as_str()));
        Ok(options)
    }
}

/// Converts merged options to a librdkafka configuration.
pub fn client_config(mut options: ClientOptions) -> Result<ClientConfig> {
    let level = match options.shift_remove("log_level").as_deref() {
        None => None,
        Some("0") => Some(RDKafkaLogLevel::Emerg),
        Some("1") => Some(RDKafkaLogLevel::Alert),
        Some("2") => Some(RDKafkaLogLevel::Critical),
        Some("3") => Some(RDKafkaLogLevel::Error),
        Some("4") => Some(RDKafkaLogLevel::Warning),
        Some("5") => Some(RDKafkaLogLevel::Notice),
        Some("6") => Some(RDKafkaLogLevel::Info),
        Some("7") => Some(RDKafkaLogLevel::Debug),
        _ => {
            return Err(KafkaError::Configuration(
                "log_level must be an integer from 0 to 7".into(),
            ));
        }
    };
    let mut config: ClientConfig = options.into_iter().collect();
    if let Some(level) = level {
        config.set_log_level(level);
    }
    Ok(config)
}
