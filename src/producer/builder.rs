use std::{sync::Arc, time::Duration};

use crate::{
    ConfigCallbacks, KafkaError, Result,
    config::{KafkaConfig, ProducerConfig, Sasl, SecurityProtocol, client_config},
    message::{Headers, KafkaMessage, Message, MessageSerializer, Payload},
};

use super::{FlushCallback, Inner, Producer, State, backend};

/// Constructs Kafka producers and configures individual messages.
pub struct ProducerBuilder {
    pub(crate) global: Arc<KafkaConfig>,
    config: ProducerConfig,
    message: Result<Message>,
    topic: Arc<str>,
    serializer: Arc<dyn MessageSerializer>,
    callbacks: ConfigCallbacks,
    flush_callback: Option<Arc<FlushCallback>>,
    flush_attempts: Option<u32>,
    flush_timeout: Option<Duration>,
    transactional_retries: Option<u32>,
    async_send: bool,
    fake: Option<Arc<crate::testing::FakeState>>,
}

impl ProducerBuilder {
    /// Creates a producer builder for a default topic.
    pub fn new(config: impl Into<Arc<KafkaConfig>>, topic: impl Into<Arc<str>>) -> Self {
        let topic = topic.into();
        Self {
            global: config.into(),
            config: ProducerConfig::default(),
            message: Ok(Message::new(topic.clone())),
            topic,
            serializer: default_serializer(),
            callbacks: ConfigCallbacks::default(),
            flush_callback: None,
            flush_attempts: None,
            flush_timeout: None,
            transactional_retries: None,
            async_send: false,
            fake: None,
        }
    }

    /// Sets the default topic and the current message's topic.
    pub fn on_topic(mut self, topic: impl Into<Arc<str>>) -> Self {
        self.topic = topic.into();
        let topic = self.topic.clone();
        self.update(|message| message.on_topic(topic))
    }

    /// Selects an explicit partition.
    pub fn with_partition(self, partition: i32) -> Self {
        self.update(|message| message.with_partition(Some(partition)))
    }

    /// Overrides the bootstrap brokers.
    pub fn with_brokers(mut self, brokers: impl Into<String>) -> Self {
        self.config.connection.brokers = Some(brokers.into());
        self
    }

    /// Adds a librdkafka option.
    pub fn with_option(mut self, key: impl Into<String>, value: impl ToString) -> Self {
        self.config
            .connection
            .options
            .insert(key.into(), value.to_string());
        self
    }

    /// Adds librdkafka options.
    pub fn with_options<K, V>(mut self, options: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: ToString,
    {
        for (key, value) in options {
            self = self.with_option(key, value);
        }
        self
    }

    /// Selects the producer's transaction identity.
    pub fn with_transactional_id(self, id: impl ToString) -> Self {
        self.with_option("transactional.id", id)
    }

    /// Marks a builder as transactional. The retry value is reserved for explicit future retry helpers.
    pub fn transactional(mut self, max_retry_attempts: u32) -> Self {
        self.transactional_retries = Some(max_retry_attempts);
        self
    }

    /// Replaces the message headers.
    pub fn with_headers(self, headers: impl Into<Headers>) -> Self {
        self.update(|message| message.with_headers(headers))
    }

    /// Sets one message header.
    pub fn with_header(self, name: impl Into<Arc<str>>, value: impl AsRef<[u8]>) -> Self {
        self.update(|message| message.with_header(name, value))
    }

    /// Sets a binary or codec-specific key.
    pub fn with_kafka_key(self, key: impl Into<Payload>) -> Self {
        self.update(|message| message.with_key(key))
    }

    /// Sets the message body. Strings are JSON strings; use
    /// [`ProducerBuilder::with_raw_body`] for uninterpreted bytes.
    pub fn with_body(self, body: impl crate::message::IntoBody) -> Self {
        self.update(|message| message.with_body(body))
    }

    /// Sets the message body to uninterpreted bytes.
    pub fn with_raw_body(self, body: impl AsRef<[u8]>) -> Self {
        self.update(|message| message.with_raw_body(body))
    }

    /// Sets one field of a JSON object or records an error for a subsequent build or send.
    pub fn with_body_key(mut self, key: impl Into<String>, value: impl serde::Serialize) -> Self {
        self.message = self
            .message
            .and_then(|message| message.with_body_key(key, value));
        self
    }

    /// Replaces the current message.
    pub fn with_message(mut self, message: Message) -> Self {
        self.message = Ok(message);
        self
    }

    fn update(mut self, update: impl FnOnce(Message) -> Message) -> Self {
        self.message = self.message.map(update);
        self
    }

    /// Overrides the producer's debug setting.
    pub fn with_debug(mut self, enabled: bool) -> Self {
        self.config.connection.debug = Some(enabled);
        self
    }

    /// Selects a transport security protocol.
    pub fn with_security_protocol(mut self, protocol: SecurityProtocol) -> Self {
        self.config.connection.security_protocol = Some(protocol);
        self
    }

    /// Sets explicit SASL credentials and transport.
    pub fn with_sasl(mut self, sasl: Sasl) -> Self {
        self.config.connection.sasl = Some(sasl);
        self
    }

    /// Sets librdkafka and delivery callbacks.
    pub fn with_callbacks(mut self, callbacks: ConfigCallbacks) -> Self {
        self.callbacks = callbacks;
        self
    }

    /// Sets a callback invoked after successful flushes.
    pub fn with_flush_callback(
        mut self,
        callback: impl Fn(&[Message]) + Send + Sync + 'static,
    ) -> Self {
        self.flush_callback = Some(Arc::new(callback));
        self
    }

    /// Overrides the total number of flush attempts.
    pub fn with_flush_retries(mut self, attempts: u32) -> Self {
        self.flush_attempts = Some(attempts);
        self
    }

    /// Overrides the timeout of one flush attempt.
    pub fn with_flush_timeout(mut self, timeout: Duration) -> Self {
        self.flush_timeout = Some(timeout);
        self
    }

    /// Selects the serializer.
    pub fn using_serializer(mut self, serializer: impl MessageSerializer + 'static) -> Self {
        self.serializer = Arc::new(serializer);
        self
    }

    /// Returns from each send once the local producer accepts the record.
    pub fn asynchronous(mut self) -> Self {
        self.async_send = true;
        self
    }

    pub(crate) fn with_fake(mut self, fake: Option<Arc<crate::testing::FakeState>>) -> Self {
        self.fake = fake;
        self
    }

    pub(crate) fn without_transactions(mut self) -> Self {
        self.config
            .connection
            .options
            .shift_remove("transactional.id");
        self
    }

    /// Opens a producer session.
    pub fn build(self) -> Result<Producer> {
        self.message
            .as_ref()
            .map_err(|error| KafkaError::Configuration(error.to_string()))?;
        self.create()
    }

    fn create(&self) -> Result<Producer> {
        self.global.validate()?;
        let mut options = self.config.client_options(&self.global)?;
        // Delivery futures must receive both successes and errors.
        options.insert("delivery.report.only.error".into(), "false".into());
        if self.transactional_retries.is_some() && !options.contains_key("transactional.id") {
            return Err(KafkaError::Configuration(
                "a transactional producer requires transactional.id".into(),
            ));
        }
        let flush_attempts = self.flush_attempts.unwrap_or(self.global.flush_retries);
        let flush_timeout = self
            .flush_timeout
            .unwrap_or(Duration::from_millis(self.global.flush_timeout_ms));
        if flush_attempts == 0 || flush_timeout.is_zero() {
            return Err(KafkaError::Configuration(
                "flush timeout and attempts must be positive".into(),
            ));
        }
        super::validate_timeout(flush_timeout)?;
        let config = client_config(options)?;
        let backend: Box<dyn backend::ProducerBackend> = if let Some(state) = &self.fake {
            Box::new(super::fake::FakeProducer(state.clone()))
        } else {
            backend::connect(&config, self.callbacks.clone())?
        };
        Ok(Producer(Arc::new(Inner {
            backend: Arc::from(backend),
            state: Arc::new(tokio::sync::Mutex::new(State::default())),
            serializer: self.serializer.clone(),
            message_id: self.global.message_id_key.as_str().into(),
            callbacks: self.callbacks.clone(),
            flush_callback: self.flush_callback.clone(),
            flush_attempts,
            flush_timeout,
            flush_backoff: Duration::from_millis(self.global.flush_retry_sleep_ms),
            async_send: self.async_send,
        })))
    }

    /// Builds a synchronous producer, sends the current message, and awaits delivery.
    pub async fn send(mut self) -> Result<bool> {
        self.async_send = false;
        let message = std::mem::replace(&mut self.message, Ok(Message::new(self.topic.clone())))?;
        let message = if message.topic().is_empty() {
            message.on_topic(self.topic.clone())
        } else {
            message
        };
        let producer = tokio::task::spawn_blocking(move || self.create()).await??;
        let sent = producer.produce(message).await;
        tokio::task::spawn_blocking(move || drop(producer)).await?;
        sent
    }
}

fn default_serializer() -> Arc<dyn MessageSerializer> {
    #[cfg(feature = "json")]
    return Arc::new(crate::message::json::JsonSerializer);
    #[cfg(not(feature = "json"))]
    return Arc::new(crate::message::raw::RawSerializer);
}
