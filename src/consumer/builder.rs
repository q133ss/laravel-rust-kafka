use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use async_trait::async_trait;
use indexmap::IndexSet;

use crate::{
    ConfigCallbacks, KafkaError, Result,
    committer::{CommitterFactory, DefaultCommitterFactory},
    config::{ConsumerConfig, KafkaConfig, RebalanceStrategy, Sasl, SecurityProtocol},
    error::HandlerError,
    handler::{Handler, Middleware},
    logging::{KafkaLogger, TracingLogger},
    message::MessageDeserializer,
};

use super::{
    Consumer, ConsumerHandle, TopicPartition,
    backend::{AssignmentCallback, ConsumerCallbacks, OffsetCommitCallback, RebalanceCallback},
    offsets::into_list,
};

type CallbackFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
pub(super) type Callback = Arc<dyn Fn(ConsumerHandle) -> CallbackFuture + Send + Sync>;
pub(super) type RecordCallback = Arc<dyn Fn(&crate::message::ConsumedMessage) + Send + Sync>;
pub(super) type ErrorPredicate = Arc<dyn Fn(&HandlerError) -> bool + Send + Sync>;

/// A source of restart tokens. A changed value requests graceful consumer shutdown.
#[async_trait]
pub trait RestartSource: Send + Sync {
    /// Returns the current restart token.
    async fn token(&self) -> Result<Option<String>>;
}

/// Configures Kafka subscriptions, processing, and offset policies.
pub struct ConsumerBuilder {
    pub(super) global: Arc<KafkaConfig>,
    pub(super) config: ConsumerConfig,
    pub(super) topics: IndexSet<String>,
    pub(super) assignment: Vec<TopicPartition>,
    pub(super) client_callbacks: ConfigCallbacks,
    pub(super) callbacks: ConsumerCallbacks,
    pub(super) logger: Arc<dyn KafkaLogger>,
    pub(super) handler: Option<Arc<dyn Handler>>,
    pub(super) middlewares: Vec<Arc<dyn Middleware>>,
    pub(super) deserializer: Arc<dyn MessageDeserializer>,
    pub(super) committer: Arc<dyn CommitterFactory>,
    pub(super) batch_size: usize,
    pub(super) max_commit_retries: u32,
    pub(super) max_messages: i64,
    pub(super) max_time: Duration,
    pub(super) stop_after_last: bool,
    pub(super) stop_on_failure: Option<ErrorPredicate>,
    pub(super) retries: u32,
    pub(super) backoff: Duration,
    pub(super) retry_when: Option<ErrorPredicate>,
    pub(super) dlq: Option<Option<String>>,
    pub(super) before: Vec<Callback>,
    pub(super) record_callback: Option<RecordCallback>,
    pub(super) after: Vec<Callback>,
    pub(super) on_stop: Option<Callback>,
    pub(super) restart: Option<Arc<dyn RestartSource>>,
    pub(super) fake: Option<Arc<crate::testing::FakeState>>,
}

impl ConsumerBuilder {
    /// Creates a builder with an initial topic subscription.
    pub fn new<T: Into<String>>(
        config: impl Into<Arc<KafkaConfig>>,
        topics: impl IntoIterator<Item = T>,
    ) -> Self {
        Self {
            global: config.into(),
            config: ConsumerConfig::default(),
            topics: topics.into_iter().map(Into::into).collect(),
            assignment: Vec::new(),
            client_callbacks: ConfigCallbacks::default(),
            callbacks: ConsumerCallbacks::default(),
            logger: Arc::new(TracingLogger),
            handler: None,
            middlewares: Vec::new(),
            deserializer: default_deserializer(),
            committer: Arc::new(DefaultCommitterFactory),
            batch_size: 1,
            max_commit_retries: 6,
            max_messages: -1,
            max_time: Duration::ZERO,
            stop_after_last: false,
            stop_on_failure: None,
            retries: 0,
            backoff: Duration::ZERO,
            retry_when: None,
            dlq: None,
            before: Vec::new(),
            record_callback: None,
            after: Vec::new(),
            on_stop: None,
            restart: None,
            fake: None,
        }
    }

    /// Adds unique topics or regular expressions prefixed with `^`.
    pub fn subscribe<T: Into<String>>(mut self, topics: impl IntoIterator<Item = T>) -> Self {
        self.topics.extend(topics.into_iter().map(Into::into));
        self
    }

    /// Overrides the bootstrap brokers.
    pub fn with_brokers(mut self, brokers: impl Into<String>) -> Self {
        self.config.connection.brokers = Some(brokers.into());
        self
    }

    /// Selects the group ID.
    pub fn with_group_id(mut self, group: impl Into<String>) -> Self {
        self.config.group_id = Some(Some(group.into()));
        self
    }

    /// Clears the group ID. Use only with manual partition assignment.
    pub fn without_group(mut self) -> Self {
        self.config.group_id = Some(None);
        self
    }

    /// Sets the processing handler.
    pub fn with_handler(mut self, handler: impl Handler + 'static) -> Self {
        self.handler = Some(Arc::new(handler));
        self
    }

    /// Sets a shared processing handler obtained from a registry or container.
    pub fn with_shared_handler(mut self, handler: Arc<dyn Handler>) -> Self {
        self.handler = Some(handler);
        self
    }

    /// Dispatches a job to the Laravel queue for each decoded message.
    pub fn with_queued_handler<J: crate::handler::QueuedHandler + 'static>(self) -> Self {
        self.with_handler(crate::handler::QueueHandler::<J>::default())
    }

    /// Adds middleware to the processing pipeline.
    pub fn with_middleware(mut self, middleware: impl Middleware + 'static) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Changes the message decoder.
    pub fn using_deserializer(mut self, deserializer: impl MessageDeserializer + 'static) -> Self {
        self.deserializer = Arc::new(deserializer);
        self
    }

    /// Uses a shared message decoder.
    pub fn using_shared_deserializer(mut self, deserializer: Arc<dyn MessageDeserializer>) -> Self {
        self.deserializer = deserializer;
        self
    }

    /// Changes the structured error logger.
    pub fn with_logger(mut self, logger: Arc<dyn KafkaLogger>) -> Self {
        self.logger = logger;
        self
    }

    /// Selects the committer factory.
    pub fn using_committer_factory(mut self, factory: impl CommitterFactory + 'static) -> Self {
        self.committer = Arc::new(factory);
        self
    }

    /// Sets the number of records in an offset batch.
    pub fn with_commit_batch_size(mut self, size: usize) -> Self {
        self.batch_size = size;
        self
    }

    /// Sets the number of retries for temporary commit errors.
    pub fn with_max_commit_retries(mut self, retries: u32) -> Self {
        self.max_commit_retries = retries;
        self
    }

    /// Sets the record limit. Use minus one to consume indefinitely.
    pub fn with_max_messages(mut self, maximum: i64) -> Self {
        self.max_messages = maximum;
        self
    }

    /// Sets the time limit. Zero leaves the consumer running indefinitely.
    pub fn with_max_time(mut self, maximum: Duration) -> Self {
        self.max_time = maximum;
        self
    }

    /// Uses a named dead-letter topic or derives one from the first topic.
    pub fn with_dlq(mut self, topic: Option<&str>) -> Self {
        self.dlq = Some(topic.map(str::to_owned));
        self
    }

    /// Sets explicit SASL credentials and transport.
    pub fn with_sasl(mut self, sasl: Sasl) -> Self {
        self.config.connection.sasl = Some(sasl);
        self
    }

    /// Selects the transport security protocol.
    pub fn with_security_protocol(mut self, protocol: SecurityProtocol) -> Self {
        self.config.connection.security_protocol = Some(protocol);
        self
    }

    /// Enables or disables post-processing commits.
    pub fn with_auto_commit(mut self, enabled: bool) -> Self {
        self.config.auto_commit = Some(enabled);
        self
    }

    /// Disables post-processing commits so a handler can commit explicitly.
    pub fn with_manual_commit(self) -> Self {
        self.with_auto_commit(false)
    }

    /// Selects a Kafka group partition assignment strategy.
    pub fn with_rebalance_strategy(self, strategy: RebalanceStrategy) -> Self {
        self.with_option("partition.assignment.strategy", strategy.as_str())
    }

    /// Adds a librdkafka option.
    pub fn with_option(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.config
            .connection
            .options
            .insert(name.into(), value.to_string());
        self
    }

    /// Adds librdkafka options.
    pub fn with_options<K, V>(mut self, options: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: ToString,
    {
        for (name, value) in options {
            self = self.with_option(name, value);
        }
        self
    }

    /// Stops when all assigned partitions reach EOF or an assigned consumer polls without data.
    pub fn stop_after_last_message(mut self, enabled: bool) -> Self {
        self.stop_after_last = enabled;
        self
    }

    /// Selects whether to stop at a failed record after exhausting retry and recovery.
    pub fn stop_on_failure(mut self, enabled: bool) -> Self {
        self.stop_on_failure = enabled.then(|| Arc::new(|_: &HandlerError| true) as ErrorPredicate);
        self
    }

    /// Stops when the final processing error matches a predicate.
    pub fn stop_on_failure_when(
        mut self,
        predicate: impl Fn(&HandlerError) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.stop_on_failure = Some(Arc::new(predicate));
        self
    }

    /// Retries handler and middleware execution with constant backoff.
    pub fn retry_failed_messages(mut self, retries: u32, backoff: Duration) -> Self {
        self.retries = retries;
        self.backoff = backoff;
        self
    }

    /// Limits retries to matching processing errors.
    pub fn retry_when(
        mut self,
        predicate: impl Fn(&HandlerError) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.retry_when = Some(Arc::new(predicate));
        self
    }

    /// Invokes an asynchronous callback before each poll iteration.
    pub fn before_consuming<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(ConsumerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.before
            .push(Arc::new(move |handle| Box::pin(callback(handle))));
        self
    }

    /// Invokes an asynchronous callback after each poll iteration.
    pub fn after_consuming<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(ConsumerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.after
            .push(Arc::new(move |handle| Box::pin(callback(handle))));
        self
    }

    /// Invokes an asynchronous callback once at clean shutdown.
    pub fn on_stop_consuming<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(ConsumerHandle) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_stop = Some(Arc::new(move |handle| Box::pin(callback(handle))));
        self
    }

    /// Sets a fixed assignment. If populated, it takes precedence over subscriptions.
    pub fn assign_partitions(mut self, partitions: Vec<TopicPartition>) -> Self {
        self.assignment = partitions;
        self
    }

    /// Observes assignments without changing the offsets. Replaces the previous assignment callback.
    pub fn with_partition_assignment_callback(
        mut self,
        callback: impl Fn(&[TopicPartition]) + Send + Sync + 'static,
    ) -> Self {
        self.callbacks.assignment = Some(Arc::new(move |assignment| {
            callback(assignment);
            Ok(())
        }));
        self
    }

    /// Edits assigned offsets synchronously. A later assignment callback takes precedence.
    pub fn assign_partitions_with_offsets(mut self, callback: Arc<AssignmentCallback>) -> Self {
        self.callbacks.assignment = Some(callback);
        self
    }

    /// Installs client error, log, statistics, and OAuth callbacks.
    pub fn with_callbacks(mut self, callbacks: ConfigCallbacks) -> Self {
        self.client_callbacks = callbacks;
        self
    }

    /// Observes rebalance events after the assignment change.
    pub fn with_rebalance_callback(mut self, callback: Arc<RebalanceCallback>) -> Self {
        self.callbacks.rebalance = Some(callback);
        self
    }

    /// Observes each polled record before deserialization.
    pub fn with_message_callback(
        mut self,
        callback: impl Fn(&crate::message::ConsumedMessage) + Send + Sync + 'static,
    ) -> Self {
        self.record_callback = Some(Arc::new(callback));
        self
    }

    /// Observes native commit results.
    pub fn with_offset_commit_callback(mut self, callback: Arc<OffsetCommitCallback>) -> Self {
        self.callbacks.offset_commit = Some(callback);
        self
    }

    /// Polls a restart token source at the configured interval.
    pub fn with_restart_source(mut self, source: Arc<dyn RestartSource>) -> Self {
        self.restart = Some(source);
        self
    }

    pub(crate) fn with_fake(mut self, fake: Option<Arc<crate::testing::FakeState>>) -> Self {
        self.fake = fake;
        self
    }

    /// Validates the builder and prepares a consumer without opening network connections.
    pub fn build(mut self) -> Result<Consumer> {
        self.global.validate()?;
        if self.handler.is_none() {
            return Err(KafkaError::Configuration(
                "a Kafka consumer requires a handler".into(),
            ));
        }
        if self
            .topics
            .iter()
            .any(|topic| topic.trim().is_empty() || topic.contains('\0'))
        {
            return Err(KafkaError::Configuration(
                "invalid Kafka subscription topic".into(),
            ));
        }
        if self.topics.is_empty() && self.assignment.is_empty() && self.fake.is_none() {
            return Err(KafkaError::Configuration(
                "subscribe to a topic or assign partitions".into(),
            ));
        }
        let dlq = match self.dlq.take() {
            Some(topic) => {
                let first = self.topics.first().ok_or(KafkaError::DlqWithoutTopics)?;
                let topic = topic.unwrap_or_else(|| format!("{first}-dlq"));
                if !valid_dlq_topic(&topic) {
                    return Err(KafkaError::Configuration(
                        "invalid dead-letter topic".into(),
                    ));
                }
                Some(topic)
            }
            None => None,
        };
        if !self.assignment.is_empty() {
            into_list(&self.assignment)?;
        }
        let max_messages = match self.max_messages {
            -1 => None,
            n if n >= 0 => Some(n as u64),
            _ => {
                return Err(KafkaError::Configuration(
                    "max messages must be -1 or nonnegative".into(),
                ));
            }
        };
        self.config.store_after_processing = true;
        let mut options = self
            .config
            .client_options(&self.global, self.assignment.is_empty())?;
        if options
            .get("partition.assignment.strategy")
            .is_some_and(|strategies| {
                strategies
                    .split(',')
                    .any(|strategy| strategy.trim() == "sticky")
            })
        {
            return Err(KafkaError::Configuration(
                "librdkafka supports cooperative-sticky, and has no eager sticky assignor".into(),
            ));
        }
        let has_group = options.contains_key("group.id");
        let effective_auto_commit = has_group
            && matches!(
                options.get("enable.auto.commit").map(String::as_str),
                Some("true" | "1" | "yes" | "on" | "t" | "y")
            );
        if !has_group && self.fake.is_none() {
            // librdkafka requires a native group ID even for a fixed assignment.
            // A private ID enables polling without exposing offset commits.
            options.insert(
                "group.id".into(),
                format!("laravel-kafka-assigned-{}", uuid::Uuid::new_v4()),
            );
            options.insert("enable.auto.commit".into(), "false".into());
        }
        let client = crate::config::client_config(options)?;
        let handle = ConsumerHandle::new(max_messages, !effective_auto_commit);
        Consumer::new(self, client, handle, has_group, dlq)
    }
}

fn valid_dlq_topic(name: &str) -> bool {
    !matches!(name, "" | "." | "..")
        && name.len() <= 249
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn default_deserializer() -> Arc<dyn MessageDeserializer> {
    #[cfg(feature = "json")]
    return Arc::new(crate::message::json::JsonDeserializer);
    #[cfg(not(feature = "json"))]
    return Arc::new(crate::message::raw::RawDeserializer);
}
