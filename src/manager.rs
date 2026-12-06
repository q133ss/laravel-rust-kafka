//! Standalone Kafka entry point and reusable asynchronous producer.

use std::sync::Arc;

use crate::{KafkaError, console::LaravelRestartSource, logging::KafkaLogger};
use laravel::cache::{CacheManager, Repository};
use tokio::sync::OnceCell;

use crate::{
    Result,
    config::KafkaConfig,
    message::{KafkaMessage, Message},
    producer::{Producer, ProducerBuilder},
};

/// Owns Kafka defaults and lazily creates reusable clients.
#[derive(Clone)]
pub struct KafkaManager {
    pub(crate) config: Arc<KafkaConfig>,
    asynchronous: Arc<OnceCell<Producer>>,
    logger: Option<Arc<dyn KafkaLogger>>,
    cache: Option<Arc<CacheManager>>,
    fake: Option<Arc<crate::testing::FakeState>>,
}

impl KafkaManager {
    /// Creates a manager without opening Kafka connections.
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            config: Arc::new(config),
            logger: None,
            cache: None,
            fake: None,
            asynchronous: Arc::new(OnceCell::new()),
        }
    }

    /// Returns a manager with the same configuration and fresh cached clients.
    pub fn fresh(&self) -> Self {
        Self {
            config: self.config.clone(),
            logger: self.logger.clone(),
            cache: self.cache.clone(),
            fake: self.fake.clone(),
            asynchronous: Arc::new(OnceCell::new()),
        }
    }

    /// Starts a synchronous publish operation.
    pub fn publish(&self, topic: impl Into<Arc<str>>) -> ProducerBuilder {
        ProducerBuilder::new(self.config.clone(), topic).with_fake(self.fake.clone())
    }

    /// Starts configuration of a consumer subscription.
    pub fn consumer<T: Into<String>>(
        &self,
        topics: impl IntoIterator<Item = T>,
    ) -> crate::consumer::ConsumerBuilder {
        let mut builder = crate::consumer::ConsumerBuilder::new(self.config.clone(), topics);
        if let Some(logger) = &self.logger {
            builder = builder.with_logger(logger.clone());
        }
        if let Some(cache) = &self.cache
            && self.fake.is_none()
        {
            builder = builder.with_restart_source(Arc::new(LaravelRestartSource {
                cache: cache.clone(),
                store: self.config.cache_store.clone(),
            }));
        }
        builder.with_fake(self.fake.clone())
    }

    pub(crate) fn with_fake(mut self, state: Arc<crate::testing::FakeState>) -> Self {
        self.fake = Some(state);
        self.asynchronous = Arc::new(OnceCell::new());
        self
    }

    pub(crate) fn with_laravel(
        mut self,
        logger: Arc<dyn KafkaLogger>,
        cache: Arc<CacheManager>,
    ) -> Self {
        self.logger = Some(logger);
        self.cache = Some(cache);
        self
    }

    pub(crate) fn cache_store(&self) -> Result<Repository> {
        self.cache
            .as_ref()
            .ok_or_else(|| KafkaError::Framework("Kafka manager has no cache manager".into()))?
            .store(&self.config.cache_store)
            .map_err(|error| KafkaError::Framework(error.to_string()))
    }

    /// Returns a handle to the shared asynchronous producer.
    pub fn async_publish(&self, topic: impl Into<Arc<str>>) -> AsyncProducer {
        AsyncProducer {
            manager: self.clone(),
            topic: topic.into(),
        }
    }

    /// Returns a handle to the shared asynchronous producer.
    pub fn publish_async(&self, topic: impl Into<Arc<str>>) -> AsyncProducer {
        self.async_publish(topic)
    }
}

/// A topic handle that shares its manager's bounded async producer.
#[derive(Clone)]
pub struct AsyncProducer {
    manager: KafkaManager,
    topic: Arc<str>,
}

impl AsyncProducer {
    async fn producer(&self) -> Result<&Producer> {
        self.manager
            .asynchronous
            .get_or_try_init(|| async {
                let builder = self.manager.publish(self.topic.clone()).asynchronous();
                tokio::task::spawn_blocking(move || builder.build()).await?
            })
            .await
    }

    /// Enqueues the record and uses this handle's topic when the record has none.
    pub async fn send(&self, message: Message) -> Result<bool> {
        let message = if message.topic().is_empty() {
            message.on_topic(self.topic.clone())
        } else {
            message
        };
        self.producer().await?.produce(message).await
    }

    /// Waits for delivery of records queued on this manager's async producer.
    pub async fn flush(&self) -> Result<()> {
        if let Some(producer) = self.manager.asynchronous.get() {
            producer.flush().await?;
        }
        Ok(())
    }
}
