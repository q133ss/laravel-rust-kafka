//! Standalone Kafka entry point and reusable asynchronous producer.

use std::sync::Arc;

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
}

impl KafkaManager {
    /// Creates a manager without opening Kafka connections.
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            config: Arc::new(config),
            asynchronous: Arc::new(OnceCell::new()),
        }
    }

    /// Returns a manager with the same configuration and fresh cached clients.
    pub fn fresh(&self) -> Self {
        Self {
            config: self.config.clone(),
            asynchronous: Arc::new(OnceCell::new()),
        }
    }

    /// Starts a synchronous publish operation.
    pub fn publish(&self, topic: impl Into<Arc<str>>) -> ProducerBuilder {
        ProducerBuilder::new(self.config.clone(), topic)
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
