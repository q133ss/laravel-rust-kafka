//! Convenience functions for the active application's Kafka manager.

use std::sync::Arc;

use laravel::{container::Inject, context::Context};

use crate::{
    KafkaError, KafkaManager, Result, consumer::ConsumerBuilder, manager::AsyncProducer,
    producer::ProducerBuilder,
};

/// Resolves Kafka from the current Laravel application.
pub async fn manager() -> Result<Inject<KafkaManager>> {
    if Context::current().is_none() {
        return Err(KafkaError::Framework(
            "Kafka requires a Laravel scope or an explicit KafkaManager".into(),
        ));
    }
    laravel::resolve::<KafkaManager>()
        .await
        .map_err(|error| KafkaError::Framework(error.to_string()))
}

/// Starts publishing through the current application's manager.
pub async fn publish(topic: impl Into<Arc<str>>) -> Result<ProducerBuilder> {
    Ok(manager().await?.publish(topic))
}

/// Returns a shared asynchronous producer handle from the active application.
pub async fn async_publish(topic: impl Into<Arc<str>>) -> Result<AsyncProducer> {
    Ok(manager().await?.async_publish(topic))
}

/// Starts configuring a consumer through the current application's manager.
pub async fn consumer<T: Into<String>>(
    topics: impl IntoIterator<Item = T>,
) -> Result<ConsumerBuilder> {
    Ok(manager().await?.consumer(topics))
}
