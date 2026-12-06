//! Kafka lifecycle events dispatched in an active Laravel application.

use laravel::{context::Context, event::Event};

use crate::message::Message;

/// The original message immediately before serialization.
#[derive(Event, Clone, Debug)]
#[event(at_dispatch)]
pub struct PublishingMessage {
    /// Outgoing message with its assigned identifier.
    pub message: Message,
}

/// The serialized message accepted into the local producer queue.
#[derive(Event, Clone, Debug)]
#[event(at_dispatch)]
pub struct MessagePublished {
    /// Wire-ready message.
    pub message: Message,
}

/// A producer enqueue, delivery, or flush error.
#[derive(Event, Clone, Debug)]
#[event(at_dispatch)]
pub struct CouldNotPublishMessage {
    /// librdkafka error code when available.
    pub code: Option<rdkafka::types::RDKafkaErrorCode>,
    /// Error message.
    pub reason: String,
}

pub(crate) async fn dispatch_if_scoped<E: Send + Sync + 'static>(event: E) -> crate::Result<()> {
    if Context::current().is_some() {
        laravel::event::dispatch(event)
            .await
            .map_err(|error| crate::KafkaError::Framework(error.to_string()))?;
    }
    Ok(())
}
