use std::marker::PhantomData;

use async_trait::async_trait;
use laravel::{
    context::Context,
    queue::{Job, dispatch},
};

use super::Handler;
use crate::{KafkaError, consumer::ConsumerHandle, error::HandlerError, message::ConsumedMessage};

/// Builds a Laravel queue job from a decoded Kafka message.
pub trait QueuedHandler: Job {
    /// Creates a job value that can run on a Laravel queue worker.
    fn from_message(message: ConsumedMessage) -> Self;
}

/// Dispatches decoded records using the Laravel queue manager.
pub struct QueueHandler<J> {
    connection: Option<String>,
    queue: Option<String>,
    job: PhantomData<fn() -> J>,
}

impl<J> Default for QueueHandler<J> {
    fn default() -> Self {
        Self {
            connection: None,
            queue: None,
            job: PhantomData,
        }
    }
}

impl<J> QueueHandler<J> {
    /// Overrides the queue connection.
    pub fn on_connection(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    /// Overrides the queue name.
    pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }
}

#[async_trait]
impl<J: QueuedHandler + 'static> Handler for QueueHandler<J> {
    async fn handle(
        &self,
        message: &ConsumedMessage,
        _consumer: &ConsumerHandle,
    ) -> Result<(), HandlerError> {
        if Context::current().is_none() {
            return Err(KafkaError::Framework(
                "queued Kafka handlers require an active Laravel scope".into(),
            )
            .into());
        }
        let mut pending = dispatch(J::from_message(message.clone()));
        if let Some(connection) = &self.connection {
            pending = pending.on_connection(connection);
        }
        if let Some(queue) = &self.queue {
            pending = pending.on_queue(queue);
        }
        pending
            .await
            .map_err(|error| KafkaError::Framework(error.to_string()))?;
        Ok(())
    }
}
