//! Asynchronous handlers, middleware, and retry policies.

mod queued;
pub use queued::{QueueHandler, QueuedHandler};

use std::{future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;

use crate::{
    consumer::ConsumerHandle,
    error::HandlerError,
    message::ConsumedMessage,
    support::{NativeSleeper, RetryPolicy, retry},
};

/// A handler can process a message, recover a failure, and select a dead-letter key.
#[async_trait]
pub trait Handler: Send + Sync {
    /// Handles the incoming record.
    async fn handle(
        &self,
        message: &ConsumedMessage,
        consumer: &ConsumerHandle,
    ) -> Result<(), HandlerError>;

    /// Attempts recovery. A successful recovery suppresses dead-letter publication.
    async fn failed(
        &self,
        _message: &ConsumedMessage,
        error: HandlerError,
    ) -> Result<(), HandlerError> {
        Err(error)
    }

    /// Selects the key for a dead-letter record.
    fn producer_key(&self, message: &ConsumedMessage) -> Option<Bytes> {
        message.raw_key().cloned()
    }
}

/// Handler backed by an asynchronous function taking owned, cheaply cloned arguments.
pub struct CallableHandler<F>(F);

/// Converts an asynchronous function into a handler.
pub fn handler_fn<F, Fut>(handler: F) -> CallableHandler<F>
where
    F: Fn(ConsumedMessage, ConsumerHandle) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), HandlerError>> + Send,
{
    CallableHandler(handler)
}

#[async_trait]
impl<F, Fut> Handler for CallableHandler<F>
where
    F: Fn(ConsumedMessage, ConsumerHandle) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), HandlerError>> + Send,
{
    async fn handle(
        &self,
        message: &ConsumedMessage,
        consumer: &ConsumerHandle,
    ) -> Result<(), HandlerError> {
        (self.0)(message.clone(), consumer.clone()).await
    }
}

/// Intercepts a message and may pass it to the remainder of the pipeline.
#[async_trait]
pub trait Middleware: Send + Sync {
    /// Handles an input record and returns the resulting message.
    async fn handle(
        &self,
        message: ConsumedMessage,
        next: Next<'_>,
    ) -> Result<ConsumedMessage, HandlerError>;
}

/// The remainder of a middleware pipeline.
pub struct Next<'a> {
    middleware: &'a [Arc<dyn Middleware>],
    handler: &'a dyn Handler,
    consumer: &'a ConsumerHandle,
}

impl<'a> Next<'a> {
    pub(crate) fn new(
        middleware: &'a [Arc<dyn Middleware>],
        handler: &'a dyn Handler,
        consumer: &'a ConsumerHandle,
    ) -> Self {
        Self {
            middleware,
            handler,
            consumer,
        }
    }

    /// Runs subsequent middleware and the terminal handler.
    pub async fn run(self, message: ConsumedMessage) -> Result<ConsumedMessage, HandlerError> {
        if let Some((head, tail)) = self.middleware.split_first() {
            head.handle(
                message,
                Self {
                    middleware: tail,
                    ..self
                },
            )
            .await
        } else {
            self.handler.handle(&message, self.consumer).await?;
            Ok(message)
        }
    }
}

/// Selects retry parameters for a wrapped handler.
pub trait RetryStrategy: Send + Sync {
    /// Returns backoff and attempt limits.
    fn policy(&self) -> RetryPolicy;
}

/// PHP-compatible handler retry defaults.
pub struct DefaultRetryStrategy;

impl RetryStrategy for DefaultRetryStrategy {
    fn policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_retries: 6,
            initial_delay: Duration::from_secs(1),
            exponential: true,
        }
    }
}

/// Adds retry behavior to an individual handler.
pub struct RetryableHandler<H, S = DefaultRetryStrategy> {
    handler: H,
    strategy: S,
}

impl<H, S> RetryableHandler<H, S> {
    /// Wraps a handler with the given strategy.
    pub fn new(handler: H, strategy: S) -> Self {
        Self { handler, strategy }
    }
}

#[async_trait]
impl<H: Handler, S: RetryStrategy> Handler for RetryableHandler<H, S> {
    async fn handle(
        &self,
        message: &ConsumedMessage,
        consumer: &ConsumerHandle,
    ) -> Result<(), HandlerError> {
        retry(
            &NativeSleeper,
            self.strategy.policy(),
            || self.handler.handle(message, consumer),
            |_| !consumer.is_stop_requested(),
        )
        .await
    }

    async fn failed(
        &self,
        message: &ConsumedMessage,
        error: HandlerError,
    ) -> Result<(), HandlerError> {
        self.handler.failed(message, error).await
    }

    fn producer_key(&self, message: &ConsumedMessage) -> Option<Bytes> {
        self.handler.producer_key(message)
    }
}
