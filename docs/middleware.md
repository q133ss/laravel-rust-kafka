# Middleware

A middleware receives the decoded message and the rest of the pipeline. Call `next.run(message)` to continue; returning without calling it short-circuits the handler.

```rust
use async_trait::async_trait;
use laravel_rust_kafka::{error::HandlerError, handler::{Middleware, Next}, message::ConsumedMessage};

struct Tracing;

#[async_trait]
impl Middleware for Tracing {
    async fn handle(&self, message: ConsumedMessage, next: Next<'_>) -> Result<ConsumedMessage, HandlerError> {
        tracing::info!(topic = message.topic(), offset = message.offset(), "kafka message");
        next.run(message).await
    }
}
```

Register middleware in execution order:

```rust
kafka.consumer(["orders"])
    .with_middleware(Tracing)
    .with_handler(handler)
    .build()?;
```

A `retry_failed_messages` retry reruns the whole middleware chain, not only the terminal handler, so middleware side effects may run more than once. The queued-handler variant wraps the dispatch itself: returning successfully means the job was accepted by the Laravel queue, not that the job finished. Queue retries are controlled by the queue worker.
