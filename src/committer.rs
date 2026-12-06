//! Offset commit strategies and the extension points for custom committers.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use rdkafka::{consumer::CommitMode, types::RDKafkaErrorCode};
use tokio::sync::Mutex;

use crate::{
    Result,
    consumer::{CommitTarget, ConsumerHandle, MessageRef},
    message::ConsumedMessage,
    support::{NativeSleeper, RetryPolicy, Sleeper, retry},
};

/// The offset operations available to consumer strategies.
#[async_trait]
pub trait Committer: Send + Sync {
    /// Handles the offset of a completed record.
    async fn commit_message(&self, message: &ConsumedMessage, success: bool) -> Result<()>;
    /// Commits a record after confirmed dead-letter delivery.
    async fn commit_dlq(&self, message: &ConsumedMessage) -> Result<()>;
    /// Commits a manually selected offset target.
    async fn commit(&self, target: CommitTarget) -> Result<()>;
    /// Requests an asynchronous offset commit.
    async fn commit_async(&self, target: CommitTarget) -> Result<()>;

    /// Flushes processed offsets when a consumer exits cleanly.
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

/// Creates the committer for a consumer session.
pub trait CommitterFactory: Send + Sync {
    /// Receives the batch size and the retry count selected by the builder.
    fn make(&self, handler: ConsumerHandle, batch_size: usize, retries: u32) -> Arc<dyn Committer>;
}

/// A committer that writes offsets through the current consumer session.
pub struct KafkaCommitter(pub ConsumerHandle);

#[async_trait]
impl Committer for KafkaCommitter {
    async fn commit_message(&self, message: &ConsumedMessage, _success: bool) -> Result<()> {
        self.0
            .commit_direct(message.try_into()?, CommitMode::Sync)
            .await
    }

    async fn commit_dlq(&self, message: &ConsumedMessage) -> Result<()> {
        self.0
            .commit_direct(message.try_into()?, CommitMode::Sync)
            .await
    }

    async fn commit(&self, target: CommitTarget) -> Result<()> {
        self.0.commit_direct(target, CommitMode::Sync).await
    }

    async fn commit_async(&self, target: CommitTarget) -> Result<()> {
        self.0.commit_direct(target, CommitMode::Async).await
    }
}

/// Buffers the highest completed offset per topic partition.
pub struct BatchCommitter {
    handle: ConsumerHandle,
    batch_size: usize,
    pending: Mutex<Batch>,
}

#[derive(Default)]
struct Batch {
    offsets: BTreeMap<(String, i32), MessageRef>,
    count: usize,
}

impl BatchCommitter {
    /// Creates a batch committer. Size zero is treated as one.
    pub fn new(handle: ConsumerHandle, batch_size: usize) -> Self {
        Self {
            handle,
            batch_size: batch_size.max(1),
            pending: Mutex::default(),
        }
    }

    async fn add(&self, message: &ConsumedMessage, force: bool) -> Result<()> {
        let offset = MessageRef::try_from(message)?;
        let part = offset.partition();
        let key = (part.topic.clone(), part.partition);
        let mut pending = self.pending.lock().await;
        let update = pending.offsets.get(&key).is_none_or(|existing| {
            existing.lease() != offset.lease()
                || existing.partition().offset.to_raw() <= part.offset.to_raw()
        });
        if update {
            pending.offsets.insert(key, offset);
        }
        pending.count = pending.count.saturating_add(1);
        if force || pending.count >= self.batch_size {
            self.commit_pending(&mut pending).await?;
        }
        Ok(())
    }

    async fn commit_pending(&self, pending: &mut Batch) -> Result<()> {
        if !pending.offsets.is_empty() {
            self.handle
                .commit_records(pending.offsets.values().cloned().collect())
                .await?;
        }
        pending.offsets.clear();
        pending.count = 0;
        Ok(())
    }
}

#[async_trait]
impl Committer for BatchCommitter {
    async fn commit_message(&self, message: &ConsumedMessage, _success: bool) -> Result<()> {
        self.add(message, false).await
    }

    async fn commit_dlq(&self, message: &ConsumedMessage) -> Result<()> {
        self.add(message, true).await
    }

    async fn commit(&self, target: CommitTarget) -> Result<()> {
        self.handle.commit_direct(target, CommitMode::Sync).await
    }

    async fn commit_async(&self, target: CommitTarget) -> Result<()> {
        self.handle.commit_direct(target, CommitMode::Async).await
    }

    async fn flush(&self) -> Result<()> {
        let mut pending = self.pending.lock().await;
        self.commit_pending(&mut pending).await
    }
}

/// Retries temporary broker errors using the PHP default exponential backoff.
pub struct RetryableCommitter {
    inner: Arc<dyn Committer>,
    sleeper: Arc<dyn Sleeper>,
    policy: RetryPolicy,
}

impl RetryableCommitter {
    /// Wraps a committer with an injectable async sleeper and retry budget.
    pub fn new(inner: Arc<dyn Committer>, sleeper: Arc<dyn Sleeper>, max_retries: u32) -> Self {
        Self {
            inner,
            sleeper,
            policy: RetryPolicy {
                max_retries,
                initial_delay: Duration::from_secs(1),
                exponential: true,
            },
        }
    }

    async fn run<T, F: std::future::Future<Output = Result<T>>>(
        &self,
        operation: impl FnMut() -> F,
    ) -> Result<T> {
        retry(self.sleeper.as_ref(), self.policy, operation, |error| {
            matches!(
                error.client_code(),
                Some(
                    RDKafkaErrorCode::IllegalGeneration
                        | RDKafkaErrorCode::RequestTimedOut
                        | RDKafkaErrorCode::RebalanceInProgress
                )
            )
        })
        .await
    }
}

#[async_trait]
impl Committer for RetryableCommitter {
    async fn commit_message(&self, message: &ConsumedMessage, success: bool) -> Result<()> {
        self.run(|| self.inner.commit_message(message, success))
            .await
    }

    async fn commit_dlq(&self, message: &ConsumedMessage) -> Result<()> {
        self.run(|| self.inner.commit_dlq(message)).await
    }

    async fn commit(&self, target: CommitTarget) -> Result<()> {
        self.run(|| self.inner.commit(target.clone())).await
    }

    async fn commit_async(&self, target: CommitTarget) -> Result<()> {
        self.run(|| self.inner.commit_async(target.clone())).await
    }

    async fn flush(&self) -> Result<()> {
        self.run(|| self.inner.flush()).await
    }
}

/// Skips offset writes, suitable for consumers without a group.
pub struct VoidCommitter;

#[async_trait]
impl Committer for VoidCommitter {
    async fn commit_message(&self, _message: &ConsumedMessage, _success: bool) -> Result<()> {
        Ok(())
    }
    async fn commit_dlq(&self, _message: &ConsumedMessage) -> Result<()> {
        Ok(())
    }
    async fn commit(&self, _target: CommitTarget) -> Result<()> {
        Ok(())
    }
    async fn commit_async(&self, _target: CommitTarget) -> Result<()> {
        Ok(())
    }
}

/// Selects immediate or batched commits with transient broker retries.
pub struct DefaultCommitterFactory;

impl CommitterFactory for DefaultCommitterFactory {
    fn make(&self, handle: ConsumerHandle, batch_size: usize, retries: u32) -> Arc<dyn Committer> {
        let committer: Arc<dyn Committer> = if batch_size <= 1 {
            Arc::new(KafkaCommitter(handle))
        } else {
            Arc::new(BatchCommitter::new(handle, batch_size))
        };
        Arc::new(RetryableCommitter::new(
            committer,
            Arc::new(NativeSleeper),
            retries,
        ))
    }
}

/// A compatibility committer that rejoins its group after a failed record.
pub mod legacy {
    use super::*;

    /// Resubscribes after failure. Replay depends on the stored group offset.
    #[deprecated(note = "use handler retries, stop on failure, or a dead-letter topic")]
    pub struct SeekToCurrentErrorCommitter {
        handle: ConsumerHandle,
        inner: Arc<dyn Committer>,
    }

    // Implement the deprecated contract for applications migrating existing policies.
    #[expect(deprecated)]
    impl SeekToCurrentErrorCommitter {
        /// Wraps a committer and uses the handle to rejoin the group on failure.
        pub fn new(handle: ConsumerHandle, inner: Arc<dyn Committer>) -> Self {
            Self { handle, inner }
        }
    }

    #[expect(deprecated)]
    #[async_trait]
    impl Committer for SeekToCurrentErrorCommitter {
        async fn commit_message(&self, message: &ConsumedMessage, success: bool) -> Result<()> {
            if success {
                self.inner.commit_message(message, true).await
            } else {
                self.handle.resubscribe().await
            }
        }
        async fn commit_dlq(&self, message: &ConsumedMessage) -> Result<()> {
            self.inner.commit_dlq(message).await
        }
        async fn commit(&self, target: CommitTarget) -> Result<()> {
            self.inner.commit(target).await
        }
        async fn commit_async(&self, target: CommitTarget) -> Result<()> {
            self.inner.commit_async(target).await
        }
        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }
}
