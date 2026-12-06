//! Runtime helpers shared by producer and consumer operations.

use async_trait::async_trait;
use std::{
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::time::Instant;

/// A message count with an optional limit.
pub struct MessageCounter {
    count: AtomicU64,
    limit: Option<u64>,
}

impl MessageCounter {
    /// Creates a new counter. `None` lets the consumer run without a message limit.
    pub fn new(limit: Option<u64>) -> Self {
        Self {
            count: AtomicU64::new(0),
            limit,
        }
    }

    /// Increments the number of records received.
    pub fn increment(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns the count.
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// Tests whether the configured limit has been reached.
    pub fn reached(&self) -> bool {
        self.limit.is_some_and(|limit| self.count() >= limit)
    }
}

/// A monotonic timer that can run indefinitely.
pub struct Timer(Option<Instant>);

impl Timer {
    /// Starts a timer that expires after the given duration or never expires with `None`.
    pub fn start(duration: Option<Duration>) -> Self {
        Self(duration.and_then(|duration| Instant::now().checked_add(duration)))
    }

    /// Returns the configured deadline.
    pub fn deadline(&self) -> Option<Instant> {
        self.0
    }

    /// Checks the deadline using Tokio's monotonic clock.
    pub fn expired(&self) -> bool {
        self.0.is_some_and(|deadline| Instant::now() >= deadline)
    }
}

/// A replaceable asynchronous sleep operation.
#[async_trait]
pub trait Sleeper: Send + Sync {
    /// Waits for the given duration.
    async fn sleep(&self, duration: Duration);
}

/// Sleeper backed by the Tokio timer.
pub struct NativeSleeper;

#[async_trait]
impl Sleeper for NativeSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Backoff parameters for a retry operation.
#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    /// Number of retries after the initial attempt.
    pub max_retries: u32,
    /// Wait before the first retry.
    pub initial_delay: Duration,
    /// Doubles the delay after each retry.
    pub exponential: bool,
}

/// Repeats an operation while its error matches the predicate and retries remain.
pub async fn retry<T, E, F: Future<Output = std::result::Result<T, E>>>(
    sleeper: &dyn Sleeper,
    policy: RetryPolicy,
    mut operation: impl FnMut() -> F,
    mut should_retry: impl FnMut(&E) -> bool,
) -> std::result::Result<T, E> {
    let mut delay = policy.initial_delay;
    for _ in 0..policy.max_retries {
        match operation().await {
            Err(error) if should_retry(&error) => {
                if !delay.is_zero() {
                    sleeper.sleep(delay).await;
                }
                if policy.exponential {
                    delay = delay.saturating_mul(2);
                }
            }
            result => return result,
        }
    }
    operation().await
}
