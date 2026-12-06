//! Kafka producer builders, delivery reporting, and transactions.

mod backend;
mod builder;
mod fake;
pub use builder::ProducerBuilder;

use std::{collections::VecDeque, sync::Arc, time::Duration};

use rdkafka::{error::KafkaError as ClientError, types::RDKafkaErrorCode};
use tokio::sync::{Mutex, Semaphore, oneshot};

use crate::{
    ConfigCallbacks, KafkaError, Result,
    events::{CouldNotPublishMessage, MessagePublished, PublishingMessage, dispatch_if_scoped},
    message::{KafkaMessage, Message, MessageSerializer},
};

use self::backend::{ProducerBackend, Report};

/// Callback invoked after a successful flush with all delivered messages in enqueue order.
pub type FlushCallback = dyn Fn(&[Message]) + Send + Sync;

// librdkafka's transaction APIs accept signed millisecond timeouts.
const MAX_NATIVE_TIMEOUT: Duration = Duration::from_millis(i32::MAX as u64);

fn validate_timeout(timeout: Duration) -> Result<()> {
    if timeout > MAX_NATIVE_TIMEOUT {
        return Err(KafkaError::Configuration(
            "Kafka producer timeout exceeds i32::MAX milliseconds".into(),
        ));
    }
    Ok(())
}

const MAX_PENDING: usize = 1024;
static DROP_FLUSHES: Semaphore = Semaphore::const_new(4);

type Receipt = oneshot::Receiver<std::result::Result<(), ClientError>>;

struct Pending {
    message: Message,
    report: Report,
    receipt: Option<oneshot::Sender<std::result::Result<(), ClientError>>>,
}

#[derive(Default)]
struct State {
    pending: VecDeque<Pending>,
    transaction_initialized: bool,
}

struct Inner {
    backend: Arc<dyn ProducerBackend>,
    state: Arc<Mutex<State>>,
    serializer: Arc<dyn MessageSerializer>,
    message_id: Arc<str>,
    callbacks: ConfigCallbacks,
    flush_callback: Option<Arc<FlushCallback>>,
    flush_attempts: u32,
    flush_timeout: Duration,
    flush_backoff: Duration,
    async_send: bool,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if self.async_send
            && !self.backend.is_fake()
            && self
                .state
                .try_lock()
                .is_ok_and(|state| !state.pending.is_empty())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
            && let Ok(permit) = DROP_FLUSHES.try_acquire()
        {
            let backend = self.backend.clone();
            runtime.spawn_blocking(move || {
                let _permit = permit;
                if let Err(error) = backend.flush(Duration::from_millis(100)) {
                    tracing::debug!(%error, "Kafka producer drop flush incomplete");
                }
            });
        }
    }
}

/// An owned producer session. Clones share a bounded delivery queue and transaction state.
#[derive(Clone)]
pub struct Producer(Arc<Inner>);

impl Producer {
    /// Enqueues a message. Synchronous sessions also wait for delivery confirmation.
    pub async fn produce(&self, message: Message) -> Result<bool> {
        if message.topic().is_empty() || message.topic().contains('\0') {
            return Err(KafkaError::Configuration(
                "a producer record requires a valid topic".into(),
            ));
        }
        if self.0.backend.is_fake() {
            self.enqueue(&message).await?;
            self.flush().await?;
            return Ok(true);
        }
        let message = message.for_publish(self.0.message_id.clone());
        dispatch_if_scoped(PublishingMessage {
            message: message.clone(),
        })
        .await?;
        let encoded = self.0.serializer.serialize(message.clone()).await?;
        if encoded.topic() != message.topic()
            || encoded.partition() != message.partition()
            || encoded.get_message_identifier().ok() != message.get_message_identifier().ok()
        {
            return Err(KafkaError::Serialization(
                "serializer modified the destination or message ID".into(),
            ));
        }

        let receipt = match self.enqueue(&encoded).await {
            Ok(receipt) => receipt,
            Err(error) => {
                self.report_failure(&error).await;
                return Err(error);
            }
        };

        if let Err(error) = dispatch_if_scoped(MessagePublished { message: encoded }).await {
            tracing::error!(%error, "Kafka publish listener failed after enqueue");
        }
        if let Some(mut receipt) = receipt {
            let flush = self.flush().await;
            if let Ok(result) = receipt.try_recv() {
                result?;
            } else {
                flush?;
                return Err(ClientError::Canceled.into());
            }
        }
        Ok(true)
    }

    pub(crate) async fn forward(&self, message: Message) -> Result<()> {
        let receipt = self.enqueue(&message).await?;
        self.flush().await?;
        if let Some(receipt) = receipt {
            receipt.await.map_err(|_| ClientError::Canceled)??;
        }
        Ok(())
    }

    async fn enqueue(&self, message: &Message) -> Result<Option<Receipt>> {
        let deadline = tokio::time::Instant::now().checked_add(self.0.flush_timeout);
        loop {
            let mut state = self.0.state.lock().await;
            if state.pending.len() >= MAX_PENDING {
                drop(state);
                self.drain().await?;
            } else {
                match self.0.backend.enqueue(message) {
                    Ok(report) => {
                        let (receipt, receiver) = if self.0.async_send {
                            (None, None)
                        } else {
                            let (sender, receiver) = oneshot::channel();
                            (Some(sender), Some(receiver))
                        };
                        state.pending.push_back(Pending {
                            message: message.clone(),
                            report,
                            receipt,
                        });
                        return Ok(receiver);
                    }
                    Err(KafkaError::Client(ClientError::MessageProduction(
                        RDKafkaErrorCode::QueueFull,
                    ))) if deadline
                        .is_some_and(|deadline| tokio::time::Instant::now() < deadline) =>
                    {
                        drop(state);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    }

    /// Waits for queued delivery reports. A timeout also leaves the queue available for a later flush.
    pub async fn flush(&self) -> Result<()> {
        let result = self.drain().await;
        if let Err(error) = &result {
            self.report_failure(error).await;
        }
        result
    }

    async fn drain(&self) -> Result<()> {
        let mut state = self.0.state.clone().lock_owned().await;
        if state.pending.is_empty() {
            return Ok(());
        }
        let inner = self.0.clone();
        let outcomes = tokio::task::spawn_blocking(move || {
            // The owned guard serializes native operations even if the caller drops its future.
            let mut native = inner.backend.flush(inner.flush_timeout);
            for _ in 1..inner.flush_attempts {
                if !matches!(
                    native,
                    Err(KafkaError::Client(ClientError::Flush(
                        RDKafkaErrorCode::OperationTimedOut
                    )))
                ) {
                    break;
                }
                std::thread::sleep(inner.flush_backoff);
                native = inner.backend.flush(inner.flush_timeout);
            }
            native?;
            Ok::<_, KafkaError>(state)
        })
        .await??;
        state = outcomes;

        let mut completed = Vec::with_capacity(state.pending.len());
        while let Some(pending) = state.pending.front_mut() {
            let outcome = pending.report.as_mut().await;
            if let Some(pending) = state.pending.pop_front() {
                if let Some(receipt) = pending.receipt {
                    let _ = receipt.send(outcome.as_ref().map(|_| ()).map_err(Clone::clone));
                }
                completed.push((pending.message, outcome));
            }
        }
        drop(state);

        let mut failed = None;
        let mut delivered = Vec::new();
        for (message, result) in completed {
            if let Some(callback) = &self.0.callbacks.delivery {
                callback(&message, &result);
            }
            match result {
                Ok(_) if self.0.flush_callback.is_some() => delivered.push(message),
                Ok(_) => {}
                Err(error) if failed.is_none() => failed = Some(error),
                Err(_) => {}
            }
        }
        if let Some(error) = failed {
            return Err(error.into());
        }
        if let Some(callback) = &self.0.flush_callback
            && !delivered.is_empty()
        {
            callback(&delivered);
        }
        Ok(())
    }

    async fn report_failure(&self, error: &KafkaError) {
        let code = match error {
            KafkaError::Client(error) => error.rdkafka_error_code(),
            _ => None,
        };
        let event = CouldNotPublishMessage {
            code,
            reason: error.to_string(),
        };
        if let Err(listener_error) = dispatch_if_scoped(event).await {
            tracing::error!(%listener_error, "Kafka publish failure listener failed");
        }
    }

    /// Initializes a transactional producer lazily and begins a transaction.
    pub async fn begin_transaction(&self, timeout: Duration) -> Result<()> {
        self.transaction(Transaction::Begin, timeout).await
    }

    /// Commits the active transaction.
    pub async fn commit_transaction(&self, timeout: Duration) -> Result<()> {
        validate_timeout(timeout)?;
        self.flush().await?;
        self.transaction(Transaction::Commit, timeout).await
    }

    /// Aborts the active transaction and discards pending delivery reports from that transaction.
    pub async fn abort_transaction(&self, timeout: Duration) -> Result<()> {
        self.transaction(Transaction::Abort, timeout).await
    }

    async fn transaction(&self, operation: Transaction, timeout: Duration) -> Result<()> {
        validate_timeout(timeout)?;
        let mut state = self.0.state.clone().lock_owned().await;
        let inner = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let result = match operation {
                Transaction::Begin => (|| {
                    if !state.transaction_initialized {
                        inner.backend.init(timeout)?;
                        state.transaction_initialized = true;
                    }
                    inner.backend.begin()
                })(),
                Transaction::Commit => inner.backend.commit(timeout),
                Transaction::Abort => inner.backend.abort(timeout).map(|()| state.pending.clear()),
            };
            result.map_err(|error| map_transaction_error(error, &mut state))
        })
        .await?
    }
}

enum Transaction {
    Begin,
    Commit,
    Abort,
}

fn map_transaction_error(error: KafkaError, state: &mut State) -> KafkaError {
    if let KafkaError::Client(ClientError::Transaction(ref source)) = error {
        if source.is_retriable() {
            return KafkaError::TransactionRetry(Box::new(error));
        }
        if source.txn_requires_abort() {
            return KafkaError::TransactionAbort(Box::new(error));
        }
    }
    state.transaction_initialized = false;
    KafkaError::TransactionFatal(Box::new(error))
}
