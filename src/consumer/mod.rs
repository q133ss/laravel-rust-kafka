//! Consumer builders, message processing, lifecycle, and manual offset management.

mod backend;
mod builder;
mod fake;
mod handle;
mod offsets;

pub use backend::{AssignmentCallback, OffsetCommitCallback, RebalanceCallback};
pub use builder::{ConsumerBuilder, RestartSource};
pub use handle::ConsumerHandle;
pub use offsets::{CommitTarget, MessageRef, Offset, TopicPartition};

use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use rdkafka::ClientConfig;
use tokio::{
    sync::{Mutex, OnceCell},
    time::Instant,
};

use crate::{
    KafkaError, Result,
    committer::{Committer, VoidCommitter},
    error::{ContextAware, HandlerError},
    events::{MessageConsumed, MessageSentToDlq, StartedConsumingMessage, dispatch_if_scoped},
    handler::{Handler, Next},
    message::{ConsumedMessage, KafkaMessage, Message, raw::RawSerializer},
    producer::{Producer, ProducerBuilder},
    support::Timer,
};

use self::{backend::Poll, handle::Session};

/// A Kafka consumer. Each run owns one broker session and handles records sequentially.
pub struct Consumer {
    settings: ConsumerBuilder,
    client: ClientConfig,
    handle: ConsumerHandle,
    handler: Arc<dyn Handler>,
    has_group: bool,
    dlq: Option<String>,
    dlq_producer: OnceCell<Producer>,
    running: Mutex<()>,
}

impl Consumer {
    fn new(
        mut settings: ConsumerBuilder,
        client: ClientConfig,
        handle: ConsumerHandle,
        has_group: bool,
        dlq: Option<String>,
    ) -> Result<Self> {
        let handler = settings.handler.take().ok_or_else(|| {
            KafkaError::Configuration("a Kafka consumer requires a handler".into())
        })?;
        Ok(Self {
            settings,
            client,
            handle,
            handler,
            has_group,
            dlq,
            dlq_producer: OnceCell::new(),
            running: Mutex::new(()),
        })
    }

    /// Returns a handle usable by other tasks and by message handlers.
    pub fn handle(&self) -> ConsumerHandle {
        self.handle.clone()
    }

    /// Starts consuming until a stop request or configured limit.
    pub async fn consume(&self) -> Result<()> {
        self.consume_until(std::future::pending()).await
    }

    /// Stops fetching on shutdown while allowing the in-flight record and offset write to finish.
    pub async fn consume_until(&self, shutdown: impl Future<Output = ()> + Send) -> Result<()> {
        let _running = self
            .running
            .try_lock()
            .map_err(|_| KafkaError::ConsumerAlreadyRunning)?;
        // PHP's consume() starts by clearing a previous stop request. Keep the
        // same behavior so a consumer can be reused after stop_consuming().
        self.handle.cancel_stop_consume();
        if self.handle.count().reached() {
            return self.on_stop().await;
        }
        let (client, callbacks, consumer_callbacks, topics, assignment) = (
            self.client.clone(),
            self.settings.client_callbacks.clone(),
            self.settings.callbacks.clone(),
            self.settings.topics.iter().cloned().collect::<Vec<_>>(),
            self.settings.assignment.clone(),
        );
        let backend = if let Some(fake) = &self.settings.fake {
            fake::FakeConsumer::connect(fake.clone())?
        } else {
            tokio::task::spawn_blocking(move || {
                backend::connect(&client, callbacks, consumer_callbacks, &topics, &assignment)
            })
            .await??
        };
        let session = Arc::new(Session::new(backend));
        self.handle.attach(&session);
        let mut connection = Connection {
            session: Some(session),
            handle: self.handle.clone(),
        };
        let committer: Arc<dyn Committer> = if self.has_group {
            self.settings.committer.make(
                self.handle.clone(),
                self.settings.batch_size,
                self.settings.max_commit_retries,
            )
        } else {
            Arc::new(VoidCommitter)
        };

        self.handle.set_committer(&committer);
        let result = if let Some(session) = &connection.session {
            self.run(session, committer.as_ref(), shutdown).await
        } else {
            Err(KafkaError::ConsumerInactive)
        };
        if result.is_err() {
            // PHP does not run the stop callback when consuming exits with an
            // exception. Still release the native session before returning.
            if let Err(close_error) = connection.close().await {
                tracing::error!(%close_error, "Kafka consumer close failed after consume error");
            }
            return result;
        }

        // Keep the committer and session alive while the stop callback runs.
        // A callback may commit its final offset through the supplied handle.
        let stop = self.on_stop().await;
        let close = connection.close().await;
        stop?;
        close?;
        Ok(())
    }

    async fn run(
        &self,
        session: &Session,
        committer: &dyn Committer,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let result = self.run_loop(session, committer, shutdown).await;
        match committer.flush().await {
            Ok(()) => result,
            Err(flush_error) => {
                if result.is_err() {
                    tracing::error!(
                        %flush_error,
                        "Kafka consumer offset flush failed after the consumer stopped"
                    );
                    result
                } else {
                    Err(flush_error)
                }
            }
        }
    }

    async fn run_loop(
        &self,
        session: &Session,
        committer: &dyn Committer,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let timer =
            Timer::start((!self.settings.max_time.is_zero()).then_some(self.settings.max_time));
        let restart_interval = Duration::from_millis(self.settings.global.restart_interval_ms);
        let mut restart_at = Instant::now().checked_add(restart_interval);
        let token = if let Some(restart) = &self.settings.restart {
            restart.token().await?
        } else {
            None
        };
        let poll_timeout = Duration::from_millis(self.settings.global.consumer_timeout_ms);
        let mut eof = BTreeMap::new();
        tokio::pin!(shutdown);

        while !self.handle.is_stop_requested() && !self.handle.count().reached() && !timer.expired()
        {
            for callback in &self.settings.before {
                callback(self.handle.clone()).await?;
            }
            let wait = if let Some(deadline) = timer.deadline() {
                poll_timeout.min(deadline.saturating_duration_since(Instant::now()))
            } else {
                poll_timeout
            };
            let poll = tokio::select! {
                biased;
                () = &mut shutdown => {
                    self.handle.stop_consuming();
                    break;
                }
                () = self.handle.wait_for_stop() => break,
                poll = session.receive(wait) => poll?,
            };

            match poll {
                Poll::Record(message) => {
                    if session.observe(&message)? {
                        if let Some(partition) = message.partition() {
                            eof.remove(&(message.topic().to_owned(), partition));
                        }
                        self.handle.count().increment();
                        let processing = self.process(committer, message);
                        tokio::pin!(processing);
                        tokio::select! {
                            result = &mut processing => result?,
                            () = &mut shutdown => {
                                self.handle.stop_consuming();
                                processing.await?;
                            }
                        }
                    }
                }
                Poll::Eof(partition) if self.settings.stop_after_last => {
                    let assigned = self.handle.get_assigned_partitions()?;
                    eof.retain(|(topic, part), lease| session.lease(topic, *part) == Some(*lease));
                    let mut matches = assigned.iter().filter(|part| part.partition == partition);
                    if let Some(part) = matches.next()
                        && matches.next().is_none()
                        && let Some(lease) = session.lease(&part.topic, part.partition)
                    {
                        eof.insert((part.topic.clone(), part.partition), lease);
                    }
                    if !assigned.is_empty() && eof.len() == assigned.len() {
                        self.handle.stop_consuming();
                    }
                }
                Poll::Timeout
                    if self.settings.stop_after_last
                        && !self.handle.get_assigned_partitions()?.is_empty() =>
                {
                    self.handle.stop_consuming();
                }
                Poll::Exhausted => break,
                Poll::Ignored => {
                    // Transport and metadata errors can be returned immediately
                    // by librdkafka. Yield briefly instead of spinning.
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                _ => {}
            }
            for callback in &self.settings.after {
                callback(self.handle.clone()).await?;
            }
            if let Some(restart) = &self.settings.restart
                && restart_at.is_some_and(|next| Instant::now() >= next)
            {
                if let Some(current) = restart.token().await?
                    && Some(current) != token
                {
                    self.handle.stop_consuming();
                }
                restart_at = Instant::now().checked_add(restart_interval);
            }
        }
        Ok(())
    }

    async fn process(&self, committer: &dyn Committer, record: ConsumedMessage) -> Result<()> {
        let record = if self.settings.fake.is_some() {
            record
        } else {
            record.ensure_message_id(self.settings.global.message_id_key.as_str())
        };
        let success = match self.execute(&record).await {
            Ok(()) => true,
            Err(error) => {
                self.settings.logger.error("HANDLE", &record, &error);
                match self.handler.failed(&record, error.clone()).await {
                    Ok(()) => true,
                    Err(error) if self.dlq.is_some() => {
                        self.send_to_dlq(&record, error).await?;
                        committer.commit_dlq(&record).await?;
                        return Ok(());
                    }
                    Err(_)
                        if self
                            .settings
                            .stop_on_failure
                            .as_ref()
                            .is_some_and(|stop| stop(&error)) =>
                    {
                        return Err(KafkaError::ConsumerStopped(Box::new(error)));
                    }
                    Err(_) => false,
                }
            }
        };
        if !self.handle.is_manual_commit()
            && let Err(error) = committer.commit_message(&record, success).await
        {
            self.settings.logger.error("AUTO_COMMIT", &record, &error);
            return Err(error);
        }
        Ok(())
    }

    async fn execute(&self, record: &ConsumedMessage) -> std::result::Result<(), HandlerError> {
        if let Some(callback) = &self.settings.record_callback {
            callback(record);
        }
        dispatch_if_scoped(StartedConsumingMessage {
            message: record.clone(),
        })
        .await?;
        let message = if self.settings.fake.is_some() {
            record.clone()
        } else {
            self.settings
                .deserializer
                .deserialize(record.clone())
                .await?
        };
        if message.topic() != record.topic()
            || message.partition() != record.partition()
            || message.offset() != record.offset()
        {
            return Err(KafkaError::Deserialization(
                "deserializer modified the broker coordinates".into(),
            )
            .into());
        }
        let message = message.with_lease(record.lease());
        let mut retries = self.settings.retries;
        let mut terminal = loop {
            let pipeline = Next::new(
                &self.settings.middlewares,
                self.handler.as_ref(),
                &self.handle,
            );
            match pipeline.run(message.clone()).await {
                Err(error)
                    if retries > 0
                        && !self.handle.is_stop_requested()
                        && self
                            .settings
                            .retry_when
                            .as_ref()
                            .is_none_or(|predicate| predicate(&error)) =>
                {
                    retries -= 1;
                    self.settings.logger.error("RETRY", record, &error);
                    if !self.settings.backoff.is_zero() {
                        tokio::select! {
                            () = tokio::time::sleep(self.settings.backoff) => {}
                            () = self.handle.wait_for_stop() => break Err(error),
                        }
                    }
                }
                result => break result,
            }
        }?;
        // The handler may transform the decoded body. The event retains the source record's coordinates.
        terminal = terminal.with_lease(record.lease());
        dispatch_if_scoped(MessageConsumed { message: terminal }).await?;
        Ok(())
    }

    async fn send_to_dlq(&self, record: &ConsumedMessage, error: HandlerError) -> Result<()> {
        let topic = self.dlq.as_ref().ok_or(KafkaError::DlqWithoutTopics)?;
        let producer = self
            .dlq_producer
            .get_or_try_init(|| async {
                let builder = ProducerBuilder::new(self.settings.global.clone(), topic.as_str())
                    .with_options(self.settings.config.connection.options.clone())
                    .with_option("request.required.acks", "all")
                    .with_option("acks", "all")
                    .with_flush_retries(1)
                    .with_flush_timeout(Duration::from_secs(12))
                    .using_serializer(RawSerializer);
                let connection = &self.settings.config.connection;
                let builder = if let Some(brokers) = &connection.brokers {
                    builder.with_brokers(brokers)
                } else {
                    builder
                };
                let builder = if let Some(proto) = connection.security_protocol {
                    builder.with_security_protocol(proto)
                } else {
                    builder
                };
                let builder = if let Some(sasl) = &connection.sasl {
                    builder.with_sasl(sasl.clone())
                } else {
                    builder
                };
                let builder = builder
                    .with_callbacks(self.settings.client_callbacks.clone())
                    .without_transactions()
                    .with_fake(self.settings.fake.clone());
                tokio::task::spawn_blocking(move || builder.build()).await?
            })
            .await?;

        let mut headers = record.headers().clone();
        headers.set("kafka_throwable_message", error.to_string());
        headers.set("kafka_throwable_code", error.code().to_string());
        headers.set("kafka_throwable_class_name", error.class());
        for (name, value) in error.context().iter().filter(|(name, _)| !name.is_empty()) {
            headers.set(name.as_str(), value);
        }
        let key = self.handler.producer_key(record);
        let message = Message::new(topic.as_str())
            .with_body(record.raw_payload().cloned())
            .with_key(key.clone())
            .with_headers(headers);
        producer
            .forward(message)
            .await
            .map_err(|source| KafkaError::DlqDelivery(Box::new(source)))?;
        if let Err(error) = dispatch_if_scoped(MessageSentToDlq {
            message: record.clone(),
            key,
            error: Arc::new(error),
        })
        .await
        {
            tracing::error!(%error, "Kafka dead-letter listener failed after delivery");
        }
        Ok(())
    }

    async fn on_stop(&self) -> Result<()> {
        if let Some(callback) = &self.settings.on_stop {
            callback(self.handle.clone()).await?;
        }
        Ok(())
    }
}

struct Connection {
    session: Option<Arc<Session>>,
    handle: ConsumerHandle,
}

impl Connection {
    async fn close(&mut self) -> Result<()> {
        if let Some(session) = self.session.take() {
            self.handle.detach();
            tokio::task::spawn_blocking(move || drop(session)).await?;
        }
        Ok(())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            self.handle.detach();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn_blocking(move || drop(session));
            }
        }
    }
}
