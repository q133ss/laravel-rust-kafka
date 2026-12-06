use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use async_trait::async_trait;
use rdkafka::{
    ClientContext, Message as _, Offset, Statistics, TopicPartitionList,
    client::OAuthToken,
    config::{ClientConfig, RDKafkaLogLevel},
    consumer::{
        BaseConsumer, CommitMode, Consumer as _, ConsumerContext, Rebalance, RebalanceProtocol,
        StreamConsumer,
    },
    error::{KafkaError as ClientError, KafkaResult},
    types::{RDKafkaErrorCode, RDKafkaRespErr},
};

use crate::{
    ConfigCallbacks, KafkaError, Result, config_callbacks::ClientCallbacks,
    message::ConsumedMessage,
};

use super::offsets::{Leases, TopicPartition, from_list, into_list};

/// Invoked synchronously on assignment. Offsets can be updated in place.
pub type AssignmentCallback = dyn Fn(&mut [TopicPartition]) -> Result<()> + Send + Sync;
/// Observes assignment changes after librdkafka applies them.
pub type RebalanceCallback = dyn Fn(&Rebalance<'_>) + Send + Sync;
/// Receives the native result of an offset commit.
pub type OffsetCommitCallback = dyn Fn(KafkaResult<()>, &TopicPartitionList) + Send + Sync;

#[derive(Clone, Default)]
pub(super) struct ConsumerCallbacks {
    pub(super) assignment: Option<Arc<AssignmentCallback>>,
    pub(super) rebalance: Option<Arc<RebalanceCallback>>,
    pub(super) offset_commit: Option<Arc<OffsetCommitCallback>>,
}

struct Context {
    client: ClientCallbacks<true>,
    callbacks: ConsumerCallbacks,
    leases: Mutex<Leases>,
    error: Mutex<Option<KafkaError>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl ClientContext for Context {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        self.client.log(level, facility, message);
    }
    fn error(&self, error: ClientError, reason: &str) {
        self.client.error(error, reason);
    }
    fn stats(&self, statistics: Statistics) {
        self.client.stats(statistics);
    }
    fn generate_oauth_token(
        &self,
        config: Option<&str>,
    ) -> std::result::Result<OAuthToken, Box<dyn std::error::Error>> {
        self.client.generate_oauth_token(config)
    }
}

impl ConsumerContext for Context {
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        error: RDKafkaRespErr,
        list: &mut TopicPartitionList,
    ) {
        let cooperative = matches!(
            consumer.rebalance_protocol(),
            RebalanceProtocol::Cooperative
        );
        let result = match error {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                if let Err(error) = self.apply_assignment(consumer, list, cooperative) {
                    let fallback = if cooperative {
                        consumer.incremental_assign(list)
                    } else {
                        consumer.assign(list)
                    };
                    if let Err(fallback_error) = fallback {
                        tracing::warn!(%fallback_error, "Kafka fallback partition assignment failed");
                    }
                    Err(error)
                } else {
                    if let Some(observe) = &self.callbacks.rebalance {
                        observe(&Rebalance::Assign(list));
                    }
                    Ok(())
                }
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                let mut leases = lock(&self.leases);
                let result = if cooperative {
                    leases.remove(list);
                    consumer.incremental_unassign(list)
                } else {
                    leases.clear();
                    consumer.unassign()
                };
                drop(leases);
                if let Some(observe) = &self.callbacks.rebalance {
                    observe(&Rebalance::Revoke(list));
                }
                result.map_err(Into::into)
            }
            _ => {
                lock(&self.leases).clear();
                let result = ClientError::Rebalance(error.into());
                if let Some(observe) = &self.callbacks.rebalance {
                    observe(&Rebalance::Error(result.clone()));
                }
                let _ = consumer.unassign();
                Err(result.into())
            }
        };
        if let Err(error) = result {
            *lock(&self.error) = Some(error);
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Some(callback) = &self.callbacks.offset_commit {
            callback(result, offsets);
        } else if let Err(error) = result
            && error.rdkafka_error_code() != Some(RDKafkaErrorCode::NoOffset)
        {
            tracing::warn!(%error, "Kafka asynchronous commit failed");
        }
    }
}

impl Context {
    fn apply_assignment(
        &self,
        consumer: &BaseConsumer<Self>,
        list: &mut TopicPartitionList,
        cooperative: bool,
    ) -> Result<()> {
        if let Some(assign) = &self.callbacks.assignment {
            let mut offsets = from_list(list);
            assign(&mut offsets)?;
            let replacement = into_list(&offsets)?;
            if offsets.iter().any(|offset| {
                list.find_partition(&offset.topic, offset.partition)
                    .is_none()
            }) {
                return Err(KafkaError::Configuration(
                    "assignment callback may only update offsets".into(),
                ));
            }
            *list = replacement;
        }
        if cooperative {
            consumer.incremental_assign(list)?;
        } else {
            consumer.assign(list)?;
        }
        let mut leases = lock(&self.leases);
        if !cooperative {
            leases.clear();
        }
        leases.add(list);
        Ok(())
    }
}

pub(super) enum Poll {
    Record(ConsumedMessage),
    Eof(i32),
    Timeout,
    Ignored,
    Exhausted,
}

#[async_trait]
pub(super) trait ConsumerBackend: Send + Sync {
    async fn receive(&self, timeout: Duration) -> Result<Poll>;
    fn assignment(&self) -> Result<Vec<TopicPartition>>;
    fn lease(&self, topic: &str, partition: i32) -> Option<u64>;
    fn commit(&self, offsets: &TopicPartitionList, mode: CommitMode) -> Result<()>;
    fn resubscribe(&self) -> Result<()>;
}

pub(super) fn connect(
    config: &ClientConfig,
    callbacks: ConfigCallbacks,
    consumer_callbacks: ConsumerCallbacks,
    topics: &[String],
    assignment: &[TopicPartition],
) -> Result<Arc<dyn ConsumerBackend>> {
    let context = Context {
        client: ClientCallbacks(callbacks),
        callbacks: consumer_callbacks,
        leases: Mutex::default(),
        error: Mutex::default(),
    };
    let consumer: StreamConsumer<Context> = config.create_with_context(context)?;
    if assignment.is_empty() {
        let topic_refs: Vec<_> = topics.iter().map(String::as_str).collect();
        consumer.subscribe(&topic_refs)?;
    } else {
        let list = into_list(assignment)?;
        consumer.assign(&list)?;
        lock(&consumer.context().leases).add(&list);
    }
    Ok(Arc::new(RealConsumer {
        client: consumer,
        topics: topics.to_vec(),
        explicit: assignment.to_vec(),
    }))
}

struct RealConsumer {
    client: StreamConsumer<Context>,
    topics: Vec<String>,
    explicit: Vec<TopicPartition>,
}

#[async_trait]
impl ConsumerBackend for RealConsumer {
    async fn receive(&self, timeout: Duration) -> Result<Poll> {
        let next = tokio::time::timeout(timeout, self.client.recv()).await;
        if let Some(error) = lock(&self.client.context().error).take() {
            return Err(error);
        }
        match next {
            Ok(Ok(message)) => {
                let lease = self.lease(message.topic(), message.partition());
                Ok(Poll::Record(
                    ConsumedMessage::from_kafka(&message).with_lease(lease),
                ))
            }
            Ok(Err(ClientError::PartitionEOF(partition))) => Ok(Poll::Eof(partition)),
            Err(_) => Ok(Poll::Timeout),
            Ok(Err(ClientError::MessageConsumption(
                RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::UnknownTopicOrPartition
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::UnknownTopic
                | RDKafkaErrorCode::RequestTimedOut,
            ))) => Ok(Poll::Ignored),
            Ok(Err(error)) => Err(error.into()),
        }
    }

    fn assignment(&self) -> Result<Vec<TopicPartition>> {
        Ok(from_list(&self.client.assignment()?))
    }

    fn lease(&self, topic: &str, partition: i32) -> Option<u64> {
        if self.client.assignment_lost() {
            return None;
        }
        lock(&self.client.context().leases).get(topic, partition)
    }

    fn commit(&self, offsets: &TopicPartitionList, mode: CommitMode) -> Result<()> {
        Ok(self.client.commit(offsets, mode)?)
    }

    fn resubscribe(&self) -> Result<()> {
        lock(&self.client.context().leases).clear();
        if self.explicit.is_empty() {
            self.client.unsubscribe();
            let topics: Vec<_> = self.topics.iter().map(String::as_str).collect();
            self.client.subscribe(&topics)?;
        } else {
            let explicit: Vec<_> = self
                .explicit
                .iter()
                .map(|part| TopicPartition {
                    offset: Offset::Stored,
                    ..part.clone()
                })
                .collect();
            let list = into_list(&explicit)?;
            self.client.assign(&list)?;
            lock(&self.client.context().leases).add(&list);
        }
        Ok(())
    }
}
