use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use laravel_rust_kafka::{
    KafkaError, KafkaManager,
    config::KafkaConfig,
    consumer::{ConsumerHandle, Offset, TopicPartition},
    error::HandlerError,
    handler::{Handler, Middleware, Next, handler_fn},
    message::{
        ConsumedMessage, KafkaMessage, Payload,
        raw::{RawDeserializer, RawSerializer},
    },
};
use rdkafka::{
    ClientConfig, TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    mocking::MockCluster,
};

struct Fixture {
    cluster: MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
    manager: KafkaManager,
    brokers: String,
}

impl Fixture {
    fn new(topic: &str, partitions: i32) -> Self {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic(topic, partitions, 1).unwrap();
        let brokers = cluster.bootstrap_servers();
        let manager = KafkaManager::new(KafkaConfig {
            brokers: brokers.clone(),
            consumer_timeout_ms: 100,
            offset_reset: "earliest".into(),
            ..Default::default()
        });
        Self {
            cluster,
            manager,
            brokers,
        }
    }

    async fn publish(&self, topic: &str, partition: i32, body: impl Into<Payload>) {
        let body: Payload = body.into();
        self.manager
            .publish(topic)
            .using_serializer(RawSerializer)
            .with_partition(partition)
            .with_body(body)
            .send()
            .await
            .unwrap();
    }

    async fn committed(&self, topic: &str, group: &str, partitions: i32) -> Vec<Offset> {
        let client: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut list = TopicPartitionList::new();
        list.add_partition_range(topic, 0, partitions - 1);
        tokio::task::spawn_blocking(move || {
            client
                .committed_offsets(list, Duration::from_secs(5))
                .unwrap()
                .elements()
                .into_iter()
                .map(|part| part.offset())
                .collect()
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn fixed_assignment_takes_priority_and_zero_max_stops_before_polling() {
    let fixture = Fixture::new("source", 1);
    let consumer = fixture
        .manager
        .consumer(["irrelevant", "irrelevant"])
        .without_group()
        .assign_partitions(vec![TopicPartition::new("source", 0, Offset::Beginning)])
        .with_max_messages(0)
        .with_handler(handler_fn(|_, _| async { panic!("no records expected") }))
        .build()
        .unwrap();
    consumer.consume().await.unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 0);
    assert!(
        consumer
            .handle()
            .get_assigned_partitions()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn batch_commit_advances_every_processed_partition() {
    let fixture = Fixture::new("multi", 2);
    fixture.publish("multi", 0, "a").await;
    fixture.publish("multi", 1, Payload::Tombstone).await;
    let consumer = fixture
        .manager
        .consumer(["ignored"])
        .assign_partitions(vec![
            TopicPartition::new("multi", 0, Offset::Beginning),
            TopicPartition::new("multi", 1, Offset::Beginning),
        ])
        .with_group_id("batch-group")
        .with_max_messages(2)
        .with_commit_batch_size(10)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(|record, _| async move {
            assert_eq!(record.topic(), "multi");
            assert!(record.get_message_identifier().is_ok());
            if record.partition() == Some(1) {
                assert_eq!(record.body(), &Payload::Tombstone);
            }
            Ok(())
        }))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(12), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fixture.committed("multi", "batch-group", 2).await,
        [Offset::Offset(1), Offset::Offset(1)]
    );
}

struct Fail;
#[async_trait]
impl Handler for Fail {
    async fn handle(&self, _: &ConsumedMessage, _: &ConsumerHandle) -> Result<(), HandlerError> {
        Err(HandlerError::new(io::Error::other("handler failed")))
    }
}

#[tokio::test]
async fn default_failure_advances_offset_and_stop_on_failure_preserves_it() {
    let fixture = Fixture::new("failed", 1);
    fixture.publish("failed", 0, "invalid").await;

    for stop in [false, true] {
        let group = format!("stop-{stop}");
        let consumer = fixture
            .manager
            .consumer(["failed"])
            .assign_partitions(vec![TopicPartition::new("failed", 0, Offset::Beginning)])
            .with_group_id(group.clone())
            .with_max_messages(1)
            .stop_on_failure(stop)
            .with_handler(Fail)
            .using_deserializer(RawDeserializer)
            .build()
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), consumer.consume())
            .await
            .unwrap();
        if stop {
            assert!(matches!(result, Err(KafkaError::ConsumerStopped(_))));
            assert_eq!(
                fixture.committed("failed", &group, 1).await,
                [Offset::Invalid]
            );
        } else {
            result.unwrap();
            assert_eq!(
                fixture.committed("failed", &group, 1).await,
                [Offset::Offset(1)]
            );
        }
    }
}

#[tokio::test]
async fn manual_commit_is_explicit_and_commits_the_next_offset() {
    let fixture = Fixture::new("manual", 1);
    fixture.publish("manual", 0, "payload").await;
    for commit in [false, true] {
        let group = format!("manual-{commit}");
        let consumer = fixture
            .manager
            .consumer(["manual"])
            .assign_partitions(vec![TopicPartition::new("manual", 0, Offset::Beginning)])
            .with_group_id(group.clone())
            .with_manual_commit()
            .with_max_messages(1)
            .using_deserializer(RawDeserializer)
            .with_handler(handler_fn(move |msg, handle| async move {
                assert!(handle.is_manual_commit());
                if commit {
                    handle.commit(&msg).await?;
                }
                Ok(())
            }))
            .build()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), consumer.consume())
            .await
            .unwrap()
            .unwrap();
        let expected = if commit {
            Offset::Offset(1)
        } else {
            Offset::Invalid
        };
        assert_eq!(fixture.committed("manual", &group, 1).await, [expected]);
    }
}

struct RecordOrder(Arc<Mutex<Vec<&'static str>>>);
#[async_trait]
impl Middleware for RecordOrder {
    async fn handle(
        &self,
        message: ConsumedMessage,
        next: Next<'_>,
    ) -> Result<ConsumedMessage, HandlerError> {
        self.0.lock().unwrap().push("before");
        let handled = next.run(message).await?;
        self.0.lock().unwrap().push("after");
        Ok(handled)
    }
}

#[tokio::test]
async fn a_retry_runs_the_entire_middleware_chain_again() {
    let fixture = Fixture::new("retry", 1);
    fixture.publish("retry", 0, "message").await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let consumer = fixture
        .manager
        .consumer(["retry"])
        .assign_partitions(vec![TopicPartition::new("retry", 0, Offset::Beginning)])
        .with_manual_commit()
        .with_max_messages(1)
        .with_middleware(RecordOrder(calls.clone()))
        .retry_failed_messages(1, Duration::from_millis(5))
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(move |_, _| {
            let recorded = recorded.clone();
            let attempts = attempts.clone();
            async move {
                recorded.lock().unwrap().push("handler");
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    return Err(HandlerError::new(io::Error::other("retry")));
                }
                Ok(())
            }
        }))
        .build()
        .unwrap();

    tokio::time::timeout(Duration::from_secs(10), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        *calls.lock().unwrap(),
        ["before", "handler", "before", "handler", "after"]
    );
}

#[tokio::test]
async fn shutdown_finishes_in_flight_message_before_return() {
    let fixture = Fixture::new("shutdown", 1);
    fixture.publish("shutdown", 0, "message").await;
    let (start_tx, mut start_rx) = tokio::sync::watch::channel(false);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let consumer = fixture
        .manager
        .consumer(["shutdown"])
        .assign_partitions(vec![TopicPartition::new("shutdown", 0, Offset::Beginning)])
        .with_group_id("shutdown-group")
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(move |_, handle| {
            let start_tx = start_tx.clone();
            async move {
                start_tx.send_replace(true);
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert!(handle.is_stop_requested());
                Ok(())
            }
        }))
        .build()
        .unwrap();
    let run = async {
        let result = consumer
            .consume_until(async {
                let _ = shutdown_rx.await;
            })
            .await;
        result.unwrap();
    };
    let signal = async {
        start_rx.wait_for(|started| *started).await.unwrap();
        shutdown_tx.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run, signal);
    })
    .await
    .unwrap();
    assert_eq!(
        fixture.committed("shutdown", "shutdown-group", 1).await,
        [Offset::Offset(1)]
    );
}

#[test]
fn rejects_eager_sticky_unavailable_in_librdkafka() {
    use laravel_rust_kafka::config::RebalanceStrategy;

    let kafka = KafkaManager::new(KafkaConfig::default());
    let result = kafka
        .consumer(["topic"])
        .with_rebalance_strategy(RebalanceStrategy::Sticky)
        .with_handler(handler_fn(|_, _| async { Ok(()) }))
        .build();
    assert!(matches!(result, Err(KafkaError::Configuration(message))
        if message.contains("cooperative-sticky")));
}

#[tokio::test]
async fn fixed_assignment_can_consume_without_a_group() {
    let fixture = Fixture::new("group-less", 1);
    fixture.publish("group-less", 0, "data").await;
    let consumer = fixture
        .manager
        .consumer(Vec::<String>::new())
        .without_group()
        .assign_partitions(vec![TopicPartition::new(
            "group-less",
            0,
            Offset::Beginning,
        )])
        .with_max_messages(1)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(|message, _| async move {
            assert_eq!(message.raw_payload().unwrap().as_ref(), b"data");
            Ok(())
        }))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 1);
}

#[tokio::test]
async fn non_retryable_commit_errors_fail_without_advancing_broker_offset() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaErrorCode, RDKafkaRespErr};

    let fixture = Fixture::new("commit-errors", 1);
    fixture.publish("commit-errors", 0, "data").await;
    fixture.cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    let consumer = fixture
        .manager
        .consumer(["commit-errors"])
        .with_group_id("commit-denied")
        .assign_partitions(vec![TopicPartition::new(
            "commit-errors",
            0,
            Offset::Beginning,
        )])
        .with_max_messages(1)
        .with_handler(handler_fn(|_, _| async { Ok(()) }))
        .using_deserializer(RawDeserializer)
        .build()
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(8), consumer.consume())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.client_code(),
        Some(RDKafkaErrorCode::GroupAuthorizationFailed)
    );
    assert_eq!(
        fixture.committed("commit-errors", "commit-denied", 1).await,
        [Offset::Invalid]
    );
}
