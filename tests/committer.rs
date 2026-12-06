use std::{io, time::Duration};

use laravel_rust_kafka::{
    KafkaError, KafkaManager,
    config::KafkaConfig,
    consumer::{CommitTarget, Offset, TopicPartition},
    error::HandlerError,
    handler::handler_fn,
    message::{
        ConsumedMessage, Headers, Payload,
        raw::{RawDeserializer, RawSerializer},
    },
    testing::KafkaFake,
};
use rdkafka::{
    ClientConfig, TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    mocking::MockCluster,
};

async fn committed(brokers: &str, topic: &str, group: &str) -> Offset {
    let inspector: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, 0);
    tokio::task::spawn_blocking(move || {
        inspector
            .committed_offsets(list, Duration::from_secs(5))
            .unwrap()
            .elements()[0]
            .offset()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn batch_commit_flushes_processed_offsets_before_stop_on_failure_returns() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("batch-stop", 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let manager = KafkaManager::new(KafkaConfig {
        brokers: brokers.clone(),
        consumer_timeout_ms: 100,
        offset_reset: "earliest".into(),
        ..Default::default()
    });
    for body in ["ok", "bad"] {
        manager
            .publish("batch-stop")
            .using_serializer(RawSerializer)
            .with_raw_body(body)
            .send()
            .await
            .unwrap();
    }

    let consumer = manager
        .consumer(["batch-stop"])
        .with_group_id("batch-stop-group")
        .assign_partitions(vec![TopicPartition::new(
            "batch-stop",
            0,
            Offset::Beginning,
        )])
        .with_commit_batch_size(10)
        .with_max_messages(2)
        .stop_on_failure(true)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(|record, _| async move {
            if record.raw_payload().unwrap().as_ref() == b"bad" {
                Err(HandlerError::new(io::Error::other("bad record")))
            } else {
                Ok(())
            }
        }))
        .build()
        .unwrap();

    let result = tokio::time::timeout(Duration::from_secs(10), consumer.consume())
        .await
        .unwrap();
    assert!(matches!(result, Err(KafkaError::ConsumerStopped(_))));
    assert_eq!(
        committed(&brokers, "batch-stop", "batch-stop-group").await,
        Offset::Offset(1)
    );
}

#[tokio::test]
async fn stop_callback_can_commit_before_the_session_is_released() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("stop-commit", 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let manager = KafkaManager::new(KafkaConfig {
        brokers: brokers.clone(),
        consumer_timeout_ms: 100,
        offset_reset: "earliest".into(),
        ..Default::default()
    });
    manager
        .publish("stop-commit")
        .using_serializer(RawSerializer)
        .with_raw_body("payload")
        .send()
        .await
        .unwrap();

    let consumer = manager
        .consumer(["stop-commit"])
        .with_group_id("stop-commit-group")
        .assign_partitions(vec![TopicPartition::new(
            "stop-commit",
            0,
            Offset::Beginning,
        )])
        .with_manual_commit()
        .with_max_messages(1)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(|_, _| async { Ok(()) }))
        .on_stop_consuming(|handle| async move { handle.commit(CommitTarget::Current).await })
        .build()
        .unwrap();
    consumer.consume().await.unwrap();
    assert_eq!(
        committed(&brokers, "stop-commit", "stop-commit-group").await,
        Offset::Offset(1)
    );
}

#[tokio::test]
async fn a_stop_request_from_a_previous_run_is_cleared_by_the_next_consume() {
    let fake = KafkaFake::new(KafkaConfig::default());
    let records = (0..2).map(|offset| {
        ConsumedMessage::new(
            "reuse",
            0,
            offset,
            None,
            Headers::new(),
            Some(bytes::Bytes::from_static(b"payload")),
            None,
        )
        .with_body(Payload::from("payload"))
    });
    fake.should_receive_messages(records).unwrap();

    let consumer = fake
        .manager()
        .consumer(["reuse"])
        .with_manual_commit()
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(|message, _| async move {
            let _ = message;
            Ok(())
        }))
        .build()
        .unwrap();
    consumer.handle().stop_consuming();
    consumer.consume().await.unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 2);
}
