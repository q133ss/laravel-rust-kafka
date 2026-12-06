#![cfg(feature = "integration")]

use std::time::Duration;

use laravel_rust_kafka::{
    KafkaManager,
    config::KafkaConfig,
    message::{Message, raw::RawSerializer},
};
use rdkafka::{
    ClientConfig, Message as _,
    consumer::{Consumer, StreamConsumer},
    topic_partition_list::{Offset, TopicPartitionList},
};

#[tokio::test]
#[ignore = "requires a real Kafka broker with transactions enabled"]
async fn read_committed_sees_committed_and_filters_aborted_records() {
    let brokers = std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".into());
    let suffix = uuid::Uuid::new_v4();
    let topic = format!("transactions-{suffix}");
    let kafka = KafkaManager::new(KafkaConfig {
        brokers: brokers.clone(),
        ..Default::default()
    });
    let producer = kafka
        .publish(topic.clone())
        .with_transactional_id(format!("tx-{suffix}"))
        .transactional(5)
        .using_serializer(RawSerializer)
        .build()
        .unwrap();
    let timeout = Duration::from_secs(15);

    producer.begin_transaction(timeout).await.unwrap();
    producer
        .produce(Message::new(topic.clone()).with_raw_body("aborted"))
        .await
        .unwrap();
    producer.abort_transaction(timeout).await.unwrap();

    producer.begin_transaction(timeout).await.unwrap();
    producer
        .produce(Message::new(topic.clone()).with_raw_body("committed"))
        .await
        .unwrap();
    producer.commit_transaction(timeout).await.unwrap();

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("reader-{suffix}"))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(&topic, 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let record = tokio::time::timeout(timeout, consumer.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.payload(), Some(b"committed".as_slice()));
}
