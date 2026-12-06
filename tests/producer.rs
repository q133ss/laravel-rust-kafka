use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use laravel_rust_kafka::{
    KafkaManager,
    config::KafkaConfig,
    message::{KafkaMessage, Message, Payload, raw::RawSerializer},
};
use rdkafka::{
    ClientConfig, Message as _,
    consumer::{Consumer, StreamConsumer},
    message::Headers,
    mocking::MockCluster,
    topic_partition_list::{Offset, TopicPartitionList},
};

fn manager(brokers: String) -> KafkaManager {
    let config = KafkaConfig {
        brokers,
        ..Default::default()
    };
    KafkaManager::new(config)
}

#[tokio::test]
async fn producer_confirms_delivery_and_preserves_binary_fields_and_headers() {
    let cluster = MockCluster::new(1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let topic = "producer-binary";
    cluster.create_topic(topic, 2, 1).unwrap();

    let flushed = Arc::new(Mutex::new(Vec::new()));
    let callback = flushed.clone();
    manager(brokers.clone())
        .publish(topic)
        .using_serializer(RawSerializer)
        .with_partition(1)
        .with_header("origin", "test")
        .with_kafka_key(Bytes::from_static(b"\x00\xff"))
        .with_body(Bytes::from_static(b"\x01\xff"))
        .with_flush_callback(move |messages| callback.lock().unwrap().extend_from_slice(messages))
        .send()
        .await
        .unwrap();

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "producer-assertions")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(topic, 1, Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let delivered = tokio::time::timeout(Duration::from_secs(8), consumer.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivered.partition(), 1);
    assert_eq!(delivered.key(), Some(b"\x00\xff".as_slice()));
    assert_eq!(delivered.payload(), Some(b"\x01\xff".as_slice()));
    let headers = delivered.headers().unwrap();
    assert_eq!(headers.get(0).value, Some(b"test".as_slice()));
    let messages = flushed.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(
        headers.get(1).value,
        Some(messages[0].get_message_identifier().unwrap().as_bytes())
    );
}

#[tokio::test]
async fn async_producer_reports_delivery_failures_on_flush() {
    let cluster = MockCluster::new(1).unwrap();
    let topic = "no-authorization";
    cluster.create_topic(topic, 1, 1).unwrap();
    cluster
        .topic_error(
            topic,
            rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .unwrap();
    let producer = manager(cluster.bootstrap_servers())
        .publish(topic)
        .asynchronous()
        .using_serializer(RawSerializer)
        .with_option("message.timeout.ms", 2000)
        .with_flush_timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    assert!(
        producer
            .produce(Message::new(topic).with_body(Payload::Tombstone))
            .await
            .unwrap()
    );
    assert!(producer.flush().await.is_err());
}

#[tokio::test]
async fn flush_timeout_keeps_delivery_for_a_later_attempt() {
    let cluster = MockCluster::new(1).unwrap();
    let topic = "flush-retry";
    cluster.create_topic(topic, 1, 1).unwrap();
    cluster.broker_down(1).unwrap();
    let producer = manager(cluster.bootstrap_servers())
        .publish(topic)
        .using_serializer(RawSerializer)
        .asynchronous()
        .with_option("message.timeout.ms", 5000)
        .with_flush_retries(1)
        .with_flush_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    producer
        .produce(Message::new(topic).with_raw_body("body"))
        .await
        .unwrap();
    assert!(producer.flush().await.is_err());
    cluster.broker_up(1).unwrap();

    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            match producer.flush().await {
                Ok(()) => break,
                Err(laravel_rust_kafka::KafkaError::Client(rdkafka::error::KafkaError::Flush(
                    _,
                ))) => {}
                Err(error) => panic!("unexpected flush error: {error}"),
            }
        }
    })
    .await
    .unwrap();
}

#[test]
fn rejects_flush_timeouts_outside_the_native_range() {
    let builder = manager("localhost:19092".into()).publish("bounded");
    assert!(matches!(
        builder.with_flush_timeout(Duration::MAX).build(),
        Err(laravel_rust_kafka::KafkaError::Configuration(_))
    ));
}
