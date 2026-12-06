use std::{collections::BTreeMap, io, time::Duration};

use laravel_rust_kafka::{
    KafkaError, KafkaManager,
    config::KafkaConfig,
    consumer::{Offset, TopicPartition},
    error::HandlerError,
    handler::handler_fn,
    message::{
        KafkaMessage,
        raw::{RawDeserializer, RawSerializer},
    },
};
use rdkafka::{
    ClientConfig, Message as _, TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    message::Headers,
    mocking::MockCluster,
    types::RDKafkaRespErr,
};

#[tokio::test]
async fn dlq_requires_delivery_confirmation_and_preserves_wire_data() {
    let cluster = MockCluster::new(1).unwrap();
    for topic in ["source", "sink", "denied"] {
        cluster.create_topic(topic, 1, 1).unwrap();
    }
    cluster
        .topic_error(
            "denied",
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .unwrap();
    let brokers = cluster.bootstrap_servers();
    let manager = KafkaManager::new(KafkaConfig {
        brokers: brokers.clone(),
        ..Default::default()
    });

    manager
        .publish("source")
        .using_serializer(RawSerializer)
        .with_header("origin", "test")
        .with_kafka_key(b"\xff".as_slice())
        .with_body(b"\x00\xff".as_slice())
        .send()
        .await
        .unwrap();

    for dlq in ["sink", "denied"] {
        let group = format!("dlq-{dlq}");
        let consumer = manager
            .consumer(["source"])
            .assign_partitions(vec![TopicPartition::new("source", 0, Offset::Beginning)])
            .with_group_id(group.clone())
            .with_max_messages(1)
            .using_deserializer(RawDeserializer)
            .with_dlq(Some(dlq))
            .with_handler(handler_fn(|record, _| async move {
                assert!(record.get_message_identifier().is_ok());
                Err(HandlerError::new(io::Error::other("processing error"))
                    .with_identity("ExampleError", 42)
                    .with_context(BTreeMap::from([("trace".into(), "correlation".into())])))
            }))
            .build()
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(18), consumer.consume())
            .await
            .unwrap();
        let inspector: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", group)
            .create()
            .unwrap();
        let mut offsets = TopicPartitionList::new();
        offsets.add_partition("source", 0);
        let committed = tokio::task::spawn_blocking(move || {
            inspector
                .committed_offsets(offsets, Duration::from_secs(5))
                .unwrap()
                .elements()[0]
                .offset()
        })
        .await
        .unwrap();
        if dlq == "sink" {
            result.unwrap();
            assert_eq!(committed, Offset::Offset(1));
        } else {
            assert!(matches!(result, Err(KafkaError::DlqDelivery(_))));
            assert_eq!(committed, Offset::Invalid);
        }
    }

    let reader: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "dead-letter-reader")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset("sink", 0, Offset::Beginning)
        .unwrap();
    reader.assign(&assignment).unwrap();
    let delivered = tokio::time::timeout(Duration::from_secs(10), reader.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivered.payload(), Some(b"\x00\xff".as_slice()));
    assert_eq!(delivered.key(), Some(b"\xff".as_slice()));
    let headers: BTreeMap<_, _> = delivered
        .headers()
        .unwrap()
        .iter()
        .map(|h| (h.key, h.value))
        .collect();
    for (name, value) in [
        ("origin", "test"),
        ("trace", "correlation"),
        ("kafka_throwable_code", "42"),
        ("kafka_throwable_message", "processing error"),
        ("kafka_throwable_class_name", "ExampleError"),
    ] {
        assert_eq!(headers[name], Some(value.as_bytes()));
    }
}
