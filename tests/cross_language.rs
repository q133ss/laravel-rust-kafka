#![cfg(all(feature = "integration", feature = "avro", feature = "json"))]

use std::{process::Command, sync::Arc, time::Duration};

use laravel_rust_kafka::{
    KafkaManager,
    avro::{AvroDeserializer, AvroSerializer, ConfluentSchemaRegistry, KafkaAvroSchema},
    config::KafkaConfig,
    consumer::{Offset, TopicPartition},
    handler::handler_fn,
    message::{
        KafkaMessage, Message, Payload,
        raw::{RawDeserializer, RawSerializer},
    },
};
use serde_json::{Value, json};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    Json,
    Avro,
    Raw,
}

impl Format {
    fn name(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Avro => "avro",
            Self::Raw => "raw",
        }
    }
}

fn manager() -> KafkaManager {
    let brokers = std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".into());
    KafkaManager::new(KafkaConfig {
        brokers,
        offset_reset: "earliest".into(),
        ..Default::default()
    })
}

fn registry(topic: &str) -> Arc<ConfluentSchemaRegistry> {
    let url =
        std::env::var("KAFKA_TEST_REGISTRY").unwrap_or_else(|_| "http://localhost:18081".into());
    let registry = ConfluentSchemaRegistry::new(url).unwrap();
    registry.add_body_schema_for_topic(topic, KafkaAvroSchema::latest(format!("{topic}-value")));
    registry.add_key_schema_for_topic(topic, KafkaAvroSchema::latest(format!("{topic}-key")));
    Arc::new(registry)
}

async fn php(direction: &str, format: Format, topic: &str, transaction: bool) {
    php_with_arg(
        direction,
        format,
        topic,
        transaction.then_some("transaction"),
    )
    .await;
}

async fn php_with_arg(direction: &str, format: Format, topic: &str, argument: Option<&str>) {
    let topic = topic.to_owned();
    let direction = direction.to_owned();
    let argument = argument.map(str::to_owned);
    let result = tokio::task::spawn_blocking(move || {
        let docker = std::env::var_os("KAFKA_TEST_DOCKER").unwrap_or_else(|| "docker".into());
        let mut command = Command::new(docker);
        command.args([
            "compose",
            "-f",
            "docker/docker-compose.yml",
            "--profile",
            "php-harness",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "php-harness",
            &direction,
            format.name(),
            &topic,
        ]);
        if let Some(argument) = &argument {
            command.args([&format!("php-{}", uuid::Uuid::new_v4()), argument]);
        }
        command.output().unwrap()
    })
    .await
    .unwrap();
    assert!(
        result.status.success(),
        "PHP harness failed: {}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

async fn rust_consume(topic: String, format: Format, transaction: bool) {
    let mut builder = manager()
        .consumer([topic.clone()])
        .assign_partitions(vec![TopicPartition::new(
            topic.clone(),
            0,
            Offset::Beginning,
        )])
        .with_manual_commit()
        .with_option("isolation.level", "read_committed")
        .with_max_messages(1)
        .stop_on_failure(true)
        .with_handler(handler_fn(move |msg, _| async move {
            if format == Format::Raw {
                assert_eq!(msg.body(), &Payload::Tombstone);
            } else {
                assert_eq!(
                    msg.json::<Value>()?,
                    json!({"id": 42, "name": "注文/Событие"})
                );
            }
            if format == Format::Avro {
                assert_eq!(msg.key().json::<String>()?, "key/1");
            } else {
                assert_eq!(msg.raw_key().unwrap().as_ref(), b"\x00\xff");
            }
            assert_eq!(
                msg.headers().get("origin"),
                Some(Some(b"cross-language".as_slice()))
            );
            assert!(msg.get_message_identifier().is_ok());
            if transaction {
                assert_eq!(
                    msg.headers().get("state"),
                    Some(Some(b"committed".as_slice()))
                );
            }
            Ok(())
        }));
    if format == Format::Avro {
        builder = builder.using_deserializer(AvroDeserializer::new(registry(&topic)));
    } else if format == Format::Raw {
        builder = builder.using_deserializer(RawDeserializer);
    }
    let consumer = builder.build().unwrap();
    tokio::time::timeout(Duration::from_secs(22), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 1);
}

async fn rust_publish(topic: &str, format: Format, transaction: bool) {
    let mut builder = manager().publish(topic);
    let mut message = Message::new(topic)
        .with_partition(Some(0))
        .with_header("origin", "cross-language")
        .with_body(json!({"id": 42, "name": "注文/Событие"}))
        .with_key(b"\x00\xff".as_slice());
    if format == Format::Avro {
        php("register", format, topic, false).await;
        message = message.with_key(json!("key/1"));
        builder = builder.using_serializer(AvroSerializer::new(registry(topic)));
    } else if format == Format::Raw {
        message = message.with_body(Payload::Tombstone);
        builder = builder.using_serializer(RawSerializer);
    }
    if transaction {
        let timeout = Duration::from_secs(15);
        let producer = builder
            .with_transactional_id(format!("tx-{}", uuid::Uuid::new_v4()))
            .build()
            .unwrap();
        producer.begin_transaction(timeout).await.unwrap();
        producer
            .produce(message.clone().with_header("state", "aborted"))
            .await
            .unwrap();
        producer.abort_transaction(timeout).await.unwrap();
        producer.begin_transaction(timeout).await.unwrap();
        producer
            .produce(message.with_header("state", "committed"))
            .await
            .unwrap();
        producer.commit_transaction(timeout).await.unwrap();
    } else {
        builder.with_message(message).send().await.unwrap();
    }
}

async fn both_ways(format: Format, transaction: bool) {
    let php_topic = format!("from-php-{}", uuid::Uuid::new_v4());
    let rust_topic = format!("from-rust-{}", uuid::Uuid::new_v4());
    php(
        if transaction {
            "publish-transaction"
        } else {
            "publish"
        },
        format,
        &php_topic,
        transaction,
    )
    .await;
    rust_consume(php_topic, format, transaction).await;
    rust_publish(&rust_topic, format, transaction).await;
    php("consume", format, &rust_topic, transaction).await;
}

#[tokio::test]
#[ignore = "requires Docker Compose with the PHP harness"]
async fn json_and_binary_key_round_trip() {
    both_ways(Format::Json, false).await;
}

#[tokio::test]
#[ignore = "requires Docker Compose with Kafka and Schema Registry"]
async fn avro_body_and_key_round_trip() {
    both_ways(Format::Avro, false).await;
}

#[tokio::test]
#[ignore = "requires Docker Compose with the PHP harness"]
async fn tombstone_and_binary_key_round_trip() {
    both_ways(Format::Raw, false).await;
}

#[tokio::test]
#[ignore = "requires Docker Compose with transactional Kafka"]
async fn transactions_interoperate_with_read_committed_consumers() {
    both_ways(Format::Json, true).await;
}

#[tokio::test]
#[ignore = "requires Docker Compose with the PHP harness"]
async fn dead_letter_context_and_wire_data_round_trip() {
    use laravel_rust_kafka::error::HandlerError;
    use std::{collections::BTreeMap, io};

    let source = format!("dlq-source-{}", uuid::Uuid::new_v4());
    let rust_dlq = format!("dlq-rust-{}", uuid::Uuid::new_v4());
    let php_dlq = format!("dlq-php-{}", uuid::Uuid::new_v4());
    php("publish", Format::Json, &source, false).await;

    let consumer = manager()
        .consumer([source.clone()])
        .assign_partitions(vec![TopicPartition::new(&source, 0, Offset::Beginning)])
        .with_max_messages(1)
        .with_dlq(Some(&rust_dlq))
        .with_handler(handler_fn(|_, _| async {
            Err(HandlerError::new(io::Error::other("cross-language error"))
                .with_identity("RustHandlerError", 42)
                .with_context(BTreeMap::from([(
                    "trace".into(),
                    "cross-language-trace".into(),
                )])))
        }))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(22), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    php("inspect-dlq", Format::Json, &rust_dlq, false).await;

    let source = format!("dlq-source-rust-{}", uuid::Uuid::new_v4());
    rust_publish(&source, Format::Json, false).await;
    php_with_arg("relay-dlq", Format::Json, &source, Some(&php_dlq)).await;
    let consumer = manager()
        .consumer([php_dlq.clone()])
        .assign_partitions(vec![TopicPartition::new(&php_dlq, 0, Offset::Beginning)])
        .with_manual_commit()
        .with_max_messages(1)
        .stop_on_failure(true)
        .with_handler(handler_fn(|msg, _| async move {
            assert_eq!(msg.raw_key().unwrap().as_ref(), b"\x00\xff");
            assert_eq!(
                msg.json::<Value>()?,
                json!({"id": 42, "name": "注文/Событие"})
            );
            for (name, value) in [
                ("trace", "cross-language-trace"),
                ("kafka_throwable_code", "42"),
                ("kafka_throwable_message", "cross-language error"),
            ] {
                assert_eq!(msg.headers().get(name), Some(Some(value.as_bytes())));
            }
            Ok(())
        }))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(22), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 1);
}

#[tokio::test]
#[ignore = "requires Docker Compose with the original PHP package"]
async fn original_php_advances_failed_default_records_and_preserves_stop_on_failure() {
    use rdkafka::{
        ClientConfig, TopicPartitionList,
        consumer::{Consumer, StreamConsumer},
    };

    let topic = format!("php-failure-policy-{}", uuid::Uuid::new_v4());
    php("publish", Format::Json, &topic, false).await;
    let brokers = std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".into());
    for (mode, expected) in [
        ("fail-and-skip", Offset::Offset(1)),
        ("fail-and-stop", Offset::Invalid),
    ] {
        php(mode, Format::Json, &topic, false).await;
        let client: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", format!("{topic}-{mode}"))
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut list = TopicPartitionList::new();
        list.add_partition(&topic, 0);
        let actual = tokio::task::spawn_blocking(move || {
            client
                .committed_offsets(list, Duration::from_secs(8))
                .unwrap()
                .elements()[0]
                .offset()
        })
        .await
        .unwrap();
        assert_eq!(actual, expected);
    }
}
