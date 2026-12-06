#![cfg(feature = "integration")]

use std::{process::Command, time::Duration};

use laravel_rust_kafka::{
    KafkaManager,
    config::KafkaConfig,
    message::{Message, raw::RawSerializer},
};

fn compose(args: &[&str]) {
    let docker = std::env::var_os("KAFKA_TEST_DOCKER").unwrap_or_else(|| "docker".into());
    let result = Command::new(docker)
        .args(["compose", "-f", "docker/docker-compose.yml"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "compose failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}

struct Paused(&'static str);

impl Drop for Paused {
    fn drop(&mut self) {
        compose(&["unpause", self.0]);
    }
}

#[tokio::test]
#[ignore = "pauses and restarts the dedicated Docker Compose test broker"]
async fn async_producer_reports_pause_timeout_and_recovers_after_restart() {
    let brokers =
        std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned());
    let kafka = KafkaManager::new(KafkaConfig {
        brokers,
        ..Default::default()
    });
    let topic = format!("reconnect-{}", uuid::Uuid::new_v4());
    let producer = kafka
        .publish(topic.clone())
        .using_serializer(RawSerializer)
        .asynchronous()
        .with_flush_retries(1)
        .with_flush_timeout(Duration::from_millis(150))
        .with_option("message.timeout.ms", 20000)
        .build()
        .unwrap();
    let send = |value: &'static str| producer.produce(Message::new(&*topic).with_raw_body(value));
    send("warm up").await.unwrap();
    flush_success(&producer).await;

    compose(&["pause", "kafka"]);
    let paused = Paused("kafka");
    send("network interrupted").await.unwrap();
    assert!(producer.flush().await.is_err());
    drop(paused);
    flush_success(&producer).await;

    compose(&["restart", "kafka"]);
    compose(&["up", "-d", "--wait", "kafka"]);
    send("broker restarted").await.unwrap();
    flush_success(&producer).await;
}

async fn flush_success(producer: &laravel_rust_kafka::producer::Producer) {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            match producer.flush().await {
                Ok(()) => return,
                Err(laravel_rust_kafka::KafkaError::Client(rdkafka::error::KafkaError::Flush(
                    _,
                ))) => {}
                Err(error) => panic!("delivery failed: {error}"),
            }
        }
    })
    .await
    .unwrap();
}

#[cfg(feature = "avro")]
#[tokio::test]
#[ignore = "pauses the dedicated Docker Compose Schema Registry"]
async fn kafka_operation_fails_cleanly_while_registry_is_paused() {
    use laravel_rust_kafka::{
        KafkaError,
        avro::{AvroSerializer, ConfluentSchemaRegistry, KafkaAvroSchema},
    };
    use std::sync::Arc;

    let schema_registry =
        std::env::var("KAFKA_TEST_REGISTRY").unwrap_or_else(|_| "http://localhost:18081".into());
    let registry = ConfluentSchemaRegistry::new(schema_registry).unwrap();
    registry.add_body_schema_for_topic(
        "registry-fault",
        KafkaAvroSchema::latest("registry-fault-value"),
    );
    compose(&["pause", "schema-registry"]);
    let pause = Paused("schema-registry");
    let brokers =
        std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned());
    let kafka = KafkaManager::new(KafkaConfig {
        brokers,
        ..Default::default()
    });
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        kafka
            .publish("registry-fault")
            .with_body(serde_json::json!({"id": 42}))
            .using_serializer(AvroSerializer::new(Arc::new(registry)))
            .send(),
    )
    .await;
    drop(pause);
    assert!(matches!(
        result.unwrap(),
        Err(KafkaError::SchemaRegistry(_))
    ));
}
