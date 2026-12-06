//! Publishes a value using a registered Avro schema.

use std::sync::Arc;

use laravel_rust_kafka::{
    KafkaManager, Result,
    avro::{AvroSerializer, ConfluentSchemaRegistry, KafkaAvroSchema},
    config::KafkaConfig,
};

#[tokio::main]
async fn main() -> Result<()> {
    let kafka = KafkaManager::new(KafkaConfig::from_env(&laravel::config::Env::from_process()));
    let url = std::env::var("KAFKA_SCHEMA_REGISTRY_URL")
        .unwrap_or_else(|_| "http://localhost:18081".into());
    let registry = Arc::new(ConfluentSchemaRegistry::new(url)?);
    registry.add_body_schema_for_topic("orders", KafkaAvroSchema::latest("orders-value"));
    kafka
        .publish("orders")
        .using_serializer(AvroSerializer::new(registry))
        .with_body(serde_json::json!({"id": 42}))
        .send()
        .await?;
    Ok(())
}
