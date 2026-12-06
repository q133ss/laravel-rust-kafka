//! Publishes a JSON order and waits for Kafka's delivery report.

use laravel_rust_kafka::{KafkaManager, Result, config::KafkaConfig};

#[tokio::main]
async fn main() -> Result<()> {
    let kafka = KafkaManager::new(KafkaConfig::from_env(&laravel::config::Env::from_process()));
    kafka
        .publish("orders")
        .with_kafka_key("order-42")
        .with_body(serde_json::json!({"id": 42}))
        .send()
        .await?;
    Ok(())
}
