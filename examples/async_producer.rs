//! Enqueues many JSON records on a shared asynchronous producer.

use laravel_rust_kafka::{KafkaManager, Result, config::KafkaConfig, message::Message};

#[tokio::main]
async fn main() -> Result<()> {
    let kafka = KafkaManager::new(KafkaConfig::from_env(&laravel::config::Env::from_process()));
    let producer = kafka.async_publish("events");

    for id in 0..1_000 {
        producer
            .send(Message::new("events").with_body(serde_json::json!({ "id": id })))
            .await?;
    }

    // Async sends are confirmed by the delivery report collected during flush.
    producer.flush().await?;
    Ok(())
}
