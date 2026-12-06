//! Produces two records in one Kafka transaction.

use std::time::Duration;

use laravel_rust_kafka::{
    KafkaManager, Result,
    config::KafkaConfig,
    message::{Message, raw::RawSerializer},
};

#[tokio::main]
async fn main() -> Result<()> {
    let kafka = KafkaManager::new(KafkaConfig::from_env(&laravel::config::Env::from_process()));
    let transaction_id = format!("orders-{}", uuid::Uuid::new_v4());
    let producer = kafka
        .publish("orders")
        .with_transactional_id(transaction_id)
        .using_serializer(RawSerializer)
        .build()?;
    let timeout = Duration::from_secs(15);
    producer.begin_transaction(timeout).await?;
    for value in ["order-1", "order-2"] {
        if let Err(error) = producer
            .produce(Message::new("orders").with_raw_body(value))
            .await
        {
            producer.abort_transaction(timeout).await?;
            return Err(error);
        }
    }
    producer.commit_transaction(timeout).await
}
