//! Consumes records and commits each offset explicitly after processing.

use laravel_rust_kafka::{
    KafkaManager, Result, config::KafkaConfig, handler::handler_fn, message::KafkaMessage,
};

#[tokio::main]
async fn main() -> Result<()> {
    let kafka = KafkaManager::new(KafkaConfig::from_env(&laravel::config::Env::from_process()));
    kafka
        .consumer(["orders"])
        .with_group_id("orders-service")
        .with_manual_commit()
        .with_handler(handler_fn(|message, handle| async move {
            let topic = message.topic().to_owned();
            let offset = message.offset();
            // Perform the application work here, then commit the next offset.
            tracing::info!(%topic, offset, "processed record");
            handle.commit(&message).await?;
            Ok(())
        }))
        .build()?
        .consume()
        .await
}
