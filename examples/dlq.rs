//! Routes failed records to a dead-letter topic with confirmed delivery.

use std::io;

use laravel_rust_kafka::{
    KafkaManager, Result, config::KafkaConfig, error::HandlerError, handler::handler_fn,
    message::KafkaMessage,
};

#[tokio::main]
async fn main() -> Result<()> {
    let kafka = KafkaManager::new(KafkaConfig::from_env(&laravel::config::Env::from_process()));
    kafka
        .consumer(["orders"])
        .with_group_id("orders-service")
        .with_dlq(Some("orders-dlq"))
        .with_handler(handler_fn(|message, _| async move {
            let topic = message.topic().to_owned();
            let offset = message.offset();
            Err(HandlerError::new(io::Error::other(format!(
                "cannot process {topic} at offset {offset}"
            ))))
        }))
        .build()?
        .consume()
        .await
}
