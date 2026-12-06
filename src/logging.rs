//! Structured consumer diagnostics.

use crate::message::{ConsumedMessage, KafkaMessage};

/// Consumer error sink.
pub trait KafkaLogger: Send + Sync {
    /// Reports an operation and broker coordinates.
    fn error(
        &self,
        operation: &'static str,
        message: &ConsumedMessage,
        error: &dyn std::error::Error,
    );
}

/// Sends structured diagnostics to the application's tracing subscriber.
pub struct TracingLogger;

impl KafkaLogger for TracingLogger {
    fn error(
        &self,
        operation: &'static str,
        message: &ConsumedMessage,
        error: &dyn std::error::Error,
    ) {
        tracing::error!(
            operation, topic = message.topic(), partition = ?message.partition(),
            offset = message.offset(), error_type = std::any::type_name_of_val(error),
            "Kafka consumer operation failed"
        );
    }
}
