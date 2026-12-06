use async_trait::async_trait;

use super::{ConsumedMessage, Message};

/// Converts an outgoing record into Kafka wire values.
#[async_trait]
pub trait MessageSerializer: Send + Sync {
    /// Returns a wire-ready message. Preserve the topic, partition, and identifier.
    async fn serialize(&self, message: Message) -> crate::Result<Message>;
}

/// Decodes a received record for an application handler.
#[async_trait]
pub trait MessageDeserializer: Send + Sync {
    /// Returns the decoded message and retains its original broker coordinates and bytes.
    async fn deserialize(&self, message: ConsumedMessage) -> crate::Result<ConsumedMessage>;
}
