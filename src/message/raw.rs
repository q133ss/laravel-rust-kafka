//! Binary and tombstone codecs.

use async_trait::async_trait;

use super::{ConsumedMessage, KafkaMessage, Message, MessageDeserializer, MessageSerializer};
use crate::Result;

/// Validates that both the body and key are wire-ready.
#[derive(Clone, Copy, Debug, Default)]
pub struct RawSerializer;

#[async_trait]
impl MessageSerializer for RawSerializer {
    async fn serialize(&self, message: Message) -> Result<Message> {
        message.body().wire_bytes()?;
        message.key().wire_bytes()?;
        Ok(message)
    }
}

/// Exposes the original wire values to the handler.
#[derive(Clone, Copy, Debug, Default)]
pub struct RawDeserializer;

#[async_trait]
impl MessageDeserializer for RawDeserializer {
    async fn deserialize(&self, message: ConsumedMessage) -> Result<ConsumedMessage> {
        let body = message.raw_payload().cloned();
        let key = message.raw_key().cloned();
        Ok(message.with_body(body).with_key(key))
    }
}
