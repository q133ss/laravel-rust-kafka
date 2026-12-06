//! The JSON body codec used by the PHP package by default.

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::Value;

use super::{
    ConsumedMessage, KafkaMessage, Message, MessageDeserializer, MessageSerializer, Payload,
};
use crate::{KafkaError, Result};

/// Encodes JSON bodies. Explicit raw bytes and tombstones pass through, and keys are preserved.
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonSerializer;

#[async_trait]
impl MessageSerializer for JsonSerializer {
    async fn serialize(&self, message: Message) -> Result<Message> {
        if let Payload::Json(body) = message.body() {
            let bytes = serde_json::to_vec(body.as_ref())
                .map_err(|error| KafkaError::Serialization(Box::new(error)))?;
            return Ok(message.with_body(Bytes::from(bytes)));
        }
        Ok(message)
    }
}

/// Decodes JSON bodies while preserving the original wire data.
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonDeserializer;

#[async_trait]
impl MessageDeserializer for JsonDeserializer {
    async fn deserialize(&self, message: ConsumedMessage) -> Result<ConsumedMessage> {
        if let Some(raw) = message.raw_payload() {
            let body = serde_json::from_slice::<Value>(raw)
                .map_err(|error| KafkaError::Deserialization(Box::new(error)))?;
            return Ok(message.with_body(body));
        }
        Ok(message.with_body(Payload::Tombstone))
    }
}
