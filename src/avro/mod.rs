//! Apache Avro codecs and integration with Confluent Schema Registry.

mod registry;
pub mod wire;

pub use registry::{
    AvroSchemaRegistry, ConfluentSchemaRegistry, KafkaAvroSchema, LATEST_VERSION,
    ResolvedAvroSchema, SchemaRegistryClient, TopicSchemaRegistry,
};

use std::sync::Arc;

use apache_avro::{
    reader::datum::GenericDatumReader, schema::ResolvedSchema, types::Value as AvroValue,
    writer::datum::GenericDatumWriter,
};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Semaphore;

use crate::{
    KafkaError, Result,
    message::{
        ConsumedMessage, KafkaMessage, Message, MessageDeserializer, MessageSerializer, Payload,
    },
};

const MAX_FRAME: usize = 8 * 1024 * 1024;
static WORKERS: Semaphore = Semaphore::const_new(4);

/// A serializer with a topic schema registry.
pub trait AvroMessageSerializer: MessageSerializer {
    /// Returns its mapping and schema provider.
    fn registry(&self) -> &dyn AvroSchemaRegistry;
}

/// A deserializer with a topic schema registry.
pub trait AvroMessageDeserializer: MessageDeserializer {
    /// Returns its mapping and schema provider.
    fn registry(&self) -> &dyn AvroSchemaRegistry;
}

/// Encodes mapped bodies and keys using the configured writer schemas.
#[derive(Clone)]
pub struct AvroSerializer {
    registry: Arc<dyn AvroSchemaRegistry>,
}

impl AvroSerializer {
    /// Selects the schema registry.
    pub fn new(registry: Arc<dyn AvroSchemaRegistry>) -> Self {
        Self { registry }
    }

    async fn encode(&self, topic: &str, payload: &Payload, key: bool) -> Result<Payload> {
        if matches!(payload, Payload::Tombstone) {
            return Ok(Payload::Tombstone);
        }
        let schema = if key {
            self.registry.key_schema(topic).await?
        } else {
            self.registry.body_schema(topic).await?
        };
        let Some(schema) = schema else {
            return Ok(payload.clone());
        };
        let value = payload.clone();
        let permit = WORKERS
            .acquire()
            .await
            .map_err(|_| KafkaError::AvroSerializer("worker pool closed".into()))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let value = match value {
                Payload::Bytes(bytes) => AvroValue::Bytes(bytes.to_vec()),
                Payload::Json(json) => {
                    AvroValue::try_from(json.as_ref().clone()).map_err(encode_error)?
                }
                Payload::Tombstone => AvroValue::Null,
            };
            let resolved = ResolvedSchema::try_from(schema.all_schemata()).map_err(encode_error)?;
            let value = value
                .resolve_with_names(&schema.schema, resolved.get_names())
                .map_err(encode_error)?;
            let writer = GenericDatumWriter::builder(&schema.schema)
                .resolved_schemata(resolved)
                .build()
                .map_err(encode_error)?;
            let datum = writer.write_value_to_vec(value).map_err(encode_error)?;
            if datum.len() > MAX_FRAME - wire::PREFIX_LEN {
                return Err(KafkaError::AvroSerializer(
                    "Avro frame exceeds 8 MiB".into(),
                ));
            }
            wire::frame(schema.id, &datum).map(Payload::Bytes)
        })
        .await?
    }
}

#[async_trait]
impl MessageSerializer for AvroSerializer {
    async fn serialize(&self, message: Message) -> Result<Message> {
        let body = self.encode(message.topic(), message.body(), false).await?;
        let key = self.encode(message.topic(), message.key(), true).await?;
        Ok(message.with_body(body).with_key(key))
    }
}
impl AvroMessageSerializer for AvroSerializer {
    fn registry(&self) -> &dyn AvroSchemaRegistry {
        self.registry.as_ref()
    }
}

/// Decodes mapped bodies and keys from their wire writer schema into the configured reader schema.
#[derive(Clone)]
pub struct AvroDeserializer {
    registry: Arc<dyn AvroSchemaRegistry>,
}

impl AvroDeserializer {
    /// Selects the schema registry.
    pub fn new(registry: Arc<dyn AvroSchemaRegistry>) -> Self {
        Self { registry }
    }

    async fn decode(&self, topic: &str, bytes: Option<&Bytes>, key: bool) -> Result<Payload> {
        let Some(bytes) = bytes else {
            return Ok(Payload::Tombstone);
        };
        let schema = if key {
            self.registry.key_schema(topic).await?
        } else {
            self.registry.body_schema(topic).await?
        };
        let Some(reader) = schema else {
            return Ok(Payload::Bytes(bytes.clone()));
        };
        if bytes.len() > MAX_FRAME {
            return Err(KafkaError::Deserialization(
                "Avro frame exceeds 8 MiB".into(),
            ));
        }
        let (id, _) = wire::split(bytes)?;
        let writer = if reader.id == id {
            reader.clone()
        } else {
            self.registry.writer_schema(id).await?
        };
        let bytes = bytes.clone();
        let permit = WORKERS
            .acquire()
            .await
            .map_err(|_| KafkaError::Deserialization("Avro worker pool closed".into()))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let decoder = GenericDatumReader::builder(&writer.schema)
                .writer_schemata(writer.all_schemata())
                .map_err(decode_error)?
                .reader_schema(&reader.schema)
                .reader_schemata(reader.all_schemata())
                .map_err(decode_error)?
                .build()
                .map_err(decode_error)?;
            let mut datum = &bytes[wire::PREFIX_LEN..];
            let value = decoder.read_value(&mut datum).map_err(decode_error)?;
            if !datum.is_empty() {
                return Err(KafkaError::Deserialization(
                    "trailing bytes in Avro datum".into(),
                ));
            }
            let json = serde_json::Value::try_from(value).map_err(decode_error)?;
            Ok(Payload::from(json))
        })
        .await?
    }
}

#[async_trait]
impl MessageDeserializer for AvroDeserializer {
    async fn deserialize(&self, message: ConsumedMessage) -> Result<ConsumedMessage> {
        let body = self
            .decode(message.topic(), message.raw_payload(), false)
            .await?;
        let key = self
            .decode(message.topic(), message.raw_key(), true)
            .await?;
        Ok(message.with_body(body).with_key(key))
    }
}
impl AvroMessageDeserializer for AvroDeserializer {
    fn registry(&self) -> &dyn AvroSchemaRegistry {
        self.registry.as_ref()
    }
}

fn encode_error(error: apache_avro::Error) -> KafkaError {
    KafkaError::AvroSerializer(error.to_string())
}

fn decode_error(error: apache_avro::Error) -> KafkaError {
    KafkaError::Deserialization(Box::new(error))
}
