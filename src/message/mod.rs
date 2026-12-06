//! Message types, ordered headers, and codecs.

mod codec;
mod headers;
#[cfg(feature = "json")]
pub mod json;
pub mod raw;

pub use codec::{MessageDeserializer, MessageSerializer};
pub(crate) use headers::validate_header_key;
pub use headers::{Header, Headers};

use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{KafkaError, Result, config::DEFAULT_MESSAGE_ID_KEY};

/// A message value. Kafka null values, empty bytes, and JSON null are distinct.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    /// An absent Kafka payload or key.
    #[default]
    Tombstone,
    /// An uninterpreted binary value.
    Bytes(Bytes),
    /// A structured value for JSON or Avro codecs.
    Json(Arc<Value>),
}

impl Payload {
    /// Returns the binary representation, with `None` for Kafka null.
    pub fn wire_bytes(&self) -> Result<Option<&Bytes>> {
        match self {
            Self::Tombstone => Ok(None),
            Self::Bytes(value) => Ok(Some(value)),
            Self::Json(_) => Err(KafkaError::Serialization(
                "codec returned a structured value instead of bytes".into(),
            )),
        }
    }

    /// Converts the currently decoded value to an application type.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        match self {
            Self::Json(value) => T::deserialize(value.as_ref()),
            Self::Bytes(value) => serde_json::from_slice(value),
            Self::Tombstone => T::deserialize(Value::Null),
        }
        .map_err(|error| KafkaError::Deserialization(Box::new(error)))
    }
}

impl From<Value> for Payload {
    fn from(value: Value) -> Self {
        Self::Json(Arc::new(value))
    }
}
impl From<Bytes> for Payload {
    fn from(value: Bytes) -> Self {
        Self::Bytes(value)
    }
}
impl From<Vec<u8>> for Payload {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value.into())
    }
}
impl From<&[u8]> for Payload {
    fn from(value: &[u8]) -> Self {
        Self::Bytes(Bytes::copy_from_slice(value))
    }
}
impl From<&str> for Payload {
    fn from(value: &str) -> Self {
        Self::from(value.as_bytes())
    }
}
impl From<String> for Payload {
    fn from(value: String) -> Self {
        Self::Bytes(value.into())
    }
}
impl From<Option<Bytes>> for Payload {
    fn from(value: Option<Bytes>) -> Self {
        value.map_or(Self::Tombstone, Self::Bytes)
    }
}

/// Converts application values into a message body.
///
/// Strings are JSON strings, matching PHP's default `JsonSerializer`. Use
/// [`Payload::from`] or [`Message::with_raw_body`] when the body is a raw byte
/// payload for [`RawSerializer`](crate::message::raw::RawSerializer), a binary
/// key, or a binary Avro field.
pub trait IntoBody {
    /// Converts the value into a body payload.
    fn into_body(self) -> Payload;
}

impl IntoBody for Payload {
    fn into_body(self) -> Payload {
        self
    }
}
impl IntoBody for Value {
    fn into_body(self) -> Payload {
        Payload::from(self)
    }
}
impl IntoBody for &Value {
    fn into_body(self) -> Payload {
        Payload::from(self.clone())
    }
}
impl IntoBody for &str {
    fn into_body(self) -> Payload {
        Payload::from(Value::String(self.to_owned()))
    }
}
impl IntoBody for String {
    fn into_body(self) -> Payload {
        Payload::from(Value::String(self))
    }
}
impl IntoBody for &String {
    fn into_body(self) -> Payload {
        Payload::from(Value::String(self.clone()))
    }
}
impl IntoBody for Bytes {
    fn into_body(self) -> Payload {
        Payload::Bytes(self)
    }
}
impl IntoBody for Vec<u8> {
    fn into_body(self) -> Payload {
        Payload::Bytes(self.into())
    }
}
impl IntoBody for &[u8] {
    fn into_body(self) -> Payload {
        Payload::Bytes(Bytes::copy_from_slice(self))
    }
}
impl IntoBody for Option<Bytes> {
    fn into_body(self) -> Payload {
        Payload::from(self)
    }
}

fn append_body_field(
    body: &mut Value,
    key: impl Into<String>,
    value: impl Serialize,
) -> Result<()> {
    if let Value::Array(items) = body {
        let mut fields = Map::with_capacity(items.len());
        for (index, item) in std::mem::take(items).into_iter().enumerate() {
            fields.insert(index.to_string(), item);
        }
        *body = Value::Object(fields);
    }
    let fields = body.as_object_mut().ok_or(KafkaError::BodyNotObject)?;
    let value =
        serde_json::to_value(value).map_err(|error| KafkaError::Serialization(Box::new(error)))?;
    fields.insert(key.into(), value);
    Ok(())
}

fn list_from_object(map: Map<String, Value>) -> Option<Vec<Value>> {
    let mut values = Vec::with_capacity(map.len());
    for (index, value) in map {
        if index.parse::<usize>().ok()? != values.len() {
            return None;
        }
        values.push(value);
    }
    Some(values)
}

/// Common metadata carried by outgoing and received records.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageMeta {
    topic: Arc<str>,
    partition: Option<i32>,
    headers: Headers,
    message_id_key: Arc<str>,
}

impl MessageMeta {
    fn new(topic: impl Into<Arc<str>>, partition: Option<i32>, headers: Headers) -> Self {
        Self {
            topic: topic.into(),
            partition,
            headers,
            message_id_key: DEFAULT_MESSAGE_ID_KEY.into(),
        }
    }

    pub(crate) fn set_message_id_key(&mut self, key: Arc<str>) {
        self.message_id_key = key;
    }

    fn set_message_id(&mut self, replace: bool) {
        if replace || !self.headers.contains_key(&self.message_id_key) {
            self.headers
                .set(self.message_id_key.clone(), Uuid::new_v4().to_string());
        }
    }
}

/// Accessors shared by outgoing and incoming messages.
pub trait KafkaMessage {
    /// Common metadata.
    fn metadata(&self) -> &MessageMeta;
    /// Message body.
    fn body(&self) -> &Payload;
    /// Message key.
    fn key(&self) -> &Payload;

    /// Kafka topic.
    fn topic(&self) -> &str {
        &self.metadata().topic
    }

    /// Kafka partition, if specified.
    fn partition(&self) -> Option<i32> {
        self.metadata().partition
    }

    /// Ordered message headers.
    fn headers(&self) -> &Headers {
        &self.metadata().headers
    }

    /// Identifier from the configured header.
    fn get_message_identifier(&self) -> Result<&str> {
        self.headers()
            .get(&self.metadata().message_id_key)
            .flatten()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .ok_or(KafkaError::MessageIdNotSet)
    }
}

/// An outgoing record before or after serialization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    meta: MessageMeta,
    body: Payload,
    key: Payload,
}

/// Outgoing Kafka message type.
pub type ProducerMessage = Message;

impl Message {
    /// Creates a record with an empty JSON array and an absent key.
    pub fn new(topic: impl Into<Arc<str>>) -> Self {
        Self {
            meta: MessageMeta::new(topic, None, Headers::new()),
            body: Value::Array(Vec::new()).into(),
            key: Payload::Tombstone,
        }
    }

    /// Sets the destination.
    pub fn on_topic(mut self, topic: impl Into<Arc<str>>) -> Self {
        self.meta.topic = topic.into();
        self
    }

    /// Selects an explicit partition or Kafka's automatic partitioner.
    pub fn with_partition(mut self, partition: Option<i32>) -> Self {
        self.meta.partition = partition;
        self
    }

    /// Replaces the payload.
    ///
    /// Strings become JSON strings, matching PHP's default JSON serializer.
    /// Pass a [`Payload::Bytes`] value or use [`Message::with_raw_body`] for
    /// uninterpreted bytes.
    pub fn with_body(mut self, body: impl IntoBody) -> Self {
        self.body = body.into_body();
        self
    }

    /// Replaces the payload with uninterpreted bytes.
    pub fn with_raw_body(mut self, body: impl AsRef<[u8]>) -> Self {
        self.body = Payload::Bytes(Bytes::copy_from_slice(body.as_ref()));
        self
    }

    /// Sets a field on the JSON object. Arrays acquire stringified numeric keys,
    /// matching PHP's JSON encoding of mixed arrays.
    pub fn with_body_key(mut self, key: impl Into<String>, value: impl Serialize) -> Result<Self> {
        let Payload::Json(ref mut body) = self.body else {
            return Err(KafkaError::BodyNotObject);
        };
        let body = Arc::make_mut(body);
        append_body_field(body, key, value)?;
        Ok(self)
    }

    /// Removes a named JSON field if it exists.
    pub fn forget_body_key(mut self, key: &str) -> Result<Self> {
        let Payload::Json(ref mut body) = self.body else {
            return Err(KafkaError::BodyNotObject);
        };
        let body = Arc::make_mut(body);
        match body {
            Value::Object(map) => {
                map.remove(key);
                if map.is_empty() {
                    *body = Value::Array(Vec::new());
                } else if let Some(items) = list_from_object(map.clone()) {
                    *body = Value::Array(items);
                }
            }
            // PHP `unset` on an array with a string key is a no-op.
            Value::Array(_) => {}
            _ => return Err(KafkaError::BodyNotObject),
        }
        Ok(self)
    }

    /// Sets a binary or codec-specific key.
    pub fn with_key(mut self, key: impl Into<Payload>) -> Self {
        self.key = key.into();
        self
    }

    /// Replaces the headers.
    pub fn with_headers(mut self, headers: impl Into<Headers>) -> Self {
        self.meta.headers = headers.into();
        self
    }

    /// Replaces existing entries for this header.
    pub fn with_header(mut self, name: impl Into<Arc<str>>, value: impl AsRef<[u8]>) -> Self {
        self.meta.headers.set(name, value);
        self
    }

    /// The fields included in PHP's `toArray` comparison.
    pub fn parts(&self) -> (&Payload, &Payload, &Headers) {
        (&self.body, &self.key, &self.meta.headers)
    }

    /// Generates the identifier for one send. Reuse this value before and after serialization.
    pub fn for_publish(mut self, header_name: impl Into<Arc<str>>) -> Self {
        self.meta.set_message_id_key(header_name.into());
        self.meta.set_message_id(true);
        self
    }
}

impl KafkaMessage for Message {
    fn metadata(&self) -> &MessageMeta {
        &self.meta
    }
    fn body(&self) -> &Payload {
        &self.body
    }
    fn key(&self) -> &Payload {
        &self.key
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RawRecord {
    payload: Option<Bytes>,
    key: Option<Bytes>,
}

/// A received record with both decoded values and the original wire bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumedMessage {
    meta: MessageMeta,
    offset: i64,
    timestamp: Option<i64>,
    body: Payload,
    key: Payload,
    raw: Arc<RawRecord>,
    #[serde(skip)]
    lease: Option<u64>,
}

impl ConsumedMessage {
    /// Constructs a record with broker coordinates and raw bytes.
    pub fn new(
        topic: impl Into<Arc<str>>,
        partition: i32,
        offset: i64,
        timestamp: Option<i64>,
        headers: Headers,
        raw_payload: Option<Bytes>,
        raw_key: Option<Bytes>,
    ) -> Self {
        Self {
            meta: MessageMeta::new(topic, Some(partition), headers),
            offset,
            timestamp,
            body: raw_payload.clone().into(),
            key: raw_key.clone().into(),
            raw: Arc::new(RawRecord {
                payload: raw_payload,
                key: raw_key,
            }),
            lease: None,
        }
    }

    /// Creates an owned record from a librdkafka message.
    pub fn from_kafka(message: &impl rdkafka::Message) -> Self {
        Self::new(
            message.topic(),
            message.partition(),
            message.offset(),
            message.timestamp().to_millis(),
            message
                .headers()
                .map_or_else(Headers::new, Headers::from_kafka),
            message.payload().map(Bytes::copy_from_slice),
            message.key().map(Bytes::copy_from_slice),
        )
    }

    pub(crate) fn with_lease(mut self, lease: Option<u64>) -> Self {
        self.lease = lease;
        self
    }

    pub(crate) fn lease(&self) -> Option<u64> {
        self.lease
    }

    /// The offset of this record.
    pub fn offset(&self) -> i64 {
        self.offset
    }
    /// The Kafka timestamp in milliseconds since the Unix epoch, if present.
    pub fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }
    /// Raw payload as delivered by Kafka.
    pub fn raw_payload(&self) -> Option<&Bytes> {
        self.raw.payload.as_ref()
    }
    /// Raw key as delivered by Kafka.
    pub fn raw_key(&self) -> Option<&Bytes> {
        self.raw.key.as_ref()
    }
    /// Deserializes the body into an application type.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        self.body.json()
    }

    /// Replaces the decoded payload while retaining the original bytes.
    ///
    /// Strings become JSON strings. Use [`ConsumedMessage::with_raw_body`] for
    /// uninterpreted bytes.
    pub fn with_body(mut self, body: impl IntoBody) -> Self {
        self.body = body.into_body();
        self
    }

    /// Replaces the decoded payload with uninterpreted bytes.
    pub fn with_raw_body(mut self, body: impl AsRef<[u8]>) -> Self {
        self.body = Payload::Bytes(Bytes::copy_from_slice(body.as_ref()));
        self
    }

    /// Replaces the decoded key while retaining the original bytes.
    pub fn with_key(mut self, key: impl Into<Payload>) -> Self {
        self.key = key.into();
        self
    }

    /// Generates a message identifier if the producer omitted the configured header.
    pub fn ensure_message_id(mut self, header_name: impl Into<Arc<str>>) -> Self {
        self.meta.set_message_id_key(header_name.into());
        self.meta.set_message_id(false);
        self
    }
}

/// Incoming record type supplied to handlers.
pub type ConsumerMessage = ConsumedMessage;

impl KafkaMessage for ConsumedMessage {
    fn metadata(&self) -> &MessageMeta {
        &self.meta
    }
    fn body(&self) -> &Payload {
        &self.body
    }
    fn key(&self) -> &Payload {
        &self.key
    }
}
