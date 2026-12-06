use std::sync::Arc;

use bytes::Bytes;
use rdkafka::message::{Header as KafkaHeader, Headers as KafkaHeaders, OwnedHeaders};
use serde::{Deserialize, Serialize};

use crate::{KafkaError, Result};

/// One Kafka header, with optional binary content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    /// UTF-8 header name.
    pub name: Arc<str>,
    /// Bytes, or a Kafka null value.
    pub value: Option<Bytes>,
}

/// Headers in wire order, including repeated names and null values.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Headers(Vec<Header>);

impl Headers {
    /// Creates an empty set of headers.
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// Iterates over headers in wire order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Header> {
        self.0.iter()
    }

    /// Appends a header while preserving earlier entries with the same name.
    pub fn append(&mut self, name: impl Into<Arc<str>>, value: Option<Bytes>) {
        self.0.push(Header {
            name: name.into(),
            value,
        });
    }

    /// Replaces a name in its first position and removes subsequent duplicates.
    pub fn set(&mut self, name: impl Into<Arc<str>>, value: impl AsRef<[u8]>) {
        let name = name.into();
        let mut value = Some(Bytes::copy_from_slice(value.as_ref()));
        self.0.retain_mut(|header| {
            if header.name != name {
                return true;
            }
            if let Some(replacement) = value.take() {
                header.value = Some(replacement);
                return true;
            }
            false
        });
        if value.is_some() {
            self.append(name, value);
        }
    }

    /// Returns the last header with this name. The inner value is absent for a null header.
    pub fn get(&self, name: &str) -> Option<Option<&[u8]>> {
        self.0
            .iter()
            .rev()
            .find(|header| header.name.as_ref() == name)
            .map(|header| header.value.as_deref())
    }

    /// Checks whether a header name exists, including headers with null values.
    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Copies all headers out of a librdkafka record.
    pub fn from_kafka(headers: &impl KafkaHeaders) -> Self {
        Self(
            headers
                .iter()
                .map(|header| Header {
                    name: header.key.into(),
                    value: header.value.map(Bytes::copy_from_slice),
                })
                .collect(),
        )
    }

    /// Builds validated librdkafka headers.
    pub fn to_kafka(&self) -> Result<OwnedHeaders> {
        let mut headers = OwnedHeaders::new_with_capacity(self.0.len());
        for header in &self.0 {
            validate_header_key(&header.name)?;
            let value = header.value.as_deref();
            if value.is_some_and(|value| value.len() > 64 * 1024) {
                return Err(KafkaError::Header {
                    name: header.name.to_string(),
                    reason: "a header value exceeds 64 KiB",
                });
            }
            headers = headers.insert(KafkaHeader {
                key: &header.name,
                value,
            });
        }
        Ok(headers)
    }
}

pub(crate) fn validate_header_key(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(KafkaError::Header {
            name: name.into(),
            reason: "a header name must be nonempty and cannot contain NUL",
        });
    }
    Ok(())
}

impl<K: Into<Arc<str>>, V: AsRef<[u8]>, const N: usize> From<[(K, V); N]> for Headers {
    fn from(entries: [(K, V); N]) -> Self {
        entries.into_iter().collect()
    }
}

impl<K: Into<Arc<str>>, V: AsRef<[u8]>> FromIterator<(K, V)> for Headers {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut headers = Self::new();
        for (name, value) in entries {
            headers.set(name, value);
        }
        headers
    }
}
