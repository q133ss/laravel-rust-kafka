//! The Confluent payload envelope used by PHP and Rust Avro records.

use bytes::{BufMut, Bytes, BytesMut};

use crate::{KafkaError, Result};

/// Number of bytes in the magic-byte and big-endian ID prefix.
pub const PREFIX_LEN: usize = 5;

/// Writes a wire envelope for an encoded Avro datum.
pub fn frame(id: u32, data: &[u8]) -> Result<Bytes> {
    if id == 0 {
        return Err(KafkaError::AvroSerializer(
            "schema ID must be nonzero".into(),
        ));
    }
    let mut buffer = BytesMut::with_capacity(PREFIX_LEN + data.len());
    buffer.put_u8(0);
    buffer.put_u32(id);
    buffer.extend_from_slice(data);
    Ok(buffer.freeze())
}

/// Splits and validates a Confluent envelope without copying the datum.
pub fn split(input: &[u8]) -> Result<(u32, &[u8])> {
    let Some((header, data)) = input.split_first_chunk::<PREFIX_LEN>() else {
        return Err(invalid_wire("incomplete Confluent Avro envelope"));
    };
    let [magic, a, b, c, d] = *header;
    if magic != 0 {
        return Err(invalid_wire("unexpected Confluent magic byte"));
    }
    let id = u32::from_be_bytes([a, b, c, d]);
    if id == 0 {
        return Err(invalid_wire("invalid zero Confluent schema ID"));
    }
    Ok((id, data))
}

fn invalid_wire(message: &str) -> KafkaError {
    KafkaError::Deserialization(message.into())
}
