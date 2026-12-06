#![cfg(feature = "avro")]

use std::sync::Arc;

use bytes::Bytes;
use laravel_rust_kafka::{
    KafkaError,
    avro::{
        AvroDeserializer, AvroSerializer, ConfluentSchemaRegistry, KafkaAvroSchema,
        ResolvedAvroSchema, wire,
    },
    message::{
        ConsumedMessage, Headers, KafkaMessage, Message, MessageDeserializer, MessageSerializer,
        Payload,
    },
};
use serde_json::{Value, json};

const RECORD: &str = r#"{"type":"record","name":"Sale","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;

fn registry() -> Arc<ConfluentSchemaRegistry> {
    let registry = ConfluentSchemaRegistry::new("http://127.0.0.1:1").unwrap();
    registry.add_body_schema_for_topic(
        "sales",
        KafkaAvroSchema::latest("sales-value")
            .with_definition(ResolvedAvroSchema::parse(42, RECORD, []).unwrap()),
    );
    registry.add_key_schema_for_topic(
        "sales",
        KafkaAvroSchema::new("sales-key", 1)
            .unwrap()
            .with_definition(ResolvedAvroSchema::parse(55, "\"string\"", []).unwrap()),
    );
    Arc::new(registry)
}

#[tokio::test]
async fn encodes_and_decodes_actual_avro_data_and_schema_ids() {
    let registry = registry();
    let outgoing = AvroSerializer::new(registry.clone())
        .serialize(
            Message::new("sales")
                .with_body(json!({"id": 7, "name": "A"}))
                .with_key(json!("k")),
        )
        .await
        .unwrap();
    let body = outgoing.body().wire_bytes().unwrap().cloned();
    let key = outgoing.key().wire_bytes().unwrap().cloned();
    assert_eq!(body.as_deref().unwrap(), b"\x00\x00\x00\x00\x2a\x0e\x02A");
    assert_eq!(key.as_deref().unwrap(), b"\x00\x00\x00\x00\x37\x02k");
    let received = ConsumedMessage::new("sales", 0, 0, None, Headers::new(), body.clone(), key);
    let decoded = AvroDeserializer::new(registry)
        .deserialize(received)
        .await
        .unwrap();
    assert_eq!(
        decoded.json::<Value>().unwrap(),
        json!({"id": 7, "name": "A"})
    );
    assert_eq!(decoded.key().json::<String>().unwrap(), "k");
    assert_eq!(decoded.raw_payload(), body.as_ref());
}

#[tokio::test]
async fn distinguishes_tombstones_and_unmapped_binary_and_rejects_malformed_frames() {
    let registry = registry();
    let producer = AvroSerializer::new(registry.clone());
    let no_mapping = producer
        .serialize(Message::new("unmapped").with_raw_body("raw"))
        .await
        .unwrap();
    assert_eq!(
        no_mapping.body().wire_bytes().unwrap().unwrap().as_ref(),
        b"raw"
    );
    let tombstone = producer
        .serialize(Message::new("sales").with_body(Payload::Tombstone))
        .await
        .unwrap();
    assert_eq!(tombstone.body(), &Payload::Tombstone);

    let decoder = AvroDeserializer::new(registry);
    for bytes in [
        Bytes::from_static(b"\x00\x00\x00"),
        Bytes::from_static(b"\x01\x00\x00\x00\x2a"),
        wire::frame(42, b"\x0e\x02A\x01").unwrap(),
    ] {
        let record = ConsumedMessage::new("sales", 0, 0, None, Headers::new(), Some(bytes), None);
        assert!(matches!(
            decoder.deserialize(record).await,
            Err(KafkaError::Deserialization(_))
        ));
    }
}

#[tokio::test]
async fn string_bodies_encode_as_avro_strings() {
    let registry = Arc::new(ConfluentSchemaRegistry::new("http://127.0.0.1:1").unwrap());
    registry.add_body_schema_for_topic(
        "strings",
        KafkaAvroSchema::latest("strings-value")
            .with_definition(ResolvedAvroSchema::parse(77, "\"string\"", []).unwrap()),
    );
    let encoded = AvroSerializer::new(registry.clone())
        .serialize(Message::new("strings").with_body("hello"))
        .await
        .unwrap();
    let body = encoded.body().wire_bytes().unwrap().cloned();
    assert_eq!(body.as_deref().unwrap(), b"\x00\x00\x00\x00\x4d\x0ahello");
    let received = ConsumedMessage::new("strings", 0, 0, None, Headers::new(), body, None);
    let decoded = AvroDeserializer::new(registry)
        .deserialize(received)
        .await
        .unwrap();
    assert_eq!(decoded.json::<String>().unwrap(), "hello");
}

#[tokio::test]
async fn unavailable_registry_returns_an_error_for_mapped_values() {
    let registry = Arc::new(ConfluentSchemaRegistry::new("http://127.0.0.1:1").unwrap());
    registry.add_body_schema_for_topic("sales", KafkaAvroSchema::latest("sales-value"));
    let result = AvroSerializer::new(registry)
        .serialize(Message::new("sales").with_body(json!({})))
        .await;
    assert!(matches!(result, Err(KafkaError::SchemaRegistry(_))));
}
