#![cfg(feature = "avro")]

use std::sync::Arc;

use bytes::Bytes;
use laravel_rust_kafka::{
    avro::{AvroDeserializer, AvroSchemaRegistry, ConfluentSchemaRegistry, KafkaAvroSchema, wire},
    message::{ConsumedMessage, Headers, MessageDeserializer},
};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

#[tokio::test]
async fn subject_version_and_wire_writer_id_each_resolve_once() {
    let mock = MockServer::start().await;
    let original = r#"{"type":"record","name":"Sale","fields":[{"name":"id","type":"long"}]}"#;
    let updated = r#"{"type":"record","name":"Sale","fields":[{"name":"id","type":"long"},{"name":"currency","type":"string","default":"USD"}]}"#;
    Mock::given(method("GET"))
        .and(path("/subjects/sales-value/versions/2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "subject": "sales-value", "version": 2, "id": 8, "schema": updated,
        })))
        .expect(1)
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/7"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"schema": original})))
        .expect(1)
        .mount(&mock)
        .await;
    let registry = Arc::new(ConfluentSchemaRegistry::new(mock.uri()).unwrap());
    registry.add_body_schema_for_topic("sales", KafkaAvroSchema::new("sales-value", 2).unwrap());
    let decoder = AvroDeserializer::new(registry);
    let frame = wire::frame(7, b"\x0e").unwrap();
    let received = ConsumedMessage::new("sales", 0, 0, None, Headers::new(), Some(frame), None);
    let (a, b) = tokio::join!(
        decoder.deserialize(received.clone()),
        decoder.deserialize(received)
    );
    for message in [a.unwrap(), b.unwrap()] {
        assert_eq!(
            message.json::<Value>().unwrap(),
            json!({"id": 7, "currency": "USD"})
        );
    }
}

#[tokio::test]
async fn latest_mapping_resolves_registered_external_references() {
    let mock = MockServer::start().await;
    let item = r#"{"type":"record","name":"Product","namespace":"shop","fields":[{"name":"sku","type":"string"}]}"#;
    let value = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"item","type":"shop.Product"}]}"#;
    Mock::given(method("GET"))
        .and(path("/subjects/orders-value/versions/latest"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": 15, "schema": value,
            "references": [{"name": "shop.Product", "subject": "product", "version": 1}],
        })))
        .expect(1)
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/subjects/product/versions/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": 14, "schema": item})))
        .expect(1)
        .mount(&mock)
        .await;
    let registry = Arc::new(ConfluentSchemaRegistry::new(mock.uri()).unwrap());
    registry.add_body_schema_for_topic("orders", KafkaAvroSchema::latest("orders-value"));
    assert_eq!(
        registry.body_schema("orders").await.unwrap().unwrap().id(),
        15
    );
    let frame = Bytes::from_static(b"\x00\x00\x00\x00\x0f\x02A");
    let received = ConsumedMessage::new("orders", 0, 0, None, Headers::new(), Some(frame), None);
    let decoded = AvroDeserializer::new(registry)
        .deserialize(received)
        .await
        .unwrap();
    assert_eq!(
        decoded.json::<Value>().unwrap(),
        json!({"item": {"sku": "A"}})
    );
}
