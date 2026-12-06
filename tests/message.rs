use bytes::Bytes;
use laravel_rust_kafka::{
    KafkaError,
    message::{ConsumedMessage, Headers, KafkaMessage, Message, Payload},
};
use serde_json::{Value, json};

#[test]
fn php_message_parts_include_body_key_and_headers() {
    let message = Message::new("orders")
        .with_body_key("foo", "bar")
        .unwrap()
        .with_body_key("other", 42)
        .unwrap()
        .forget_body_key("foo")
        .unwrap()
        .with_key("order-key")
        .with_headers([("foo", "bar")]);
    let (body, key, headers) = message.parts();
    assert_eq!(body.json::<Value>().unwrap(), json!({"other": 42}));
    assert_eq!(key.wire_bytes().unwrap().unwrap().as_ref(), b"order-key");
    assert_eq!(headers.get("foo"), Some(Some(b"bar".as_slice())));
    assert!(matches!(
        message.get_message_identifier(),
        Err(KafkaError::MessageIdNotSet)
    ));
}

#[test]
fn message_id_is_stable_across_access_and_serialization_clones() {
    let original = Message::new("orders").with_header("id", "old");
    let message = original.clone().for_publish("id");
    let id = message.get_message_identifier().unwrap();
    assert_ne!(id, "old");
    assert_eq!(message.get_message_identifier().unwrap(), id);
    assert_eq!(
        message
            .clone()
            .with_body(Payload::Tombstone)
            .get_message_identifier()
            .unwrap(),
        id
    );
    assert_ne!(
        original.for_publish("id").get_message_identifier().unwrap(),
        id
    );
}

#[test]
fn headers_roundtrip_duplicates_binary_null_and_empty() {
    let mut headers = Headers::new();
    headers.append("duplicate", Some(Bytes::from_static(b"\xff")));
    headers.append("duplicate", None);
    headers.append("empty", Some(Bytes::new()));
    let wire = headers.to_kafka().unwrap();
    assert_eq!(Headers::from_kafka(&wire), headers);
    assert_eq!(headers.get("duplicate"), Some(None));
    headers.set("duplicate", "updated");
    assert_eq!(headers.iter().len(), 2);
    assert_eq!(headers.get("duplicate"), Some(Some(b"updated".as_slice())));
}

#[test]
fn rejects_header_values_over_package_limit() {
    let mut headers = Headers::new();
    headers.append("large", Some(Bytes::from(vec![0; 65537])));
    assert!(matches!(headers.to_kafka(), Err(KafkaError::Header { .. })));
}

#[test]
fn consumed_message_retains_raw_values_and_broker_coordinates() {
    let message = ConsumedMessage::new(
        "orders",
        1,
        42,
        Some(99),
        Headers::new(),
        None,
        Some(Bytes::from_static(b"\xff")),
    )
    .ensure_message_id("id")
    .with_body(json!({"new": true}));
    assert_eq!(message.topic(), "orders");
    assert_eq!(message.partition(), Some(1));
    assert_eq!(message.offset(), 42);
    assert_eq!(message.timestamp(), Some(99));
    assert_eq!(message.raw_payload(), None);
    assert_eq!(message.raw_key().unwrap().as_ref(), b"\xff");
    assert!(message.get_message_identifier().is_ok());
}

#[test]
fn body_fields_handle_php_style_mixed_arrays() {
    let message = Message::new("orders")
        .with_body(json!([1, 2]))
        .with_body_key("name", "order")
        .unwrap();
    assert_eq!(
        message.body().json::<Value>().unwrap(),
        json!({"0": 1, "1": 2, "name": "order"})
    );
    let message = message.forget_body_key("name").unwrap();
    assert_eq!(message.body().json::<Value>().unwrap(), json!([1, 2]));
}

#[test]
fn body_field_requires_an_object() {
    assert!(matches!(
        Message::new("orders")
            .with_body(json!(42))
            .with_body_key("key", "value"),
        Err(KafkaError::BodyNotObject)
    ));
}
