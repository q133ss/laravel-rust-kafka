#![cfg(feature = "json")]

use bytes::Bytes;
use laravel_rust_kafka::{
    KafkaError,
    message::{
        ConsumedMessage, Headers, KafkaMessage, Message, MessageDeserializer, MessageSerializer,
        Payload,
        json::{JsonDeserializer, JsonSerializer},
    },
};
use serde_json::{Value, json};

fn received(body: Option<Bytes>) -> ConsumedMessage {
    ConsumedMessage::new(
        "topic",
        0,
        7,
        Some(99),
        Headers::new(),
        body,
        Some(Bytes::from_static(b"\xff")),
    )
}

#[tokio::test]
async fn php_json_fixture_decodes_and_roundtrips_semantically() {
    let php = Bytes::from_static(include_bytes!("fixtures/php_json.json"));
    let expected = json!({"title": "Событие/注文", "items": [8, true, null], "count": 42});
    let received = JsonDeserializer
        .deserialize(received(Some(php.clone())))
        .await
        .unwrap();
    assert_eq!(received.json::<Value>().unwrap(), expected);
    assert_eq!(received.raw_payload(), Some(&php));
    assert_eq!(received.raw_key().unwrap().as_ref(), b"\xff");
    assert_eq!(received.offset(), 7);

    let published = JsonSerializer
        .serialize(Message::new("topic").with_body(expected.clone()))
        .await
        .unwrap();
    let wire = published.body().wire_bytes().unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<Value>(wire).unwrap(), expected);
}

#[tokio::test]
async fn string_bodies_are_json_strings_while_raw_bytes_are_explicit() {
    let encoded = JsonSerializer
        .serialize(Message::new("topic").with_body("hello"))
        .await
        .unwrap();
    assert_eq!(
        encoded.body().wire_bytes().unwrap().unwrap().as_ref(),
        b"\"hello\""
    );

    let raw = JsonSerializer
        .serialize(Message::new("topic").with_raw_body("hello"))
        .await
        .unwrap();
    assert_eq!(raw.body().wire_bytes().unwrap().unwrap().as_ref(), b"hello");
}

#[tokio::test]
async fn preserves_tombstone_and_json_null_distinction() {
    let tombstone = JsonSerializer
        .serialize(Message::new("topic").with_body(Payload::Tombstone))
        .await
        .unwrap();
    assert_eq!(tombstone.body().wire_bytes().unwrap(), None);
    assert_eq!(
        JsonDeserializer
            .deserialize(received(None))
            .await
            .unwrap()
            .body(),
        &Payload::Tombstone
    );
    let json_null = JsonSerializer
        .serialize(Message::new("topic").with_body(Value::Null))
        .await
        .unwrap();
    let wire = json_null.body().wire_bytes().unwrap().unwrap();
    assert_eq!(&wire[..], b"null");
    let inbound = JsonDeserializer
        .deserialize(received(Some(wire.clone())))
        .await
        .unwrap();
    assert_eq!(inbound.body(), &Payload::from(Value::Null));
}

#[tokio::test]
async fn supports_scalar_and_arrays_and_reports_malformed_bytes() {
    for value in [json!("string"), json!(42), json!([]), json!([true, null])] {
        let encoded = JsonSerializer
            .serialize(Message::new("topic").with_body(value.clone()))
            .await
            .unwrap();
        let wire = encoded.body().wire_bytes().unwrap().cloned();
        let actual = JsonDeserializer.deserialize(received(wire)).await.unwrap();
        assert_eq!(actual.body(), &Payload::from(value));
    }
    for bytes in [b"".as_slice(), b"{", b"\xff"] {
        assert!(matches!(
            JsonDeserializer
                .deserialize(received(Some(Bytes::from_static(bytes))))
                .await,
            Err(KafkaError::Deserialization(_))
        ));
    }
}
