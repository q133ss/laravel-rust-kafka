use bytes::Bytes;
use laravel_rust_kafka::message::{
    ConsumedMessage, Headers, KafkaMessage, Message, MessageDeserializer, MessageSerializer,
    raw::{RawDeserializer, RawSerializer},
};

#[tokio::test]
async fn distinguishes_empty_binary_key_from_null_payload() {
    let sent = RawSerializer
        .serialize(
            Message::new("topic")
                .with_key(Bytes::new())
                .with_body(None::<Bytes>),
        )
        .await
        .unwrap();
    assert_eq!(sent.key().wire_bytes().unwrap(), Some(&Bytes::new()));
    assert_eq!(sent.body().wire_bytes().unwrap(), None);
    let message = ConsumedMessage::new(
        "topic",
        0,
        42,
        None,
        Headers::new(),
        Some(Bytes::from_static(b"\x00\xff")),
        Some(Bytes::new()),
    );
    let received = RawDeserializer.deserialize(message).await.unwrap();
    assert_eq!(
        received.body().wire_bytes().unwrap().unwrap().as_ref(),
        b"\x00\xff"
    );
    assert_eq!(received.key().wire_bytes().unwrap(), Some(&Bytes::new()));
}

#[tokio::test]
async fn raw_codec_rejects_structured_payload() {
    assert!(
        RawSerializer
            .serialize(Message::new("topic"))
            .await
            .is_err()
    );
}
