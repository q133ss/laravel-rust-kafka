use bytes::Bytes;
use laravel::{Application, config::Env};
use laravel_rust_kafka::{
    KafkaError, KafkaServiceProvider,
    config::KafkaConfig,
    handler::handler_fn,
    message::{ConsumedMessage, Headers, KafkaMessage, Message, raw::RawSerializer},
    testing::KafkaFake,
};
use serde_json::json;

#[tokio::test]
async fn producer_fake_compares_pre_serialization_parts() {
    let fake = KafkaFake::new(KafkaConfig::default());
    fake.assert_nothing_published();
    fake.manager()
        .publish("actual")
        .using_serializer(RawSerializer)
        .with_body(json!({"before": true}))
        .with_header("origin", "test")
        .send()
        .await
        .unwrap();
    let expected = Message::new("other")
        .with_body(json!({"before": true}))
        .with_header("origin", "test");
    fake.assert_published_message(&expected);
    fake.assert_published_on_times("actual", 1, |_| true);
    fake.assert_published_times(1, |message| {
        matches!(
            message.get_message_identifier(),
            Err(KafkaError::MessageIdNotSet)
        )
    });
}

#[tokio::test]
async fn consumer_fake_takes_decoded_records_and_obeys_stop_and_manual_commit() {
    let fake = KafkaFake::new(KafkaConfig::default());
    let messages = (0..3).map(|offset| {
        ConsumedMessage::new(
            "topics",
            0,
            offset,
            None,
            Headers::new(),
            Some(Bytes::from_static(b"bad json")),
            None,
        )
        .with_body(json!({"offset": offset}))
    });
    fake.should_receive_messages(messages).unwrap();
    let consumer = fake
        .manager()
        .consumer(["topics"])
        .with_manual_commit()
        .with_handler(handler_fn(|message, handle| async move {
            assert_eq!(message.json::<serde_json::Value>()?, json!({"offset": 0}));
            handle.commit(&message).await?;
            handle.stop_consuming();
            Ok(())
        }))
        .build()
        .unwrap();
    consumer.consume().await.unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 1);
    assert_eq!(
        fake.committed_offsets()[0].offset,
        laravel_rust_kafka::consumer::Offset::Offset(1)
    );
}

#[tokio::test]
async fn application_swap_replaces_manager_resolved_by_convenience_api() {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider);
        })
        .create();
    let fake = KafkaFake::install(&app).await;
    app.scope(async || {
        let publisher = laravel_rust_kafka::kafka::async_publish("fake")
            .await
            .unwrap();
        publisher
            .send(Message::new("").with_body(json!({"ok": true})))
            .await
            .unwrap();
        publisher.flush().await.unwrap();
    })
    .await;
    fake.assert_published_on("fake", |_| true);
}
