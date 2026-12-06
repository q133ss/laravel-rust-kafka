#![cfg(all(feature = "integration", feature = "ssl"))]

use std::{
    io,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use laravel_rust_kafka::{
    ConfigCallbacks, KafkaManager,
    config::{KafkaConfig, Sasl, SecurityProtocol},
    consumer::{Offset, TopicPartition},
    handler::handler_fn,
    message::raw::{RawDeserializer, RawSerializer},
};
use rdkafka::client::OAuthToken;

enum Authentication {
    Tls(String),
    Plain,
    OAuth,
}

fn jwt() -> Result<OAuthToken, Box<dyn std::error::Error>> {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let exp = now + 300;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
    let claims = URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"fixture","iat":{now},"exp":{exp}}}"#));
    Ok(OAuthToken {
        token: format!("{header}.{claims}."),
        principal_name: "fixture".into(),
        lifetime_ms: (exp * 1000).try_into()?,
    })
}

async fn roundtrip(brokers: &str, authentication: Authentication) {
    let name = format!("secure-{}", uuid::Uuid::new_v4());
    let kafka = KafkaManager::new(KafkaConfig {
        brokers: brokers.into(),
        ..Default::default()
    });
    let publisher = kafka
        .publish(name.clone())
        .using_serializer(RawSerializer)
        .with_option("message.timeout.ms", 10000)
        .with_body("verified");
    let consumer = kafka
        .consumer([name.clone()])
        .assign_partitions(vec![TopicPartition::new(&name, 0, Offset::Beginning)])
        .with_manual_commit()
        .with_max_messages(1)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn(|msg, _| async move {
            if msg
                .raw_payload()
                .is_none_or(|payload| payload.as_ref() != b"verified")
            {
                return Err(laravel_rust_kafka::error::HandlerError::new(
                    io::Error::other("payload changed"),
                ));
            }
            Ok(())
        }))
        .stop_on_failure(true);
    let (publisher, consumer) = match authentication {
        Authentication::Tls(ca) => (
            publisher
                .with_security_protocol(SecurityProtocol::Ssl)
                .with_option("ssl.ca.location", &ca),
            consumer
                .with_security_protocol(SecurityProtocol::Ssl)
                .with_option("ssl.ca.location", &ca),
        ),
        Authentication::Plain => {
            let sasl = Sasl::new(
                "fixture",
                "fixture-password",
                "PLAIN",
                SecurityProtocol::SaslPlaintext,
            );
            (publisher.with_sasl(sasl.clone()), consumer.with_sasl(sasl))
        }
        Authentication::OAuth => {
            let callbacks = ConfigCallbacks {
                oauth: Some(Arc::new(|_| jwt())),
                ..Default::default()
            };
            (
                publisher
                    .with_option("security.protocol", "SASL_PLAINTEXT")
                    .with_option("sasl.mechanisms", "OAUTHBEARER")
                    .with_callbacks(callbacks.clone()),
                consumer
                    .with_option("security.protocol", "SASL_PLAINTEXT")
                    .with_option("sasl.mechanisms", "OAUTHBEARER")
                    .with_callbacks(callbacks),
            )
        }
    };
    publisher.send().await.unwrap();
    let consumer = consumer.build().unwrap();
    tokio::time::timeout(Duration::from_secs(15), consumer.consume())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 1);
}

#[tokio::test]
#[ignore = "requires docker/security-compose.yml and KAFKA_TEST_TLS_CA"]
async fn verifies_tls_peer_and_hostname() {
    roundtrip(
        "localhost:19192",
        Authentication::Tls(std::env::var("KAFKA_TEST_TLS_CA").unwrap()),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires docker/security-compose.yml"]
async fn authenticates_with_sasl_plain() {
    roundtrip("localhost:19193", Authentication::Plain).await;
}

#[tokio::test]
#[ignore = "requires docker/security-compose.yml"]
async fn authenticates_using_an_oauth_refresh_callback() {
    roundtrip("localhost:19194", Authentication::OAuth).await;
}
