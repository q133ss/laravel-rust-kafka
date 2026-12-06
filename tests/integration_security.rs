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
        .with_raw_body("verified");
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

#[tokio::test]
#[ignore = "requires docker/security-compose.yml and KAFKA_TEST_TLS_CA"]
async fn real_broker_commit_authorization_failure_preserves_offset() {
    use laravel_rust_kafka::KafkaError;
    use rdkafka::{
        ClientConfig, TopicPartitionList,
        consumer::{Consumer, StreamConsumer},
        types::RDKafkaErrorCode,
    };

    let group = format!("denied-{}", uuid::Uuid::new_v4());
    let topic = format!("commit-fault-{}", uuid::Uuid::new_v4());
    let brokers = "localhost:19193";
    let kafka = KafkaManager::new(KafkaConfig {
        brokers: brokers.into(),
        ..Default::default()
    });
    let sasl = Sasl::new(
        "fixture",
        "fixture-password",
        "PLAIN",
        SecurityProtocol::SaslPlaintext,
    );
    kafka
        .publish(&*topic)
        .with_sasl(sasl.clone())
        .using_serializer(RawSerializer)
        .with_raw_body("processed")
        .send()
        .await
        .unwrap();
    let consumer = kafka
        .consumer([topic.clone()])
        .with_group_id(group.clone())
        .with_sasl(sasl)
        .assign_partitions(vec![TopicPartition::new(&topic, 0, Offset::Beginning)])
        .with_max_messages(1)
        .with_max_commit_retries(0)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn({
            let group = group.clone();
            move |msg, _| {
                let group = group.clone();
                async move {
                    assert_eq!(msg.raw_payload().unwrap().as_ref(), b"processed");
                    tokio::task::spawn_blocking(move || deny_group_commits(&group))
                        .await
                        .map_err(KafkaError::from)?;
                    Ok(())
                }
            }
        }))
        .build()
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(15), consumer.consume())
        .await
        .unwrap();
    assert_eq!(consumer.handle().consumed_messages_count(), 1);
    assert_eq!(
        result.as_ref().err().and_then(KafkaError::client_code),
        Some(RDKafkaErrorCode::GroupAuthorizationFailed)
    );

    let allowed: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:19192")
        .set("security.protocol", "SSL")
        .set(
            "ssl.ca.location",
            std::env::var("KAFKA_TEST_TLS_CA").unwrap(),
        )
        .set("group.id", group)
        .create()
        .unwrap();
    let mut list = TopicPartitionList::new();
    list.add_partition(&topic, 0);
    let offset = tokio::task::spawn_blocking(move || {
        allowed
            .committed_offsets(list, Duration::from_secs(8))
            .unwrap()
            .elements()[0]
            .offset()
    })
    .await
    .unwrap();
    assert_eq!(offset, Offset::Invalid);
}

fn deny_group_commits(group: &str) {
    let docker = std::env::var_os("KAFKA_TEST_DOCKER").unwrap_or_else(|| "docker".into());
    let acl = std::process::Command::new(docker)
        .args([
            "compose",
            "-f",
            "docker/security-compose.yml",
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-acls.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--add",
            "--deny-principal",
            "User:fixture",
            "--operation",
            "Read",
            "--group",
            group,
        ])
        .output()
        .unwrap();
    assert!(
        acl.status.success(),
        "ACL fixture failed: {}",
        String::from_utf8_lossy(&acl.stderr)
    );
}
