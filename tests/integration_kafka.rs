#![cfg(feature = "integration")]

use std::{
    collections::BTreeSet,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use laravel_rust_kafka::{
    KafkaError, KafkaManager,
    config::{KafkaConfig, RebalanceStrategy},
    consumer::{Offset, TopicPartition},
    error::HandlerError,
    handler::handler_fn,
    message::raw::{RawDeserializer, RawSerializer},
};
use rdkafka::{
    ClientConfig, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{Consumer, StreamConsumer},
    types::RDKafkaErrorCode,
};
use tokio::sync::Notify;

const TIMEOUT: Duration = Duration::from_secs(30);

fn config() -> KafkaConfig {
    KafkaConfig {
        brokers: std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".into()),
        consumer_timeout_ms: 100,
        offset_reset: "earliest".into(),
        ..Default::default()
    }
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4())
}

async fn topic(config: &KafkaConfig, name: &str, partitions: i32, max_bytes: Option<&str>) {
    let mut last_error = None;
    for attempt in 0..6 {
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .create()
            .unwrap();
        let mut definition = NewTopic::new(name, partitions, TopicReplication::Fixed(1));
        if let Some(max_bytes) = max_bytes {
            definition = definition.set("max.message.bytes", max_bytes);
        }
        match admin
            .create_topics(
                &[definition],
                &AdminOptions::new().operation_timeout(Some(TIMEOUT)),
            )
            .await
        {
            Ok(mut results) => match results.pop().expect("one create result") {
                Ok(_) => return,
                Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => return,
                Err((_, code)) => last_error = Some(code.to_string()),
            },
            Err(error) => last_error = Some(error.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))).await;
    }
    panic!(
        "could not create topic {name}: {}",
        last_error.expect("at least one error")
    );
}

async fn committed(config: &KafkaConfig, topic: &str, group: &str) -> Offset {
    let client: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, 0);
    tokio::task::spawn_blocking(move || {
        client.committed_offsets(list, TIMEOUT).unwrap().elements()[0].offset()
    })
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires Apache Kafka in Docker"]
async fn cooperative_group_assigns_each_partition_once_to_two_consumers() {
    let config = config();
    let name = unique("cooperative");
    let group = unique("shared");
    topic(&config, &name, 4, None).await;
    let kafka = KafkaManager::new(config);
    let first = Arc::new(Mutex::new(BTreeSet::new()));
    let second = Arc::new(Mutex::new(BTreeSet::new()));
    let changed = Arc::new(Notify::new());
    let make = |owned: Arc<Mutex<BTreeSet<i32>>>| {
        let changed = changed.clone();
        kafka
            .consumer([name.clone()])
            .with_group_id(group.clone())
            .with_option("session.timeout.ms", 6000)
            .with_rebalance_strategy(RebalanceStrategy::CooperativeSticky)
            .with_manual_commit()
            .with_handler(handler_fn(|_, _| async { Ok(()) }))
            .with_rebalance_callback(Arc::new(move |event| {
                use rdkafka::consumer::Rebalance;
                let mut owned = owned.lock().unwrap();
                match event {
                    Rebalance::Assign(list) => {
                        owned.extend(list.elements().into_iter().map(|p| p.partition()))
                    }
                    Rebalance::Revoke(list) => {
                        for partition in list.elements() {
                            owned.remove(&partition.partition());
                        }
                    }
                    Rebalance::Error(error) => panic!("rebalance failed: {error}"),
                }
                changed.notify_one();
            }))
            .build()
            .unwrap()
    };
    let a = make(first.clone());
    let b = make(second.clone());
    let ahandle = a.handle();
    let bhandle = b.handle();
    let arun = tokio::spawn(async move { a.consume().await });
    let brun = tokio::spawn(async move { b.consume().await });
    let valid = tokio::time::timeout(TIMEOUT, async {
        loop {
            let ready = {
                let left = first.lock().unwrap();
                let right = second.lock().unwrap();
                !left.is_empty()
                    && !right.is_empty()
                    && left.is_disjoint(&right)
                    && left.union(&right).copied().collect::<Vec<_>>() == [0, 1, 2, 3]
            };
            if ready {
                return;
            }
            changed.notified().await;
        }
    })
    .await;
    ahandle.stop_consuming();
    bhandle.stop_consuming();
    arun.await.unwrap().unwrap();
    brun.await.unwrap().unwrap();
    valid.expect("expected a balanced cooperative assignment");
}

#[tokio::test]
#[ignore = "requires Apache Kafka in Docker with max.poll group expiration"]
async fn expired_assignment_cannot_commit_an_in_flight_record() {
    let config = config();
    let name = unique("lease");
    let group = unique("stale");
    topic(&config, &name, 1, None).await;
    let kafka = KafkaManager::new(config.clone());
    kafka
        .publish(name.clone())
        .using_serializer(RawSerializer)
        .with_raw_body("record")
        .send()
        .await
        .unwrap();

    let first_received = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let first = kafka
        .consumer([name.clone()])
        .with_group_id(group.clone())
        .with_option("max.poll.interval.ms", 6000)
        .with_option("session.timeout.ms", 6000)
        .with_manual_commit()
        .using_deserializer(RawDeserializer)
        .with_max_messages(1)
        .with_handler(handler_fn({
            let received = first_received.clone();
            let release = release_first.clone();
            move |msg, handle| {
                let received = received.clone();
                let release = release.clone();
                async move {
                    received.notify_one();
                    release.notified().await;
                    handle.commit(&msg).await?;
                    Ok(())
                }
            }
        }))
        .build()
        .unwrap();
    let first = tokio::spawn(async move { first.consume().await });
    tokio::time::timeout(TIMEOUT, first_received.notified())
        .await
        .unwrap();
    let second = kafka
        .consumer([name.clone()])
        .with_group_id(group.clone())
        .with_manual_commit()
        .using_deserializer(RawDeserializer)
        .with_max_messages(1)
        .with_option("session.timeout.ms", 6000)
        .with_handler(handler_fn({
            let release = release_first.clone();
            move |msg, _| {
                let release = release.clone();
                async move {
                    assert_eq!(msg.offset(), 0);
                    release.notify_one();
                    Ok(())
                }
            }
        }))
        .build()
        .unwrap();
    tokio::time::timeout(TIMEOUT, second.consume())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(TIMEOUT, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(committed(&config, &name, &group).await, Offset::Invalid);
}

#[tokio::test]
#[ignore = "requires Apache Kafka in Docker"]
async fn dlq_broker_rejection_leaves_group_offset_uncommitted() {
    let config = config();
    let name = unique("source");
    let dead = unique("small-dlq");
    let group = unique("dlq-reject");
    topic(&config, &name, 1, None).await;
    topic(&config, &dead, 1, Some("1024")).await;
    let kafka = KafkaManager::new(config.clone());
    kafka
        .publish(name.clone())
        .using_serializer(RawSerializer)
        .with_option("compression.type", "none")
        .with_body(vec![3; 4096])
        .send()
        .await
        .unwrap();
    let consumer = kafka
        .consumer([name.clone()])
        .with_group_id(group.clone())
        .assign_partitions(vec![TopicPartition::new(&name, 0, Offset::Beginning)])
        .using_deserializer(RawDeserializer)
        .with_max_messages(1)
        .with_option("compression.type", "none")
        .with_dlq(Some(&dead))
        .with_handler(handler_fn(|msg, _| async move {
            assert_eq!(msg.raw_payload().unwrap().len(), 4096);
            Err(HandlerError::new(io::Error::other("handler error")))
        }))
        .build()
        .unwrap();
    let result = tokio::time::timeout(TIMEOUT, consumer.consume())
        .await
        .unwrap();
    assert!(matches!(result, Err(KafkaError::DlqDelivery(_))));
    assert_eq!(committed(&config, &name, &group).await, Offset::Invalid);
}
