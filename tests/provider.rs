use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use laravel::{Application, config::Env, console::Signal, testing::MakesConsoleRequests};
use laravel_rust_kafka::{
    KafkaManager, KafkaServiceProvider,
    config::KafkaConfig,
    console::{ConsumerRegistry, RESTART_KEY},
    events::{MessagePublished, PublishingMessage},
    handler::handler_fn,
    message::{KafkaMessage, raw::RawSerializer},
};
use rdkafka::mocking::MockCluster;

fn application(brokers: &str, observed: Arc<Mutex<Vec<String>>>) -> Application {
    let handlers = move |registrar: &mut laravel::container::Registrar| {
        let mut registry = ConsumerRegistry::default();
        registry.register(
            "test",
            handler_fn(move |msg, _| {
                let observed = observed.clone();
                async move {
                    observed.lock().unwrap().push(msg.topic().into());
                    Ok(())
                }
            }),
        );
        registrar.instance(registry);
    };
    Application::configure()
        .replace_env(Env::from_iter([
            ("KAFKA_BROKERS", brokers),
            ("KAFKA_CACHE_STORE", "memory"),
            ("KAFKA_CONSUMER_GROUP_ID", "configured-test-group"),
            ("KAFKA_OFFSET_RESET", "earliest"),
            ("KAFKA_CONSUMER_DEFAULT_TIMEOUT", "100"),
            ("KAFKA_RESTART_INTERVAL_MS", "50"),
        ]))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider);
        })
        .with_services(handlers)
        .create()
}

#[tokio::test]
async fn provider_merges_section_and_boots_without_kafka_connectivity() {
    let app = application("127.0.0.1:1", Arc::default());
    app.boot().await.unwrap();
    let config = app.config().section::<KafkaConfig>();
    assert_eq!(
        config.consumer_group_id.as_deref(),
        Some("configured-test-group")
    );
    app.scope(async || {
        assert!(laravel_rust_kafka::kafka::manager().await.is_ok());
    })
    .await;
    assert!(laravel_rust_kafka::kafka::manager().await.is_err());
}

#[tokio::test]
async fn command_requires_topics_and_known_handler_and_accepts_php_aliases() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("cli", 1, 1).unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let app = application(&cluster.bootstrap_servers(), observed.clone());
    app.command("kafka:consume --consumer test")
        .await
        .assert_exit_code(2);
    app.command("kafka:consume --topics cli")
        .await
        .assert_exit_code(2);
    app.command("kafka:consume --topics cli --consumer missing")
        .await
        .assert_exit_code(2);

    app.resolve::<KafkaManager>()
        .await
        .publish("cli")
        .using_serializer(RawSerializer)
        .with_raw_body("data")
        .send()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), app.command(
        "kafka:consume --topics cli --consumer test --deserializer raw --groupId '?' --maxMessage 1 --maxTime 8 --securityProtocol PLAINTEXT",
    )).await.unwrap().assert_successful();
    assert_eq!(observed.lock().unwrap().as_slice(), ["cli"]);

    use rdkafka::{
        ClientConfig, Offset, TopicPartitionList,
        consumer::{Consumer, StreamConsumer},
    };
    let inspector: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "configured-test-group")
        .create()
        .unwrap();
    let mut list = TopicPartitionList::new();
    list.add_partition("cli", 0);
    let offset = tokio::task::spawn_blocking(move || {
        inspector
            .committed_offsets(list, Duration::from_secs(8))
            .unwrap()
            .elements()[0]
            .offset()
    })
    .await
    .unwrap();
    assert_eq!(offset, Offset::Offset(1));
}

#[tokio::test]
async fn restart_command_writes_the_cache_token_and_signal_exits_130() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("signal", 1, 1).unwrap();
    let app = application(&cluster.bootstrap_servers(), Arc::default());
    app.command("kafka:restart-consumers")
        .await
        .assert_successful();
    let token = app
        .scope(async || {
            laravel::cache::store("memory")
                .unwrap()
                .get::<String>(RESTART_KEY)
                .await
                .unwrap()
        })
        .await;
    assert!(token.is_some());

    tokio::time::timeout(
        Duration::from_secs(10),
        app.command("kafka:consume --topics signal --consumer test --max-time 8")
            .sends_signal(Signal::Interrupt),
    )
    .await
    .unwrap()
    .assert_exit_code(130);
}

#[tokio::test]
async fn laravel_events_share_the_wire_message_identifier() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let app = application(&cluster.bootstrap_servers(), Arc::default());
    app.scope(async || {
        let events = laravel::event::fake();
        let kafka = laravel_rust_kafka::kafka::manager().await.unwrap();
        let published = Arc::new(Mutex::new(None));
        let copy = published.clone();
        kafka
            .publish("events")
            .using_serializer(RawSerializer)
            .with_raw_body("payload")
            .with_flush_callback(move |messages| {
                *copy.lock().unwrap() =
                    Some(messages[0].get_message_identifier().unwrap().to_string());
            })
            .send()
            .await
            .unwrap();
        let id = published.lock().unwrap().clone().unwrap();
        events.assert_dispatched_where::<PublishingMessage>(|event| {
            event.message.get_message_identifier().unwrap() == id
        });
        events.assert_dispatched_where::<MessagePublished>(|event| {
            event.message.get_message_identifier().unwrap() == id
        });
    })
    .await;
}
