use laravel::config::Env;
use laravel_rust_kafka::{
    KafkaError,
    config::{
        ConsumerConfig, KafkaConfig, ProducerConfig, RebalanceStrategy, Sasl, SecurityProtocol,
        client_config,
    },
};

#[test]
fn defaults_match_expected_option_maps() {
    let global = KafkaConfig {
        brokers: "broker".into(),
        consumer_group_id: Some("group".into()),
        ..KafkaConfig::default()
    };
    let consumer = ConsumerConfig::default()
        .client_options(&global, true)
        .unwrap();
    assert_eq!(consumer.len(), 5);
    assert_eq!(consumer["metadata.broker.list"], "broker");
    assert_eq!(consumer["bootstrap.servers"], "broker");
    assert_eq!(consumer["auto.offset.reset"], "latest");
    assert_eq!(consumer["group.id"], "group");
    assert_eq!(consumer["enable.auto.commit"], "true");

    let producer = ProducerConfig::default().client_options(&global).unwrap();
    assert_eq!(producer.len(), 3);
    assert_eq!(producer["bootstrap.servers"], "broker");
    assert_eq!(producer["metadata.broker.list"], "broker");
    assert_eq!(producer["compression.codec"], "none");
}

#[test]
fn custom_options_filter_client_only_keys_and_align_broker_aliases() {
    let global = KafkaConfig::default();
    let mut consumer = ConsumerConfig::default();
    consumer.connection.options.extend([
        ("auto.offset.reset".into(), "smallest".into()),
        ("compression.codec".into(), "gzip".into()),
        ("metadata.broker.list".into(), "test-broker:9092".into()),
        ("fetch.min.bytes".into(), "512".into()),
    ]);
    let producer = ProducerConfig {
        connection: consumer.connection.clone(),
    };
    let consumer = consumer.client_options(&global, true).unwrap();
    assert!(!consumer.contains_key("compression.codec"));
    assert_eq!(consumer["auto.offset.reset"], "smallest");
    assert_eq!(consumer["bootstrap.servers"], "test-broker:9092");

    let producer = producer.client_options(&global).unwrap();
    assert_eq!(producer["compression.codec"], "gzip");
    assert!(!producer.contains_key("auto.offset.reset"));
    assert!(!producer.contains_key("fetch.min.bytes"));
}

#[test]
fn processing_policy_overrides_offset_store_and_manual_commit_overrides_native_autocommit() {
    let global = KafkaConfig::default();
    let mut config = ConsumerConfig {
        store_after_processing: true,
        auto_commit: Some(false),
        ..Default::default()
    };
    config.connection.options.extend([
        ("enable.auto.offset.store".into(), "true".into()),
        ("enable.auto.commit".into(), "true".into()),
    ]);
    let opts = config.client_options(&global, true).unwrap();
    assert_eq!(opts["enable.auto.offset.store"], "false");
    assert_eq!(opts["enable.auto.commit"], "false");
}

#[test]
fn explicit_sasl_takes_precedence_and_redacts_credentials() {
    let proto: SecurityProtocol = "sAsL_pLaInTeXt".parse().unwrap();
    let sasl = Sasl::new("example-user", "secret-password", "SCRAM-SHA-512", proto);
    assert_eq!(sasl.username(), "example-user");
    assert_eq!(sasl.password(), "secret-password");
    assert_eq!(sasl.mechanisms(), "SCRAM-SHA-512");
    assert_eq!(sasl.security_protocol(), proto);
    let rendered = format!("{sasl:?}");
    assert!(!rendered.contains("secret-password"));
    let mut config = ProducerConfig::default();
    config.connection.security_protocol = Some(SecurityProtocol::Ssl);
    config.connection.sasl = Some(sasl);
    let options = config.client_options(&KafkaConfig::default()).unwrap();
    assert_eq!(options["security.protocol"], "SASL_PLAINTEXT");
    assert_eq!(options["sasl.mechanisms"], "SCRAM-SHA-512");
}

#[test]
fn missing_group_is_rejected_only_for_subscription() {
    let global = KafkaConfig {
        consumer_group_id: None,
        ..Default::default()
    };
    let config = ConsumerConfig::default();
    assert!(matches!(
        config.client_options(&global, true),
        Err(KafkaError::MissingGroupId)
    ));
    assert!(
        !config
            .client_options(&global, false)
            .unwrap()
            .contains_key("group.id")
    );
}

#[test]
fn section_reads_supported_environment_keys() {
    let env = Env::from_iter([
        ("KAFKA_BROKERS", "broker:9093"),
        ("KAFKA_CONSUMER_GROUP_ID", "orders"),
        ("KAFKA_DEBUG", "true"),
        ("KAFKA_CACHE_DRIVER", "old"),
        ("KAFKA_CACHE_STORE", "mem"),
        ("KAFKA_FLUSH_TIMEOUT_MS", "500"),
        ("MESSAGE_ID_KEY", "req-id"),
    ]);
    let config = KafkaConfig::from_env(&env);
    assert_eq!(config.brokers, "broker:9093");
    assert_eq!(config.consumer_group_id.as_deref(), Some("orders"));
    assert_eq!(config.cache_store, "mem");
    assert_eq!(config.flush_timeout_ms, 500);
    assert_eq!(config.message_id_key, "req-id");
    let opts = ProducerConfig::default().client_options(&config).unwrap();
    assert_eq!(opts["debug"], "all");
    assert_eq!(opts["log_level"], "7");
    client_config(opts).unwrap().create_native_config().unwrap();
}

#[test]
fn rebalance_strategy_lists_supported_names() {
    for name in RebalanceStrategy::VALUES {
        assert_eq!(name.parse::<RebalanceStrategy>().unwrap().as_str(), name);
    }
    let error = "invalid".parse::<RebalanceStrategy>().unwrap_err();
    for name in RebalanceStrategy::VALUES {
        assert!(error.to_string().contains(name));
    }
}
