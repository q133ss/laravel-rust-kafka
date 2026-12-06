# PHP compatibility

The source baseline is [mateusjunges/laravel-kafka v2.13.1](https://github.com/mateusjunges/laravel-kafka/tree/7e05df68b4848007048dd6acd2b4798e5f1beb55). The framework baseline is [Laravel Rust 0.2.0](https://docs.rs/crate/laravel-rust/0.2.0).

| PHP components | Rust status | Verification |
| --- | --- | --- |
| `Config`, `Sasl`, `RebalanceStrategy`, `config/kafka.php` | `KafkaConfig`, `ProducerConfig`, `ConsumerConfig`, `Sasl`, `SecurityProtocol`, `RebalanceStrategy` | `tests/config.rs` |
| `AbstractMessage`, `Message`, `ConsumedMessage`, message contracts | `MessageMeta`, `Message`, `ConsumedMessage`, `KafkaMessage`, `Payload`, `Headers` | `tests/message.rs` |
| `Timer`, `InfiniteTimer`, `MessageCounter`, `Retryable`, `NativeSleeper` | `support::Timer`, `MessageCounter`, `retry`, `NativeSleeper` | `tests/support.rs` |
| JSON serializer/deserializer and documented null codecs | Async traits and feature-gated JSON codecs, with always-available raw codecs | tests/json.rs, tests/raw.rs |
| Producer builder, producer, client callbacks, transaction concerns | ProducerBuilder, Producer, AsyncProducer, ConfigCallbacks, typed transaction errors | tests/producer.rs and real Kafka tests/producer_tx.rs. Laravel event dispatch compiles. Fake producer and framework event tests pending. |
| Consumer, handlers, middleware, DLQ, committers | Pending | Pending |
| Console, service provider, factory, facade | Pending | Pending |
| Testing fakes | Pending | Pending |
| Avro codecs and Schema Registry | Pending | Pending |

## Configuration and message differences

- A send generates one UUID shared by every representation for that send. See `message_id_is_stable_across_access_and_serialization_clones`.
- Subscriptions reject absent or blank group IDs. Manual assignment can omit the option. See `missing_group_is_rejected_only_for_subscription`.
- `KAFKA_DEBUG` activates librdkafka diagnostics. `KAFKA_ERROR_SLEEP` and `KAFKA_PARTITION` are legacy configuration keys. See `section_reads_supported_environment_keys`.
- Header values retain binary data, nulls and repeated names. The crate caps outgoing header values at 64 KiB. See `headers_roundtrip_duplicates_binary_null_and_empty` and `rejects_header_values_over_package_limit`.
- Named body field updates report an explicit error on scalars. See `body_field_requires_an_object`.
