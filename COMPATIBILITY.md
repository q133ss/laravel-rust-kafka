# PHP compatibility

PHP baseline: [mateusjunges/laravel-kafka v2.13.1](https://github.com/mateusjunges/laravel-kafka/tree/7e05df68b4848007048dd6acd2b4798e5f1beb55). Framework baseline: [Laravel Rust 0.2.0](https://docs.rs/crate/laravel-rust/0.2.0).

The test reference in each row names behavioral coverage for that component. Refer to [TEST_REPORT.md](TEST_REPORT.md) for completed runs and remaining verification.

| PHP component or contract | Rust equivalent | Behavioral coverage or migration |
| --- | --- | --- |
| `Factory`, `Manager`, `Facades\Kafka` | `KafkaManager`, `kafka`, `KafkaFake` | Provider, producer, and fake tests. Explicit injection and application functions replace facade and runtime macros. |
| `Providers\LaravelKafkaServiceProvider` | `KafkaServiceProvider` | Native provider tests. Environment sections replace PHP's tag-based config publishing. |
| `Config\Config`, `config/kafka.php` | `KafkaConfig`, `ConnectionConfig`, `ProducerConfig`, `ConsumerConfig` | Config tests for PHP defaults, aliases, raw options, and environment loading. |
| `Config\Sasl`, `Config\RebalanceStrategy` | `Sasl`, `SecurityProtocol`, `RebalanceStrategy` | Config, cooperative group, and broker authentication tests. |
| `AbstractMessage`, `Message`, `ConsumedMessage`, `KafkaMessage`, `ProducerMessage`, `ConsumerMessage` | `MessageMeta`, `Message`, `ConsumedMessage`, `KafkaMessage`, `Headers`, `Payload` | Message, producer, and interoperability tests. Optional binary fields and Kafka null are preserved. |
| `MessageSerializer`, `MessageDeserializer`, JSON codecs | Async traits and `JsonSerializer`, `JsonDeserializer` | JSON semantics, PHP generated fixture, JSON and tombstone round trips. |
| Documented null codecs | `RawSerializer`, `RawDeserializer` | Raw binary and tombstone tests. |
| `Producers\Builder`, `MessageProducer` | `ProducerBuilder` | Producer option, wire, and event tests. Flow control uses bounded delivery backlog. |
| `Producers\Producer`, `Producer` contract | `Producer`, `AsyncProducer` | Producer flush and delivery, real broker restart, transaction and interoperability tests. |
| `Concerns\ManagesTransactions` | `Producer::{begin_transaction,commit_transaction,abort_transaction}` | Broker transactions and PHP interoperability. Transaction retries explicitly belong to the caller. |
| `Consumers\Builder`, `ConsumerBuilder` contract | `ConsumerBuilder` | Consumer limits, validation, configuration and rebalance tests. |
| `Consumers\Consumer`, `MessageConsumer` contract | `Consumer`, `ConsumerHandle`, `CommitTarget` | Consumer, DLQ, manual commits, cooperative group and assignment expiry tests. |
| `Consumers\CallableConsumer`, `Handler`, `Consumer` contract | `Handler`, `CallableHandler`, `handler_fn` | Consumer failure, default commit and retry tests. |
| `Middleware`, `PrepareMiddlewares`, `HandleConsumedMessage` | `Middleware`, `Next` | Middleware-order and whole-pipeline retry test. |
| `DispatchQueuedHandler`, `ShouldQueue` | `QueuedHandler`, `QueueHandler`, Laravel `Job` | Native queue fake verifies job dispatch. Laravel job middleware runs on the worker. |
| `Handlers\RetryableHandler`, `RetryStrategy`, `DefaultRetryStrategy` | `RetryableHandler`, `RetryStrategy`, `DefaultRetryStrategy` | Generic retry tests exercise constant and exponential primitives. |
| `Contracts\Committer`, `Contracts\CommitterFactory`, `Commit\Committer` | `Committer`, `CommitterFactory`, `KafkaCommitter` | Manual and post-processing offsets exercise the broker path. |
| `DefaultCommitterFactory`, `BatchCommitter`, `RetryableCommitter` | Identically named Rust types | Batch across two partitions, threshold, graceful flush and retry tests. |
| `SeekToCurrentErrorCommitter`, `VoidCommitter` | Deprecated legacy wrapper and `VoidCommitter` | Legacy resubscription retained. Use explicit retry/stop policies for replay-critical flows. |
| `Retryable`, `NativeSleeper`, `Sleeper`, `Timer`, `InfiniteTimer`, `MessageCounter` | `support::retry`, `Sleeper`, `NativeSleeper`, `Timer`, `MessageCounter` | Tokio-clock tests, current counters and limits. |
| `ContextAware`, `ContextAwareException` | `ContextAware`, `HandlerError::with_context` | Real and mocked DLQ coverage, including name, code, error class, context, key and payload. |
| `Logger`, logger contract | `KafkaLogger`, `TracingLogger` | Provider installs an overridable binding. Default structured records omit payloads and keys. |
| Config callback trait and concern | `ConfigCallbacks` plus assignment, message, and offset commit callbacks | Native security, producer and rebalance fixtures. |
| `ConsumerCommand`, `KafkaConsumer\Options`, `RestartConsumersCommand` | `ConsumeCommand`, typed clap options, `ConsumerRegistry`, `DeserializerRegistry`, `RestartConsumersCommand` | Laravel command, signal and shared cache tests. |
| Six PHP events | Six types in `events` | Laravel producer events test. DLQ event represents confirmed Kafka delivery. Consuming events run before deserialization and after the pipeline. |
| `LaravelKafkaException`, `ConsumerException`, `CouldNotPublishMessage`, `MessageIdNotSet`, transaction exceptions | `KafkaError` variants and librdkafka errors | Config, producer, transaction, message and consumer tests. |
| `KafkaAvroSchema`, `KafkaAvroSchemaRegistry`, `AvroSchemaRegistry` contracts and implementation | `KafkaAvroSchema`, `ResolvedAvroSchema`, `AvroSchemaRegistry`, `ConfluentSchemaRegistry` | Real PHP exchanges, version mapping, wire ID lookup, references and cache tests. |
| Avro codecs, Avro contracts and exceptions | `AvroSerializer`, `AvroDeserializer`, typed registry traits and `KafkaError` | Wire test, unavailable registry, malformed frame and cross-language Avro round trip. |
| `KafkaFake`, `ProducerFake`, `ProducerBuilderFake`, `ConsumerFake`, `BuilderFake` | `KafkaFake` using real builders backed by memory | Fake and Laravel service-swap tests. Fake delivery bypasses codecs and id generation. Methods accept typed values and predicates. |

## Intentional fixes and differences

| Behavior | Rust treatment | Verification |
| --- | --- | --- |
| A PHP message can generate different identifiers during one send | Assign a UUID once per send and preserve it in events and wire headers. | `message_id_is_stable_across_access_and_serialization_clones`, `laravel_events_share_the_wire_message_identifier` |
| The PHP config can send a null group ID | Reject group-less subscription early. For fixed assignments, an internal ephemeral ID satisfies librdkafka while the crate leaves offsets uncommitted. | `missing_group_is_rejected_only_for_subscription`, `fixed_assignment_can_consume_without_a_group` |
| The default PHP CLI group hides the configured group | Use the configured group unless a real `--group-id` override is supplied. | `command_requires_topics_and_known_handler_and_accepts_php_aliases` |
| The PHP CLI can return zero when required options are absent | The Rust command reports exit code 2 for missing or unknown selections. | Same command test |
| PHP calls an unchecked DLQ flush before committing | Require a successful `acks=all` delivery report first. Prevent automatic offset storage on fetch. | `dlq_requires_delivery_confirmation_and_preserves_wire_data`, `dlq_broker_rejection_leaves_group_offset_uncommitted` |
| PHP can substitute a full assignment under a cooperative strategy | Apply only the incremental changes and invalidate revoked partition leases. | Cooperative group and assignment expiry integration tests |
| PHP exposes an eager `sticky` name | The enum retains the spelling. The builder rejects it because librdkafka only implements `cooperative-sticky`. | `rejects_eager_sticky_unavailable_in_librdkafka` |
| PHP accepts sends before checking reports and may flush in destructors | A synchronous Rust send waits for the record report. Explicit async flush is required. Destructor flushing is bounded and best effort. | Producer and fault tests |
| PHP can auto-store offsets at fetch time | Rust owns offset advancement after processing. Default failed records still advance when no DLQ/stop policy applies. | `default_failure_advances_offset_and_stop_on_failure_preserves_it` |
| Batch PHP commits use the record at the batch boundary | Aggregate every processed partition and flush on clean stop, including when a limit is reached. | `batch_commit_advances_every_processed_partition` |
| Legacy debug config is unused | Apply `KAFKA_DEBUG`; legacy sleep and partition fields remain available as configuration. | `section_reads_supported_environment_keys` |
| PHP associative headers and dynamic values | Use ordered nullable binary values. Cap outgoing header values at 64 KiB. Reject invalid header names. | Header tests |
| PHP `json_encode(null)` sends JSON null | Rust offers explicit JSON null and a separate Kafka tombstone. JSON output is semantically compatible. | JSON and tombstone tests |
| PHP codec recursion and untyped values | JSON follows serde_json recursion and number limits. Avro follows Apache Avro limits and an explicit wire-size cap. | Codec and fuzz tests |
| PHP cache restart uses an integer timestamp stored indefinitely | Use a unique token in a Laravel cache store with 30-day expiry. Ignore expiry when deciding to restart. | Laravel command and native restart tests |
| PHP supports host signal handlers with `pcntl` | Laravel traps are scoped to a command. Unix also traps SIGQUIT, and Windows exposes Ctrl+C. | Linux native SIGTERM and Laravel console tests |
| PHP fakes use memory for mocks and dynamic method forwarding | Test flows retain the normal Rust builders. Fixtures and recorded messages are bounded. Fake broker transactions return an explicit unsupported-operation error. | Fake tests |
| PHP `Conditionable`, `Macroable` and per-class doc helpers | Use Rust control flow, builder functions, and explicit registries. | Compiled examples |

Producer acknowledgments, processing side effects, queue dispatch and group commits are separate operations. The tests verify observable cursor changes. They do not prove a global delivery guarantee.
