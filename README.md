# Laravel Rust Kafka

Apache Kafka producers and consumers for Laravel Rust. The library ports the behavior of [Laravel Kafka v2.13.1](https://github.com/mateusjunges/laravel-kafka/tree/v2.13.1) to Tokio and librdkafka. The same `KafkaManager` also works in standalone applications.

## Installation

The crate targets Rust 1.99, edition 2024, Laravel Rust 0.2.0, and librdkafka 2.16.0. Bundled builds require a C compiler and Make. Windows builds use the `cmake-build` feature with CMake and MSVC. See [installation and features](docs/installation.md).

Until publication, use the local checkout as a Cargo path dependency.

```toml
[dependencies]
laravel-rust-kafka = { path = "../laravel-rust-kafka", features = ["avro"] }
```

Register the provider in your application builder.

```rust
use laravel::Application;
use laravel_rust_kafka::KafkaServiceProvider;

let app = Application::configure()
    .with_providers(|providers| {
        providers.add(KafkaServiceProvider);
    })
    .create();
```

## Configuration

Set `KAFKA_BROKERS` to a comma-separated bootstrap address list. The provider reads `KafkaConfig` from the Laravel environment and validates it during boot. Kafka connections open when a client is used. Change application defaults with a Laravel configuration section or configure an individual builder with `with_option`, `with_brokers`, and `with_sasl`.

| Variable | Default |
| --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` |
| `KAFKA_CONSUMER_GROUP_ID` | `group` |
| `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `2000` ms |
| `KAFKA_AUTO_COMMIT` | `true` |
| `KAFKA_OFFSET_RESET` | `latest` |
| `KAFKA_COMPRESSION_TYPE` | `snappy` |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` |
| `MESSAGE_ID_KEY` | `laravel-kafka::message-id` |

See the [complete configuration reference](docs/configuration.md).

## Quick start

Inject `KafkaManager` into a Laravel handler, command, or job. For standalone code, use `KafkaManager::new(KafkaConfig::default())`.

```rust
use laravel_rust_kafka::prelude::*;
use serde_json::json;

async fn publish_order(kafka: Inject<KafkaManager>) -> laravel::Result<()> {
    kafka.publish("orders")
        .with_kafka_key("order-42")
        .with_header("source", "api")
        .with_body(json!({"id": 42}))
        .send().await?;
    Ok(())
}
```

`send` awaits a broker delivery report. For repeated sends, use `kafka.async_publish("orders")`, await each enqueue, and call `flush().await` before dropping the producer or exiting. Use `Payload::Tombstone` for Kafka null, and `RawSerializer` and `RawDeserializer` for binary records. `with_body(&str)` is a JSON string; use `with_raw_body` or `Payload::Bytes` for uninterpreted bytes. See [producing](docs/producing.md).

## Consumers

Register named handlers for the CLI with `ConsumerRegistry` using `with_services`. Use `DeserializerRegistry` for custom decoders. Use the commands below to consume records and request a restart.

```text
cargo run -- kafka:consume --topics orders --consumer orders-handler --group-id order-service
cargo run -- kafka:restart-consumers
```

`kafka:restart-consumers` uses the configured Laravel cache store. Use shared storage across processes and supervisors to coordinate restarts. `ConsumeCommand` traps Ctrl+C, SIGTERM and SIGQUIT where available and waits for the current record to finish. Standalone consumers accept an application-owned shutdown future through `consume_until`. See [consuming](docs/consuming.md).

### Middleware, retries, and DLQ

Register asynchronous middleware in order with `with_middleware`. `retry_failed_messages` reruns the handler and middleware with a constant backoff. `stop_on_failure` keeps the failed record's offset uncommitted. A handler can recover it through `Handler::failed`.

Enable the DLQ with `with_dlq(Some("orders-dlq"))` or `with_dlq(None)` for the default topic suffix. Kafka must confirm the dead-letter record before the integration commits the source offset. DLQ production and the source commit are separate broker operations, so retry after an interrupted commit can produce duplicate dead letters. See [failure handling](docs/retries-and-failures.md).

### Manual commit and queues

Use `with_manual_commit` and call `handle.commit(&message).await` after processing. `commit_async` submits the request and reports eventual broker errors through the offset commit callback. Automatic batch commits track a watermark for every processed partition. The consumer filters revoked assignments and stale record leases before sending commits.

Use a Laravel `#[derive(Queueable)]` job implementing `QueuedHandler` to dispatch work through the framework, then attach it with `with_queued_handler::<YourJob>()`. Kafka processing completes when dispatch succeeds. Queue retries are controlled separately. See [Laravel integration](docs/laravel-integration.md).

## Transactions

Build a reusable producer with `with_transactional_id`, then call `begin_transaction`, `produce`, and `commit_transaction` or `abort_transaction`. Configure downstream consumers with `isolation.level=read_committed`. The library reports retriable, abortable, and fatal errors. The caller owns transaction retries. See [transactions](docs/transactions.md).

## Avro and Schema Registry

Enable `avro`. Create a `ConfluentSchemaRegistry`, register topic-to-subject mappings for each key or value you want to encode, and pass `AvroSerializer` or `AvroDeserializer` to the builder. Both codecs use the Confluent message prefix and support reader-schema evolution. See [Avro](docs/avro.md).

## Testing

`KafkaFake::install(&app).await` swaps the container binding for subsequent requests, commands, and resolutions. Feed it decoded records through `should_receive_messages` and inspect outgoing records with `assert_published_on`, `assert_published_times`, or `assert_nothing_published`. See [testing](docs/testing.md) and [the verification report](TEST_REPORT.md).

## More documentation

- [Architecture](docs/architecture.md)
- [Consumer command](docs/consumer-command.md)
- [Middleware](docs/middleware.md)
- [Manual commit](docs/manual-commit.md)
- [Dead-letter queue](docs/dead-letter-queue.md)
- [Performance](docs/performance.md)
- [Troubleshooting](docs/troubleshooting.md)

## Migration and compatibility

Use the [migration guide](docs/migration-from-php.md) and [compatibility matrix](COMPATIBILITY.md) for behavioral changes. The port verifies individual commit policies. Broker acknowledgments, offset commits, application side effects, and queue dispatch remain separate operations.

## License

MIT. Original Laravel Kafka code and design copyright © 2021 Mateus Junges. See `LICENSE` and `NOTICE` in the source distribution.
