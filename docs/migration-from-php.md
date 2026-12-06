# Migration from Laravel Kafka for PHP

| PHP | Rust |
| --- | --- |
| `Kafka::publish()->onTopic($topic)` | `kafka.publish(topic)` from an injected manager |
| `Kafka::asyncPublish()` | `kafka.async_publish(topic)` followed by explicit flush |
| `withKafkaKey` and `withBody` | `with_kafka_key` and `with_body` with typed payloads. Strings are JSON strings; use `with_raw_body` or `Payload::Bytes` for binary payloads. |
| `withHandler` | Implement `Handler` or wrap an async closure with `handler_fn` |
| `withManualCommit` | `with_manual_commit` and `handle.commit(&message).await` |
| `ShouldQueue` | Laravel Rust job with `QueuedHandler` |
| `withSecurityProtocol` and `withSasl` | `SecurityProtocol` enum and typed `Sasl` |
| `Kafka::fake()` | `KafkaFake::install(&app).await` |
| Runtime class names | Register typed instances in the CLI registries |
| `Macroable` | Application functions that assemble a builder |

Use the same broker, consumer group, topic names, identifier header and Avro mappings when migrating a service. Reader-schema evolution follows the topic mapping and Kafka's writer ID. For behavior and verification, read the [compatibility matrix](../COMPATIBILITY.md).
