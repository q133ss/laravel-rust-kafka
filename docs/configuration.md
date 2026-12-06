# Configuration

Register `KafkaServiceProvider` to load the `KafkaConfig` section. Set values in Laravel's environment or replace the section in the application configuration callback. For standalone use, construct `KafkaConfig` directly or load it from a Laravel `Env`.

| Env key | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` | Bootstrap servers |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | TLS and SASL transport selection |
| `KAFKA_MECHANISMS` | `PLAINTEXT` | SASL mechanism from the PHP defaults. Set a real mechanism when enabling SASL. |
| `KAFKA_USERNAME` | Unset | SASL username |
| `KAFKA_PASSWORD` | Unset | SASL password |
| `KAFKA_CONSUMER_GROUP_ID` | `group` | Consumer group |
| `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `2000` | Poll deadline in milliseconds |
| `KAFKA_OFFSET_RESET` | `latest` | Behavior when no committed offset exists |
| `KAFKA_AUTO_COMMIT` | `true` | Post-processing offset commits |
| `KAFKA_ERROR_SLEEP` | `5` | Legacy key |
| `KAFKA_PARTITION` | `0` | Legacy key |
| `KAFKA_COMPRESSION_TYPE` | `none` | Producer compression. Set `snappy`/`gzip`/`lz4`/`zstd` when the linked librdkafka supports it. |
| `KAFKA_DEBUG` | `false` | Librdkafka debug diagnostics |
| `KAFKA_CACHE_STORE` | `database` | Laravel store for restart signals. Also accepts the legacy `KAFKA_CACHE_DRIVER`, `CACHE_DRIVER`, and `CACHE_STORE`. |
| `MESSAGE_ID_KEY` | `laravel-kafka::message-id` | Correlation header |
| `KAFKA_FLUSH_RETRY_SLEEP_MS` | `100` | Pause between flush attempts |
| `KAFKA_FLUSH_RETRIES` | `10` | Total flush attempts |
| `KAFKA_FLUSH_TIMEOUT_MS` | `1000` | Each flush attempt's deadline |
| `KAFKA_RESTART_INTERVAL_MS` | `1000` | Restart check interval |

Per-client options override base values. Explicit `Sasl` settings take precedence for SASL transport. Manual commit mode disables librdkafka automatic commits, and consumer runtime disables native offset storage on fetch. Producer and consumer builders filter the other client's options according to the PHP lists.

Use `ConfigCallbacks` to receive diagnostics and statistics or provide OAuth tokens. Set OAuth tokens from a credential source before its synchronous callback runs. Native callbacks execute outside Laravel task context.
