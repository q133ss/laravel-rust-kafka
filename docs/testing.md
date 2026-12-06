# Testing

Run `cargo test` for configuration, codec, MockCluster, and Laravel application tests. `KafkaFake` exercises the normal builders with an in-memory recorder. Populate it with pre-decoded messages and assert outgoing values before serialization.

Run the Docker Compose tests from a Git checkout.

```bash
docker compose -f docker/docker-compose.yml up -d --wait
docker compose -f docker/docker-compose.yml --profile php-harness build php-harness
cargo test --features avro,integration --test cross_language -- --ignored
cargo test --features integration --test integration_kafka --test producer_tx -- --ignored
```

Use `docker/security-compose.yml` for TLS, SASL PLAIN and OAuth bearer test listeners. Copy `/tmp/laravel-rust-kafka-test-ca.pem` from the Kafka container and set `KAFKA_TEST_TLS_CA` to its local path.

The load example uses a dedicated topic with a bounded retention policy, verifies sequence numbers, and reports total throughput and per-record latency. Linux RSS is sampled every 30 seconds.

```bash
KAFKA_LOAD_MESSAGES=1000000 cargo run --release --example soak
KAFKA_SOAK_SECS=86400 KAFKA_SOAK_BATCH_PAUSE_MS=1000 cargo run --release --example soak
cargo +nightly fuzz run wire_formats -- -max_total_time=86400 -max_len=16384
```

For completed runs and uncovered scenarios, see [TEST_REPORT.md](../TEST_REPORT.md).
