# Performance

The crate delegates protocol work to librdkafka. The local tuning knobs that matter most are:

- `message.timeout.ms`, `queue.buffering.max.*`, `batch.size`, `linger.ms` and compression for producers;
- `fetch.*`, `queued.*`, `max.poll.interval.ms` and `session.timeout.ms` for consumers;
- `flush_retries`, `flush_timeout_ms` and `flush_retry_sleep_ms` for the explicit delivery barrier.

A synchronous `send()` waits for its own delivery report. `async_publish()` reuses one producer and keeps at most 1,024 pending delivery futures per session; when that bound is reached it drains reports before accepting more records. Always call `flush()` before dropping the last producer reference.

Blocking librdkafka operations (connect, flush, commit, transaction calls) are performed on Tokio blocking threads. Consumer processing is sequential; use `max.poll.interval.ms` high enough for handler time, retry backoff and commit latency. For high-throughput workloads prefer batched commits and a bounded number of consumer instances per group.

Reproduce the local measurements with:

```bash
KAFKA_LOAD_MESSAGES=1000000 cargo run --release --example soak
KAFKA_SOAK_SECS=86400 KAFKA_SOAK_BATCH_PAUSE_MS=1000 cargo run --release --example soak
cargo +nightly fuzz run wire_formats -- -max_total_time=86400 -max_len=16384
```

The load example verifies sequence numbers and samples Linux RSS. A long soak or fuzz result only applies to the machine, broker and build that produced it; record those details with the result.
