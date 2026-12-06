# Troubleshooting

## `MissingGroupId`

A topic subscription requires a group. Pass `with_group_id`, set `KAFKA_CONSUMER_GROUP_ID`, or use a fixed assignment with `assign_partitions` plus `without_group`.

## `cargo build` cannot find librdkafka or CMake

The default build compiles the bundled librdkafka and needs a C compiler, Make and zlib. On Windows use `--features cmake-build` with CMake and MSVC. `dynamic-linking` requires a system librdkafka at least 2.16.0 visible to `pkg-config`; use `scripts/ci-librdkafka.sh` on Linux and export the two paths it prints. Do not enable `cmake-build` and `dynamic-linking` together.

## TLS or SASL handshake fails

Set `SecurityProtocol` and, for SASL, a real mechanism (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`). TLS options such as `ssl.ca.location` are passed through `with_option`. GSSAPI requires a librdkafka build with Cyrus SASL and a Kerberos ticket; `sasl` is not a default feature.

## Schema Registry returns a timeout or a lookup error

`ConfluentSchemaRegistry` uses a five-second HTTP timeout and caches successful lookups. A failed lookup can be retried. Check the registry URL, subject names (`-value`/`-key`), versions and network/TLS settings. The Avro codec uses the writer ID from the payload and the topic mapping as the reader schema.

## Offsets do not advance

- `with_manual_commit()` disables automatic commits.
- A fixed assignment without a group intentionally writes no offsets.
- `stop_on_failure` and a failed DLQ delivery leave the source offset alone.
- `max.poll.interval.ms` may have expired; the broker then revokes the assignment and commits for stale leases are skipped.
- Check the `AUTO_COMMIT` or `COMMIT_ERROR` tracing records and the offset commit callback.

## Consumer exits immediately

Check that `with_max_messages(0)` is not configured, that a previous stop request is not being reused (a new `consume()` clears it), and that `KAFKA_CACHE_STORE` restart polling is reachable. A bootstrap failure is returned as a client error rather than silently ignored.

## No events in standalone mode

Kafka events are dispatched only inside an active Laravel scope. Standalone functions and `KafkaManager::new` do not have an event dispatcher; use the returned results and tracing instead.
