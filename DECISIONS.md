# Decisions

## Version baseline and native dependencies

The sparse index confirmed Laravel Rust 0.2.0, rdkafka 0.40.0, Apache Avro 0.23.0, and schema_registry_converter 6.1.0. The converter uses Apache Avro 0.23. Laravel Rust is pinned to 0.2.0 while its early package API settles.

The `dynamic-linking` feature takes precedence over CMake inside rdkafka-sys. Linux all-feature builds use the locked librdkafka source installed locally, since Ubuntu 24.04 ships 2.3.0. Supply the Zstandard linker name explicitly when building that shared library. The bundled CMake script discovered libzstd through pkg-config without populating its separate linker variable.

## Consumer offsets

In PHP, librdkafka can advance the stored cursor on fetch, and the committer also runs after processing. An unhandled handler failure advances the default cursor. Source reads and cursor advancement are independent of side effects, so no general delivery guarantee follows.

The Rust runtime disables automatic offset storage on fetch to protect DLQ, batch and stop-on-failure paths. It preserves the explicit decision to advance unhandled failures when no failure policy stops the loop. Batch commits collect all completed partitions. Manual commit of the current selection uses leased broker coordinates from this session. Native poll and offset operations share a gate, and every write rechecks partition leases. librdkafka fences stale group generations on the broker side.

The librdkafka byte-and-partition interfaces do not provide a topic for a partition EOF error. If several assigned topics share the emitted partition number, use the idle-timeout fallback. Eager sticky is an accepted PHP enum spelling, but librdkafka supplies only the cooperative sticky assignor. Reject eager sticky with a configuration error.

## Producer delivery and transactions

`FutureProducer::send_result` separates enqueue from delivery confirmation. Delivery reporting is enabled for both successes and errors. The producer retains a bounded set of reports and serializes flushing and transactional operations. A synchronous sender receives its specific delivery outcome, even when multiple sends share a producer. Destructor flushing is limited and best effort. Applications own the awaited flush and any transaction retry loops.

A DLQ publisher requires all broker acknowledgments. It forwards the raw value, raw or overridden key, and original headers. The source commit happens only after the delivery report. A successful forward followed by a failed commit can result in a repeated DLQ message on replay.

## Laravel integration and Avro

Use the framework for application-scoped dependency resolution, events, command execution, signal trapping, queue dispatch and the cache store. CLI names resolve through typed registries. A cache restart uses unique tokens because multiple requests can occur in a single second. The framework store's TTL interface supplies a 30-day token lifetime.

Avro codecs read the writer's ID from the envelope and use the topic mapping as the reader schema. The PHP harness uses the synchronous `BlockingRegistry` adapter because the original PHP `AvroSchemaRegistry` expects values while `PromisingRegistry` returns promises. The harness keeps the published PHP dependencies locked and uses the original Laravel package's builders.

## Local verification

The Windows host lacked a Rust toolchain. Local checks use Ubuntu under WSL. After a WSL restart, move build artifacts to the D: volume and disable debug information and incremental compilation for local verification to limit host disk pressure. The original PHP checkout remains read-only.

## Native timeouts

librdkafka uses signed milliseconds for transaction deadlines. Reject durations above that range before reaching the client so large timeouts cannot become negative or block indefinitely.

## Source package contents

Cargo generates the normalized manifest, VCS metadata and lockfile during packaging. The source tarball contains the library, examples, documentation, license and tests. The Docker stacks, fuzz corpus, local logs and build caches stay outside the package.
