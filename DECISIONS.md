# Decisions

## Version baseline

The crates.io sparse index confirmed Laravel Rust 0.2.0, rdkafka 0.40.0, Apache Avro 0.23.0, and schema_registry_converter 6.1.0. The converter depends on Apache Avro 0.23. The installed Rust toolchain is 1.99.0, which meets Laravel Rust's MSRV. Keep the framework pinned to the exact version while porting the integration.

## Local build environment

Use Ubuntu 24.04 under WSL for local Rust checks. The Windows host lacked a Rust toolchain and Ubuntu provides the GNU build dependencies used by bundled librdkafka. Platform checks for native macOS and Windows require their own runners.

## Consumer delivery semantics

The PHP consumer can store offsets on fetch and commit them in the background. It also explicitly invokes a committer after handling a record. In the default path, the regular committer advances after an unhandled handler failure, unless the failure policy stops the consumer. Those paths permit lost processing and replay under different failures. Document the individual offset transitions and verify them before claiming a delivery guarantee.

## Producer delivery and native builds

Use FutureProducer::send_result to separate local enqueue from broker acknowledgment. Keep at most 1,024 pending delivery reports per producer, and flush to make room. Delivery-report suppression is disabled so that successful reports always resolve. Synchronous sends verify their own delivery, and asynchronous sends require flush for confirmation. Explicit flush remains required before dropping a session.

The dynamic-linking feature takes precedence over cmake-build in rdkafka-sys. Local all-features builds therefore use librdkafka 2.16.0 built from the crate's bundled source and exposed through pkg-config. Ubuntu's librdkafka 2.3.0 cannot satisfy that dependency.
