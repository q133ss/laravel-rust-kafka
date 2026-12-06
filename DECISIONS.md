# Decisions

## Version baseline

The crates.io sparse index confirmed Laravel Rust 0.2.0, rdkafka 0.40.0, Apache Avro 0.23.0, and schema_registry_converter 6.1.0. The converter depends on Apache Avro 0.23. The installed Rust toolchain is 1.99.0, which meets Laravel Rust's MSRV. Keep the framework pinned to the exact version while porting the integration.

## Local build environment

Use Ubuntu 24.04 under WSL for local Rust checks. The Windows host lacked a Rust toolchain and Ubuntu provides the GNU build dependencies used by bundled librdkafka. Platform checks for native macOS and Windows require their own runners.

## Consumer delivery semantics

The PHP consumer can store offsets on fetch and commit them in the background. It also explicitly invokes a committer after handling a record. In the default path, the regular committer advances after an unhandled handler failure, unless the failure policy stops the consumer. Those paths permit lost processing and replay under different failures. Document the individual offset transitions and verify them before claiming a delivery guarantee.
