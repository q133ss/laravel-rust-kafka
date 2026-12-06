# Laravel Rust Kafka

Apache Kafka integration for Laravel Rust 0.2.0. This repository tracks the port of Laravel Kafka v2.13.1. See [PROGRESS.md](PROGRESS.md) for implementation status and [TEST_REPORT.md](TEST_REPORT.md) for verification.

Builds require Rust 1.99 and a C toolchain for librdkafka. The default features select JSON support and bundled librdkafka. TLS, Cyrus SASL (GSSAPI), and CMake are opt-in.

Licensed under MIT. The original Laravel Kafka package is copyright © 2021 Mateus Junges. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
