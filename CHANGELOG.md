# Changelog

## 0.1.0 (unreleased)

- Add synchronous and asynchronous Kafka producers and explicit transactions.
- Add consumers, middleware, retry and recovery policies, a confirmed DLQ, and ownership-checked offset commits.
- Integrate Laravel Rust providers, commands, events, queue dispatch, cache restarts, and testing fakes.
- Support JSON, binary payloads, and Avro with Confluent Schema Registry.
- Make string bodies JSON-compatible, add explicit `with_raw_body`, and support PHP-style mixed arrays in `with_body_key`.
- Flush batched offsets on every consumer exit, clear a previous stop request on the next run, and keep the stop callback inside the live session.
- Add real Kafka and PHP compatibility fixtures, fault tests, regression tests, and reproducible load and fuzz harnesses.
