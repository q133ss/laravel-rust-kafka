# Progress

## Current stage

0.1.0 is released on GitHub at tag `v0.1.0` (commit `2474a74`). Linux, macOS, Windows, broker integration, PHP interoperability, security, lint, documentation, and packaging checks pass. The 24-hour soak/fuzz and GSSAPI/SCRAM matrix remain follow-up gates.

## Completed

- Read the technical plan in full and verified the original PHP checkout at v2.13.1 and commit `7e05df68b4848007048dd6acd2b4798e5f1beb55`.
- Implemented standalone and Laravel-scoped producers, consumers, transactions, middleware, retries, DLQ, manual and batch commits, cooperative rebalancing, JSON, binary, Avro, fakes, commands, events, queues, cache restarts, and graceful shutdown.
- Added the review fixes: batched offsets are flushed on every consumer exit, stop callbacks can commit before session release, a previous stop request is cleared for the next run, `with_body(&str)` has PHP-compatible JSON semantics with explicit `with_raw_body`, and PHP-style mixed arrays work with `with_body_key`.
- Added regression tests for batch stop-on-failure, stop-callback commit, consumer reuse, string bodies in JSON and Avro, and mixed body arrays.
- Added the remaining documentation set and examples, and included the native librdkafka setup script in the packaged crate.
- Ran real Kafka tests for transactions, cooperative rebalancing, stale lease protection, DLQ rejection, network pause, and broker restart.
- Ran PHP 8.4 / Laravel Kafka v2.13.1 interoperability for JSON, Avro, tombstones, DLQ, and transactions in both directions.
- Ran TLS peer verification, SASL PLAIN, OAuth bearer callbacks, broker commit authorization rejection, a Schema Registry outage, cross-process Redis restarts, and native SIGTERM handling.
- Verified the original PHP suite in an isolated container checkout: 196 tests, 570 assertions, 34 PHPUnit notices.
- Completed the Rust feature matrix, Clippy, rustdoc, package list, and publish dry-run.

## Checking

- Completion of the 24-hour memory soak and fuzz runs. The current `.verification` logs were interrupted by host disk exhaustion during review; restart both on the D: volume before release.
- Native macOS and Windows test executions require runners. CI workflows are present.
- GSSAPI and SCRAM against a secured broker remain unverified locally.

## Known issues and scope boundaries

- Upstream librdkafka lacks the eager sticky assignor exposed by the PHP enum. The builder rejects it with a configuration error.
- `--all-features` enables dynamic linking; use `scripts/ci-librdkafka.sh` and export the printed `PKG_CONFIG_PATH`/`LD_LIBRARY_PATH`.
- The original PHP test suite is not mapped one-to-one to Rust tests. Compatibility evidence and intentional deviations are indexed in `COMPATIBILITY.md`.

## Next action

Restart the 24-hour soak and fuzz runs on D:, then run the macOS/Windows CI jobs and the GSSAPI/SCRAM broker matrix. After those gates, tag the repository and create the GitHub release.
