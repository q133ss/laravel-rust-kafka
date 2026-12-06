# Progress

## Current stage

Release verification. Rust builds, local integration checks, and packaging passed. Await the remaining duration and platform gates.

## Completed

- Read the technical plan in full and verified the original PHP checkout at v2.13.1 and commit `7e05df68b4848007048dd6acd2b4798e5f1beb55`.
- Initialized the target crate and checked the framework and codec versions. Implemented standalone and Laravel-scoped APIs.
- Implemented producers, transactions, binary and JSON messages, consumer handling, retries, DLQ, manual and batch commits, cooperative partition assignment, Laravel lifecycle integrations, fakes, and Avro.
- Ran real Kafka tests for transactions, cooperative rebalancing, stale lease protection, DLQ rejection, network pause and broker restart.
- Ran PHP 8.4 / Laravel Kafka v2.13.1 interoperability for JSON, Avro, tombstones, DLQ and transactions in both directions. Verified the original default failure and stop-on-failure offsets directly against Kafka.
- Tested TLS peer verification, SASL PLAIN, OAuth bearer token callbacks, and broker commit authorization rejection. Verified a real Schema Registry outage and cross-process Redis restarts. Observed native SIGTERM handling on Linux.
- Ran a one-million-record load check and a 41,001-input fuzz smoke test. See TEST_REPORT.md for measured results.
- Started the 24-hour runs locally. Logs are written to the ignored `.verification/` directory.
- Verified the original PHP unit suite in an isolated container checkout and documented the PHPUnit notices.
- Completed the Rust feature matrix, lint, documentation, package list, and publish dry run.

## Checking

- Completion and results of the 24-hour fuzz and memory soak runs.
- Native macOS and Windows checks require runners. The workflows are present.
- The original 196 PHP scenarios have no exhaustive one-to-one Rust test mapping. Coverage evidence and intentional deviations are indexed in COMPATIBILITY.md.

## Known issues and scope boundaries

- Upstream librdkafka lacks the eager sticky assignor exposed by the PHP enum.
- Dynamic all-feature builds require the linked librdkafka to support the enabled options. The Linux setup script works around the bundled CMake Zstandard finder and the system package version gap.
- GSSAPI and SCRAM against a secured broker, and the original PHP exception/adapter variations beyond the listed tests, are not covered by the current local broker runs.

## Next action

Review `.verification/*.exit` and their logs when the long runs finish. Update the release report using observed results and rerun packaging after any fixes.
