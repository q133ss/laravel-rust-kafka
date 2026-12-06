# Progress

## Current stage

Stage 4, consumer core and offset ownership.

## Completed

- Read the technical plan in full and verified the clean PHP checkout at the requested revision.
- Cloned the empty target repository and initialized the MIT crate and CI baseline.
- Verified the planned versions in the crates.io index. The manifest resolves Laravel Rust 0.2.0 and rdkafka 0.40.0.
- Ran `cargo check` successfully using Rust 1.99.0 on Ubuntu 24.04 under WSL.

- Implemented the Laravel configuration section, librdkafka option filtering, typed errors, binary headers and message metadata. Ran 16 tests covering this block.

- Implemented JSON and raw codecs, verified the PHP-generated JSON fixture and exercised malformed, empty and null payloads.

- Implemented the real synchronous and cached asynchronous producer, typed client callbacks, events and transaction operations. Verified successful delivery, broker failures and real transactions.

## Pending

- Producer fake and framework event tests, plus stages 4 through 15.
- Native Windows and macOS verification.
- PHP harness. The host PHP executable is missing the rdkafka extension.

## Next

Implement the consumer loop and ownership-checked offsets. Keep DLQ delivery and graceful stopping independent of group offset advancement.
