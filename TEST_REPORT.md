# Test report

## Environment

- Windows host, Ubuntu 24.04 under WSL for Rust checks.
- Rust 1.99.0 (b940084d7).
- Docker Desktop Engine 29.1.3.

## Stage 0

- `cargo check` passed. Cargo resolved Laravel Rust 0.2.0, rdkafka 0.40.0 and rdkafka-sys 4.11.1+2.16.0.
- Native Windows and macOS builds are pending. The host PHP executable is missing ext-rdkafka.

## Stage 1

- `cargo check` and `cargo fmt --check` passed.
- `cargo test --test config --test message --test support` passed 16 tests, 0 failures.
- `cargo clippy --lib --test config --test message --test support -- -D warnings` passed.

## Stage 2

- php tests/fixtures/generate_php_json.php generated php_json.json using the PHP serializer flags.
- cargo test passed 21 tests, 0 failures.
- cargo check --no-default-features passed.
