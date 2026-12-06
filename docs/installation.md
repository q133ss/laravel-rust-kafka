# Installation

Rust 1.99 is the minimum supported compiler. The crate pins Laravel Rust to 0.2.0 and uses rdkafka 0.40, which resolves to librdkafka 2.16.0 in the lockfile. Install a C toolchain and Make for the default bundled build. Install CMake and use MSVC for a Windows build with `cmake-build`.

| Feature | Behavior |
| --- | --- |
| `json` | Default body codec. Disabling selects the binary codec by default. |
| `avro` | Apache Avro and HTTPS-aware Schema Registry client. |
| `ssl` | Kafka TLS and OpenSSL-dependent authentication. |
| `sasl` | Cyrus SASL support for GSSAPI. Kafka PLAIN can work without it. |
| `zstd` | Kafka Zstandard support. |
| `cmake-build` | Build bundled librdkafka with CMake. |
| `dynamic-linking` | Use a system librdkafka 2.16.0 or newer accessible to pkg-config. |
| `integration` | Compiles integration tests that require Docker. |
| `full` | JSON, Avro, TLS, Cyrus SASL, and Zstandard. |

`--all-features` enables dynamic linking, which takes precedence over CMake. Use [the native library setup script](../scripts/ci-librdkafka.sh) on Linux to build the locked version locally. Set both `PKG_CONFIG_PATH` and `LD_LIBRARY_PATH` to the paths it prints.

Use a supported build of OpenSSL with TLS, and the Cyrus SASL development library when enabling GSSAPI. Libraries and credentials depend on your operating system and chosen authentication mechanism.
