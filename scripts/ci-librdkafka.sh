#!/usr/bin/env bash
set -euo pipefail

prefix="${1:?pass an absolute installation directory}"
cargo fetch --locked
version=$(cargo tree --locked -p rdkafka-sys --depth 0 --prefix none | sed -n 's/^rdkafka-sys v\([^ ]*\).*$/\1/p')
if [[ -z "$version" ]]; then
    echo "Could not resolve rdkafka-sys from Cargo.lock" >&2
    exit 1
fi
cargo_cache="${CARGO_HOME:-$HOME/.cargo}"
sources=("$cargo_cache"/registry/src/*/"rdkafka-sys-$version"/librdkafka)
[[ -f "${sources[0]}/CMakeLists.txt" ]]
cmake -S "${sources[0]}" -B "$prefix/build" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" \
    -DCMAKE_INSTALL_LIBDIR=lib -DRDKAFKA_BUILD_EXAMPLES=OFF -DRDKAFKA_BUILD_TESTS=OFF \
    -DWITH_SSL=ON -DWITH_SASL=ON -DWITH_ZSTD=ON \
    -DZSTD_LIBRARY:STRING=zstd
cmake --build "$prefix/build" --parallel 4
cmake --install "$prefix/build"
printf 'PKG_CONFIG_PATH=%s/lib/pkgconfig\nLD_LIBRARY_PATH=%s/lib\n' "$prefix" "$prefix"
if [[ -n "${GITHUB_ENV:-}" ]]; then
    printf 'PKG_CONFIG_PATH=%s/lib/pkgconfig\nLD_LIBRARY_PATH=%s/lib\n' "$prefix" "$prefix" >> "$GITHUB_ENV"
fi
