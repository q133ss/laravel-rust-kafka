#!/usr/bin/env bash
set -euo pipefail

docker compose -f docker/docker-compose.yml --profile lifecycle up -d --wait kafka redis
cargo build --locked --example consumer_command --features laravel/redis
binary="${CARGO_TARGET_DIR:-target}/debug/examples/consumer_command"
export KAFKA_BROKERS=localhost:19092
export KAFKA_CACHE_STORE=redis
export REDIS_URL=redis://localhost:16379
export KAFKA_RESTART_INTERVAL_MS=100
export KAFKA_CONSUMER_DEFAULT_TIMEOUT=100

pid=""
cleanup() {
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
}
trap cleanup EXIT

"$binary" kafka:consume --topics lifecycle --consumer print --group-id "restart-$RANDOM" --max-time 30 &
pid=$!
sleep 2
kill -0 "$pid"
started=$SECONDS
"$binary" kafka:restart-consumers
wait "$pid"
pid=""
test "$((SECONDS - started))" -lt 20

"$binary" kafka:consume --topics lifecycle --consumer print --group-id "signal-$RANDOM" --max-time 30 &
pid=$!
sleep 2
kill -TERM "$pid"
status=0
wait "$pid" || status=$?
pid=""
test "$status" -eq 130
printf 'Cross-process restart and native SIGTERM passed\n'
