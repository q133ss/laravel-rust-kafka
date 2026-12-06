#!/usr/bin/env bash
set -euo pipefail

if [[ ! -s /tmp/server.p12 ]]; then
    keytool -genkeypair -alias kafka -keyalg RSA -keysize 2048 -validity 2 \
        -dname CN=localhost -ext SAN=dns:localhost,ip:127.0.0.1 \
        -storetype PKCS12 -keystore /tmp/server.p12 -storepass test-password \
        -keypass test-password
fi
keytool -exportcert -rfc -alias kafka -keystore /tmp/server.p12 \
    -storepass test-password -file /tmp/laravel-rust-kafka-test-ca.pem
exec /etc/kafka/docker/run
