# Producing

Select a topic using `KafkaManager::publish` and set a body, key, headers, and optional partition. Every send assigns a UUID to the configured header, replacing any user value under that header. `PublishingMessage` contains the original data. `MessagePublished` contains wire data after local enqueue. Delivery callbacks and a successful flush report the broker result.

`with_body` accepts JSON values and strings. A Rust `&str` or `String` becomes a JSON string, matching PHP's default serializer (`with_body("hello")` is the wire value `"hello"`, quotes included). Use `with_raw_body` or `Payload::Bytes` for an uninterpreted byte body, including with `RawSerializer` and binary Avro fields. Keys passed through `with_kafka_key` or `Payload::from(&str)` remain raw bytes. `Payload::Tombstone` is absent on Kafka. An empty byte string and the JSON literal null are separate values. Header appending preserves order and duplicates. Header replacement matches PHP map semantics.

The producer holds at most 1,024 delivery futures per session. Async publication can flush during backpressure. Flush reports a delivery failure even when librdkafka drained its internal queues. Use broker acknowledgment settings appropriate to the application, including `acks=all` for broker confirmation. Always call flush before giving up the final producer reference.
