# Avro

Enable the `avro` feature. Set up schema subjects in Confluent Schema Registry. Configure the topic's value and key mappings independently through `add_body_schema_for_topic` and `add_key_schema_for_topic`. A mapping can target a numbered version or the latest schema. The codecs preserve raw bytes on unmapped fields. Tombstones skip the registry.

The prefix contains Confluent magic byte zero and a four-byte network-order schema ID. The writer ID selects the schema used to deserialize the data, while the configured mapping selects the reader schema. Supply a known ID with `ResolvedAvroSchema::parse` to use a local definition without fetching that subject. The HTTP client supports nested schema references and caches up to 256 ID and 256 subject/version lookups. Eviction lets a latest mapping be fetched again. Failed lookups can be retried on subsequent calls.

`ConfluentSchemaRegistry::from_settings` accepts converter settings for authentication, TLS and multiple endpoints. The default HTTP timeout is five seconds. The codecs cap a wire frame at 8 MiB and limit CPU-intensive codec work to four concurrent blocking tasks. Applications can set Apache Avro's process-wide allocation budget before decoding if a lower decoded-size limit is required.
