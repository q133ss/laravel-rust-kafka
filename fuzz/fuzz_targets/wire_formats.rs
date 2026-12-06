#![no_main]

use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use laravel_rust_kafka::{
    avro::{AvroDeserializer, ConfluentSchemaRegistry, KafkaAvroSchema, ResolvedAvroSchema, wire},
    message::{ConsumedMessage, Headers, MessageDeserializer, json::JsonDeserializer},
};
use libfuzzer_sys::fuzz_target;
use tokio::runtime::{Builder, Runtime};

static RUNTIME: LazyLock<Runtime> =
    LazyLock::new(|| Builder::new_current_thread().enable_all().build().unwrap());
static AVRO: LazyLock<AvroDeserializer> = LazyLock::new(|| {
    apache_avro::util::max_allocation_bytes(2 << 20);
    let registry = ConfluentSchemaRegistry::new("http://127.0.0.1:1").unwrap();
    let schema = ResolvedAvroSchema::parse(
        1,
        r#"{"type":"record","name":"Fuzz","fields":[{"name":"a","type":{"type":"array","items":"long"}},{"name":"b","type":["null","bytes"]}]}"#,
        [],
    )
    .unwrap();
    registry.add_body_schema_for_topic("fuzz", KafkaAvroSchema::latest("fuzz-value").with_definition(schema));
    AvroDeserializer::new(Arc::new(registry))
});

fuzz_target!(|data: &[u8]| {
    let _ = wire::split(data);
    let json = ConsumedMessage::new("fuzz", 0, 0, None, Headers::new(), Some(Bytes::copy_from_slice(data)), None);
    let avro = ConsumedMessage::new("fuzz", 0, 0, None, Headers::new(), Some(wire::frame(1, data).unwrap()), None);
    let mut headers = Headers::new();
    if let Ok(name) = std::str::from_utf8(data) {
        headers.append(name, Some(Bytes::copy_from_slice(data)));
        if let Ok(native) = headers.to_kafka() {
            assert_eq!(headers, Headers::from_kafka(&native));
        }
    }
    RUNTIME.block_on(async {
        let _ = JsonDeserializer.deserialize(json).await;
        let _ = AVRO.deserialize(avro).await;
    });
});
