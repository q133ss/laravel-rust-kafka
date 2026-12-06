# Dead-letter queue

Enable a DLQ with an explicit topic or use the first subscription topic with a `-dlq` suffix:

```rust
kafka.consumer(["orders"])
    .with_group_id("orders-service")
    .with_dlq(Some("orders-dlq"))
    .with_handler(handler)
    .build()?;
```

A record is sent to the DLQ only after retries are exhausted and `Handler::failed` returns an error. The DLQ producer uses `acks=all`; the source offset is committed only after the delivery report confirms the DLQ record. If DLQ delivery or its commit fails, the consumer returns an error and leaves the source offset uncommitted.

The forwarded record keeps the original raw payload, key and headers. These headers are added or replaced:

- `kafka_throwable_message`
- `kafka_throwable_code`
- `kafka_throwable_class_name`
- every non-empty key from `HandlerError::with_context`

`MessageSentToDlq` is dispatched after confirmed delivery. The DLQ write and the source commit are separate broker operations, so a crash between them can produce a duplicate DLQ record on replay.
