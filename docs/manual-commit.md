# Manual commit

Disable post-processing commits and commit explicitly from the handler:

```rust
let consumer = kafka
    .consumer(["orders"])
    .with_group_id("orders-service")
    .with_manual_commit()
    .with_handler(handler_fn(|message, handle| async move {
        process(&message).await?;
        handle.commit(&message).await?;
        Ok(())
    }))
    .build()?;
```

`handle.commit(&message)` commits `offset + 1`. `handle.commit_async(...)` submits the request and reports the eventual result through the offset commit callback. `CommitTarget::Current` commits the latest observed record on every currently owned partition; use it only when the application can tolerate committing a record that another task is still processing.

Explicit `CommitTarget::Offsets` values are the next offsets, not the consumed offsets. Automatic commits filter revoked partitions and stale record leases before writing. A fixed assignment without a group uses an internal polling group and never writes offsets.

Batching aggregates the highest completed offset per partition. Processed offsets are flushed on every clean exit and, after the offset fix, also when the consumer exits through stop-on-failure or another processing error; the failed record itself is never added to the batch.
