# Consuming

`KafkaManager::consumer` accepts topics or librdkafka regular-expression subscriptions beginning with `^`. Topic subscriptions require a group. A fixed partition assignment takes precedence over subscriptions. A fixed assignment created with `without_group` uses an internal disposable ID for polling and skips offset writes. Configure offsets via `assign_partitions` or supply offsets dynamically with `assign_partitions_with_offsets`. Cooperative group rebalances add and remove only the partitions in the rebalance event.

`with_max_messages(-1)` consumes indefinitely. Zero records stops without connecting. `with_max_time` caps polling while letting the current record finish. `stop_after_last_message(true)` uses assignment-aware idle timeouts and partition EOF when enabled. When librdkafka supplies only a partition number and multiple topics share it, the idle timeout is the fallback.

Automatic commit advances each completed record, including ultimately failed records when no DLQ or stop policy applies. Manual mode requires an explicit `CommitTarget` from the handler. `CommitTarget::Current` uses the latest seen offset from each current partition. The application decides when it is safe to use this convenience operation. Use explicit message commits to tie progress to processing. Offsets in explicit lists are the next offsets, and record commits translate `offset` to `offset + 1`.

Set `max.poll.interval.ms` high enough for processing time, retry backoff, and broker commit latency. The consumer does one record at a time. When the broker removes the assignment, commits for its old lease are skipped. Kafka also fences outdated group generations.

Before and after callbacks run around consumer iterations. The stop callback runs on clean shutdown, before the native session is released, so it can still use the supplied handle to commit a final offset. A new `consume()` clears any previous stop request. Use a supervisor to restart after `kafka:restart-consumers` or provide your own restart source for standalone consumers.
