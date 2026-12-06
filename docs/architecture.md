# Architecture

```
KafkaServiceProvider
  config  -> KafkaConfig (typed Section)
  register-> KafkaLogger, KafkaManager, registries, commands
  boot    -> config validation only; no broker connection

KafkaManager
  publish / async_publish -> ProducerBuilder -> Producer
  consumer                -> ConsumerBuilder  -> Consumer

Producer
  Message (stable message id) -> serializer -> ProducerBackend -> FutureProducer
  events: PublishingMessage, MessagePublished, CouldNotPublishMessage
  transactions: init / begin / commit / abort

Consumer
  StreamConsumer + ConsumerContext
  poll -> StartedConsumingMessage -> deserializer -> middleware -> handler
       -> MessageConsumed / failed / DLQ -> committer -> offset store
  rebalance callbacks maintain partition leases and cooperative assignments

Committer
  KafkaCommitter -> ConsumerHandle -> native commit
  BatchCommitter -> highest observed offset per partition
  RetryableCommitter -> transient broker errors
  VoidCommitter -> fixed assignment without a group
```

## Threading model

`rdkafka` callbacks run on native C threads. The context stores only `Send + Sync` data and forwards observations to the consumer task. Blocking operations (`flush`, `commit`, `init_transactions`, `fetch` metadata) are wrapped in `spawn_blocking`. The consumer owns one sequential processing loop and one broker session per run. A `ConsumerHandle` shares the session through a weak reference; it becomes inactive when the run closes.

## Offset ownership

The runtime disables automatic offset storage on fetch. A record is committed only after its processing policy completes, except for the documented at-most-once default where a handler failure without DLQ or stop-on-failure advances the cursor. Every commit rechecks the partition lease so a rebalance during processing cannot write an offset for a partition this consumer no longer owns. The failed record is never added to a batch before the failure decision.

## Codecs

JSON and raw codecs are independent of the producer/consumer protocol. Avro uses the Confluent 5-byte prefix and a schema registry; writer schemas come from the payload ID and reader schemas from the topic mapping. Codec work that can allocate or parse large values is bounded and runs on blocking threads.

## Laravel boundary

The provider registers a lazy singleton and commands. `KafkaFake` swaps that singleton in the container; builders created after the swap use the memory backend. Standalone code constructs `KafkaManager` directly and receives no Laravel events, queue or cache integration.
