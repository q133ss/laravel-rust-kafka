# Laravel integration

Register `KafkaServiceProvider` with `Application::configure().with_providers`. Inject `KafkaManager` for normal usage. For application-scoped convenience, resolve it through the `kafka` module. A standalone `KafkaManager` takes its configuration explicitly.

Register handlers and deserializers using `with_services` and the registry types. These are typed instances, so a handler that needs dependencies can be constructed in the application's provider. The CLI accepts `--topics`, `--consumer`, `--deserializer`, `--group-id`, `--commit`, `--dlq`, `--max-message`, `--max-time`, and `--security-protocol`. Legacy camelCase names remain aliases. An omitted group ID uses the application setting.

Queueable Kafka handlers convert a record into a Laravel job implementing `QueuedHandler`. Register the job type for the worker using the framework's normal job discovery. Apply job middleware when work must run on the worker. Consumer middleware runs before the dispatch. Queue dispatch inside an active database transaction follows Laravel's after-commit behavior, so run a consumer outside database transactions when a durable queue push must precede the Kafka commit.

The integration publishes Laravel events inside the caller's application context. The provider binds `KafkaLogger` to a structured tracing logger, and applications can replace it in their service registration. Cache and event fakes remain regular Laravel services.
