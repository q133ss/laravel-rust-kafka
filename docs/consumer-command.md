# Consumer command

Register named handlers and deserializers in the application container, then run `kafka:consume`:

```rust
use laravel::Application;
use laravel_rust_kafka::{KafkaServiceProvider, console::ConsumerRegistry, handler::handler_fn};

Application::configure()
    .with_providers(|providers| providers.add(KafkaServiceProvider))
    .with_services(|services| {
        let mut handlers = ConsumerRegistry::default();
        handlers.register("orders", handler_fn(|message, _| async move {
            tracing::info!(topic = message.topic(), offset = message.offset(), "order");
            Ok(())
        }));
        services.instance(handlers);
    })
    .run();
```

```text
kafka:consume --topics orders --consumer orders --group-id orders-service
kafka:consume --topics orders,payments --consumer orders --commit 100 --max-message 1000
kafka:restart-consumers
```

`--topics` and `--consumer` are required. `--deserializer` selects a name from `DeserializerRegistry` (`json` and `raw` are built in). The camel-case PHP names `--groupId`, `--maxMessage`, `--maxTime` and `--securityProtocol` are accepted as aliases. `?` means “use the configured value” for the nullable options.

An unknown consumer or deserializer returns exit code `2`. Ctrl+C and, on Unix, `SIGTERM`/`SIGQUIT` stop after the current record and return `130`. `kafka:restart-consumers` writes a unique token to `KAFKA_CACHE_STORE`; every consumer polls that token and exits cleanly when it changes.
