//! A Laravel application that registers a named Kafka consumer handler.

use std::process::ExitCode;

use laravel::Application;
use laravel_rust_kafka::{
    KafkaServiceProvider, console::ConsumerRegistry, handler::handler_fn, message::KafkaMessage,
};

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider);
        })
        .with_services(|services| {
            let mut registry = ConsumerRegistry::default();
            registry.register(
                "print",
                handler_fn(|message, _| async move {
                    println!(
                        "received {} at offset {}",
                        message.topic(),
                        message.offset()
                    );
                    Ok(())
                }),
            );
            services.instance(registry);
        })
        .run()
}
