//! Minimal Laravel application registration for the Kafka provider.

use std::process::ExitCode;

use laravel::Application;
use laravel_rust_kafka::{KafkaServiceProvider, console::ConsumerRegistry};

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider);
        })
        .with_services(|services| {
            services.instance(ConsumerRegistry::default());
        })
        .run()
}
