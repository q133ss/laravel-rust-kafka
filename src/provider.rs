//! Laravel service provider for Kafka.

use std::sync::Arc;

use laravel::{
    cache::CacheManager,
    config::{Config, Env},
    container::{Container, Registrar},
    foundation::ServiceProvider,
};

use crate::{
    KafkaManager,
    config::KafkaConfig,
    console::{ConsumeCommand, ConsumerRegistry, DeserializerRegistry, RestartConsumersCommand},
    logging::{KafkaLogger, TracingLogger},
};

/// Registers Kafka configuration, services, and commands.
pub struct KafkaServiceProvider;

impl ServiceProvider for KafkaServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(KafkaConfig::from_env(env));
    }

    fn register(&self, app: &mut Registrar) {
        app.instance_as::<dyn KafkaLogger>(Arc::new(TracingLogger));
        app.instance(ConsumerRegistry::default());
        app.instance(DeserializerRegistry::default());
        app.singleton(|app| async move {
            let config = app.config().section::<KafkaConfig>().clone();
            let logger = app.resolve::<dyn KafkaLogger>().await?;
            let cache = app.resolve::<CacheManager>().await?;
            Ok(KafkaManager::new(config).with_laravel(logger, cache))
        });
        app.commands().add::<ConsumeCommand>();
        app.commands().add::<RestartConsumersCommand>();
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        app.config().section::<KafkaConfig>().validate()?;
        Ok(())
    }
}
