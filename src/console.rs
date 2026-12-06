//! Native Laravel console commands and typed handler registries.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use laravel::{
    cache,
    console::{Console, clap, command},
    container::Inject,
    time::ToSpan,
};

use crate::{
    KafkaError, KafkaManager, Result,
    config::SecurityProtocol,
    consumer::RestartSource,
    handler::Handler,
    message::{MessageDeserializer, raw::RawDeserializer},
};

/// Cache key used to coordinate restarting consumers.
pub const RESTART_KEY: &str = "laravel-kafka:consumer:restart";

/// Names usable with `kafka:consume --consumer`.
#[derive(Default)]
pub struct ConsumerRegistry(BTreeMap<String, Arc<dyn Handler>>);

impl ConsumerRegistry {
    /// Registers or replaces a named handler.
    pub fn register(
        &mut self,
        name: impl Into<String>,
        handler: impl Handler + 'static,
    ) -> &mut Self {
        self.0.insert(name.into(), Arc::new(handler));
        self
    }

    /// Looks up a registered handler.
    pub fn get(&self, name: &str) -> Option<Arc<dyn Handler>> {
        self.0.get(name).cloned()
    }
}

/// Names usable with `kafka:consume --deserializer`.
pub struct DeserializerRegistry(BTreeMap<String, Arc<dyn MessageDeserializer>>);

impl Default for DeserializerRegistry {
    fn default() -> Self {
        let mut registry = Self(BTreeMap::new());
        registry.register("raw", RawDeserializer);
        #[cfg(feature = "json")]
        registry.register("json", crate::message::json::JsonDeserializer);
        registry
    }
}

impl DeserializerRegistry {
    /// Registers or replaces a named deserializer.
    pub fn register(
        &mut self,
        name: impl Into<String>,
        deserializer: impl MessageDeserializer + 'static,
    ) -> &mut Self {
        self.0.insert(name.into(), Arc::new(deserializer));
        self
    }

    /// Looks up a registered deserializer.
    pub fn get(&self, name: &str) -> Option<Arc<dyn MessageDeserializer>> {
        self.0.get(name).cloned()
    }
}

/// Consume Kafka records with a registered handler.
#[derive(clap::Parser)]
#[command(name = "kafka:consume")]
pub struct ConsumeCommand {
    /// A comma-separated list of topic names.
    #[arg(long, required = true, value_delimiter = ',')]
    pub topics: Vec<String>,
    /// Name of the registered consumer handler.
    #[arg(long)]
    pub consumer: String,
    /// Name of the registered deserializer.
    #[arg(long)]
    pub deserializer: Option<String>,
    /// Overrides the consumer group configured for the application.
    #[arg(long, alias = "groupId")]
    pub group_id: Option<String>,
    /// Number of processed records in each commit batch.
    #[arg(long, default_value_t = 1)]
    pub commit: usize,
    /// Destination for dead-letter records.
    #[arg(long)]
    pub dlq: Option<String>,
    /// Limit on the number of records processed.
    #[arg(long, alias = "maxMessage", default_value = "?", value_parser = message_limit, allow_negative_numbers = true)]
    pub max_message: i64,
    /// Duration limit in seconds.
    #[arg(long, alias = "maxTime", default_value = "0", value_parser = time_limit)]
    pub max_time: u64,
    /// Transport security protocol override.
    #[arg(long, alias = "securityProtocol")]
    pub security_protocol: Option<String>,
}

fn message_limit(value: &str) -> std::result::Result<i64, String> {
    if value == "?" {
        return Ok(-1);
    }
    let limit = value.parse::<i64>().map_err(|error| error.to_string())?;
    if limit < -1 {
        return Err("message limit must be -1 or nonnegative".into());
    }
    Ok(if limit == 0 { -1 } else { limit })
}

fn time_limit(value: &str) -> std::result::Result<u64, String> {
    if value == "?" {
        return Ok(0);
    }
    value.parse::<u64>().map_err(|error| error.to_string())
}

fn optional(value: Option<String>) -> Option<String> {
    value.filter(|value| !matches!(value.as_str(), "?" | ""))
}

#[command(long_running)]
impl ConsumeCommand {
    async fn handle(
        self,
        console: &mut Console,
        kafka: Inject<KafkaManager>,
        handlers: Inject<ConsumerRegistry>,
        deserializers: Inject<DeserializerRegistry>,
    ) -> laravel::Result<u8> {
        let Some(handler) = handlers.get(&self.consumer) else {
            console.error("Unknown consumer. Register the name passed to --consumer.");
            return Ok(2);
        };
        let mut builder = kafka
            .consumer(self.topics)
            .with_shared_handler(handler)
            .with_commit_batch_size(self.commit)
            .with_max_messages(self.max_message)
            .with_max_time(Duration::from_secs(self.max_time));
        if let Some(group) = optional(self.group_id) {
            builder = builder.with_group_id(group);
        }
        if let Some(topic) = optional(self.dlq) {
            builder = builder.with_dlq(Some(&topic));
        }
        if let Some(protocol) = optional(self.security_protocol) {
            builder = builder.with_security_protocol(protocol.parse::<SecurityProtocol>()?);
        }
        if let Some(name) = optional(self.deserializer) {
            let Some(deserializer) = deserializers.get(&name) else {
                console.error("Unknown deserializer. Register the name passed to --deserializer.");
                return Ok(2);
            };
            builder = builder.using_shared_deserializer(deserializer);
        }
        let consumer = builder.build()?;
        let shutdown = console.trap_shutdown()?;
        #[cfg(unix)]
        let quit = {
            let quit = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let handle = consumer.handle();
            let requested = quit.clone();
            console.trap(laravel::console::Signal::Quit, move |_| {
                requested.store(true, std::sync::atomic::Ordering::Release);
                handle.stop_consuming();
            })?;
            quit
        };
        consumer.consume_until(shutdown.wait()).await?;
        #[cfg(unix)]
        if quit.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(130);
        }
        Ok(if shutdown.is_requested() { 130 } else { 0 })
    }
}

/// Requests that Kafka consumers exit after their current records are processed.
#[derive(clap::Parser)]
#[command(name = "kafka:restart-consumers")]
pub struct RestartConsumersCommand;

#[command]
impl RestartConsumersCommand {
    async fn handle(
        self,
        console: &mut Console,
        kafka: Inject<KafkaManager>,
    ) -> laravel::Result<()> {
        let store = kafka.cache_store()?;
        store
            .put(RESTART_KEY, uuid::Uuid::new_v4().to_string(), 30.days())
            .await?;
        console.info("Kafka consumers restart signal sent.");
        Ok(())
    }
}

pub(crate) struct LaravelRestartSource {
    pub(crate) cache: Arc<cache::CacheManager>,
    pub(crate) store: String,
}

#[async_trait]
impl RestartSource for LaravelRestartSource {
    async fn token(&self) -> Result<Option<String>> {
        let store = self
            .cache
            .store(&self.store)
            .map_err(|error| KafkaError::Framework(error.to_string()))?;
        store
            .get(RESTART_KEY)
            .await
            .map_err(|error| KafkaError::Framework(error.to_string()))
    }
}
