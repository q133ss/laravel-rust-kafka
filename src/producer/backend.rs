use std::{future::Future, pin::Pin, time::Duration};

use rdkafka::{
    ClientContext,
    config::ClientConfig,
    producer::{FutureProducer, FutureRecord, Producer as _, future_producer::Delivery},
    util::TokioRuntime,
};

use crate::{
    ConfigCallbacks, Result,
    config_callbacks::ClientCallbacks,
    message::{KafkaMessage, Message},
};

pub(crate) type Report =
    Pin<Box<dyn Future<Output = rdkafka::error::KafkaResult<Delivery>> + Send>>;

pub(crate) trait ProducerBackend: Send + Sync {
    fn is_fake(&self) -> bool {
        false
    }
    fn enqueue(&self, message: &Message) -> Result<Report>;
    fn flush(&self, timeout: Duration) -> Result<()>;
    fn init(&self, timeout: Duration) -> Result<()>;
    fn begin(&self) -> Result<()>;
    fn commit(&self, timeout: Duration) -> Result<()>;
    fn abort(&self, timeout: Duration) -> Result<()>;
}

pub(crate) fn connect(
    config: &ClientConfig,
    callbacks: ConfigCallbacks,
) -> Result<Box<dyn ProducerBackend>> {
    if callbacks.oauth.is_some() {
        let context = ClientCallbacks::<true>(callbacks);
        Ok(Box::new(RealProducer(config.create_with_context(context)?)))
    } else {
        let context = ClientCallbacks::<false>(callbacks);
        Ok(Box::new(RealProducer(config.create_with_context(context)?)))
    }
}

struct RealProducer<C: ClientContext + 'static>(FutureProducer<C, TokioRuntime>);

impl<C: ClientContext + 'static> ProducerBackend for RealProducer<C> {
    fn enqueue(&self, message: &Message) -> Result<Report> {
        let mut record = FutureRecord::to(message.topic());
        if let Some(partition) = message.partition() {
            record = record.partition(partition);
        }
        if let Some(key) = message.key().wire_bytes()? {
            record = record.key(key.as_ref());
        }
        if let Some(body) = message.body().wire_bytes()? {
            record = record.payload(body.as_ref());
        }
        if message.headers().iter().len() > 0 {
            record = record.headers(message.headers().to_kafka()?);
        }
        let delivery = self
            .0
            .send_result::<[u8], [u8]>(record)
            .map_err(|(error, _)| error)?;
        Ok(Box::pin(async move {
            delivery
                .await
                .map_err(|_| rdkafka::error::KafkaError::Canceled)?
                .map_err(|(error, _)| error)
        }))
    }

    fn flush(&self, timeout: Duration) -> Result<()> {
        Ok(self.0.flush(timeout)?)
    }
    fn init(&self, timeout: Duration) -> Result<()> {
        Ok(self.0.init_transactions(timeout)?)
    }
    fn begin(&self) -> Result<()> {
        Ok(self.0.begin_transaction()?)
    }
    fn commit(&self, timeout: Duration) -> Result<()> {
        Ok(self.0.commit_transaction(timeout)?)
    }
    fn abort(&self, timeout: Duration) -> Result<()> {
        Ok(self.0.abort_transaction(timeout)?)
    }
}
