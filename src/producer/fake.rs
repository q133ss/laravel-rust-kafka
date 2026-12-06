use std::{sync::Arc, time::Duration};

use rdkafka::{message::Timestamp, producer::future_producer::Delivery};

use crate::{
    KafkaError, Result,
    message::{KafkaMessage, Message},
    testing::FakeState,
};

use super::backend::{ProducerBackend, Report};

pub(super) struct FakeProducer(pub(super) Arc<FakeState>);

impl ProducerBackend for FakeProducer {
    fn is_fake(&self) -> bool {
        true
    }

    fn enqueue(&self, message: &Message) -> Result<Report> {
        self.0.record(message.clone())?;
        let partition = message.partition().unwrap_or(0);
        Ok(Box::pin(std::future::ready(Ok(Delivery {
            partition,
            offset: -1,
            timestamp: Timestamp::NotAvailable,
        }))))
    }

    fn flush(&self, _timeout: Duration) -> Result<()> {
        Ok(())
    }

    fn init(&self, _timeout: Duration) -> Result<()> {
        Err(KafkaError::FakeUnsupported("initialize transaction"))
    }

    fn begin(&self) -> Result<()> {
        Err(KafkaError::FakeUnsupported("begin transaction"))
    }

    fn commit(&self, _timeout: Duration) -> Result<()> {
        Err(KafkaError::FakeUnsupported("commit transaction"))
    }

    fn abort(&self, _timeout: Duration) -> Result<()> {
        Err(KafkaError::FakeUnsupported("abort transaction"))
    }
}
