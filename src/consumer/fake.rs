use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use rdkafka::{TopicPartitionList, consumer::CommitMode};

use crate::{
    KafkaError, Result,
    message::{ConsumedMessage, KafkaMessage},
    testing::FakeState,
};

use super::{
    backend::{ConsumerBackend, Poll},
    offsets::{Leases, TopicPartition, from_list},
};

pub(super) struct FakeConsumer {
    state: Arc<FakeState>,
    messages: Mutex<VecDeque<ConsumedMessage>>,
    leases: Leases,
}

impl FakeConsumer {
    pub(super) fn connect(state: Arc<FakeState>) -> Result<Arc<dyn ConsumerBackend>> {
        let messages = state.incoming();
        let mut assigned = BTreeSet::new();
        let mut list = TopicPartitionList::new();
        for message in &messages {
            if let Some(partition) = message.partition() {
                if message.topic().contains('\0') || partition < 0 {
                    return Err(KafkaError::Configuration(
                        "invalid fake message broker coordinates".into(),
                    ));
                }
                if assigned.insert((message.topic(), partition)) {
                    list.add_partition(message.topic(), partition);
                }
            }
        }
        let mut leases = Leases::default();
        leases.add(&list);
        Ok(Arc::new(Self {
            state,
            messages: Mutex::new(messages),
            leases,
        }))
    }
}

#[async_trait]
impl ConsumerBackend for FakeConsumer {
    async fn receive(&self, _timeout: Duration) -> Result<Poll> {
        let message = self
            .messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front();
        let Some(message) = message else {
            return Ok(Poll::Exhausted);
        };
        let lease = message
            .partition()
            .and_then(|part| self.lease(message.topic(), part));
        Ok(Poll::Record(message.with_lease(lease)))
    }

    fn assignment(&self) -> Result<Vec<TopicPartition>> {
        Ok(Vec::new())
    }

    fn lease(&self, topic: &str, partition: i32) -> Option<u64> {
        self.leases.get(topic, partition)
    }

    fn commit(&self, offsets: &TopicPartitionList, _mode: CommitMode) -> Result<()> {
        self.state.commit(from_list(offsets))
    }

    fn resubscribe(&self) -> Result<()> {
        Err(KafkaError::FakeUnsupported("resubscribe"))
    }
}
