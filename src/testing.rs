//! An in-memory Kafka test harness that uses the normal producer and consumer builders.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
};

use laravel::Application;

use crate::{
    KafkaError, KafkaManager, Result,
    config::KafkaConfig,
    message::{ConsumedMessage, KafkaMessage, Message},
};

const DEFAULT_CAPACITY: usize = 10_000;

/// The recording side of a fake installed on a manager.
#[derive(Clone)]
pub struct KafkaFake {
    state: Arc<FakeState>,
    manager: KafkaManager,
}

impl KafkaFake {
    /// Creates an isolated fake and its standalone manager.
    pub fn new(config: KafkaConfig) -> Self {
        Self::with_capacity(KafkaManager::new(config), DEFAULT_CAPACITY)
    }

    /// Uses an existing manager's configuration and selects a bounded recording capacity.
    pub fn with_capacity(manager: KafkaManager, capacity: usize) -> Self {
        let state = Arc::new(FakeState {
            capacity,
            state: Mutex::default(),
        });
        let manager = manager.with_fake(state.clone());
        Self { state, manager }
    }

    /// Replaces the Laravel container's Kafka service and returns its recording handle.
    pub async fn install(app: &Application) -> Self {
        let manager = app.resolve::<KafkaManager>().await;
        let fake = Self::with_capacity((*manager).clone(), DEFAULT_CAPACITY);
        app.swap(fake.manager.clone());
        fake
    }

    /// Returns the fake-backed manager.
    pub fn manager(&self) -> &KafkaManager {
        &self.manager
    }

    /// Appends decoded records for subsequent fake consumers.
    pub fn should_receive_messages(
        &self,
        records: impl IntoIterator<Item = ConsumedMessage>,
    ) -> Result<()> {
        self.state.extend_incoming(records)
    }

    /// Copies all published messages before serialization.
    pub fn published_messages(&self) -> Vec<Message> {
        self.state.access().published.clone()
    }

    /// Copies offsets recorded by fake commits.
    pub fn committed_offsets(&self) -> Vec<crate::consumer::TopicPartition> {
        self.state.access().commits.clone()
    }

    /// Finds recorded messages satisfying a filter.
    pub fn published(&self, predicate: impl Fn(&Message) -> bool) -> Vec<Message> {
        self.published_messages()
            .into_iter()
            .filter(predicate)
            .collect()
    }

    /// Asserts that a matching message was published.
    pub fn assert_published(&self, predicate: impl Fn(&Message) -> bool) {
        assert!(
            !self.published(predicate).is_empty(),
            "expected Kafka message was not published"
        );
    }

    /// Asserts the number of matching messages.
    pub fn assert_published_times(&self, times: usize, predicate: impl Fn(&Message) -> bool) {
        assert_eq!(
            self.published(predicate).len(),
            times,
            "unexpected Kafka publish count"
        );
    }

    /// Asserts that a matching message was published to a topic.
    pub fn assert_published_on(&self, topic: &str, predicate: impl Fn(&Message) -> bool) {
        self.assert_published(|message| message.topic() == topic && predicate(message));
    }

    /// Asserts the number of matching messages on one topic.
    pub fn assert_published_on_times(
        &self,
        topic: &str,
        times: usize,
        predicate: impl Fn(&Message) -> bool,
    ) {
        self.assert_published_times(times, |message| {
            message.topic() == topic && predicate(message)
        });
    }

    /// Asserts that no records were published.
    pub fn assert_nothing_published(&self) {
        self.assert_published_times(0, |_| true);
    }

    /// Asserts that a published record has the same body, key, and headers as the expected record.
    pub fn assert_published_message(&self, expected: &Message) {
        self.assert_published(|message| message.parts() == expected.parts());
    }
}

pub(crate) struct FakeState {
    capacity: usize,
    state: Mutex<Records>,
}

#[derive(Default)]
pub(crate) struct Records {
    pub(crate) published: Vec<Message>,
    pub(crate) incoming: VecDeque<ConsumedMessage>,
    pub(crate) commits: Vec<crate::consumer::TopicPartition>,
}

impl FakeState {
    fn access(&self) -> MutexGuard<'_, Records> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn record(&self, message: Message) -> Result<()> {
        let mut state = self.access();
        if state.published.len() >= self.capacity {
            return Err(KafkaError::FakeCapacity);
        }
        state.published.push(message);
        Ok(())
    }

    fn extend_incoming(&self, records: impl IntoIterator<Item = ConsumedMessage>) -> Result<()> {
        let mut state = self.access();
        let available = self.capacity.saturating_sub(state.incoming.len());
        let mut records = records
            .into_iter()
            .take(available.saturating_add(1))
            .collect::<Vec<_>>();
        if records.len() > available {
            return Err(KafkaError::FakeCapacity);
        }
        state.incoming.extend(records.drain(..));
        Ok(())
    }

    pub(crate) fn incoming(&self) -> VecDeque<ConsumedMessage> {
        self.access().incoming.clone()
    }

    pub(crate) fn commit(&self, offsets: Vec<crate::consumer::TopicPartition>) -> Result<()> {
        let mut state = self.access();
        if offsets.len() > self.capacity.saturating_sub(state.commits.len()) {
            return Err(KafkaError::FakeCapacity);
        }
        state.commits.extend(offsets);
        Ok(())
    }
}
