use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering},
};

use rdkafka::TopicPartitionList;

use crate::{
    KafkaError, Result,
    message::{ConsumedMessage, KafkaMessage},
};

pub use rdkafka::Offset;

/// A topic partition and an assignment or commit offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicPartition {
    /// Topic name.
    pub topic: String,
    /// Partition number.
    pub partition: i32,
    /// Kafka offset. Commit offsets point to the next record.
    pub offset: Offset,
}

impl TopicPartition {
    /// Constructs a topic-partition position.
    pub fn new(topic: impl Into<String>, partition: i32, offset: Offset) -> Self {
        Self {
            topic: topic.into(),
            partition,
            offset,
        }
    }
}

/// A commit target with the broker coordinates of a consumed message.
#[derive(Clone, Debug)]
pub struct MessageRef {
    partition: TopicPartition,
    lease: Option<u64>,
    explicit: bool,
}

impl TryFrom<&ConsumedMessage> for MessageRef {
    type Error = KafkaError;

    fn try_from(record: &ConsumedMessage) -> Result<Self> {
        let partition = record
            .partition()
            .ok_or_else(|| KafkaError::Configuration("commit record lacks a partition".into()))?;
        let next = record
            .offset()
            .checked_add(1)
            .filter(|_| record.offset() >= 0)
            .ok_or_else(|| KafkaError::Configuration("invalid message offset".into()))?;
        Ok(Self {
            partition: TopicPartition::new(record.topic(), partition, Offset::Offset(next)),
            lease: record.lease(),
            explicit: false,
        })
    }
}

/// Offset selection for manual commits.
#[derive(Clone, Debug, Default)]
pub enum CommitTarget {
    /// The latest record seen on each currently owned partition.
    #[default]
    Current,
    /// A single processed or in-flight record.
    Message(MessageRef),
    /// An explicit list of next offsets for currently assigned partitions.
    Offsets(Vec<TopicPartition>),
}

impl From<Vec<TopicPartition>> for CommitTarget {
    fn from(offsets: Vec<TopicPartition>) -> Self {
        Self::Offsets(offsets)
    }
}

impl TryFrom<&ConsumedMessage> for CommitTarget {
    type Error = KafkaError;

    fn try_from(value: &ConsumedMessage) -> Result<Self> {
        Ok(Self::Message(value.try_into()?))
    }
}

impl TryFrom<CommitTarget> for Vec<MessageRef> {
    type Error = KafkaError;

    fn try_from(value: CommitTarget) -> Result<Self> {
        match value {
            CommitTarget::Current => Err(KafkaError::Configuration(
                "current offsets require a consumer session".into(),
            )),
            CommitTarget::Message(message) => Ok(vec![message]),
            CommitTarget::Offsets(offsets) => Ok(offsets
                .into_iter()
                .map(|partition| MessageRef {
                    partition,
                    lease: None,
                    explicit: true,
                })
                .collect()),
        }
    }
}

impl MessageRef {
    pub(crate) fn partition(&self) -> &TopicPartition {
        &self.partition
    }
    pub(super) fn accepts_lease(&self, lease: u64) -> bool {
        self.explicit || self.lease == Some(lease)
    }

    pub(crate) fn lease(&self) -> Option<u64> {
        self.lease
    }
}

pub(super) fn from_list(list: &TopicPartitionList) -> Vec<TopicPartition> {
    list.elements()
        .into_iter()
        .map(|part| TopicPartition::new(part.topic(), part.partition(), part.offset()))
        .collect()
}

pub(super) fn into_list(partitions: &[TopicPartition]) -> Result<TopicPartitionList> {
    let mut list = TopicPartitionList::with_capacity(partitions.len());
    for partition in partitions {
        if partition.topic.is_empty() || partition.topic.contains('\0') || partition.partition < 0 {
            return Err(KafkaError::Configuration(
                "invalid topic or partition number".into(),
            ));
        }
        if list
            .find_partition(&partition.topic, partition.partition)
            .is_some()
        {
            return Err(KafkaError::Configuration(
                "duplicate topic partition".into(),
            ));
        }
        list.add_partition_offset(&partition.topic, partition.partition, partition.offset)?;
    }
    Ok(list)
}

static NEXT_LEASE: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
pub(super) struct Leases(BTreeMap<String, BTreeMap<i32, u64>>);

impl Leases {
    pub(super) fn add(&mut self, parts: &TopicPartitionList) {
        for part in parts.elements() {
            self.0
                .entry(part.topic().into())
                .or_default()
                .insert(part.partition(), NEXT_LEASE.fetch_add(1, Ordering::Relaxed));
        }
    }

    pub(super) fn remove(&mut self, parts: &TopicPartitionList) {
        for part in parts.elements() {
            if let Some(topic) = self.0.get_mut(part.topic()) {
                topic.remove(&part.partition());
                if topic.is_empty() {
                    self.0.remove(part.topic());
                }
            }
        }
    }

    pub(super) fn clear(&mut self) {
        self.0.clear();
    }

    pub(super) fn get(&self, topic: &str, partition: i32) -> Option<u64> {
        self.0.get(topic)?.get(&partition).copied()
    }
}
