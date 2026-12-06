use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex as StdMutex, Weak},
    time::Duration,
};

use rdkafka::{TopicPartitionList, consumer::CommitMode, types::RDKafkaErrorCode};
use tokio::sync::{Mutex, watch};

use crate::{
    KafkaError, Result,
    message::{ConsumedMessage, KafkaMessage},
    support::MessageCounter,
};

use crate::committer::Committer;

use super::{
    backend::{ConsumerBackend, Poll},
    offsets::{CommitTarget, MessageRef, TopicPartition},
};

type Positions = BTreeMap<(String, i32), MessageRef>;

pub(super) struct Session {
    backend: Arc<dyn ConsumerBackend>,
    gate: Arc<Mutex<()>>,
    current: StdMutex<Positions>,
}

impl Session {
    pub(super) fn new(backend: Arc<dyn ConsumerBackend>) -> Self {
        Self {
            backend,
            gate: Arc::new(Mutex::new(())),
            current: StdMutex::default(),
        }
    }

    pub(super) async fn receive(&self, timeout: Duration) -> Result<Poll> {
        let _poll = self.gate.lock().await;
        self.backend.receive(timeout).await
    }

    pub(super) fn lease(&self, topic: &str, partition: i32) -> Option<u64> {
        self.backend.lease(topic, partition)
    }

    pub(super) fn observe(&self, record: &ConsumedMessage) -> Result<bool> {
        let Some(partition) = record.partition() else {
            return Ok(false);
        };
        let Some(lease) = self.backend.lease(record.topic(), partition) else {
            return Ok(false);
        };
        if record.lease() != Some(lease) {
            return Ok(false);
        }
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        current.retain(|(topic, partition), message| {
            self.backend.lease(topic, *partition) == message.lease()
        });
        current.insert((record.topic().into(), partition), record.try_into()?);
        Ok(true)
    }

    fn accepts(&self, position: &MessageRef) -> bool {
        let part = position.partition();
        self.backend
            .lease(&part.topic, part.partition)
            .is_some_and(|lease| position.accepts_lease(lease))
    }

    async fn commit(self: Arc<Self>, offsets: Vec<MessageRef>, mode: CommitMode) -> Result<()> {
        let guard = self.gate.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let mut list = TopicPartitionList::with_capacity(offsets.len());
            for offset in offsets.iter().filter(|offset| self.accepts(offset)) {
                let part = offset.partition();
                if !matches!(part.offset, rdkafka::Offset::Offset(offset) if offset >= 0) {
                    return Err(KafkaError::Configuration(
                        "commit requires a nonnegative next offset".into(),
                    ));
                }
                list.add_partition_offset(&part.topic, part.partition, part.offset)?;
            }
            if list.count() == 0 {
                return Ok(());
            }
            if let Err(error) = self.backend.commit(&list, mode)
                && error.client_code() != Some(RDKafkaErrorCode::NoOffset)
            {
                return Err(error);
            }
            Ok(())
        })
        .await?
    }
}

struct HandleState {
    session: StdMutex<Weak<Session>>,
    committer: StdMutex<Option<Weak<dyn Committer>>>,
    stop: watch::Sender<bool>,
    counter: MessageCounter,
    manual: bool,
}

/// A reusable handle for stopping a consumer and committing offsets during its run.
#[derive(Clone)]
pub struct ConsumerHandle(Arc<HandleState>);

impl ConsumerHandle {
    pub(super) fn new(limit: Option<u64>, manual: bool) -> Self {
        Self(Arc::new(HandleState {
            session: StdMutex::new(Weak::new()),
            committer: StdMutex::new(None),
            stop: watch::channel(false).0,
            counter: MessageCounter::new(limit),
            manual,
        }))
    }

    pub(super) fn attach(&self, session: &Arc<Session>) {
        *self
            .0
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(session);
    }

    pub(super) fn set_committer(&self, committer: &Arc<dyn Committer>) {
        *self
            .0
            .committer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::downgrade(committer));
    }

    fn committer(&self) -> Result<Arc<dyn Committer>> {
        self.0
            .committer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(KafkaError::ConsumerInactive)
    }

    pub(super) fn detach(&self) {
        self.0
            .committer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        *self
            .0
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Weak::new();
    }

    fn session(&self) -> Option<Arc<Session>> {
        self.0
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .upgrade()
    }

    /// Requests stop after the in-flight record.
    pub fn stop_consuming(&self) {
        self.0.stop.send_replace(true);
    }

    /// Clears a pending stop request.
    pub fn cancel_stop_consume(&self) {
        self.0.stop.send_replace(false);
    }

    /// Checks whether stop was requested.
    pub fn is_stop_requested(&self) -> bool {
        *self.0.stop.borrow()
    }

    pub(super) async fn wait_for_stop(&self) {
        let mut receiver = self.0.stop.subscribe();
        let _ = receiver.wait_for(|requested| *requested).await;
    }

    /// Returns whether automatic post-processing commits are disabled.
    pub fn is_manual_commit(&self) -> bool {
        self.0.manual
    }

    /// Returns the number of records received.
    pub fn consumed_messages_count(&self) -> u64 {
        self.0.counter.count()
    }

    pub(super) fn count(&self) -> &MessageCounter {
        &self.0.counter
    }

    /// Lists current partition assignments. Before the consumer starts this is empty.
    pub fn get_assigned_partitions(&self) -> Result<Vec<TopicPartition>> {
        self.session()
            .map_or_else(|| Ok(Vec::new()), |session| session.backend.assignment())
    }

    /// Commits offsets and awaits the broker's result. Stale record leases are skipped.
    pub async fn commit<T: TryInto<CommitTarget>>(&self, target: T) -> Result<()>
    where
        KafkaError: From<T::Error>,
    {
        self.committer()?.commit(target.try_into()?).await
    }

    /// Submits offsets to librdkafka. The offset callback observes eventual broker errors.
    pub async fn commit_async<T: TryInto<CommitTarget>>(&self, target: T) -> Result<()>
    where
        KafkaError: From<T::Error>,
    {
        self.committer()?.commit_async(target.try_into()?).await
    }

    /// Submits validated offsets directly, bypassing the configured committer strategy.
    pub async fn commit_direct(&self, target: CommitTarget, mode: CommitMode) -> Result<()> {
        let session = self.session().ok_or(KafkaError::ConsumerInactive)?;
        let positions = match target {
            CommitTarget::Current => session
                .current
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .values()
                .cloned()
                .collect(),
            _ => target.try_into()?,
        };
        session.commit(positions, mode).await
    }

    pub(crate) async fn commit_records(&self, records: Vec<MessageRef>) -> Result<()> {
        let session = self.session().ok_or(KafkaError::ConsumerInactive)?;
        session.commit(records, CommitMode::Sync).await
    }

    pub(crate) async fn resubscribe(&self) -> Result<()> {
        let session = self.session().ok_or(KafkaError::ConsumerInactive)?;
        let gate = session.gate.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _gate = gate;
            session.backend.resubscribe()
        })
        .await?
    }
}
