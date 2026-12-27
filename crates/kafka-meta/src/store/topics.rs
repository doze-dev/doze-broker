//! Creating, finding and deleting topics.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use kafka_wire::ids::{PartitionCount, TopicId, TopicName};

use redb::WriteTransaction;

use super::undo::Taken;
use super::{MetaStore, TOPICS, lock};
use crate::{Collision, MetaError, Topic};

impl MetaStore {
    /// Creates a topic and makes it durable.
    ///
    /// `beside` is the topics the same request has already created: they do not count against the `.` and
    /// `_` rule (see [`MetaStore::collision`]).
    ///
    /// # Errors
    /// [`MetaError::Collides`] or [`MetaError::TopicExists`] (nothing is written), or a failed write.
    pub fn create_topic(
        &self,
        name: &TopicName,
        partitions: PartitionCount,
        config: BTreeMap<String, String>,
        beside: &HashSet<TopicName>,
    ) -> Result<Arc<Topic>, MetaError> {
        self.create_topic_with(name, partitions, config, beside, || Ok(()))
    }

    /// [`Self::create_topic`], with `prepare` run once the name is found free and before the topic is written or seen by
    /// anyone: the broker clears and makes the partition directories there, so that nothing can open a partition of the
    /// topic while its directories are being made. Nothing is written if `prepare` fails. The store's write lock is held
    /// from the check to the publication, so no other topic change comes between them.
    ///
    /// # Errors
    /// As [`Self::create_topic`], or `prepare`'s error.
    pub fn create_topic_with<E: From<MetaError>>(
        &self,
        name: &TopicName,
        partitions: PartitionCount,
        config: BTreeMap<String, String>,
        beside: &HashSet<TopicName>,
        prepare: impl FnOnce() -> Result<(), E>,
    ) -> Result<Arc<Topic>, E> {
        let _one_at_a_time = lock(&self.write);
        {
            let registry = self.shared.read();
            if let Some(collision) = registry.names.collision(name, beside) {
                return Err(MetaError::Collides(collision).into());
            }
            if registry.by_name.contains_key(name) {
                return Err(MetaError::TopicExists(name.clone()).into());
            }
        }
        prepare()?;
        Ok(self.publish_topic(name, partitions, config)?)
    }

    /// Writes a new topic and makes it seen. The caller holds the write lock and has found the name free.
    fn publish_topic(
        &self,
        name: &TopicName,
        partitions: PartitionCount,
        config: BTreeMap<String, String>,
    ) -> Result<Arc<Topic>, MetaError> {
        let topic = Arc::new(Topic::new(
            name.clone(),
            random_topic_id()?,
            partitions,
            config,
        ));
        let record = topic.encode()?;
        let txn = self.begin()?;
        {
            txn.open_table(TOPICS)?
                .insert(name.as_str(), record.as_slice())?;
        }
        // Whatever an earlier topic of the name left: this one has no reader yet.
        remove_progress(&txn, name)?;
        txn.commit()?;
        self.shared.write().insert(Arc::clone(&topic));
        Ok(topic)
    }

    /// Changes a topic (its configuration, its partitions) and makes that durable. `change` is given the topic as it is and
    /// returns what it is to be; its name and id are kept. `None`: there is no such topic.
    ///
    /// # Errors
    /// A failed write; the topic is then as it was.
    pub fn update_topic(
        &self,
        name: &TopicName,
        change: impl FnOnce(&Topic) -> Topic,
    ) -> Result<Option<Arc<Topic>>, MetaError> {
        let _one_at_a_time = lock(&self.write);
        let Some(old) = self.topic(name) else {
            return Ok(None);
        };
        self.store_changed(&old, change).map(Some)
    }

    /// [`Self::update_topic`] for the topic with this id, for a change worked out from that topic: a topic deleted
    /// and made again under its name meanwhile is another topic, and is not given the change. `None`: there is no
    /// topic with this id any more.
    ///
    /// # Errors
    /// A failed write; the topic is then as it was.
    pub fn update_topic_by_id(
        &self,
        id: TopicId,
        change: impl FnOnce(&Topic) -> Topic,
    ) -> Result<Option<Arc<Topic>>, MetaError> {
        let _one_at_a_time = lock(&self.write);
        let Some(old) = self.topic_by_id(id) else {
            return Ok(None);
        };
        self.store_changed(&old, change).map(Some)
    }

    /// Stores `old` as `change` makes it, under its name and id. The caller holds the write lock.
    fn store_changed(
        &self,
        old: &Topic,
        change: impl FnOnce(&Topic) -> Topic,
    ) -> Result<Arc<Topic>, MetaError> {
        let name = &old.name;
        let mut next = change(old);
        next.name = old.name.clone();
        next.id = old.id;
        let next = Arc::new(next);
        let record = next.encode()?;
        let txn = self.begin()?;
        {
            txn.open_table(TOPICS)?
                .insert(name.as_str(), record.as_slice())?;
        }
        txn.commit()?;
        self.shared.write().replace(Arc::clone(&next));
        Ok(next)
    }

    /// Deletes a topic and makes that durable. Returns it, or `None` if there was none.
    ///
    /// # Errors
    /// A failed write; the topic is then still there.
    pub fn delete_topic(&self, name: &TopicName) -> Result<Option<Arc<Topic>>, MetaError> {
        let _one_at_a_time = lock(&self.write);
        let Some(topic) = self.topic(name) else {
            return Ok(None);
        };
        let mut txn = self.begin()?;
        {
            txn.open_table(TOPICS)?.remove(name.as_str())?;
        }
        // Its offsets go with it, in the same commit.
        let taken = remove_progress(&txn, name)?;
        txn.or_put_back(taken);
        txn.commit()?;
        self.shared.write().remove(name);
        Ok(Some(topic))
    }

    /// The topic called `name`.
    #[must_use]
    pub fn topic(&self, name: &TopicName) -> Option<Arc<Topic>> {
        self.shared.read().by_name.get(name).cloned()
    }

    /// The topic with this id.
    #[must_use]
    pub fn topic_by_id(&self, id: TopicId) -> Option<Arc<Topic>> {
        self.shared.read().by_id.get(&id).cloned()
    }

    /// A number that changes whenever a topic is made, changed or removed. Caches of what is worked out from the
    /// topics are kept by it.
    #[must_use]
    pub fn topics_version(&self) -> u64 {
        self.shared.read().version
    }

    /// Every topic, by name.
    #[must_use]
    pub fn topics(&self) -> Vec<Arc<Topic>> {
        let mut all: Vec<_> = self.shared.read().by_name.values().cloned().collect();
        all.sort_by(|a, b| a.name.cmp(&b.name));
        all
    }

    /// The topic that `name` could not live beside, if there is one: Kafka's rule that `a.b` and `a_b` share
    /// metric names, and ours that names differing only in case share a directory. `beside` is the topics
    /// the same request has created, which the first rule lets off (Kafka checks each name of a request
    /// against the topics that existed before it).
    #[must_use]
    pub fn collision(&self, name: &TopicName, beside: &HashSet<TopicName>) -> Option<Collision> {
        self.shared.read().names.collision(name, beside)
    }
}

/// Removes how far every group has read the topic, in the transaction that deletes it or makes it.
pub(super) fn remove_progress(
    txn: &WriteTransaction,
    name: &TopicName,
) -> Result<[Taken; 3], MetaError> {
    Ok([
        super::offsets::remove_topic(txn, name)?,
        super::zk_offsets::remove_topic(txn, name)?,
        super::shares::remove_topic(txn, name)?,
    ])
}

/// A new, random topic id (for a topic being made, and for the one a validate-only request is told).
///
/// # Errors
/// The system has no randomness to give.
pub fn random_topic_id() -> Result<TopicId, MetaError> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| std::io::Error::other(e.to_string()))?;
    Ok(TopicId::from_bytes(bytes))
}
