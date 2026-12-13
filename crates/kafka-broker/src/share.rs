//! Share groups' records (KIP-932, "Queues for Kafka"): the share-partitions, the share sessions, and the alarm of the
//! acquisition locks. The membership of a share group is a group like the others (`groups::share`); what is here is what
//! Kafka keeps on the partition leader (`SharePartitionManager`) and in the share coordinator (`__share_group_state`,
//! here the metadata database's `share_states`).
//!
//! Nothing here allocates, and no task wakes, until a share group fetches: the map of share-partitions is empty, the
//! session cache is empty, and the lock task waits on an alarm that nothing has set.

mod load;
mod locks;
pub(crate) mod partition;
pub(crate) mod sessions;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use kafka_wire::Uuid;
use kafka_wire::ids::{GroupId, PartitionId, TopicName};
use tokio::sync::watch;

use crate::alarm::Alarm;
pub(crate) use load::limits_of;
pub(crate) use partition::SharePartition;
pub(crate) use sessions::Sessions;

/// One share-partition, by group, topic id and partition.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Key {
    pub(crate) group: GroupId,
    pub(crate) topic: Uuid,
    pub(crate) partition: i32,
}

/// A share-partition in memory, with the topic name its state is stored under.
///
/// There is one copy of a share-partition in memory at a time, and only the one in the table changes: a copy let go of
/// (its group's offsets altered or deleted, its topic deleted, its group gone from the broker) is retired under its own
/// lock, so a request that found it before refuses its change instead of storing it over what replaced it.
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) topic: TopicName,
    pub(crate) partition: PartitionId,
    part: Mutex<SharePartition>,
    /// Let go of: changes nothing again (set and read under `part`'s lock).
    retired: AtomicBool,
}

impl Held {
    pub(crate) fn new(topic: TopicName, partition: PartitionId, part: SharePartition) -> Self {
        Self {
            topic,
            partition,
            part: Mutex::new(part),
            retired: AtomicBool::new(false),
        }
    }

    /// The share-partition, locked: never held across an `.await`.
    pub(crate) fn lock(&self) -> MutexGuard<'_, SharePartition> {
        self.part.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this copy has been let go of. Ask with the lock held.
    pub(crate) fn retired(&self) -> bool {
        self.retired.load(Ordering::Relaxed)
    }

    /// Lets go of this copy, once a change under way (its store included) is over.
    fn retire(&self) {
        let part = self.lock();
        self.retired.store(true, Ordering::Relaxed);
        drop(part);
    }
}

/// The share-partitions in memory, the share sessions, and the lock alarm.
#[derive(Debug)]
pub(crate) struct Shares {
    parts: Mutex<HashMap<Key, Arc<Held>>>,
    /// Moved, with `parts` locked, each time copies are let go of: a copy read from the store before is not put in.
    resets: AtomicU64,
    sessions: Mutex<Sessions>,
    /// The soonest an acquisition lock runs out.
    pub(crate) alarm: Alarm,
    /// Moved on each change that may let a waiting share fetch acquire something: records made available again, a start
    /// that moved.
    changed: watch::Sender<u64>,
}

impl Shares {
    #[must_use]
    pub(crate) fn new(most_sessions: usize) -> Self {
        Self {
            parts: Mutex::new(HashMap::new()),
            resets: AtomicU64::new(0),
            sessions: Mutex::new(Sessions::new(most_sessions)),
            alarm: Alarm::unset(),
            changed: watch::channel(0).0,
        }
    }

    fn table(&self) -> MutexGuard<'_, HashMap<Key, Arc<Held>>> {
        self.parts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The session cache, locked: never held across an `.await`.
    pub(crate) fn sessions(&self) -> MutexGuard<'_, Sessions> {
        self.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn get(&self, key: &Key) -> Option<Arc<Held>> {
        self.table().get(key).cloned()
    }

    /// Where the resets are, to be given to [`Self::insert`]: read before the store is.
    pub(crate) fn resets(&self) -> u64 {
        self.resets.load(Ordering::SeqCst)
    }

    /// Puts a share-partition read from the store in memory, unless another request did meanwhile (that one is kept).
    /// `None`: copies were let go of since `seen` (from [`Self::resets`], read before the store was), so what was read
    /// may be out of date: read it again.
    pub(crate) fn insert(&self, key: Key, held: Held, seen: u64) -> Option<Arc<Held>> {
        let mut table = self.table();
        if self.resets.load(Ordering::SeqCst) != seen {
            return None;
        }
        Some(Arc::clone(
            table.entry(key).or_insert_with(|| Arc::new(held)),
        ))
    }

    /// Every share-partition in memory.
    pub(crate) fn all(&self) -> Vec<(Key, Arc<Held>)> {
        self.table()
            .iter()
            .map(|(k, h)| (k.clone(), Arc::clone(h)))
            .collect()
    }

    /// Lets go of a group's share-partitions (of the topics named, or all): they are read again from the store when next
    /// fetched.
    pub(crate) fn forget(&self, group: &GroupId, topics: Option<&[Uuid]>) {
        self.reset(group, topics, || ());
    }

    /// Lets go of a group's share-partitions (of the topics named, or all) and changes their stored state with `write`, as
    /// one step: no copy in memory stores anything after `write`, and none read from the store before it is put in.
    pub(crate) fn reset<R>(
        &self,
        group: &GroupId,
        topics: Option<&[Uuid]>,
        write: impl FnOnce() -> R,
    ) -> R {
        let of = |k: &Key| k.group == *group && topics.is_none_or(|t| t.contains(&k.topic));
        self.retire(of, write)
    }

    /// Lets go of every share-partition of a topic that is gone.
    pub(crate) fn forget_topic(&self, topic: Uuid) {
        self.retire(|k| k.topic == topic, || ());
    }

    fn retire<R>(&self, of: impl Fn(&Key) -> bool, write: impl FnOnce() -> R) -> R {
        let mut table = self.table();
        let keys: Vec<Key> = table.keys().filter(|k| of(k)).cloned().collect();
        for key in keys {
            if let Some(held) = table.remove(&key) {
                held.retire();
            }
        }
        self.resets.fetch_add(1, Ordering::SeqCst);
        let written = write();
        drop(table);
        written
    }

    /// Something may be acquirable now that was not.
    pub(crate) fn notify(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// What a waiting share fetch watches.
    pub(crate) fn watch(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }
}

#[cfg(test)]
mod tests;
