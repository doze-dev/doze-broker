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
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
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
/// lock, so a request that found it before refuses its change instead of storing it over what replaced it. The lock
/// hands out the share-partition only while the copy is the one in the table, so no path can forget to ask.
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) topic: TopicName,
    pub(crate) partition: PartitionId,
    copy: Mutex<Copy>,
}

/// What the lock of a [`Held`] guards.
#[derive(Debug)]
struct Copy {
    part: SharePartition,
    /// Let go of: changes nothing again.
    retired: bool,
    /// The start was worked out when this copy was read (the store had none) and the store does not have it yet.
    start_unstored: bool,
}

/// A share-partition that is the copy in the table, locked.
pub(crate) struct Live<'a>(MutexGuard<'a, Copy>);

impl Deref for Live<'_> {
    type Target = SharePartition;
    fn deref(&self) -> &SharePartition {
        &self.0.part
    }
}

impl DerefMut for Live<'_> {
    fn deref_mut(&mut self) -> &mut SharePartition {
        &mut self.0.part
    }
}

impl Live<'_> {
    /// Whether the start this copy runs from was worked out in memory and is not in the store.
    pub(crate) fn start_unstored(&self) -> bool {
        self.0.start_unstored
    }

    /// The store has this copy's start, as part of a state it was just given.
    pub(crate) fn start_stored(&mut self) {
        self.0.start_unstored = false;
    }
}

impl Held {
    /// A copy read from the store. `start_unstored`: the store had no start and this one was worked out now.
    pub(crate) fn new(
        topic: TopicName,
        partition: PartitionId,
        part: SharePartition,
        start_unstored: bool,
    ) -> Self {
        Self {
            topic,
            partition,
            copy: Mutex::new(Copy {
                part,
                retired: false,
                start_unstored,
            }),
        }
    }

    /// The share-partition, locked: never held across an `.await`. `None`: this copy has been let go of, and what
    /// replaced it (in the store, and the next copy read from it) is not to be read from or written over through it.
    pub(crate) fn lock(&self) -> Option<Live<'_>> {
        let copy = self.copy.lock().unwrap_or_else(PoisonError::into_inner);
        (!copy.retired).then_some(Live(copy))
    }

    /// Lets go of this copy, once a change under way (its store included) is over.
    fn retire(&self) {
        self.copy
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retired = true;
    }
}

/// The share-partitions in memory, the share sessions, and the lock alarm.
#[derive(Debug)]
pub(crate) struct Shares {
    parts: Mutex<HashMap<Key, Arc<Held>>>,
    /// Moved, with `parts` locked, as copies are let go of and again once the write that goes with it is over: a copy
    /// read from the store before that write ended is not put in.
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

    /// Lets go of a group's share-partitions if no share session of the group is open on the broker: they are read again
    /// from the store when next fetched.
    ///
    /// The sessions are looked at and let go of before the copies are: letting go of a copy waits for its lock, which a
    /// change holds across its store write, and the sessions' lock is every group's. A session opened for the group in
    /// between can so have a copy it has just fetched from let go of under it; what it acquired from that copy is
    /// handed out again by the next, and delivered twice.
    pub(crate) fn forget_unless_in_session(&self, group: &GroupId) {
        let none_open = self.sessions().of_group(group) == 0;
        if none_open {
            self.reset(group, None, || ());
        }
    }

    /// The share-partitions of a group that are in memory.
    pub(crate) fn of_group(&self, group: &GroupId) -> Vec<Arc<Held>> {
        self.table()
            .iter()
            .filter(|(k, _)| k.group == *group)
            .map(|(_, h)| Arc::clone(h))
            .collect()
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
        // Moved on both sides of the write: a reader that looked here before the write, or while it ran, may have read
        // the store as it was, and must read it again.
        self.resets.fetch_add(1, Ordering::SeqCst);
        let written = write();
        self.resets.fetch_add(1, Ordering::SeqCst);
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
