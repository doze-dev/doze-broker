//! The partitions whose writes a failed flush has stopped, for whoever needs to tell someone (the doze module's health
//! report). Each open partition's writer holds a [`Mark`]: it adds the partition when its log goes offline and takes it
//! away when the writer ends (a close to make room, a quiet close, a deleted topic, a stop). A partition opened again
//! reads its files afresh and takes writes, so it is not offline any more.
//!
//! Nothing here wakes or polls: the set changes only in the writer's own step, and a reader waits on the watch.

use std::collections::BTreeMap;

use kafka_storage::PartitionLog;
use kafka_storage::fs::Fs;
use kafka_wire::ids::{PartitionId, TopicId};
use tokio::sync::watch;

/// One partition that takes no more writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflinePartition {
    pub topic: String,
    pub partition: i32,
    /// What failed, as the log says it: "flushing the active segment: Input/output error (os error 5)".
    pub cause: String,
}

/// Every offline partition now, by topic id (a topic deleted and made again is not the old one) and number.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Offline {
    by_key: BTreeMap<(TopicId, PartitionId), OfflinePartition>,
}

impl Offline {
    /// The offline partitions, by topic name and then number.
    #[must_use]
    pub fn partitions(&self) -> Vec<&OfflinePartition> {
        let mut out: Vec<&OfflinePartition> = self.by_key.values().collect();
        out.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
        out
    }

    /// Whether no partition is offline.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }
}

/// The broker's set, written by the writers' marks.
pub(crate) type Set = watch::Sender<Offline>;

/// A new, empty set.
pub(crate) fn set() -> Set {
    watch::Sender::new(Offline::default())
}

/// One partition writer's place in the set.
#[derive(Debug)]
pub(crate) struct Mark {
    set: Set,
    key: (TopicId, PartitionId),
    topic: String,
    /// Whether this partition is in the set.
    said: bool,
}

impl Mark {
    pub(crate) fn new(set: &Set, key: (TopicId, PartitionId), topic: &str) -> Mark {
        Mark {
            set: set.clone(),
            key,
            topic: topic.to_owned(),
            said: false,
        }
    }

    /// Adds the partition when its log has gone offline since the last look. A log never comes back online while
    /// its writer runs, so once said it stays until the writer ends.
    pub(crate) fn look<F: Fs>(&mut self, log: &PartitionLog<F>) {
        if self.said || !log.is_offline() {
            return;
        }
        self.said = true;
        let cause = log.reader().offline_cause().unwrap_or_default();
        let entry = OfflinePartition {
            topic: self.topic.clone(),
            partition: self.key.1.get(),
            cause,
        };
        let key = self.key;
        self.set.send_modify(|s| {
            s.by_key.insert(key, entry);
        });
    }
}

impl Drop for Mark {
    /// The writer has ended: the partition is closed, and the next open reads its files again.
    fn drop(&mut self) {
        if self.said {
            let key = self.key;
            self.set
                .send_if_modified(|s| s.by_key.remove(&key).is_some());
        }
    }
}
