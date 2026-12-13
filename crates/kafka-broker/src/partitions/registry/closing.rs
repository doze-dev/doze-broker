//! Closing partitions: to keep within the limit, to remove a topic's files, and at a stop.

use std::collections::HashMap;
use std::sync::Arc;

use kafka_storage::Trust;
use kafka_storage::fs::Fs;
use kafka_wire::ids::{PartitionId, TopicId};
use tokio::task::JoinSet;

use super::{Entry, Key, Partition, Partitions};

/// A partition's close, in progress: ends, and wakes whoever waits to open it again, however it is left.
struct Closing<'a, F: Fs> {
    partitions: &'a Partitions<F>,
    key: Key,
}

impl<F: Fs> Drop for Closing<'_, F> {
    fn drop(&mut self) {
        self.partitions.registry().closing.remove(&self.key);
        self.partitions.closing_done.notify_waiters();
    }
}

impl<F: Fs> Partitions<F> {
    /// Pretends the partition at `key` is being closed, until the returned value is dropped.
    #[cfg(test)]
    pub(in crate::partitions) fn pretend_closing(&self, key: Key) -> impl Drop + '_ {
        self.registry().closing.insert(key);
        Closing {
            partitions: self,
            key,
        }
    }

    /// Closes a partition that was opened for a topic that has gone, and forgets it. Marked as closing meanwhile, like
    /// every close, so that nothing opens its files again before the close is over.
    pub(super) async fn discard(&self, key: Key) {
        let partition = {
            let mut registry = self.registry();
            let partition = registry
                .open
                .remove(&key)
                .and_then(|e| e.slot.get().cloned());
            if partition.is_some() {
                registry.closing.insert(key);
            }
            partition
        };
        if let Some(partition) = partition {
            let done = Closing {
                partitions: self,
                key,
            };
            // Its files are about to go or belong to nobody: whether the flush worked says nothing to keep.
            partition.close().await;
            drop(done);
        }
    }

    /// Closes the partition if nothing holds it: one opened only to look at (by the cleaner) is not left open, so that a
    /// broker with many compacted partitions holds nothing for them between rounds.
    pub(crate) async fn release_if_idle(&self, topic: TopicId, partition: PartitionId) {
        let key = (topic, partition);
        let victim = {
            let mut registry = self.registry();
            let idle = !registry.closing.contains(&key)
                && registry
                    .open
                    .get(&key)
                    .and_then(|e| e.slot.get())
                    .is_some_and(|p| Arc::strong_count(p) == 1);
            if !idle {
                return;
            }
            let Some(e) = registry.open.remove(&key) else {
                return;
            };
            let Some(p) = e.slot.get() else {
                return;
            };
            // Not vouched for until the close says so, as when the limits close a partition.
            registry.closed.insert(e.name.clone(), Trust::Unvouched);
            registry.closing.insert(key);
            (e.name.clone(), Arc::clone(p))
        };
        let (name, partition) = victim;
        let done = Closing {
            partitions: self,
            key,
        };
        if partition.close().await {
            self.registry().closed.insert(name, Trust::Vouched);
        }
        drop(done);
    }

    /// Closes every open partition that nothing has asked for in `quiet` and that nothing holds (a fetch waiting on it, a
    /// request in the middle of using it), each flushed first. Says when the next of those still open will have been quiet
    /// that long, if any is open: the time to look again.
    pub(crate) async fn close_quiet(
        &self,
        quiet: std::time::Duration,
    ) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        let (victims, next) = {
            let mut registry = self.registry();
            let mut next: Option<tokio::time::Instant> = None;
            let mut take = Vec::new();
            for (k, e) in &registry.open {
                let Some(p) = e.slot.get() else { continue };
                let due = e.used_at + quiet;
                if due <= now && Arc::strong_count(p) == 1 && !registry.closing.contains(k) {
                    take.push(*k);
                } else {
                    // Held now: looked at again a quiet period from now, when it may have been let go.
                    let at = if due <= now { now + quiet } else { due };
                    next = Some(next.map_or(at, |n| n.min(at)));
                }
            }
            let mut victims = Vec::new();
            for k in take {
                if let Some(e) = registry.open.remove(&k)
                    && let Some(p) = e.slot.get()
                {
                    registry.closed.insert(e.name.clone(), Trust::Unvouched);
                    registry.closing.insert(k);
                    victims.push((k, e.name, Arc::clone(p)));
                }
            }
            (victims, next)
        };
        let work: Vec<_> = victims
            .into_iter()
            .map(|(key, name, partition)| {
                (
                    Closing {
                        partitions: self,
                        key,
                    },
                    name,
                    partition,
                )
            })
            .collect();
        for (done, name, partition) in work {
            if partition.close().await {
                self.registry().closed.insert(name, Trust::Vouched);
            }
            drop(done);
        }
        next
    }

    /// Closes the partitions over the limits (how many are open, and how many files they hold open between them), least
    /// recently used first, except `keep` and any that something holds.
    pub(super) async fn evict(&self, keep: Key) {
        let (max, budget) = (
            self.config.max_open_partitions,
            self.config.max_open_descriptors,
        );
        if max == 0 && budget == 0 {
            return;
        }
        let victims = self.pick_victims(keep, (max, budget));
        // Every guard exists before the first close begins, so that dropping this future part way releases them all.
        let work: Vec<_> = victims
            .into_iter()
            .map(|(key, name, partition)| {
                (
                    Closing {
                        partitions: self,
                        key,
                    },
                    name,
                    partition,
                )
            })
            .collect();
        for (done, name, partition) in work {
            if partition.close().await {
                self.registry().closed.insert(name, Trust::Vouched);
            }
            drop(done);
        }
    }

    /// Takes out of the registry the partitions to close, least recently used first, until the limits `(most partitions, most
    /// files)` are met or only the busy ones are left; they are marked as closing.
    fn pick_victims(
        &self,
        keep: Key,
        (max, budget): (usize, usize),
    ) -> Vec<(Key, String, Arc<Partition<F>>)> {
        let mut registry = self.registry();
        let opened = || {
            registry
                .open
                .values()
                .filter_map(|e| e.slot.get())
                .map(|p| p.descriptors())
        };
        let (mut open, mut held) = (opened().count(), opened().sum::<usize>());
        let over =
            |open: usize, held: usize| (max != 0 && open > max) || (budget != 0 && held > budget);
        if !over(open, held) {
            return Vec::new();
        }
        let mut idle: Vec<_> = registry
            .open
            .iter()
            .filter(|(k, e)| **k != keep && e.slot.get().is_some_and(|p| Arc::strong_count(p) == 1))
            .map(|(k, e)| (e.used, *k))
            .collect();
        idle.sort_unstable();
        // The least recently used go until both limits are met (or nothing idle is left to close).
        let mut take: Vec<Key> = Vec::new();
        for (_, k) in idle {
            if !over(open, held) {
                break;
            }
            if let Some(p) = registry.open.get(&k).and_then(|e| e.slot.get()) {
                open -= 1;
                held = held.saturating_sub(p.descriptors());
                take.push(k);
            }
        }
        let mut victims = Vec::new();
        for k in take {
            if let Some(e) = registry.open.remove(&k)
                && let Some(p) = e.slot.get()
            {
                // Not vouched for until the close says so: if this future is dropped half way (a stop), the
                // partition's files are not known to be whole.
                registry.closed.insert(e.name.clone(), Trust::Unvouched);
                registry.closing.insert(k);
                victims.push((k, e.name, Arc::clone(p)));
            }
        }
        victims
    }

    /// Closes every open partition of `topic`, each after it has flushed, so that its files can be removed. Each is marked
    /// as closing until its close is over.
    pub(crate) async fn close_topic(&self, topic: TopicId) {
        let entries: Vec<(Key, Entry<F>)> = {
            let mut registry = self.registry();
            let keys: Vec<_> = registry
                .open
                .keys()
                .filter(|(t, _)| *t == topic)
                .copied()
                .collect();
            let entries: Vec<_> = keys
                .iter()
                .filter_map(|k| Some((*k, registry.open.remove(k)?)))
                .collect();
            // The directories are about to go: what was known of them goes too.
            for (k, e) in &entries {
                registry.closed.remove(&e.name);
                registry.closing.insert(*k);
            }
            registry.upkeep.retain(|(t, _), _| *t != topic);
            entries
        };
        // Every guard exists before the first close begins, so that dropping this future part way releases them all.
        let work: Vec<_> = entries
            .into_iter()
            .map(|(key, e)| {
                (
                    Closing {
                        partitions: self,
                        key,
                    },
                    e,
                )
            })
            .collect();
        for (done, e) in work {
            if let Some(partition) = e.slot.get() {
                // The files go next: whether the flush worked says nothing to keep.
                partition.close().await;
            }
            drop(done);
        }
    }

    /// Stops the registry and closes every open partition after it has flushed, and says, for each partition this run
    /// opened, whether its last close left files the next start can trust. A partition this run never opened is not in
    /// the answer. From here on nothing opens (`get` answers that the broker is stopping); an open already under way is
    /// waited for and its partition closed with the rest. A second call finds nothing open and answers what the first
    /// left.
    pub(crate) async fn close_all(&self) -> HashMap<String, Trust> {
        let entries: Vec<Entry<F>> = {
            let mut registry = self.registry();
            registry.stopping = true;
            registry.open.drain().map(|(_, e)| e).collect()
        };
        let mut closing = JoinSet::new();
        for e in entries {
            closing.spawn(async move {
                // Filled, or filled by the open under way (waited for); an open that fails leaves nothing to close.
                let partition = e
                    .slot
                    .get_or_try_init(|| async { Err(super::stopped()) })
                    .await
                    .ok()?;
                let trust = if partition.close().await {
                    Trust::Vouched
                } else {
                    Trust::Unvouched
                };
                Some((e.name, trust))
            });
        }
        let mut verdicts: HashMap<String, Trust> = self.registry().closed.clone();
        while let Some(done) = closing.join_next().await {
            // A close that panicked is a partition nobody can vouch for; its name went with it, and the directories
            // the last stop did not vouch for stay unvouched.
            if let Ok(Some((name, trust))) = done {
                verdicts.insert(name.clone(), trust);
                self.registry().closed.insert(name, trust);
            }
        }
        verdicts
    }
}

#[cfg(test)]
mod tests;
