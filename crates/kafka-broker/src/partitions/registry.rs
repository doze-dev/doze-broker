//! The registry of open partitions, and the limit on how many stay open.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use kafka_meta::{MetaStore, Topic};
use kafka_storage::fs::Fs;
use kafka_storage::marker::StopState;
use kafka_storage::topic_dirs::partition_dir;
use kafka_storage::{LogConfig, PartitionLog, StorageError, Trust};
use kafka_wire::ids::{PartitionId, TopicId};
use tokio::sync::{OnceCell, mpsc};

mod closing;
mod reconfigure;

use super::{Partition, QUEUE, Upkeep, actor};
use crate::data_notes::DamageNotes;
use crate::txn_index::TxnIndex;
use crate::{Config, blocking, topic_config};

type Slot<F> = Arc<OnceCell<Arc<Partition<F>>>>;
type Key = (TopicId, PartitionId);

/// An open partition's place in the registry.
#[derive(Debug)]
struct Entry<F: Fs> {
    /// The name of its directory.
    name: String,
    slot: Slot<F>,
    /// When it was last asked for: a count that goes up with every request, so that the least recent is the least.
    used: u64,
    /// And when that was, for closing it once it has been quiet for `Config::partition_idle_close`.
    used_at: tokio::time::Instant,
}

/// What `Partitions::find` found.
enum Found<'a, F: Fs> {
    /// Open, and held.
    Open(Arc<Partition<F>>),
    /// Being closed: wait for that to be over.
    Closing(tokio::sync::futures::Notified<'a>),
    /// Not open yet; the slot to open it in.
    Unopened(Slot<F>),
    /// The broker is stopping: nothing opens any more.
    Stopped,
}

#[derive(Debug)]
struct Registry<F: Fs> {
    open: HashMap<Key, Entry<F>>,
    clock: u64,
    /// What this run knows of a partition it has closed: flushed whole (so the next open can trust it) or not.
    closed: HashMap<String, Trust>,
    /// Partitions being closed now. Not opened again until the close is over, or two logs would be on the same files.
    closing: HashSet<Key>,
    /// What the background chores last learnt of each partition they have looked at, open or not (see [`Upkeep`]).
    upkeep: HashMap<Key, Arc<Upkeep>>,
    /// The broker is stopping (`close_all` has begun): no partition is opened again, or a log could be left open on
    /// files the stop is closing.
    stopping: bool,
}

/// Every partition that has been opened, by topic id (so a topic deleted and made again is not the old one) and
/// number. At most `max_open` stay open: one over the limit closes the least recently used that nothing is using,
/// after flushing it, and it opens again when it is next asked for. That bounds the descriptors and memory a broker
/// with thousands of partitions needs to the ones in use.
#[derive(Debug)]
pub(crate) struct Partitions<F: Fs> {
    fs: F,
    config: Config,
    defaults: crate::Live,
    registry: Mutex<Registry<F>>,
    /// What the last stop vouched for.
    stop: StopState,
    /// Woken when a partition has finished closing.
    closing_done: tokio::sync::Notify,
    /// Which topics there are now: a partition is opened only for the topic that has its name at the time.
    meta: Arc<MetaStore>,
    /// Rung when a partition is opened, for the task that closes quiet ones (which waits on nothing while none is open).
    opened: Arc<tokio::sync::Notify>,
    /// Counts the rounds of reconfiguration ([`Self::reconfigure`]). Read before an open reads its topic's config, and
    /// compared after the open: a change that came meanwhile, which the reconfiguration could not hand to a partition
    /// still opening, is handed to it then.
    config_round: std::sync::atomic::AtomicU64,
    /// The partitions a failed flush has taken offline, kept by their writers ([`super::offline`]).
    offline: super::offline::Set,
    /// Where damage found in a partition's log is said.
    notes: crate::data_notes::Notes,
}

impl<F: Fs> Drop for Partitions<F> {
    /// The broker is going: the task that closes quiet partitions, if it is waiting with none open, wakes and ends.
    fn drop(&mut self) {
        self.opened.notify_one();
    }
}

impl<F: Fs> Partitions<F> {
    pub(crate) fn new(
        fs: F,
        config: Config,
        defaults: crate::Live,
        stop: StopState,
        meta: Arc<MetaStore>,
        notes: crate::data_notes::Notes,
    ) -> Self {
        Self {
            fs,
            config,
            defaults,
            meta,
            closing_done: tokio::sync::Notify::new(),
            opened: Arc::default(),
            config_round: std::sync::atomic::AtomicU64::new(0),
            offline: super::offline::set(),
            notes,
            registry: Mutex::new(Registry {
                open: HashMap::new(),
                clock: 0,
                closed: HashMap::new(),
                closing: HashSet::new(),
                upkeep: HashMap::new(),
                stopping: false,
            }),
            stop,
        }
    }

    fn registry(&self) -> std::sync::MutexGuard<'_, Registry<F>> {
        self.registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The bell rung when a partition is opened.
    pub(crate) fn opened_bell(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.opened)
    }

    /// The partitions a failed flush has taken offline, told on each change.
    pub(crate) fn offline(&self) -> tokio::sync::watch::Receiver<super::offline::Offline> {
        self.offline.subscribe()
    }

    /// The partition's count of changes and the chores' verdicts on it, made if there are none yet.
    pub(crate) fn upkeep(&self, topic: TopicId, partition: PartitionId) -> Arc<Upkeep> {
        Arc::clone(
            self.registry()
                .upkeep
                .entry((topic, partition))
                .or_default(),
        )
    }

    /// When retention could next take something from the partition, as its last pass judged, if nothing has changed it since.
    /// Asks nothing of the partition and makes no entry for it.
    pub(crate) fn retention_due(&self, topic: TopicId, partition: PartitionId) -> Option<i64> {
        self.registry()
            .upkeep
            .get(&(topic, partition))
            .and_then(|u| u.due(super::Chore::Retain))
    }

    /// Whether the partition has its files open now.
    pub(crate) fn is_open(&self, topic: TopicId, partition: PartitionId) -> bool {
        self.registry()
            .open
            .get(&(topic, partition))
            .is_some_and(|e| e.slot.get().is_some())
    }

    /// The partition if it is open now; nothing is opened, and it is not counted as used (so looking at it does not
    /// keep it from being closed).
    #[cfg(feature = "inspect")]
    pub(crate) fn peek(&self, topic: TopicId, partition: PartitionId) -> Option<Arc<Partition<F>>> {
        self.registry()
            .open
            .get(&(topic, partition))
            .and_then(|e| e.slot.get().cloned())
    }

    /// How many partitions are open now.
    pub(crate) fn open_count(&self) -> usize {
        self.registry()
            .open
            .values()
            .filter(|e| e.slot.get().is_some())
            .count()
    }

    /// The partition, opened if it is not yet. Two callers that arrive together share one open.
    ///
    /// # Errors
    /// The files cannot be opened.
    pub(crate) async fn get(
        &self,
        topic: &Topic,
        partition: PartitionId,
    ) -> Result<Arc<Partition<F>>, StorageError> {
        let key = (topic.id, partition);
        // A request that looked a topic up before it was deleted must not open it again: the directory is named for
        // the topic and may by now belong to a topic of the same name made since. Checked before the open, and after
        // it, since the delete can come between (it changes the metadata first and closes the partitions after).
        if !self.is_current(topic) {
            return Err(super::gone());
        }
        loop {
            let slot = match self.find(topic, partition) {
                Found::Open(open) => {
                    // An open that ended after a round began, by another caller: one compare when nothing changed.
                    self.catch_up(topic.id, &open).await;
                    return Ok(open);
                }
                Found::Closing(done) => {
                    done.await;
                    continue;
                }
                Found::Unopened(slot) => slot,
                Found::Stopped => return Err(stopped()),
            };
            slot.get_or_try_init(|| async { self.open_one(topic, partition) })
                .await?;
            // A stop that began during the open closes this partition itself (`close_all` waits for the open).
            if self.registry().stopping {
                return Err(stopped());
            }
            if !self.is_current(topic) {
                self.discard(key).await;
                return Err(super::gone());
            }
            self.evict(key).await;
        }
    }

    /// Where the partition stands, taken under the lock that eviction also takes, so that it cannot be closed between
    /// being found and being held. (No `await` here: the guard is not held across one.)
    fn find(&self, topic: &Topic, partition: PartitionId) -> Found<'_, F> {
        let key = (topic.id, partition);
        let mut registry = self.registry();
        if registry.stopping {
            return Found::Stopped;
        }
        if registry.closing.contains(&key) {
            // Made before the lock is let go, so that the wake-up cannot be missed.
            return Found::Closing(self.closing_done.notified());
        }
        registry.clock += 1;
        let tick = registry.clock;
        let entry = registry.open.entry(key).or_insert_with(|| Entry {
            name: format!("{}-{partition}", topic.name),
            slot: Slot::default(),
            used: 0,
            used_at: tokio::time::Instant::now(),
        });
        entry.used = tick;
        entry.used_at = tokio::time::Instant::now();
        match entry.slot.get() {
            Some(open) => Found::Open(Arc::clone(open)),
            None => Found::Unopened(Arc::clone(&entry.slot)),
        }
    }

    /// Whether `topic` is still the topic with its name.
    fn is_current(&self, topic: &Topic) -> bool {
        self.meta
            .topic(&topic.name)
            .is_some_and(|t| t.id == topic.id)
    }

    /// The partition, unless it has never been written to: a partition that is not open and whose directory is empty
    /// is not opened (opening makes its first segment, and so a flush), because a listing of the offsets of
    /// thousands of new partitions would otherwise open each one.
    ///
    /// # Errors
    /// The directory cannot be listed, or the files cannot be opened.
    pub(crate) async fn get_unless_empty(
        &self,
        topic: &Topic,
        partition: PartitionId,
    ) -> Result<Option<Arc<Partition<F>>>, StorageError> {
        if !self.is_open(topic.id, partition) {
            let dir = partition_dir(&self.config.data_dir, &topic.name, partition);
            if empty_dir(blocking::run(|| self.fs.list_dir(&dir)))? {
                return Ok(None);
            }
        }
        self.get(topic, partition).await.map(Some)
    }

    /// [`Self::get_unless_empty`] for a background chore: the directory is listed on the blocking pool, so that a sweep does
    /// not take a worker away from the connections (`blocking::run` would hand the worker's tasks to a thread started for
    /// the purpose, which then lingers).
    ///
    /// # Errors
    /// As [`Self::get_unless_empty`].
    pub(crate) async fn get_unless_empty_in_background(
        &self,
        topic: &Topic,
        partition: PartitionId,
    ) -> Result<Option<Arc<Partition<F>>>, StorageError> {
        if !self.is_open(topic.id, partition) {
            let dir = partition_dir(&self.config.data_dir, &topic.name, partition);
            let fs = self.fs.clone();
            let listed = blocking::in_background(move || fs.list_dir(&dir)).await;
            if empty_dir(listed)? {
                return Ok(None);
            }
        }
        self.get(topic, partition).await.map(Some)
    }

    /// Opens the partition with its topic's config as the registry holds it now, not as the caller's copy of the topic
    /// had it (which may be from before an AlterConfigs). The round is read first, so a change after the read is seen
    /// by [`Self::catch_up`].
    fn open_one(
        &self,
        topic: &Topic,
        partition: PartitionId,
    ) -> Result<Arc<Partition<F>>, StorageError> {
        // An open that begins once the stop has (its `close_all` found the slot empty, and took it) opens nothing: one
        // that began before is waited for by the stop, which closes what it opened.
        if self.registry().stopping {
            return Err(stopped());
        }
        let round = self.config_round.load(std::sync::atomic::Ordering::SeqCst);
        let Some(log_config) = self.config_now(topic.id) else {
            return Err(super::gone());
        };
        let dir = partition_dir(&self.config.data_dir, &topic.name, partition);
        // Closed by this run: flushed whole, or not. Otherwise the last stop vouches for the files, or does not.
        let name = format!("{}-{partition}", topic.name);
        let trust = self
            .registry()
            .closed
            .get(&name)
            .copied()
            .unwrap_or_else(|| self.stop.trust(&name));
        let mut log =
            blocking::run(|| PartitionLog::open(self.fs.clone(), dir, log_config, trust))?;
        let damage = DamageNotes {
            notes: self.notes.clone(),
            topic: topic.name.as_str().to_owned(),
            partition: partition.get(),
        };
        damage.tell(log.damage());
        // A log that holds transactions is read once, now, for the open and aborted ones; one that does not is not read.
        let index = if log.holds_transactions() {
            blocking::run(|| {
                let mut index =
                    actor::mending(&mut log, &damage, |log| actor::read_index(&log.reader()))?;
                let at = (topic.name.as_str(), partition.get());
                super::orphans::end(&mut log, &mut index, &self.meta, at);
                Ok::<_, StorageError>(index)
            })?
        } else {
            TxnIndex::default()
        };
        let reader = log.reader();
        let txns = actor::shared(index);
        self.opened.notify_one();
        let (commands, queue) = mpsc::channel(QUEUE);
        let ties = actor::Ties {
            txns: Arc::clone(&txns),
            upkeep: self.upkeep(topic.id, partition),
            config_round: round,
            offline: super::offline::Mark::new(
                &self.offline,
                (topic.id, partition),
                topic.name.as_str(),
            ),
            damage,
        };
        tokio::spawn(actor::run(log, queue, self.config.fsync_interval, ties));
        Ok(Arc::new(Partition {
            reader,
            commands,
            txns,
            config_round: std::sync::atomic::AtomicU64::new(round),
        }))
    }

    /// The log config of the topic with id `topic` as the registry and the broker's defaults hold them now; `None`: the
    /// topic has gone.
    fn config_now(&self, topic: TopicId) -> Option<LogConfig> {
        let topic = self.meta.topic_by_id(topic)?;
        Some(topic_config::log_config(
            &self.defaults.get(),
            &topic.config,
        ))
    }
}

/// What a request for a partition is told once the broker has begun to stop.
fn stopped() -> StorageError {
    StorageError::Offline {
        cause: "the broker is stopping".into(),
    }
}

/// Whether a listing found the directory empty (or not there).
fn empty_dir<T>(listed: std::io::Result<Vec<T>>) -> Result<bool, StorageError> {
    match listed {
        Ok(entries) => Ok(entries.is_empty()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(source) => Err(StorageError::Io {
            doing: "listing a partition directory",
            source,
        }),
    }
}

#[cfg(test)]
impl<F: Fs> Partitions<F> {
    pub(super) fn len(&self) -> usize {
        self.registry()
            .open
            .values()
            .filter(|e| e.slot.get().is_some())
            .count()
    }
}
