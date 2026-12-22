//! The broker's side of the share-partitions: finding one (from memory or the store), making the states of a group's new
//! partitions, and changing one under its lock with the change stored before it counts.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use kafka_meta::{ShareState, Topic};
use kafka_storage::fs::Fs;
use kafka_wire::ResponseError as E;
use kafka_wire::ids::{GroupId, PartitionId, TimestampMs, TopicName};

use super::partition::{AckError, Acked, Limits, SharePartition};
use super::{Held, Key};
use crate::group_configs::{Reset, ShareSettings};
use crate::{Broker, blocking};

/// Why a share-partition cannot be had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Unloaded {
    /// The group never made it (Kafka: "Read operation on uninitialized share partition not allowed.").
    Uninitialized,
    /// The store or the log could not be read.
    Storage,
}

impl Unloaded {
    pub(crate) fn code(&self) -> E {
        match self {
            Self::Uninitialized => E::UnknownServerError,
            Self::Storage => E::KafkaStorageError,
        }
    }
}

/// The limits a share-partition of a group with these settings is held to.
#[must_use]
pub(crate) fn limits_of(s: &ShareSettings) -> Limits {
    Limits {
        max_delivery: i32::try_from(s.delivery_limit).unwrap_or(i32::MAX),
        max_in_flight: s.record_locks,
        lock_ms: s.lock_ms,
        renew: s.renew,
    }
}

impl<F: Fs> Broker<F> {
    /// What a share group runs by: its configs where set, else the broker's defaults.
    pub(crate) fn share_settings(&self, group: &GroupId) -> ShareSettings {
        self.group_configs.settings(group)
    }

    /// The share-partition of `group` for one partition of `topic`, from memory, else from the store (Kafka's
    /// `maybeInitialize`): a start not yet set is set now, by the group's `share.auto.offset.reset`.
    pub(crate) async fn share_partition(
        &self,
        group: &GroupId,
        topic: &Topic,
        partition: PartitionId,
    ) -> Result<Arc<Held>, Unloaded> {
        let key = Key {
            group: group.clone(),
            topic: topic.id.to_uuid(),
            partition: partition.get(),
        };
        loop {
            if let Some(held) = self.shares.get(&key) {
                return Ok(held);
            }
            let seen = self.shares.resets();
            let (part, start_unstored) = self.load_share(group, topic, partition).await?;
            let held = Held::new(topic.name.clone(), partition, part, start_unstored);
            // Let go of while it was read: read again.
            if let Some(held) = self.shares.insert(key.clone(), held, seen) {
                return Ok(held);
            }
        }
    }

    /// A share-partition as the store has it, and whether its start had to be worked out because the store had none.
    /// Like Kafka, the start worked out is not written now: it is written with the first change, and when the copy is
    /// let go of with the broker still running or stopping cleanly (`keep_share_starts`), which Kafka, keeping its copy
    /// for as long as it leads the partition, has no need of.
    async fn load_share(
        &self,
        group: &GroupId,
        topic: &Topic,
        partition: PartitionId,
    ) -> Result<(SharePartition, bool), Unloaded> {
        let stored = blocking::run(|| self.meta.share_state(group, &topic.name, partition))
            .map_err(|e| {
                tracing::error!(%group, topic = %topic.name, error = %e, "a share-partition's state could not be read");
                Unloaded::Storage
            })?
            .ok_or(Unloaded::Uninitialized)?;
        if stored.start_offset < 0 {
            let start = self
                .reset_start(topic, partition, self.share_settings(group).reset)
                .await?;
            Ok((SharePartition::new(start, stored.state_epoch), true))
        } else {
            let part = SharePartition::restore(&stored).map_err(|e| {
                tracing::error!(%group, topic = %topic.name, why = e.0, "a share-partition's stored state is not usable");
                Unloaded::Storage
            })?;
            Ok((part, false))
        }
    }

    /// Where a share-partition with no start yet begins (Kafka's `startOffsetDuringInitialization`): the log's start, its
    /// end, or the first record no older than the duration (the end if every record is older: Kafka fails the
    /// share-partition with OFFSET_NOT_AVAILABLE until a newer record comes).
    async fn reset_start(
        &self,
        topic: &Topic,
        partition: PartitionId,
        reset: Reset,
    ) -> Result<i64, Unloaded> {
        let p = self.partitions.get(topic, partition).await.map_err(|e| {
            tracing::error!(topic = %topic.name, error = %e, "a share fetch could not open a partition");
            Unloaded::Storage
        })?;
        let reader = p.reader();
        Ok(match reset {
            Reset::Earliest => reader.start_offset().get(),
            Reset::Latest => reader.end_offset().get(),
            Reset::ByDuration(ms) => {
                let since = TimestampMs::from_wire(TimestampMs::now().get().saturating_sub(ms));
                blocking::run(|| reader.offset_for_timestamp(since))
                    .map_err(|_| Unloaded::Storage)?
                    .map_or_else(|| reader.end_offset().get(), |(o, _)| o.get())
            }
        })
    }

    /// Changes a share-partition with `change`, under its lock. A change that moved a record is stored before it counts;
    /// if the store refuses it, the share-partition is put back as it was (an acknowledgement, Kafka's rollback) or kept
    /// (`keep_unstored`: a lock that ran out, which Kafka keeps however its write went). Then the start moves past what is
    /// done with, the lock alarm is set, and waiting fetches are told if anything was made available.
    pub(crate) fn change_share(
        &self,
        group: &GroupId,
        held: &Held,
        keep_unstored: bool,
        change: impl FnOnce(&mut SharePartition) -> Result<Acked, AckError>,
    ) -> Result<Acked, AckError> {
        // A copy let go of: what replaced it (in the store, and the next copy read from it) is not to be written over.
        let Some(mut part) = held.lock() else {
            return Err(AckError {
                code: E::FencedStateEpoch,
                message: "The share-partition's state was reset: fetch again.".to_owned(),
            });
        };
        let before = part.clone();
        let acked = match change(&mut part) {
            Ok(acked) => acked,
            Err(e) => {
                *part = before;
                return Err(e);
            }
        };
        if acked.changed {
            let snapshot = part.snapshot();
            match self.store_share(group, held, &snapshot) {
                Ok(()) => part.start_stored(),
                Err(e) => {
                    tracing::error!(%group, topic = %held.topic, partition = held.partition.get(), error = %e.message, "a share-partition's state could not be stored");
                    if !keep_unstored {
                        *part = before;
                        return Err(e);
                    }
                }
            }
        }
        let start = part.start;
        part.advance();
        if let Some(at) = part.next_deadline() {
            self.shares.alarm.set(at);
        }
        if acked.released || part.start != start {
            self.shares.notify();
        }
        Ok(acked)
    }

    /// Writes one share-partition's state.
    fn store_share(
        &self,
        group: &GroupId,
        held: &Held,
        state: &ShareState,
    ) -> Result<(), AckError> {
        let stored = blocking::run(|| {
            self.meta
                .set_share_states(group, &[(&held.topic, held.partition, state)])
        });
        match stored {
            Ok(done) if done.first() == Some(&true) => Ok(()),
            Ok(_) => Err(AckError {
                code: E::UnknownTopicOrPartition,
                message: "This server does not host this topic-partition.".to_owned(),
            }),
            Err(e) => Err(AckError {
                code: E::KafkaStorageError,
                message: format!("The share-partition's state could not be stored: {e}"),
            }),
        }
    }

    /// Makes the share-partitions of `topics` that `group` has none of yet (Kafka's InitializeShareGroupState, which the
    /// group coordinator sends after a heartbeat that finds new ones): a topic the group has never read starts where its
    /// `share.auto.offset.reset` says when first fetched (start -1); a new partition of a topic it reads starts at 0.
    pub(crate) fn initialize_shares(&self, group: &GroupId, epoch: i32, topics: &BTreeSet<String>) {
        let have = match blocking::run(|| self.meta.share_states(group)) {
            Ok(have) => have,
            Err(e) => {
                tracing::error!(%group, error = %e, "a share group's states could not be read");
                return;
            }
        };
        let mut known: BTreeMap<TopicName, BTreeSet<i32>> = BTreeMap::new();
        for (t, p, _) in &have {
            known.entry(t.clone()).or_default().insert(p.get());
        }
        let mut new: Vec<(TopicName, PartitionId, ShareState)> = Vec::new();
        for name in topics {
            let Some(topic) = TopicName::parse(name)
                .ok()
                .and_then(|n| self.meta.topic(&n))
            else {
                continue;
            };
            let had = known.get(&topic.name);
            let start = if had.is_some() { 0 } else { -1 };
            for p in 0..topic.partitions.get() {
                if had.is_some_and(|ps| ps.contains(&p)) {
                    continue;
                }
                let Some(partition) = PartitionId::new(p) else {
                    continue;
                };
                new.push((
                    topic.name.clone(),
                    partition,
                    ShareState {
                        state_epoch: epoch,
                        start_offset: start,
                        batches: Vec::new(),
                    },
                ));
            }
        }
        if new.is_empty() {
            return;
        }
        let writes: Vec<kafka_meta::ShareStateWrite<'_>> =
            new.iter().map(|(t, p, s)| (t, *p, s)).collect();
        if let Err(e) = blocking::run(|| self.meta.set_share_states(group, &writes)) {
            tracing::error!(%group, error = %e, "a share group's new partitions could not be initialized");
        }
    }

    /// Lets go of what `member` holds in the share-partitions of its session (it closed it, or its connection went: Kafka's
    /// `releaseSession`).
    pub(crate) fn release_share_member(
        &self,
        group: &GroupId,
        member: &str,
        parts: &[(kafka_wire::Uuid, i32)],
    ) {
        let limits = limits_of(&self.share_settings(group));
        for (topic, partition) in parts {
            let key = Key {
                group: group.clone(),
                topic: *topic,
                partition: *partition,
            };
            let Some(held) = self.shares.get(&key) else {
                continue;
            };
            self.change_share(group, &held, false, |p| {
                Ok(p.release_member(member, &limits))
            })
            .ok();
        }
    }

    /// A connection went: the share sessions it made close, and what their members held is let go of. A group left with no
    /// session on the broker has its share-partitions let go of too (read again from the store when next fetched), after
    /// the starts they worked out are stored: the next copy must begin where this one did, not where the log ends then.
    pub fn connection_closed(&self, connection: u64) {
        if connection == 0 {
            return;
        }
        let gone = self.shares.sessions().close_connection(connection);
        for ((group, member), parts) in gone {
            self.release_share_member(&group, member.as_str(), &parts);
            if self.shares.sessions().of_group(&group) == 0 {
                self.keep_share_starts(
                    self.shares
                        .of_group(&group)
                        .into_iter()
                        .map(|h| (group.clone(), h)),
                );
                self.shares.forget_unless_in_session(&group);
            }
        }
    }

    /// Stores the start of every share-partition in memory that worked one out and has not stored it: called as the broker
    /// stops, so that a group reading from `latest` is given what is written while the broker is down.
    pub(crate) fn keep_all_share_starts(&self) {
        self.keep_share_starts(self.shares.all().into_iter().map(|(k, h)| (k.group, h)));
    }

    /// Stores the state of each of these share-partitions whose start was worked out when it was read and is not in the
    /// store. One that cannot be stored keeps its mark, and is tried again the next time.
    fn keep_share_starts(&self, parts: impl Iterator<Item = (GroupId, Arc<Held>)>) {
        for (group, held) in parts {
            let Some(mut part) = held.lock() else {
                continue;
            };
            if !part.start_unstored() {
                continue;
            }
            let snapshot = part.snapshot();
            match self.store_share(&group, &held, &snapshot) {
                Ok(()) => part.start_stored(),
                Err(e) => {
                    tracing::error!(%group, topic = %held.topic, partition = held.partition.get(), error = %e.message, "a share-partition's start could not be stored");
                }
            }
        }
    }
}
