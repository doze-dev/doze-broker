//! The offsets OffsetCommit v0 commits, kept apart from every other offset, as Kafka 1.1 and 2.8 keep them in ZooKeeper
//! (`/consumers/<group>/offsets/<topic>/<partition>`): only the offset, no metadata, no member or generation, and read
//! back only by OffsetFetch v0. A KRaft broker (Kafka 3) has no such place, and the broker does not ask for it there.
//!
//! The key is the committed offsets' (group, NUL, topic, NUL, partition); the value the offset, eight bytes big-endian.
//! The table is absent from a database made before it, which reads take as none and the first write makes.

use kafka_wire::ids::{GroupId, PartitionId, TopicName};
use redb::{ReadableTable, TableDefinition, TableError};

use super::MetaStore;
use super::together::{Applied, Txn, Write};
use super::undo::Taken;
use crate::MetaError;
use crate::offsets::Committed;

const ZK_OFFSETS: TableDefinition<'static, &[u8], u64> = TableDefinition::new("zk_offsets");

fn key(group: &GroupId, topic: &TopicName, partition: PartitionId) -> Vec<u8> {
    let mut k = group.as_str().as_bytes().to_vec();
    k.push(0);
    k.extend_from_slice(topic.as_str().as_bytes());
    k.push(0);
    k.extend_from_slice(&partition.get().to_be_bytes());
    k
}

/// Removes every v0 offset of `topic`, in the transaction that deletes the topic, so that a topic made again under the
/// same name does not meet offsets from its past.
pub(super) fn remove_topic(
    txn: &redb::WriteTransaction,
    topic: &TopicName,
) -> Result<Taken, MetaError> {
    let mut table = txn.open_table(ZK_OFFSETS)?;
    let mut rows: Vec<(Vec<u8>, u64)> = Vec::new();
    for entry in table.iter()? {
        let (k, v) = entry?;
        if super::offsets::split(k.value())?.1 == *topic {
            rows.push((k.value().to_vec(), v.value()));
        }
    }
    for (k, _) in &rows {
        table.remove(k.as_slice())?;
    }
    Ok(Taken::Numbers(ZK_OFFSETS, rows))
}

impl MetaStore {
    /// Stores what an OffsetCommit v0 commits for `group`, durably and in one write. A topic or partition that does not
    /// exist is not stored and is told so.
    ///
    /// # Errors
    /// A failed write, in which case nothing was stored.
    pub fn commit_zk_offsets(
        &self,
        group: &GroupId,
        commits: &[(TopicName, PartitionId, i64)],
    ) -> Result<Vec<Committed>, MetaError> {
        self.together(Write::ZkOffsets {
            group: group.clone(),
            commits: commits.to_vec(),
        })
    }

    /// Applies one v0 commit in the transaction of its batch (`store/together.rs`), under the lock topic changes take.
    pub(super) fn apply_zk_offsets(
        &self,
        txn: &mut Txn<'_>,
        group: &GroupId,
        commits: &[(TopicName, PartitionId, i64)],
    ) -> Applied {
        let outcomes: Vec<Committed> = commits
            .iter()
            .map(|(topic, partition, _)| match self.topic(topic) {
                Some(t) if partition.get() < t.partitions.get() => Committed::Stored,
                _ => Committed::UnknownTopicOrPartition,
            })
            .collect();
        if !outcomes.contains(&Committed::Stored) {
            return Ok(Ok(outcomes));
        }
        let mut table = txn.begun()?.open_table(ZK_OFFSETS)?;
        for ((topic, partition, offset), outcome) in commits.iter().zip(&outcomes) {
            if *outcome == Committed::Stored {
                table.insert(
                    key(group, topic, *partition).as_slice(),
                    offset.cast_unsigned(),
                )?;
            }
        }
        Ok(Ok(outcomes))
    }

    /// What OffsetCommit v0 last stored for one partition of `group`.
    ///
    /// # Errors
    /// The database cannot be read.
    pub fn zk_offset(
        &self,
        group: &GroupId,
        topic: &TopicName,
        partition: PartitionId,
    ) -> Result<Option<i64>, MetaError> {
        let table = match self.begin_read()?.open_table(ZK_OFFSETS) {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(table
            .get(key(group, topic, partition).as_slice())?
            .map(|v| v.value().cast_signed()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::path::Path;

    use kafka_storage::fs::Fs;
    use kafka_storage::sim::SimFs;
    use kafka_wire::ids::PartitionCount;

    use super::*;

    #[test]
    fn a_v0_commit_is_kept_apart_and_read_back_only_from_its_own_place() {
        let fs = SimFs::new();
        fs.create_dir(Path::new("/data")).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        let store = MetaStore::open(&fs, Path::new("/data")).unwrap();
        let name = TopicName::parse("orders").unwrap();
        store
            .create_topic(
                &name,
                PartitionCount::new(2).unwrap(),
                BTreeMap::new(),
                &HashSet::new(),
            )
            .unwrap();
        let group = GroupId::parse("old").unwrap();
        let p = |n| PartitionId::new(n).unwrap();
        let outcomes = store
            .commit_zk_offsets(&group, &[(name.clone(), p(1), 42), (name.clone(), p(5), 1)])
            .unwrap();
        assert_eq!(
            outcomes,
            [Committed::Stored, Committed::UnknownTopicOrPartition]
        );
        assert_eq!(store.zk_offset(&group, &name, p(1)).unwrap(), Some(42));
        assert_eq!(store.zk_offset(&group, &name, p(0)).unwrap(), None);
        // Not an offset the group has committed by any later version.
        assert_eq!(store.offset(&group, &name, p(1)).unwrap(), None);
        // Another topic's v0 offset, to see that it is left alone below.
        let other = TopicName::parse("payments").unwrap();
        store
            .create_topic(
                &other,
                PartitionCount::new(1).unwrap(),
                BTreeMap::new(),
                &HashSet::new(),
            )
            .unwrap();
        store
            .commit_zk_offsets(&group, &[(other.clone(), p(0), 7)])
            .unwrap();
        drop(store);
        let again = MetaStore::open(&fs, Path::new("/data")).unwrap();
        assert_eq!(
            again.zk_offset(&group, &name, p(1)).unwrap(),
            Some(42),
            "kept across a restart"
        );
        // A topic deleted and made again under its name does not meet the old topic's offset.
        again.delete_topic(&name).unwrap();
        again
            .create_topic(
                &name,
                PartitionCount::new(2).unwrap(),
                BTreeMap::new(),
                &HashSet::new(),
            )
            .unwrap();
        assert_eq!(again.zk_offset(&group, &name, p(1)).unwrap(), None);
        assert_eq!(again.zk_offset(&group, &other, p(0)).unwrap(), Some(7));
    }
}
