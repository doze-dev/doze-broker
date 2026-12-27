//! Topics made again from their partition directories, when the metadata database is gone.
//!
//! The records of a topic are in its directories, `<topic>-<n>`, and its name and partitions can be read off them. So a
//! data directory with partition directories and no `meta.redb` does not open as an empty broker (whose next CreateTopics
//! would find the old records in its way): every topic is registered again, with its records, before anything is served.
//!
//! What only the database knew is lost, and that is said: the topics' settings, committed offsets, transactions, ACLs,
//! users and schemas. A topic made again keeps everything whatever its age or size, because what it was told to keep is
//! not known, and the broker's defaults could delete it.
//!
//! A file, [`MARKER`], is there from before the new database is made until every topic is in it, so that a stop half way
//! leaves the next start to finish.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use kafka_meta::{MetaError, MetaStore, Topic, random_topic_id};
use kafka_storage::fs::{Fs, write_durably};
use kafka_storage::own_files::{Holds, holds};
use kafka_storage::topic_dirs::create_partition_dirs;
use kafka_storage::usage::partition_of;
use kafka_wire::ids::{PartitionCount, TimestampMs, TopicName};
use tracing::warn;

use crate::BrokerError;

/// There while topics are being made again.
const MARKER: &str = "making-topics-again";
/// Apache Kafka's own note in its data directory. Its partition directories look like ours; they are not taken over.
const APACHE_KAFKA: &str = "meta.properties";

/// Whether this start must make topics again: a database is not there and partition directories are, or an earlier start
/// began to. The marker is on disk when this says yes.
///
/// # Errors
/// The directory cannot be read, or the marker not written.
pub(crate) fn begin<F: Fs>(
    fs: &F,
    data: &Path,
    has_meta: bool,
    max_partitions: i32,
) -> Result<bool, BrokerError> {
    let entries = fs.list_dir(data)?;
    let there = |name: &str| entries.iter().any(|e| !e.is_dir && e.name == name);
    if there(MARKER) {
        return Ok(true);
    }
    if has_meta || there(APACHE_KAFKA) || topics_on_disk(fs, data, max_partitions)?.is_empty() {
        return Ok(false);
    }
    write_durably(
        fs,
        &data.join(MARKER),
        b"The metadata database was gone; topics are being made again from their directories.\n",
    )?;
    Ok(true)
}

/// Registers every topic that has partition directories and is not in `meta`, then removes the marker. Returns the
/// names of the topics.
///
/// # Errors
/// A write failed; the next start goes on.
pub(crate) fn finish<F: Fs>(
    fs: &F,
    data: &Path,
    meta: &MetaStore,
    max_partitions: i32,
) -> Result<Vec<String>, BrokerError> {
    let mut remade = Vec::new();
    for (name, found) in topics_on_disk(fs, data, max_partitions)? {
        let Some(partitions) = PartitionCount::new(found.count()) else {
            continue;
        };
        create_partition_dirs(fs, data, &name, partitions)?;
        let keeps_all = ["retention.ms", "retention.bytes"]
            .map(|key| (key.to_owned(), "-1".to_owned()))
            .into();
        match meta.import_topic(Topic::new(
            name.clone(),
            random_topic_id()?,
            partitions,
            keeps_all,
        )) {
            Ok(_) => remade.push(name.as_str().to_owned()),
            Err(MetaError::Collides(why)) => {
                warn!(topic = %name, %why, "a topic could not be made again from its directories; they are left as they are");
            }
            Err(e) => return Err(e.into()),
        }
    }
    // The ids given to producers are in the logs, and one given twice would have its new records taken for old ones. How
    // far the count had come is lost; it went up from 0 one by one, so today's milliseconds are far above it.
    meta.raise_producer_ids(TimestampMs::now().get())?;
    fs.remove_file(&data.join(MARKER))?;
    fs.sync_dir(data)?;
    warn!(
        topics = remade.len(),
        names = remade.join(", "),
        "the metadata database (meta.redb) was gone: topics were made again from their directories, with their records. Their settings, committed offsets, transactions, ACLs, users and schemas are lost; these topics keep every record until retention is set on them again"
    );
    Ok(remade)
}

/// The directories of one topic.
#[derive(Debug, Default)]
struct OnDisk {
    numbers: BTreeSet<i32>,
    /// One of them holds records.
    records: bool,
}

impl OnDisk {
    /// As many partitions as the highest number asks for.
    fn count(&self) -> i32 {
        self.numbers.last().map_or(0, |n| n.saturating_add(1))
    }

    /// The numbers below the highest that have no directory.
    fn missing(&self) -> Vec<i32> {
        (0..self.count())
            .filter(|n| !self.numbers.contains(n))
            .collect()
    }
}

/// Each topic that has partition directories. A directory is one by its name and by what is in it: a person's folder can be
/// named so too (`photos-12`). One that holds a segment counts whatever else is in it, or its records would be out of
/// reach for a stray file; nothing but the broker's files is ever removed from it. Empty ones alone are a topic only if none
/// is missing, as the broker makes them.
fn topics_on_disk<F: Fs>(
    fs: &F,
    data: &Path,
    max_partitions: i32,
) -> Result<BTreeMap<TopicName, OnDisk>, BrokerError> {
    let mut topics: BTreeMap<TopicName, OnDisk> = BTreeMap::new();
    for entry in fs.list_dir(data)?.into_iter().filter(|e| e.is_dir) {
        let Some((name, n)) = partition_of(&entry.name) else {
            continue;
        };
        let inside = holds(fs, &data.join(&entry.name))?;
        let (Ok(name), true) = (
            TopicName::parse(name),
            n < max_partitions && inside != Holds::Others,
        ) else {
            warn!(directory = %entry.name, "not a partition directory this broker made; it is left as it is");
            continue;
        };
        let topic = topics.entry(name).or_default();
        topic.numbers.insert(n);
        topic.records |= inside != Holds::Nothing;
    }
    topics.retain(|name, t| {
        let made_here = t.records || t.missing().is_empty();
        if !made_here {
            warn!(topic = %name, "empty directories, not all of a topic's partitions; they are left as they are");
        }
        made_here
    });
    Ok(topics)
}
