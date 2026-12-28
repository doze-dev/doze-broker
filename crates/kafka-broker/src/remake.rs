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

mod list;

pub(crate) use list::FILE;
use list::List;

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

/// A topic made again from its directories, or one that could not be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemadeTopic {
    pub topic: String,
    /// The partitions that had no directory, though a higher one had: they are empty now.
    pub missing: Vec<i32>,
    /// Why it is not a topic yet; it is tried again at each start.
    pub waits: Option<String>,
}

/// Registers every topic that has partition directories and is not in `meta`, then removes the marker.
///
/// # Errors
/// A write failed; the next start goes on.
pub(crate) fn finish<F: Fs>(
    fs: &F,
    data: &Path,
    meta: &MetaStore,
    max_partitions: i32,
) -> Result<(), BrokerError> {
    let found = topics_on_disk(fs, data, max_partitions)?;
    // Which directories are missing is written down before they are made, for a start that has to go on from here.
    let mut list = List::read(fs, data)?;
    for (name, on_disk) in &found {
        let line = list.0.entry(name.clone()).or_default();
        line.waits = true;
        line.missing.extend(on_disk.missing());
    }
    list.write(fs, data)?;
    make(fs, data, meta, (&found, &mut list))?;
    // The ids given to producers are in the logs, and one given twice would have its new records taken for old ones. How
    // far the count had come is lost; it went up from 0 one by one, so today's milliseconds are far above it.
    meta.raise_producer_ids(TimestampMs::now().get())?;
    fs.remove_file(&data.join(MARKER))?;
    fs.sync_dir(data)?;
    let made: Vec<&str> = found.keys().map(TopicName::as_str).collect();
    warn!(
        topics = made.len(),
        names = made.join(", "),
        "the metadata database (meta.redb) was gone: topics were made again from their directories, with their records. Their settings, committed offsets, transactions, ACLs, users and schemas are lost; these topics keep every record until retention is set on them again"
    );
    Ok(())
}

/// Makes the topics of the list that wait, from their directories, and writes the list again.
fn make<F: Fs>(
    fs: &F,
    data: &Path,
    meta: &MetaStore,
    (found, list): (&BTreeMap<TopicName, OnDisk>, &mut List),
) -> Result<(), BrokerError> {
    for (name, line) in list.0.iter_mut().filter(|(_, l)| l.waits) {
        let on_disk = found.get(name).map(OnDisk::count);
        let Some(partitions) = on_disk.and_then(PartitionCount::new) else {
            continue;
        };
        if !line.missing.is_empty() {
            warn!(topic = %name, missing = ?line.missing, "partitions of a topic had no directory; they are made empty, and what they held is not there");
        }
        // First, so that a name that is taken by another has no directory made for it.
        let keeps_all = ["retention.ms", "retention.bytes"]
            .map(|key| (key.to_owned(), "-1".to_owned()))
            .into();
        let topic = Topic::new(name.clone(), random_topic_id()?, partitions, keeps_all);
        match meta.import_topic(topic) {
            Ok(_) => line.waits = false,
            Err(MetaError::Collides(why)) => {
                warn!(topic = %name, %why, "a topic could not be made again from its directories; they are left as they are, and it is tried again at the next start");
                continue;
            }
            Err(e) => return Err(e.into()),
        }
        create_partition_dirs(fs, data, name, partitions)?;
    }
    list.write(fs, data)?;
    Ok(())
}

/// What is left of the list at a start: topics that wait are tried again, and those that were deleted since, or given a
/// retention, leave it.
///
/// # Errors
/// The list or a topic could not be read or written.
pub(crate) fn follow_up<F: Fs>(
    fs: &F,
    data: &Path,
    meta: &MetaStore,
    max_partitions: i32,
) -> Result<Vec<RemadeTopic>, BrokerError> {
    let before = List::read(fs, data)?;
    let mut list = before.clone();
    if list.0.values().any(|l| l.waits) {
        let found = topics_on_disk(fs, data, max_partitions)?;
        // Its directories were set aside or removed: there is nothing to make it from.
        list.0
            .retain(|name, l| !l.waits || found.contains_key(name));
        make(fs, data, meta, (&found, &mut list))?;
    }
    list.0
        .retain(|name, l| l.waits || meta.topic(name).is_some_and(|t| keeps_all(&t)));
    if list != before {
        list.write(fs, data)?;
    }
    let topics = meta.topics();
    let taken = |name: &TopicName| {
        let same = |t: &&std::sync::Arc<Topic>| t.name.as_str().eq_ignore_ascii_case(name.as_str());
        topics.iter().find(same).map_or_else(
            || "its name is taken".to_owned(),
            |t| {
                format!(
                    "its name differs from that of {} in letter case alone",
                    t.name
                )
            },
        )
    };
    Ok(list
        .0
        .iter()
        .map(|(name, l)| RemadeTopic {
            topic: name.as_str().to_owned(),
            missing: l.missing.iter().copied().collect(),
            waits: l.waits.then(|| taken(name)),
        })
        .collect())
}

/// Whether the topic still has the retention it was made again with.
fn keeps_all(topic: &Topic) -> bool {
    ["retention.ms", "retention.bytes"]
        .iter()
        .all(|key| topic.config.get(*key).is_some_and(|v| v == "-1"))
}

/// Takes a topic off the list: it was deleted, or someone has said what it is to keep.
///
/// # Errors
/// The list could not be read or written.
pub(crate) fn seen_to<F: Fs>(fs: &F, data: &Path, topic: &TopicName) -> std::io::Result<()> {
    let mut list = List::read(fs, data)?;
    match list.0.remove(topic) {
        Some(_) => list.write(fs, data),
        None => Ok(()),
    }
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
