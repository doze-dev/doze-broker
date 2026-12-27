//! Where a topic's partitions live, and making and removing them.
//!
//! Partition `n` of topic `t` is the directory `<data>/<t>-<n>`. A topic name cannot hold a path separator
//! (see `TopicName`), so a name cannot name a directory outside the data directory.

use std::path::{Path, PathBuf};

use kafka_wire::ids::{PartitionCount, PartitionId, TopicName};

use crate::error::{Doing, StorageError};
use crate::fs::Fs;
use crate::own_files::remove_ours;

/// The directory of one partition.
#[must_use]
pub fn partition_dir(data: &Path, topic: &TopicName, partition: PartitionId) -> PathBuf {
    data.join(format!("{topic}-{partition}"))
}

/// Makes the directory of every partition of a new topic, and flushes the data directory so that they are
/// there after a power cut. A directory that already exists is left as it is.
///
/// # Errors
/// A directory cannot be made or the flush fails. Some directories may have been made; the caller takes the
/// topic back with [`remove_topic_dirs`].
pub fn create_partition_dirs<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
    count: PartitionCount,
) -> Result<(), StorageError> {
    create_partition_dirs_from(fs, data, topic, 0, count)
}

/// As [`create_partition_dirs`], for the partitions from number `from` up (a topic that is given more).
///
/// # Errors
/// As [`create_partition_dirs`]; the caller takes the new ones back with [`remove_partition_dirs_from`].
pub fn create_partition_dirs_from<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
    from: usize,
    count: PartitionCount,
) -> Result<(), StorageError> {
    for partition in count.ids().skip(from) {
        fs.create_dir(&partition_dir(data, topic, partition))
            .doing("making a partition directory")?;
    }
    fs.sync_dir(data).doing("flushing the data directory")
}

/// Removes the directories of a topic's partitions with what the broker wrote in them, and flushes the data directory.
/// Anything else in one stays, and the directory with it: those are returned. Directories that are not there are not an error. It carries on past a failure and reports the first.
///
/// # Errors
/// The first removal or flush that failed.
pub fn remove_topic_dirs<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
    count: PartitionCount,
) -> Result<Vec<PathBuf>, StorageError> {
    remove_partition_dirs_from(fs, data, topic, 0, count)
}

/// As [`remove_topic_dirs`], for the partitions from number `from` up (taking back what a topic was given).
///
/// # Errors
/// The first removal or flush that failed.
pub fn remove_partition_dirs_from<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
    from: usize,
    count: PartitionCount,
) -> Result<Vec<PathBuf>, StorageError> {
    let (mut first, mut stay) = (None, Vec::new());
    for partition in count.ids().skip(from) {
        let dir = partition_dir(data, topic, partition);
        match remove_ours(fs, &dir) {
            Ok(true) => {}
            Ok(false) => stay.push(dir),
            Err(e) => first = first.or(Some(e)),
        }
    }
    let flushed = fs.sync_dir(data);
    match first.or(flushed.err()) {
        None => Ok(stay),
        Some(source) => Err(StorageError::Io {
            doing: "removing a topic's partitions",
            source,
        }),
    }
}

/// Removes directories named like partitions of `topic` (`<topic>-<digits>`) that no topic owns, with their records
/// (what the broker did not write stays, and the directory with it):
/// only for a person who asked for everything to be erased. (A new topic of the name sets them aside instead:
/// `set_aside.rs`.) Returns how many it removed.
///
/// # Errors
/// The listing or a removal failed.
pub fn remove_stray_dirs<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
) -> Result<usize, StorageError> {
    let strays = stray_dirs(fs, data, topic, 0)?;
    let mut removed = 0;
    for name in &strays {
        let gone =
            remove_ours(fs, &data.join(name)).doing("removing a stray partition directory")?;
        removed += usize::from(gone);
    }
    if !strays.is_empty() {
        fs.sync_dir(data).doing("flushing the data directory")?;
    }
    Ok(removed)
}

/// The names of the directories in `data` that are named like partitions of `topic` from number `from` up.
pub(crate) fn stray_dirs<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
    from: usize,
) -> Result<Vec<String>, StorageError> {
    let prefix = format!("{topic}-");
    let mut names: Vec<String> = fs
        .list_dir(data)
        .doing("listing the data directory")?
        .into_iter()
        .filter(|e| {
            e.is_dir
                && e.name.strip_prefix(&prefix).is_some_and(|n| {
                    !n.is_empty()
                        && n.bytes().all(|b| b.is_ascii_digit())
                        // A number too big to read is above every partition.
                        && n.parse::<usize>().map_or(true, |n| n >= from)
                })
        })
        .map(|e| e.name)
        .collect();
    names.sort();
    Ok(names)
}

#[cfg(test)]
mod tests;
