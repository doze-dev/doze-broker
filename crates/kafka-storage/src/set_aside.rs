//! Partition directories that hold records and belong to no topic, moved out of the way and kept.
//!
//! A new topic must not be handed the records of an old one with its name, and those records may be all that is left of
//! it (its metadata was lost), so they are never removed: their files move to `<data>/+set-aside/<number>/<topic>-<n>`.
//! No topic's name can hold a `+`, so no partition is ever looked for there, and nothing here removes what is in it.

use std::path::{Path, PathBuf};

use kafka_wire::ids::TopicName;

use crate::error::{Doing, StorageError};
use crate::fs::Fs;
use crate::segment::base_of_log;
use crate::topic_dirs::{remove_dir_and_files, stray_dirs};

/// The directory, in the data directory, that holds what was set aside.
pub const SET_ASIDE: &str = "+set-aside";

/// Clears the way for `topic`'s partitions from number `from` up: a directory there that holds records is set aside, and
/// one that holds none is removed. The caller knows that no topic owns them. Returns where those with records went.
///
/// # Errors
/// The first step that failed. No record is lost by it: a directory's files are where they were or where they were being
/// moved to, and the caller must not use the directories (nor remove them).
pub fn clear_the_way<F: Fs>(
    fs: &F,
    data: &Path,
    topic: &TopicName,
    from: usize,
) -> Result<Vec<PathBuf>, StorageError> {
    let strays = stray_dirs(fs, data, topic, from)?;
    let mut moved = Vec::new();
    let mut into = None;
    for name in &strays {
        let old = data.join(name);
        if !holds_records(fs, &old)? {
            remove_dir_and_files(fs, &old).doing("removing an empty partition directory")?;
            continue;
        }
        let shelf = match &into {
            Some(shelf) => shelf,
            None => into.insert(new_shelf(fs, data)?),
        };
        let new = shelf.join(name);
        move_dir(fs, &old, shelf, &new)?;
        moved.push(new);
    }
    if !strays.is_empty() {
        fs.sync_dir(data).doing("flushing the data directory")?;
    }
    Ok(moved)
}

/// The partition directories set aside in `data`, now or earlier, as paths from `data`, in order.
///
/// # Errors
/// They cannot be listed.
pub fn list_set_aside<F: Fs>(fs: &F, data: &Path) -> Result<Vec<PathBuf>, StorageError> {
    let mut out = Vec::new();
    for shelf in dirs_in(fs, &data.join(SET_ASIDE))? {
        let shelf = Path::new(SET_ASIDE).join(shelf);
        for dir in dirs_in(fs, &data.join(&shelf))? {
            out.push(shelf.join(dir));
        }
    }
    out.sort();
    Ok(out)
}

/// The names of the directories in `dir`; none when it is not there.
fn dirs_in<F: Fs>(fs: &F, dir: &Path) -> Result<Vec<String>, StorageError> {
    match fs.list_dir(dir) {
        Ok(entries) => Ok(entries
            .into_iter()
            .filter(|e| e.is_dir)
            .map(|e| e.name)
            .collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(source) => Err(source).doing("listing what was set aside"),
    }
}

/// Whether any segment in `dir` has a byte in it. (A file kept beside a damaged segment counts: it holds records too.)
fn holds_records<F: Fs>(fs: &F, dir: &Path) -> Result<bool, StorageError> {
    for entry in fs.list_dir(dir).doing("listing a partition directory")? {
        let records = base_of_log(&entry.name).is_some() || crate::damage::is_kept(&entry.name);
        if entry.is_dir {
            return Ok(true);
        }
        if records
            && fs
                .stat(&dir.join(&entry.name))
                .doing("looking at a segment")?
                .bytes
                > 0
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A new numbered directory in the set-aside directory, so that two of one name never meet.
fn new_shelf<F: Fs>(fs: &F, data: &Path) -> Result<PathBuf, StorageError> {
    let all = data.join(SET_ASIDE);
    fs.create_dir(&all)
        .doing("making the set-aside directory")?;
    fs.sync_dir(data).doing("flushing the data directory")?;
    let last = dirs_in(fs, &all)?
        .iter()
        .filter_map(|n| n.parse::<u32>().ok())
        .max()
        .unwrap_or(0);
    let shelf = all.join(last.saturating_add(1).to_string());
    fs.create_dir(&shelf)
        .doing("making the set-aside directory")?;
    fs.sync_dir(&all)
        .doing("flushing the set-aside directory")?;
    Ok(shelf)
}

/// Moves the files of `old` to `new`, a directory made (durably, before a file moves into it) in `shelf`, and removes
/// `old` once they are durably there.
fn move_dir<F: Fs>(fs: &F, old: &Path, shelf: &Path, new: &Path) -> Result<(), StorageError> {
    let doing = "setting a partition directory aside";
    fs.create_dir(new).doing(doing)?;
    fs.sync_dir(shelf).doing(doing)?;
    for entry in fs.list_dir(old).doing(doing)? {
        fs.rename(&old.join(&entry.name), &new.join(&entry.name))
            .doing(doing)?;
    }
    fs.sync_dir(new).doing(doing)?;
    fs.sync_dir(old).doing(doing)?;
    fs.remove_dir(old).doing(doing)?;
    Ok(())
}

#[cfg(test)]
mod tests;
