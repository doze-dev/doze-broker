//! Which files in a partition's folder are the broker's.
//!
//! A folder is a partition's by its name, `<topic>-<number>`, and people name folders so too (`photos-12`). What is in it tells
//! them apart, and whatever the broker did not write it does not remove.

use std::io;
use std::path::Path;

use crate::damage::is_kept;
use crate::fs::{DirEntry, Fs};
use crate::offset_file::{CLEANER_CHECKPOINT, LOG_START};
use crate::segment::{base_of_index, base_of_log};

/// What the broker's earlier Go version kept beside the segments.
const GO: [&str; 2] = ["transactions", "cleaner-offset"];
/// What Finder and Explorer leave in a folder that someone looked into. They make it again, so it may go with the folder.
const DESKTOP: [&str; 3] = [".DS_Store", "Thumbs.db", "desktop.ini"];

/// Whether the broker writes a file of this name in a partition's folder.
pub(crate) fn is_ours(name: &str) -> bool {
    let name = name.strip_suffix(".tmp").map_or(name, |unfinished| {
        unfinished.strip_suffix(".mend").unwrap_or(unfinished)
    });
    base_of_log(name).is_some()
        || base_of_index(name).is_some()
        || is_kept(name)
        || name == LOG_START.name()
        || name == CLEANER_CHECKPOINT.name()
        || name == crate::transactional::FILE
        || GO.contains(&name)
}

/// What a folder named like a partition's holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Holds {
    /// Nothing, or nothing with a record in it.
    Nothing,
    /// Records, and nothing that is not the broker's.
    Records,
    /// A segment, beside something that is not the broker's.
    RecordsAndMore,
    /// Something that is not the broker's, and no segment.
    Others,
}

/// Looks into the folder `dir`.
///
/// # Errors
/// It cannot be listed, or a file in it not be looked at.
pub fn holds<F: Fs>(fs: &F, dir: &Path) -> io::Result<Holds> {
    let (mut records, mut others) = (false, false);
    for entry in fs.list_dir(dir)? {
        if is_foreign(&entry) {
            others = true;
        } else if base_of_log(&entry.name).is_some() || is_kept(&entry.name) {
            records |= fs.stat(&dir.join(&entry.name))?.bytes > 0;
        }
    }
    Ok(match (records, others) {
        (false, false) => Holds::Nothing,
        (true, false) => Holds::Records,
        (true, true) => Holds::RecordsAndMore,
        (false, true) => Holds::Others,
    })
}

/// Whether it is something the broker did not write, and that someone may miss.
pub(crate) fn is_foreign(entry: &DirEntry) -> bool {
    entry.is_dir || !(is_ours(&entry.name) || is_desktop(&entry.name))
}

fn is_desktop(name: &str) -> bool {
    DESKTOP.contains(&name)
}

/// Removes a partition's folder with the broker's files in it. If anything else is in it, that stays, and the folder: `false`.
/// One that is not there is no error.
pub(crate) fn remove_ours<F: Fs>(fs: &F, dir: &Path) -> io::Result<bool> {
    let entries = match fs.list_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(e),
    };
    let others = entries.iter().any(is_foreign);
    for entry in entries {
        if !entry.is_dir && (is_ours(&entry.name) || (!others && is_desktop(&entry.name))) {
            fs.remove_file(&dir.join(entry.name))?;
        }
    }
    if others {
        return Ok(false);
    }
    fs.remove_dir(dir)?;
    Ok(true)
}

#[cfg(test)]
mod tests;
