//! The note that a partition's log holds, or is about to hold, transactional batches or transaction markers.
//!
//! A partition's open and aborted transactions are read from its batches, and reading them all is as long as the log. A
//! log that never held a transactional batch has none, and must not be read to find that out: so the first one is
//! preceded by this note, a file beside the segments, durable before the batch is written. No note, no transactions.

use std::io;
use std::path::{Path, PathBuf};

use crate::fs::{Fs, write_durably};

pub(crate) const FILE: &str = "transactional";

fn path(dir: &Path) -> PathBuf {
    dir.join(FILE)
}

/// Whether the note is there.
///
/// # Errors
/// The note could not be looked for. That is not "no note": a log taken to hold no transactions is never read for
/// them, and a `read_committed` reader would be handed what an aborted transaction wrote.
pub(crate) fn exists<F: Fs>(fs: &F, dir: &Path) -> io::Result<bool> {
    match fs.open_existing(&path(dir)) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Makes the note, durably: a power cut after this returns does not take it away.
pub(crate) fn record<F: Fs>(fs: &F, dir: &Path) -> io::Result<()> {
    write_durably(fs, &path(dir), b"yes\n")
}
