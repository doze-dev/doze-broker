//! An offset kept in a small file beside a partition's segments, replaced atomically and durably: a crash leaves the old
//! value or the new, and a power cut after a write returns does not bring the old one back. A missing or unreadable file
//! reads as offset 0.
//!
//! Two are kept. [`LOG_START`]: where DeleteRecords put the start, which a segment's name cannot say (segments are named
//! for the offset they begin at, and the new start is usually in the middle of one); the log start is the larger of it
//! and the first segment's base, and 0 hides nothing. [`CLEANER_CHECKPOINT`]: the first offset cleaning has not reached;
//! 0 means the whole log is dirty, which only costs a pass that finds little to remove.

use std::io;
use std::path::Path;

use kafka_wire::ids::Offset;

use crate::fs::{Fs, read_file, write_durably};

/// One of the offset files, by its name in the partition's folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OffsetFile(&'static str);

/// The recorded log start.
pub(crate) const LOG_START: OffsetFile = OffsetFile("log-start");
/// Where cleaning last got to.
pub(crate) const CLEANER_CHECKPOINT: OffsetFile = OffsetFile("cleaner-checkpoint");

impl OffsetFile {
    /// The offset recorded in `dir`, or 0 when none was recorded or the file is unreadable.
    pub(crate) fn read<F: Fs>(self, fs: &F, dir: &Path) -> Offset {
        let text = read_file(fs, &dir.join(self.0))
            .ok()
            .flatten()
            .unwrap_or_default();
        std::str::from_utf8(&text)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .and_then(Offset::new)
            .unwrap_or(Offset::ZERO)
    }

    /// Records `offset` in `dir`.
    pub(crate) fn write<F: Fs>(self, fs: &F, dir: &Path, offset: Offset) -> io::Result<()> {
        write_durably(fs, &dir.join(self.0), format!("{offset}\n").as_bytes())
    }
}
