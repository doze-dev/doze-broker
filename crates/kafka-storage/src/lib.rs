//! Partition logs on disk: segments, index, recovery, retention, compaction.
//!
//! Everything here is synchronous and runtime-free: a log is a value with `&mut self` methods, and every
//! file operation goes through [`fs::Fs`], which is what lets the whole crate run on a simulated disk.

pub mod compact;
mod damage;
pub mod error;
mod gap;
mod index;
pub mod log;
pub mod marker;
mod offset_file;
#[cfg(target_vendor = "apple")]
mod ordered;
pub mod own_files;
pub mod pool;
mod retention;
mod salvage;
mod scan;
mod segment;
pub mod set_aside;
pub mod topic_dirs;
mod transactional;
pub mod usage;

/// The file seam: `doze-fs`, from the SDK, but for the real files on macOS, whose flushes keep an order (`ordered.rs`).
pub mod fs {
    #[cfg(target_vendor = "apple")]
    pub use crate::ordered::{RealFile, RealFs};
    pub use doze_fs::fs::*;
}
#[cfg(any(test, feature = "sim"))]
pub use doze_fs::sim;

pub use damage::Damage;
pub use error::StorageError;
pub use log::{
    Appended, Budget, LEADER_EPOCH, LogConfig, LogReader, MarkerNote, PartitionLog, Retention,
    SegmentInfo, SegmentWalk, Ticket, Tombstone, Trust, Walk, oldest_on_disk, segments_on_disk,
};
pub use retention::{count_to_drop, enforce_closed};

#[cfg(test)]
mod testutil;
