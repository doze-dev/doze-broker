//! What the writer and its readers share.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arc_swap::ArcSwap;
use kafka_wire::ids::Offset;
use tokio::sync::watch;

use crate::fs::Fs;
use crate::segment::SegmentView;

/// How far flushing has got, or why it stopped.
#[derive(Debug, Clone)]
pub(crate) struct SyncState {
    /// Every append numbered up to this is on disk.
    pub synced: u64,
    /// Every record before this offset is on disk: the end of the log at the last completed flush (or at open, when the
    /// stop before vouched for it). `None` until the first flush of a log read back from a stop that did not vouch.
    pub through: Option<Offset>,
    /// The first flush failure, which takes the partition offline.
    pub failed: Option<Arc<str>>,
}

/// The state readers use without asking the writer: the segment list (replaced whole when it changes, which
/// is rare), the log-start offset, and channels that announce the end offset, the flushes and damage.
pub(crate) struct Shared<F: Fs> {
    pub segments: ArcSwap<Vec<SegmentView<F>>>,
    start: AtomicI64,
    pub end: watch::Sender<Offset>,
    pub sync: watch::Sender<SyncState>,
    /// The segment a reader found damaged, until the writer has seen to it.
    pub damaged: watch::Sender<Option<Offset>>,
}

impl<F: Fs> Shared<F> {
    pub(crate) fn new(segments: Vec<SegmentView<F>>, start: Offset, end: Offset) -> Self {
        Self {
            segments: ArcSwap::from_pointee(segments),
            start: AtomicI64::new(start.get()),
            end: watch::Sender::new(end),
            sync: watch::Sender::new(SyncState {
                synced: 0,
                through: Some(end),
                failed: None,
            }),
            damaged: watch::Sender::new(None),
        }
    }

    pub(crate) fn start(&self) -> Offset {
        Offset::new(self.start.load(Ordering::Acquire)).unwrap_or(Offset::ZERO)
    }

    pub(crate) fn set_start(&self, start: Offset) {
        self.start.store(start.get(), Ordering::Release);
    }

    pub(crate) fn end(&self) -> Offset {
        *self.end.borrow()
    }
}
