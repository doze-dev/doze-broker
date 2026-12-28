//! Whose turn it is to write a log's segments anew: a round of cleaning, on a thread of its own, or the writer, which mends
//! a damaged one. Both write beside the segment and both work from the segment as they found it, so one waits for the
//! other, and it is the round that gives way: what it can do later, it does later, and the writer has a log to write.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// One of these to a log.
#[derive(Debug, Default)]
pub(crate) struct Turn {
    held: Mutex<()>,
    /// Mends that have asked for their turn, ever.
    mends: AtomicU64,
}

impl Turn {
    /// How many mends there have been: a round planned at one number is not to go on at another.
    pub(crate) fn mends(&self) -> u64 {
        self.mends.load(Ordering::SeqCst)
    }

    /// The turn of a round. Held until the round has written, or taken back, its last file.
    pub(crate) fn of_round(&self) -> MutexGuard<'_, ()> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The turn of a mend, once a round that is running has given up.
    pub(crate) fn of_mend(&self) -> MutexGuard<'_, ()> {
        self.mends.fetch_add(1, Ordering::SeqCst);
        self.of_round()
    }
}
