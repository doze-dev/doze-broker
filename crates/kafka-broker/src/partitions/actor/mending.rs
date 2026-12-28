//! The writer's part in damage found while the log is open: it has the log mend the segment, and says what left it.
//!
//! A segment is read by consumers, by a round of cleaning, and by the writer itself when it learns what the log holds.
//! Whoever meets damage gets an error or, if it is the writer, has it mended at once and reads again. The others' find is
//! told to the writer through the log's reader, and their next try finds the segment mended.

use std::time::Duration;

use kafka_storage::fs::Fs;
use kafka_storage::{LogReader, PartitionLog, StorageError};
use kafka_wire::ids::Offset;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use super::Writer;
use crate::blocking;
use crate::data_notes::DamageNotes;

/// How long a segment that could not be mended (the disk is full, say) is left before the next read of it has it tried
/// again: each try reads the segment whole.
const TRY_AGAIN: Duration = Duration::from_secs(30);

/// Does `read`; if it meets damage, mends that and does it again.
pub(crate) fn mending<F: Fs, T>(
    log: &mut PartitionLog<F>,
    notes: &DamageNotes,
    mut read: impl FnMut(&PartitionLog<F>) -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    // Once for each segment it has, and one more for the segment that mending the newest begins.
    for _ in 0..=log.reader().segment_count() {
        match read(log) {
            Err(StorageError::Damaged { segment, .. }) => {
                mend(log, notes, Offset::new(segment).unwrap_or(Offset::ZERO))?;
            }
            other => return other,
        }
    }
    read(log)
}

/// Mends the segment and says what left it.
fn mend<F: Fs>(
    log: &mut PartitionLog<F>,
    notes: &DamageNotes,
    segment: Offset,
) -> Result<(), StorageError> {
    let found = log.mend(segment)?;
    notes.tell(&found);
    log.reader().damage_seen_to();
    Ok(())
}

/// The damage that readers of the log find.
pub(super) struct Finds<F: Fs> {
    reader: LogReader<F>,
    found: watch::Receiver<Option<Offset>>,
    /// When a segment that could not be mended may be tried again.
    again: Option<Instant>,
}

impl<F: Fs> Finds<F> {
    pub(super) fn new(reader: LogReader<F>) -> Self {
        let mut found = reader.damage_found();
        // A read may have found some between the open and the writer's first step.
        found.mark_changed();
        Self {
            reader,
            found,
            again: None,
        }
    }

    /// Waits for a reader to find damage: the segment it is in. Dropping the wait loses nothing.
    pub(super) async fn next(&mut self) -> Offset {
        loop {
            if let Some(at) = self.again {
                sleep_until(at).await;
                self.again = None;
                self.reader.damage_seen_to();
            }
            if self.found.changed().await.is_err() {
                // The log holds the other end, and the writer the log.
                std::future::pending::<()>().await;
            }
            if let Some(segment) = *self.found.borrow_and_update() {
                return segment;
            }
        }
    }

    /// Has the writer mend the segment, away from the runtime's workers.
    pub(super) async fn mend(&mut self, w: Writer<F>, segment: Offset) -> Writer<F> {
        let (mut w, mended) =
            blocking::with_moved(w, move |w| mend(&mut w.log, &w.memory.damage, segment)).await;
        if let Err(e) = mended {
            self.failed(segment, &e);
        }
        w.memory.upkeep.changed();
        w.memory.offline.look(&w.log);
        w
    }

    /// The segment could not be mended.
    fn failed(&mut self, segment: Offset, why: &StorageError) {
        tracing::error!(error = %why, segment = segment.get(), "a damaged segment could not be mended; what is in it cannot be read until it is");
        self.again = Some(Instant::now() + TRY_AGAIN);
    }
}
