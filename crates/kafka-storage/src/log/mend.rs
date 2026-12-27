//! Mending a segment that is damaged in a place recovery does not look at: any but the newest, which was flushed whole when
//! it was finished and is not read again at a start.
//!
//! A read that finds bytes there that are no batch says so ([`LogReader::damage_found`]), and the writer mends the segment:
//! what is damaged is kept in a file beside the log, empty batches take its offsets, and the good batches on both sides stay
//! where they are. The segment is written anew and put in the old one's place as compaction does it, so a stop at any step
//! leaves one or the other, whole.

use std::path::Path;
use std::sync::Arc;

use kafka_wire::ids::{Offset, TimestampMs};
use tokio::sync::watch;

use super::{LEADER_EPOCH, LogReader, PartitionLog, Trust};
use crate::compact::{Beside, Rewrite, whole_with_index};
use crate::damage::{Damage, keep};
use crate::error::{Doing, StorageError};
use crate::fs::Fs;
use crate::gap::fill;
use crate::salvage::{Hole, holes};
use crate::scan::{scan, scan_tail};
use crate::segment::{SealedSegment, SegmentView, index_path};

impl<F: Fs> LogReader<F> {
    /// Says the first offset of a segment when a read has found damage in it: whoever writes the log is to mend it
    /// ([`PartitionLog::mend`]) and then [`Self::damage_seen_to`].
    #[must_use]
    pub fn damage_found(&self) -> watch::Receiver<Option<Offset>> {
        self.shared.damaged.subscribe()
    }

    /// The segment beginning at `segment` has bytes in it that are no batch.
    pub fn report_damage(&self, segment: Offset) {
        self.shared.damaged.send_if_modified(|seen| {
            let new = seen.is_none();
            if new {
                *seen = Some(segment);
            }
            new
        });
    }

    /// The damage last found has been mended, or it is time to try again: the next find is said.
    pub fn damage_seen_to(&self) {
        self.shared.damaged.send_replace(None);
    }
}

impl<F: Fs> PartitionLog<F> {
    /// Mends the segment that begins at `segment`: every batch in it that is good can be read afterwards, and what is
    /// between them is kept in files. Says what left the log; nothing if there was no damage (or no such segment any more),
    /// and then only the segment's index is made again, in case that led the reader astray.
    ///
    /// # Errors
    /// The segment could not be read or written anew. It is as it was.
    pub fn mend(&mut self, segment: Offset) -> Result<Vec<Damage>, StorageError> {
        self.check_online()?;
        // Before anything is looked at, and until the new segment is in place.
        let turn = Arc::clone(&self.turn);
        let _turn = turn.of_mend();
        if segment == self.active.base() && self.active.size() > 0 {
            self.roll()?;
        }
        let Some(at) = self.sealed.iter().position(|s| s.base() == segment) else {
            return Ok(Vec::new());
        };
        let next = self
            .sealed
            .get(at + 1)
            .map_or(self.active.base(), SealedSegment::base);
        let Some(view) = self.sealed.get(at).map(SealedSegment::view) else {
            return Ok(Vec::new());
        };
        let size = view.committed();
        let holes = holes(view.log_file().as_ref(), size, (segment, next))
            .doing("looking for the damage in a segment")?;
        if holes.is_empty() {
            self.index_again(at)?;
            return Ok(Vec::new());
        }
        let new = Beside::by_mend(&self.dir, segment);
        let found = self.set_apart(&view, &holes, &new)?;
        self.put_in_place(at, &new)?;
        // An earlier open may have kept the same bytes and been stopped before it could write the segment.
        self.damage
            .retain(|d| found.iter().all(|f| f.kept != d.kept));
        self.damage.extend(found.iter().cloned());
        Ok(found)
    }

    /// Mends the end of the newest finished segment, if nothing has been written since it was finished: a consumer that
    /// reads to the end reads that, and the empty segment after it says only where the log goes on. An open that was stopped
    /// while it mended the newest segment leaves it so.
    pub(super) fn mend_the_end(&mut self, trust: Trust) -> Result<(), StorageError> {
        let (Some(last), 0) = (self.sealed.last(), self.active.size()) else {
            return Ok(());
        };
        if last.size() == 0 {
            return Ok(());
        }
        let (base, view) = (last.base(), last.view());
        let (log, size) = (view.log_file().as_ref(), last.size());
        let checked = "checking the end of a segment";
        let end = if trust == Trust::Unvouched {
            let interval = self.config.index_interval_bytes;
            let scanned = scan(log, size, base, interval, 0).doing(checked)?;
            (scanned.valid_end == size).then_some(scanned.next_offset)
        } else if let Some(entry) = view.index().last().doing("reading the index")? {
            let tail = scan_tail(log, size, entry).doing(checked)?;
            tail.map(|t| t.next_offset)
        } else {
            None
        };
        if end.is_none_or(|end| end > self.active.base()) {
            self.mend(base)?;
        }
        Ok(())
    }

    /// Keeps the holes in files, and writes the segment without them beside the old one.
    fn set_apart(
        &self,
        view: &SegmentView<F>,
        holes: &[Hole],
        new: &Beside,
    ) -> Result<Vec<Damage>, StorageError> {
        let base = view.base();
        let mut out = Rewrite::new(&self.fs, view, new.log.clone());
        let mut found = Vec::with_capacity(holes.len());
        let written = (|| -> std::io::Result<()> {
            for hole in holes {
                found.push(self.keep_hole(view, hole)?);
                let filling = filling(hole)?;
                out.change(hole.from, hole.to - hole.from, Some(&filling))?;
            }
            Ok(())
        })();
        if let Err(e) = written {
            out.abandon();
            return Err(e).doing("keeping what is damaged in a segment");
        }
        let size = out
            .finish(view.committed())
            .doing("writing a segment without its damage")?
            .unwrap_or_default();
        let interval = self.config.index_interval_bytes;
        let checked = whole_with_index(
            &self.fs,
            (&new.log, &new.index),
            (base, size),
            None,
            interval,
        );
        if let Err(e) = checked {
            new.remove(&self.fs);
            return Err(e);
        }
        Ok(found)
    }

    fn keep_hole(&self, view: &SegmentView<F>, hole: &Hole) -> std::io::Result<Damage> {
        let dir: &Path = &self.dir;
        let name = keep(
            &self.fs,
            dir,
            view.log_file(),
            view.base(),
            (hole.from, hole.to),
            (hole.offset, hole.resumes_at),
        )?;
        Ok(Damage {
            offset: hole.offset,
            bytes: hole.to - hole.from,
            kept: Some(name),
            resumes_at: hole.resumes_at,
            now: true,
        })
    }

    /// Makes the index of a finished segment again, from its log.
    fn index_again(&mut self, at: usize) -> Result<(), StorageError> {
        let Some(slot) = self.sealed.get_mut(at) else {
            return Ok(());
        };
        let base = slot.base();
        self.dir_dirty = true;
        self.fs
            .remove_file(&index_path(&self.dir, base))
            .doing("removing an index")?;
        let interval = self.config.index_interval_bytes;
        *slot = SealedSegment::open(&self.fs, &self.dir, base, interval)
            .doing("making an index again")?;
        self.publish_segments();
        Ok(())
    }
}

/// The batches that take the place of a hole, as they are written.
fn filling(hole: &Hole) -> std::io::Result<Vec<u8>> {
    let at = hole.after_ms.unwrap_or(TimestampMs::from_wire(-1));
    let mut out = Vec::new();
    for (base, batch) in fill(hole.offset, hole.resumes_at, at)?.unwrap_or_default() {
        let stamped = batch.stamped(base, None).under_leader_epoch(LEADER_EPOCH);
        out.extend_from_slice(stamped.header());
        out.extend_from_slice(stamped.body());
    }
    Ok(out)
}
