//! The segment that takes appends.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;

use kafka_wire::batch::Stamped;
use kafka_wire::ids::{Offset, TimestampMs};

use super::{SealedSegment, SegmentView, index_path, log_path};
use crate::fs::{Fs, FsFile};
use crate::index::{Entry, IndexWriter};
use crate::scan::{Scanned, Tail};

/// Where an active segment's appends stood, to take back a payload that failed part-way.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Mark {
    size: u64,
    since_index: u64,
    entries: u64,
    modified_ms: i64,
    born_ms: Option<i64>,
    max_timestamp: Option<TimestampMs>,
}

/// The one segment of a partition that is written: its log file, its index, and what the writer knows that
/// readers do not yet (bytes written and not yet published).
pub(crate) struct ActiveSegment<F: Fs> {
    view: SegmentView<F>,
    index: IndexWriter<F>,
    /// Bytes written; readers see [`SegmentView::committed`], which trails this until a payload is published.
    size: u64,
    since_index: u64,
    interval: u64,
    log_dirty: bool,
    modified_ms: i64,
    /// When the first batch of the segment was written, as the broker's clock had it: what `segment.ms` counts from. A
    /// segment found with data at open is taken to date from its last write.
    born_ms: Option<i64>,
    max_timestamp: Option<TimestampMs>,
    /// Whether `max_timestamp` covers the whole segment: not after a vouched open that walked only its end.
    max_timestamp_known: bool,
}

impl<F: Fs> ActiveSegment<F> {
    /// Opens the segment that begins at `base`, creating its files if they are not there. Says whether it made
    /// either: the names are then only in memory until the directory is flushed.
    pub(crate) fn open(
        fs: &F,
        dir: &Path,
        base: Offset,
        interval: u64,
    ) -> io::Result<(Self, bool)> {
        let (log, made_log) = fs.open_or_create(&log_path(dir, base))?;
        let (index, made_index) = match fs.open_or_create(&index_path(dir, base)) {
            Ok(opened) => opened,
            Err(e) => {
                if made_log {
                    fs.remove_file(&log_path(dir, base)).ok();
                }
                return Err(e);
            }
        };
        let size = log.size()?;
        let modified_ms = log.modified_ms()?;
        let index = IndexWriter::new(index)?;
        let view = SegmentView::new(
            base,
            Arc::new(log),
            Arc::new(AtomicU64::new(size)),
            index.view(),
        );
        let segment = Self {
            view,
            index,
            size,
            since_index: 0,
            interval,
            log_dirty: false,
            modified_ms,
            born_ms: (size > 0).then_some(modified_ms),
            max_timestamp: None,
            max_timestamp_known: size == 0,
        };
        Ok((segment, made_log || made_index))
    }

    pub(crate) fn view(&self) -> SegmentView<F> {
        self.view.clone()
    }

    pub(crate) fn base(&self) -> Offset {
        self.view.base()
    }

    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    pub(crate) fn is_dirty(&self) -> bool {
        self.log_dirty || self.index.is_dirty()
    }

    /// Marks the segment as holding bytes nobody knows to be on disk (read back at open without a vouching
    /// stop), so the first sync flushes them.
    pub(crate) fn mark_unflushed(&mut self) {
        self.log_dirty = true;
        self.index.mark_dirty();
    }

    pub(crate) fn mark(&self) -> Mark {
        Mark {
            size: self.size,
            since_index: self.since_index,
            entries: self.index.len(),
            modified_ms: self.modified_ms,
            born_ms: self.born_ms,
            max_timestamp: self.max_timestamp,
        }
    }

    /// When the segment's first batch was written, if it has one.
    pub(crate) fn born_ms(&self) -> Option<i64> {
        self.born_ms
    }

    /// When the segment is judged to date from, for retention: the newest timestamp of its records or, if none has one,
    /// when it was last written.
    pub(crate) fn newest_ms(&self) -> io::Result<i64> {
        let found = if self.max_timestamp_known {
            self.max_timestamp
        } else {
            crate::scan::max_timestamp(self.view.log_file().as_ref(), self.size)?
        };
        Ok(found.map_or(self.modified_ms, TimestampMs::get))
    }

    /// Writes a batch at the end of the log and, on crossing the index interval (and for a segment's first
    /// batch), an index entry. The batch is written from the buffers it already is: its stamped header (built on
    /// the stack) and its body (borrowed from the request), with no copy made to put them together. Nothing is
    /// visible to readers until [`ActiveSegment::publish`]. A failed index write takes the batch back (the bytes are
    /// cut off and the counts restored); a failed write of the batch itself leaves its partial bytes for the caller's
    /// `rewind`, which is how a whole payload is taken back.
    ///
    /// # Errors
    /// A failed write.
    pub(crate) fn append(&mut self, batch: &Stamped<'_>, now_ms: i64) -> io::Result<()> {
        let pos = self.size;
        let len = batch.len() as u64;
        let before = self.mark();
        // Dirty before the write: a write that fails part-way has still changed the file, and the cut that
        // undoes it has to reach the disk.
        self.log_dirty = true;
        // A write that fails part-way leaves bytes past the size the segment counts. The caller takes the whole
        // payload back to its mark, which cuts them (`rewind`): doing it here as well would be the same cut twice.
        self.write_batch(batch, pos)?;
        self.size += len;
        self.since_index += len;
        self.modified_ms = now_ms;
        self.born_ms.get_or_insert(now_ms);
        self.max_timestamp = self.max_timestamp.max(known(batch.max_timestamp()));
        if self.index.len() == 0 || self.since_index >= self.interval {
            let entry = Entry {
                offset: batch.base_offset().get(),
                position: pos,
            };
            if let Err(e) = self.index.append(entry) {
                // Bytes left counted would make the next append write the same offset again after them.
                self.rewind(before);
                return Err(e);
            }
            self.since_index = 0;
        }
        Ok(())
    }

    /// Takes back every append since `mark`.
    pub(crate) fn rewind(&mut self, mark: Mark) {
        self.size = mark.size;
        self.since_index = mark.since_index;
        self.modified_ms = mark.modified_ms;
        self.born_ms = mark.born_ms;
        self.max_timestamp = mark.max_timestamp;
        self.index.truncate(mark.entries);
        self.cut_to(mark.size);
    }

    fn cut_to(&mut self, size: u64) {
        // A cut that fails leaves bytes past the size the segment counts; the next append writes over them,
        // and recovery after a crash before then finds them as it would a torn tail.
        self.log_dirty = true;
        self.view.log_file().set_len(size).ok();
    }

    /// Makes everything appended so far visible to readers.
    pub(crate) fn publish(&self) {
        self.view.publish(self.size);
        self.index.publish();
    }

    /// Flushes the log and the index, whichever changed: for the roll that seals the segment and for a clean close.
    pub(crate) fn sync(&mut self) -> io::Result<()> {
        self.sync_log()?;
        self.index.sync()
    }

    /// Flushes the log if it changed, and not the index: what an acknowledgement or the timer needs. The active segment's
    /// index is never trusted after a stop that did not vouch for the log (recovery walks the segment and writes the index
    /// again from it), and a stop that vouches flushed it, so flushing it with every append bought nothing but an fsync.
    pub(crate) fn sync_log(&mut self) -> io::Result<()> {
        if self.log_dirty {
            self.view.log_file().sync_data()?;
            self.log_dirty = false;
        }
        Ok(())
    }

    /// Brings the segment in line with what recovery found: cut the log to its valid length, flush the cut, and
    /// make the index what the log says it should be.
    pub(crate) fn adopt(&mut self, scanned: &Scanned) -> io::Result<()> {
        if scanned.valid_end < self.size {
            let log = self.view.log_file();
            log.set_len(scanned.valid_end)?;
            // The cut is flushed: otherwise a second crash brings back the bytes just decided against.
            log.sync_data()?;
            self.size = scanned.valid_end;
        }
        if !self.index.view().matches(&scanned.index)? {
            self.index.rewrite(&scanned.index)?;
        }
        self.since_index = scanned.since_index;
        self.max_timestamp = scanned.max_timestamp;
        self.max_timestamp_known = true;
        self.publish();
        Ok(())
    }

    /// Brings the segment in line with a walk of only its end (a log the last stop vouches for): the log and the
    /// index are taken as they are.
    pub(crate) fn adopt_tail(&mut self, tail: &Tail) {
        self.since_index = tail.since_index;
        self.publish();
    }

    /// The last entry of the index, if any.
    pub(crate) fn last_index_entry(&self) -> io::Result<Option<Entry>> {
        self.index.view().last()
    }

    /// The segment, no longer written: from here it is immutable. The caller has flushed it.
    pub(crate) fn into_sealed(self) -> SealedSegment<F> {
        let max_timestamp = if self.max_timestamp_known {
            OnceLock::from(self.max_timestamp)
        } else {
            OnceLock::new()
        };
        SealedSegment::from_parts(self.view, self.size, self.modified_ms, max_timestamp)
    }
}

/// A timestamp that is one: -1 means a batch has none.
fn known(t: TimestampMs) -> Option<TimestampMs> {
    (t.get() >= 0).then_some(t)
}

impl<F: Fs> ActiveSegment<F> {
    /// Writes a stamped batch at `pos`, its header (stamped apart) and its body (the producer's bytes, not copied) in one
    /// positioned gather write. Readers see only what is committed, after the write; a stop part-way leaves a batch whose
    /// length or checksum does not fit, which recovery cuts.
    fn write_batch(&self, batch: &Stamped<'_>, pos: u64) -> io::Result<()> {
        self.view
            .log_file()
            .write_all_vectored_at(&[batch.header(), batch.body()], pos)
    }
}
