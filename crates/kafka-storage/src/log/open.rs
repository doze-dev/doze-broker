//! Opening a partition: finding its segments, recovering the active one, and working out what of it this
//! process may treat as already on disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use kafka_wire::ids::{Offset, TimestampMs};

use super::shared::Shared;
use super::{LEADER_EPOCH, LogConfig, PartitionLog, Trust};
use crate::damage::{Damage, is_kept, kept_before};
use crate::error::{Doing, StorageError};
use crate::fs::Fs;
use crate::fs::FsFile;
use crate::gap::fill;
use crate::offset_file::LOG_START;
use crate::own_files::is_ours;
use crate::salvage::end_of_later_batches;
use crate::scan::{scan, scan_tail};
use crate::segment::{
    ActiveSegment, SealedSegment, base_of_index, base_of_log, log_path, remove_files,
};

/// What a directory held.
struct Found {
    bases: Vec<Offset>,
    /// Names were removed, so the directory's entries changed.
    tidied: bool,
    /// What earlier opens cut and kept.
    damage: Vec<Damage>,
}

/// Removes what an interrupted operation left (temporary files, an index with no log) and lists the segments.
fn tidy<F: Fs>(fs: &F, dir: &Path) -> Result<Found, StorageError> {
    let entries = fs.list_dir(dir).doing("listing the partition directory")?;
    let mut bases: Vec<Offset> = entries
        .iter()
        .filter_map(|e| base_of_log(&e.name))
        .collect();
    bases.sort();
    let mut tidied = false;
    for entry in &entries {
        let stray_index =
            base_of_index(&entry.name).is_some_and(|b| bases.binary_search(&b).is_err());
        let unfinished = entry.name.ends_with(".tmp") && is_ours(&entry.name);
        if unfinished || stray_index {
            tidied |= fs
                .remove_file(&dir.join(&entry.name))
                .doing("removing a leftover file")?;
        }
    }
    let mut damage = Vec::new();
    for entry in entries.iter().filter(|e| is_kept(&e.name)) {
        if entry.name.ends_with(".tmp") {
            continue;
        }
        let kept = fs
            .stat(&dir.join(&entry.name))
            .doing("looking at what was kept of a damaged segment")?;
        damage.extend(kept_before(&entry.name, kept.bytes));
    }
    Ok(Found {
        bases,
        tidied,
        damage,
    })
}

/// Removes the newest segment if it is an empty leftover of a roll that failed: one that begins inside the one before it,
/// or that follows one with a torn tail after it. A roll that
/// failed half way (the log created, the index could not be) cleans up after itself, but the removal is only in
/// memory until the directory is flushed, and a power cut can bring the empty file back while the old segment
/// went on taking appends. Left alone it would make the log end at the leftover's base and hide the records
/// after it. Only an empty segment can be such a leftover: appends never go to a segment that failed to start.
///
/// One that begins after the last good batch of the segment before it is no leftover, whatever follows that batch: the
/// records up to where it begins were there when it was made, so the bytes are damage, and the empty segment is what
/// says which offsets were given.
fn drop_stale_tail<F: Fs>(
    fs: &F,
    dir: &Path,
    found: &mut Found,
    interval: u64,
) -> Result<(), StorageError> {
    while let [.., previous, last] = found.bases.as_slice() {
        let (previous, last) = (*previous, *last);
        let empty = fs
            .open_existing(&log_path(dir, last))
            .and_then(|f| f.size())
            .doing("checking a segment")?
            == 0;
        if !empty {
            return Ok(());
        }
        let before = SealedSegment::open(fs, dir, previous, interval).doing("opening a segment")?;
        let (end, valid_to) = before.tail().doing("checking a segment")?;
        // A real successor is only made after its predecessor was flushed whole. So an empty one is a leftover if
        // the predecessor goes on past where it begins, or if it ends there and has bytes that are not a batch after
        // its last: appends went on in it after the roll failed, and a power cut tore the last of them.
        if end < last || (end == last && valid_to == before.size()) {
            return Ok(());
        }
        remove_files(fs, dir, last).doing("removing a stale segment")?;
        found.bases.pop();
        found.tidied = true;
    }
    Ok(())
}

fn make_dir<F: Fs>(fs: &F, dir: &Path) -> Result<(), StorageError> {
    let made = fs
        .create_dir(dir)
        .doing("creating the partition directory")?;
    if let (true, Some(parent)) = (made, dir.parent()) {
        // The new directory's own entry, in its parent.
        fs.sync_dir(parent).doing("flushing the data directory")?;
    }
    Ok(())
}

impl<F: Fs> PartitionLog<F> {
    /// Opens (creating if need be) the partition in `dir`, recovering what a crash left. The active segment is
    /// walked batch by batch and cut at the first that is not whole: an interrupted append, a zero-filled tail
    /// after a power cut, a body that never fully reached the disk. If whole batches follow the damage, it is mended: they
    /// stay, and what is damaged is kept in a file (`log/mend.rs`). The index is made to agree with the log, which wins. Segments below the recorded log start are removed.
    ///
    /// Nothing read back is taken to be on disk unless `trust` vouches for it: the previous process may have
    /// been killed with these bytes in the page cache, where they read back perfectly and a power cut would
    /// take them. What is not vouched for starts dirty, so the first [`PartitionLog::sync`] covers it. A
    /// vouched log was flushed whole, so only its end is walked.
    ///
    /// If the recorded log start is beyond the end of the records that survived (DeleteRecords is recorded
    /// durably, the records it covered were not), the log carries on from the recorded start: offsets below it
    /// are never handed out again.
    ///
    /// # Errors
    /// A failed file operation.
    pub fn open(
        fs: F,
        dir: PathBuf,
        config: LogConfig,
        trust: Trust,
    ) -> Result<Self, StorageError> {
        make_dir(&fs, &dir)?;
        let mut found = tidy(&fs, &dir)?;
        let interval = config.index_interval_bytes;
        drop_stale_tail(&fs, &dir, &mut found, interval)?;
        let recorded = LOG_START
            .read(&fs, &dir)
            .doing("reading where the log starts (log-start)")?;
        let Some((last, earlier)) = found.bases.split_last() else {
            return Self::fresh(fs, dir, config, found, recorded);
        };
        let sealed = earlier
            .iter()
            .map(|base| SealedSegment::open(&fs, &dir, *base, interval).doing("opening a segment"))
            .collect::<Result<Vec<_>, _>>()?;
        let (mut active, _) =
            ActiveSegment::open(&fs, &dir, *last, interval).doing("opening a segment")?;
        let recovered = recover_active(&mut active, *last, interval, trust)?;
        let (Recovered::Whole(end) | Recovered::Cut(end, _) | Recovered::Damaged(end)) = recovered;
        let first = sealed.first().map_or(*last, SealedSegment::base);
        let mut log = Self::assemble(fs, dir, config, sealed, active, (first, end));
        log.transactional = crate::transactional::exists(&log.fs, &log.dir)
            .doing("looking for the note that the log holds transactions")?;
        log.dir_dirty = found.tidied;
        log.damage = found.damage;
        match recovered {
            Recovered::Whole(_) => {}
            Recovered::Cut(_, torn) => log.damage.push(torn),
            Recovered::Damaged(_) => {
                log.mend(log.active.base())?;
            }
        }
        log.cover_up_to(resumes_at(&log.damage))?;
        log.mend_the_end(trust)?;
        log.carry_on_from(recorded)?;
        log.finish_interrupted_deletes()?;
        if trust == Trust::Unvouched {
            log.active.mark_unflushed();
            log.dir_dirty = true;
            log.append_seq = 1; // one append nobody has flushed: what was read back
            log.shared.sync.send_modify(|s| s.through = None);
        }
        Ok(log)
    }

    /// A partition with no segments yet: nothing to recover and nothing to doubt. If DeleteRecords had recorded
    /// a start, the first segment begins there; if records were kept apart from the log, after them.
    fn fresh(
        fs: F,
        dir: PathBuf,
        config: LogConfig,
        found: Found,
        recorded: Offset,
    ) -> Result<Self, StorageError> {
        let recorded = recorded.max(resumes_at(&found.damage));
        let (active, _) = ActiveSegment::open(&fs, &dir, recorded, config.index_interval_bytes)
            .doing("creating the first segment")?;
        let mut log = Self::assemble(fs, dir, config, Vec::new(), active, (recorded, recorded));
        log.transactional = crate::transactional::exists(&log.fs, &log.dir)
            .doing("looking for the note that the log holds transactions")?;
        // Its name is not flushed here: the flush that an acknowledgement waits for flushes it too.
        log.dir_dirty = true;
        log.dir_dirty |= found.tidied;
        log.damage = found.damage;
        Ok(log)
    }

    /// Makes the log end no earlier than `offset`, which is after records that were cut off its end: batches that hold
    /// nothing take the offsets between, so that a consumer that has read what is left gets to the end. They are flushed
    /// with what is appended next, and the next open writes them again if the power takes them.
    fn cover_up_to(&mut self, offset: Offset) -> Result<(), StorageError> {
        if offset <= self.end {
            return Ok(());
        }
        let at = self.active.newest_ms().doing("dating the segment")?;
        let filling = fill(self.end, offset, TimestampMs::from_wire(at)).doing("filling a gap")?;
        let Some(filling) = filling else {
            return self.end_no_earlier_than(offset);
        };
        let mark = self.active.mark();
        for (base, batch) in filling {
            let stamped = batch.stamped(base, None).under_leader_epoch(LEADER_EPOCH);
            if let Err(e) = self.active.append(&stamped, at) {
                self.active.rewind(mark);
                return Err(e).doing("filling a gap");
            }
        }
        self.active.publish();
        self.end = offset;
        self.append_seq += 1;
        self.shared.end.send_replace(offset);
        Ok(())
    }

    /// Makes the log end no earlier than `offset`, before which there is nothing to read. The segment
    /// holding what survived is flushed and sealed, its name too, and a new one begins at `offset`.
    fn end_no_earlier_than(&mut self, offset: Offset) -> Result<(), StorageError> {
        if offset > self.end {
            self.flush_active()?;
            self.flush_directory()?;
            self.end = offset;
            self.start_segment()?;
            self.shared.end.send_replace(offset);
        }
        Ok(())
    }

    /// Makes the log begin no earlier than `recorded` and end no earlier: a start recorded durably can outlive
    /// the records it covered (they were never flushed), and the log must not hand out those offsets again.
    fn carry_on_from(&mut self, recorded: Offset) -> Result<(), StorageError> {
        self.end_no_earlier_than(recorded)?;
        if recorded > self.start {
            self.start = recorded;
            self.shared.set_start(recorded);
        }
        Ok(())
    }

    /// A crash between recording a new start and removing the segments below it leaves them on disk, invisible.
    /// Finish the job. The start is recorded again first: this process read it from the page cache, and a power
    /// cut after the removals must not bring back a start that does not cover the hole they leave.
    fn finish_interrupted_deletes(&mut self) -> Result<(), StorageError> {
        if self.sealed.is_empty() || self.second_base() > self.start {
            return Ok(());
        }
        LOG_START
            .write(&self.fs, &self.dir, self.start)
            .doing("recording the log start")?;
        while !self.sealed.is_empty() && self.second_base() <= self.start {
            self.drop_oldest()?;
        }
        Ok(())
    }

    fn assemble(
        fs: F,
        dir: PathBuf,
        config: LogConfig,
        sealed: Vec<SealedSegment<F>>,
        active: ActiveSegment<F>,
        (start, end): (Offset, Offset),
    ) -> Self {
        let mut views: Vec<_> = sealed.iter().map(SealedSegment::view).collect();
        views.push(active.view());
        let shared = Arc::new(Shared::new(views, start, end));
        Self {
            fs,
            dir,
            config,
            sealed,
            active,
            end,
            start,
            shared,
            append_seq: 0,
            synced_seq: 0,
            dir_dirty: false,
            offline: None,
            transactional: false,
            damage: Vec::new(),
            turn: Arc::default(),
        }
    }

    /// What recovery cut off this log: by this open, and by earlier ones as far as it was kept.
    #[must_use]
    pub fn damage(&self) -> &[Damage] {
        &self.damage
    }

    /// Whether this log holds, or may hold, transactional batches or transaction markers. If not, it has no transactions
    /// and is not to be read to find out.
    #[must_use]
    pub fn holds_transactions(&self) -> bool {
        self.transactional
    }

    /// Notes, durably and before the first is written, that this log is to hold a transactional batch or a transaction
    /// marker. A note already made is not made again.
    ///
    /// # Errors
    /// A failed write of the note, which takes the log offline like any failed flush.
    pub fn note_transactions(&mut self) -> Result<(), StorageError> {
        if self.transactional {
            return Ok(());
        }
        if let Err(e) = crate::transactional::record(&self.fs, &self.dir) {
            return Err(self.fail("recording that the log holds transactions", e));
        }
        self.transactional = true;
        Ok(())
    }
}

/// Where a log these were cut off goes on: after every record in them.
fn resumes_at(damage: &[Damage]) -> Offset {
    let furthest = damage.iter().map(|d| d.resumes_at).max();
    furthest.unwrap_or(Offset::ZERO)
}

/// What the newest segment was found to be.
enum Recovered {
    /// Whole batches to the end, which is at this offset.
    Whole(Offset),
    /// The same, once what an interrupted append left at the end was cut.
    Cut(Offset, Damage),
    /// Damaged with whole batches after it, the last of which ends at this offset. Nothing was changed.
    Damaged(Offset),
}

/// Brings the active segment to a consistent state, unless it takes mending, and says where it ends.
///
/// Not vouched for, the whole segment is walked and every batch's checksum checked. Vouched for, it was flushed
/// whole by the stop that vouches, so only the stretch from the last index entry to the end is walked (checksums
/// and all); if that stretch is not whole after all, nothing is trusted and the whole segment is walked.
fn recover_active<F: Fs>(
    active: &mut ActiveSegment<F>,
    base: Offset,
    interval: u64,
    trust: Trust,
) -> Result<Recovered, StorageError> {
    let size = active.size();
    let log = active.view().log_file().clone();
    if trust == Trust::Vouched && size > 0 {
        let last = active.last_index_entry().doing("reading the index")?;
        let tail = match last {
            Some(entry) => {
                scan_tail(log.as_ref(), size, entry).doing("scanning the active segment")?
            }
            None => None,
        };
        if let Some(tail) = tail {
            active.adopt_tail(&tail);
            return Ok(Recovered::Whole(tail.next_offset));
        }
    }
    let scanned =
        scan(log.as_ref(), size, base, interval, 0).doing("scanning the active segment")?;
    let end = scanned.next_offset;
    let mut recovered = Recovered::Whole(end);
    if scanned.valid_end < size {
        let later = end_of_later_batches(log.as_ref(), (scanned.valid_end, size), end)
            .doing("looking behind a damaged batch")?;
        if let Some(after) = later {
            return Ok(Recovered::Damaged(after.max(end)));
        }
        recovered = Recovered::Cut(
            end,
            Damage {
                offset: end,
                bytes: size - scanned.valid_end,
                kept: None,
                resumes_at: end,
                now: true,
            },
        );
    }
    active
        .adopt(&scanned)
        .doing("recovering the active segment")?;
    Ok(recovered)
}
