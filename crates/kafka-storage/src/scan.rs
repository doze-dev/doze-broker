//! Walking a segment's batches from the start: where the valid log ends, the offset after its last batch, and
//! the index it should have. The log is its own write-ahead log, so recovery is this walk and a cut.
//!
//! It changes nothing. Opening a partition acts on the result (cut, rewrite the index); reading a closed
//! partition's bounds only looks, so the two cannot disagree about where a partition ends.

use std::io;

use kafka_wire::batch::Peek;
use kafka_wire::ids::{Offset, TimestampMs};

use crate::fs::FsFile;
use crate::index::Entry;
use crate::salvage::{can_be_at, contradicts, whole_at};

const HEADER: usize = kafka_wire::batch::HEADER_LEN;
/// How much a scan reads at a time: a read per batch header and another per body would be two system calls a
/// batch, which over a segment is most of the time it takes.
const WINDOW: usize = 1 << 20;

/// What a walk found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scanned {
    /// Where the valid log ends, in bytes.
    pub valid_end: u64,
    /// The offset after the last good batch (the segment's base if it has none).
    pub next_offset: Offset,
    /// The sparse index this log should have.
    pub index: Vec<Entry>,
    /// Bytes since the last index entry.
    pub since_index: u64,
    /// The newest timestamp of any record.
    pub max_timestamp: Option<TimestampMs>,
}

/// Serves the many small sequential reads of a walk from one larger read.
pub(crate) struct Window<'a, L: FsFile> {
    file: &'a L,
    size: u64,
    /// The buffer, kept at the largest size it has needed: a refill reads over it without zeroing it again.
    buf: Vec<u8>,
    /// How much of `buf` holds file bytes, and where in the file they begin.
    valid: usize,
    at: u64,
}

impl<'a, L: FsFile> Window<'a, L> {
    pub(crate) fn new(file: &'a L, size: u64) -> Self {
        Self {
            file,
            size,
            buf: Vec::new(),
            valid: 0,
            at: 0,
        }
    }

    /// All that is held from `pos` on, at least `n` bytes (fewer at the end of the file): for a search, which would
    /// otherwise read the file again for every step it takes.
    pub(crate) fn ahead(&mut self, pos: u64, n: usize) -> io::Result<&[u8]> {
        self.read(pos, n)?;
        let from = usize::try_from(pos.saturating_sub(self.at)).unwrap_or(usize::MAX);
        Ok(self.buf.get(from..self.valid).unwrap_or_default())
    }

    /// Up to `n` bytes at `pos`, fewer at the end of the file.
    pub(crate) fn read(&mut self, pos: u64, n: usize) -> io::Result<&[u8]> {
        let end = pos + n as u64;
        let held = self.at..self.at + self.valid as u64;
        if !(held.contains(&pos) && end <= held.end) {
            let want = n
                .max(WINDOW)
                .min(usize::try_from(self.size.saturating_sub(pos)).unwrap_or(usize::MAX));
            if self.buf.len() < want {
                self.buf.resize(want, 0);
            }
            let mut filled = 0;
            while filled < want {
                let dst = self.buf.get_mut(filled..want).unwrap_or_default();
                let got = self.file.read_at(dst, pos + filled as u64)?;
                if got == 0 {
                    break;
                }
                filled += got;
            }
            self.valid = filled;
            self.at = pos;
        }
        let from = usize::try_from(pos - self.at).unwrap_or(usize::MAX);
        let held = self.buf.get(from..self.valid).unwrap_or_default();
        Ok(held.get(..n).unwrap_or(held))
    }
}

// fuzz:parser fuzz_recovery
/// Walks the log of `size` bytes whose first offset is `base`. A batch is good when its header is whole, it is
/// format v2, it fits in the file, it holds at least one record, its offsets do not go backwards, and its shape
/// is consistent; its checksum is verified too if it starts at or after `crc_from`, and so is that the offset it claims
/// can be and is not contradicted by the batch after it. The walk stops at the first
/// batch that is not good: that covers an interrupted append, a zero-filled tail after a power cut, and a body
/// that never fully reached the disk.
pub(crate) fn scan<L: FsFile>(
    log: &L,
    size: u64,
    base: Offset,
    interval: u64,
    crc_from: u64,
) -> io::Result<Scanned> {
    walk(
        &mut Window::new(log, size),
        size,
        (0, base),
        interval,
        Checks {
            crc_from,
            before: i64::MAX,
        },
    )
}

/// Like [`scan`], every checksum checked, from the batch at `pos`, which is to be at the offset `base` or later; no batch
/// that goes on past the offset `before` is good. The caller keeps the window, so that a walk in pieces reads the log once.
pub(crate) fn scan_from<L: FsFile>(
    window: &mut Window<'_, L>,
    size: u64,
    (pos, base): (u64, Offset),
    before: Offset,
) -> io::Result<Scanned> {
    let checks = Checks {
        crc_from: 0,
        before: before.get(),
    };
    walk(window, size, (pos, base), u64::MAX, checks)
}

/// What a walk holds a batch to besides its shape.
#[derive(Clone, Copy)]
struct Checks {
    /// Checksums, and offsets that no checksum covers, are checked from this position on.
    crc_from: u64,
    /// The offset where the log is known to have ended.
    before: i64,
}

fn walk<L: FsFile>(
    window: &mut Window<'_, L>,
    size: u64,
    (pos, base): (u64, Offset),
    interval: u64,
    checks: Checks,
) -> io::Result<Scanned> {
    let mut found = Scanned {
        valid_end: pos,
        next_offset: base,
        index: Vec::new(),
        since_index: 0,
        max_timestamp: None,
    };
    while found.valid_end < size {
        let pos = found.valid_end;
        let Some(peek) = next_good(window, pos, size, found.next_offset, checks)? else {
            break;
        };
        found.since_index += peek.total_len;
        if found.index.is_empty() || found.since_index >= interval {
            found.index.push(Entry {
                offset: peek.base_offset,
                position: pos,
            });
            found.since_index = 0;
        }
        found.next_offset = peek
            .next_offset()
            .and_then(Offset::new)
            .unwrap_or(found.next_offset);
        found.max_timestamp = found
            .max_timestamp
            .max(Some(peek.max_timestamp).filter(|t| t.get() >= 0));
        found.valid_end = pos + peek.total_len;
    }
    Ok(found)
}

/// The batch at `pos` if it is good, `None` if the log ends validly before it.
fn next_good<L: FsFile>(
    window: &mut Window<'_, L>,
    pos: u64,
    size: u64,
    expect_at_least: Offset,
    checks: Checks,
) -> io::Result<Option<Peek>> {
    let Ok(peek) = Peek::read(window.read(pos, HEADER)?) else {
        return Ok(None);
    };
    let fits = pos
        .checked_add(peek.total_len)
        .is_some_and(|end| end <= size);
    let forwards = peek.base_offset >= expect_at_least.get();
    let advances = peek.next_offset().is_some_and(|end| end <= checks.before);
    if !(fits && forwards && advances) {
        return Ok(None);
    }
    if pos >= checks.crc_from {
        let whole = window.read(pos, usize::try_from(peek.total_len).unwrap_or(usize::MAX))?;
        if Peek::read_verified(whole).is_err()
            || misplaced(window, pos, size, &peek, expect_at_least)?
        {
            return Ok(None);
        }
    }
    Ok(Some(peek))
}

/// Whether the whole batch `peek` at `pos` is not at the offset it claims, which its checksum does not cover. One that
/// carries on where the log had got to is; one that leaves a gap (compaction does) is judged by the batch after it.
fn misplaced<L: FsFile>(
    window: &mut Window<'_, L>,
    pos: u64,
    size: u64,
    peek: &Peek,
    expected: Offset,
) -> io::Result<bool> {
    let expected = expected.get();
    if peek.base_offset == expected {
        return Ok(false);
    }
    if !can_be_at(peek, expected, 0) {
        return Ok(true);
    }
    let following = whole_at(window, pos + peek.total_len, size)?;
    Ok(following.is_some_and(|f| contradicts(&f, peek, expected)))
}

/// What a walk of only the end of a log found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tail {
    /// The offset after the last batch.
    pub next_offset: Offset,
    /// Bytes since the last index entry.
    pub since_index: u64,
}

/// Walks only from the last index entry to the end of a log, checking every batch's shape and checksum, for a
/// log the last stop vouches for: it was flushed whole, so there is no need to read all of it again. `None` if
/// the tail is not whole after all (the caller then walks the whole log, trusting nothing).
pub(crate) fn scan_tail<L: FsFile>(log: &L, size: u64, last: Entry) -> io::Result<Option<Tail>> {
    // An entry is the start of a batch, so it lies before the end: one at or past it (a damaged index) vouches for
    // nothing, and walking from it would find nothing to walk and call that whole.
    if last.position >= size {
        return Ok(None);
    }
    let checks = Checks {
        crc_from: 0,
        before: i64::MAX,
    };
    let mut window = Window::new(log, size);
    let (mut pos, mut next, mut since) = (last.position, last.offset, 0u64);
    let mut first = true;
    while pos < size {
        let Some(offset) = Offset::new(next) else {
            return Ok(None);
        };
        let Some(peek) = next_good(&mut window, pos, size, offset, checks)? else {
            return Ok(None);
        };
        // The batch the entry is for does not count towards the next entry: it is the entry.
        if !first {
            since += peek.total_len;
        }
        first = false;
        let Some(after) = peek.next_offset() else {
            return Ok(None);
        };
        next = after;
        pos += peek.total_len;
    }
    let next_offset = Offset::new(next).unwrap_or(Offset::ZERO);
    Ok((pos == size).then_some(Tail {
        next_offset,
        since_index: since,
    }))
}

/// The offset after the last batch of a log, and where in the file its last whole batch ends, found by walking
/// forward from the last index entry (no need to read the whole segment) and judging batches by their headers alone.
/// A log whose second number is less than its size has bytes after its last batch that are not one.
pub(crate) fn tail_end<L: FsFile>(
    log: &L,
    size: u64,
    last_entry: Option<Entry>,
    base: Offset,
) -> io::Result<(Offset, u64)> {
    let (mut pos, mut next) = match last_entry {
        Some(e) => (e.position, Offset::new(e.offset).unwrap_or(base)),
        None => (0, base),
    };
    let mut window = Window::new(log, size);
    while pos < size {
        let Ok(peek) = Peek::read(window.read(pos, HEADER)?) else {
            break;
        };
        let Some(after) = peek.next_offset().and_then(Offset::new) else {
            break;
        };
        if pos.saturating_add(peek.total_len) > size {
            break;
        }
        next = after;
        pos += peek.total_len;
    }
    Ok((next, pos))
}

/// The newest timestamp of any record in a log, read from batch headers alone.
pub(crate) fn max_timestamp<L: FsFile>(log: &L, size: u64) -> io::Result<Option<TimestampMs>> {
    let scanned = scan(log, size, Offset::ZERO, u64::MAX, u64::MAX)?;
    Ok(scanned.max_timestamp)
}

#[cfg(test)]
mod tests;
