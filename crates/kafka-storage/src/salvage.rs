//! Looking for whole batches among damaged bytes, and judging the offsets they claim.
//!
//! A batch's offset is outside its checksum: a batch can be whole and say it is somewhere it is not. The offsets of a log
//! only grow, so a false one gives itself away: the batches after it carry on from where it should have been.

use std::io;

use kafka_wire::batch::{HEADER_LEN, Peek};
use kafka_wire::ids::{Offset, TimestampMs};

use crate::fs::FsFile;
use crate::scan::{Window, scan_from};

/// The first whole batch at or after `pos`, and where it is. The damage may have hit a length, so where the next batch
/// begins is not known: every position is tried. A batch is one if its checksum says so.
pub(crate) fn next_whole<L: FsFile>(
    window: &mut Window<'_, L>,
    mut pos: u64,
    size: u64,
) -> io::Result<Option<(u64, Peek)>> {
    while pos.saturating_add(HEADER_LEN as u64) <= size {
        let ahead = window.ahead(pos, HEADER_LEN)?;
        let Some(step) = ahead.windows(HEADER_LEN).position(may_begin_batch) else {
            // The last positions of this stretch did not have a whole header in it.
            pos += (ahead.len().saturating_sub(HEADER_LEN) + 1) as u64;
            continue;
        };
        pos += step as u64;
        if let Some(peek) = whole_at(window, pos, size)? {
            return Ok(Some((pos, peek)));
        }
        pos += 1;
    }
    Ok(None)
}

/// The batch at `pos`, if a whole one with the right checksum is there.
pub(crate) fn whole_at<L: FsFile>(
    window: &mut Window<'_, L>,
    pos: u64,
    size: u64,
) -> io::Result<Option<Peek>> {
    let Ok(peek) = Peek::read(window.read(pos, HEADER_LEN)?) else {
        return Ok(None);
    };
    if pos.saturating_add(peek.total_len) > size {
        return Ok(None);
    }
    let len = usize::try_from(peek.total_len).unwrap_or(usize::MAX);
    Ok(Peek::read_verified(window.read(pos, len)?).ok())
}

/// Whether a batch could begin with these bytes: the format's number, 2, is where it should be. Almost every wrong
/// position is passed over by this alone.
fn may_begin_batch(header: &[u8]) -> bool {
    header.get(16) == Some(&2)
}

/// Whether a batch that begins `missing` bytes after the last good one, which ended at the offset `expected`, can be at
/// the offset it claims: not before `expected`, and not further on than batches in those bytes could have taken the log
/// (with none missing, what compaction may have left out of a segment). A flipped high bit is far past that.
pub(crate) fn can_be_at(peek: &Peek, expected: i64, missing: u64) -> bool {
    let most_batches = i64::try_from(missing / HEADER_LEN as u64).unwrap_or(i64::MAX);
    let furthest = most_batches
        .saturating_add(1)
        .saturating_mul(i64::from(i32::MAX))
        .saturating_add(expected);
    peek.base_offset >= expected && peek.base_offset <= furthest && peek.next_offset().is_some()
}

/// Whether the batch after `peek` shows that `peek` is not at the offset it claims: `peek` left a gap after `expected`,
/// and the following one is in that gap or in `peek` itself.
pub(crate) fn contradicts(following: &Peek, peek: &Peek, expected: i64) -> bool {
    peek.base_offset > expected
        && following.base_offset >= expected
        && peek
            .next_offset()
            .is_none_or(|after| following.base_offset < after)
}

/// Looks for whole batches among the bytes from `from` to `size`, before which the log had got to `next`: the offset after
/// all of them, or `None` if there is none. The bytes at `from` count too: a batch can be whole and only its offset false.
pub(crate) fn end_of_later_batches<L: FsFile>(
    log: &L,
    (from, size): (u64, u64),
    next: Offset,
) -> io::Result<Option<Offset>> {
    let mut window = Window::new(log, size);
    let mut furthest = Furthest::new(from, next.get());
    let (mut pos, mut any) = (from, false);
    while let Some((at, peek)) = next_whole(&mut window, pos, size)? {
        furthest.found(at, peek);
        any = true;
        pos = at.saturating_add(peek.total_len);
    }
    Ok(any.then(|| Offset::new(furthest.offset()).unwrap_or(next)))
}

/// Follows the batches found among damaged bytes, to say the offset after all of them.
pub(crate) struct Furthest {
    /// The offset after the batches judged so far.
    after: i64,
    /// Where the last batch found ended.
    end: u64,
    /// The last batch found, how many bytes were missing before it: not judged until the one after it is seen.
    last: Option<(Peek, u64)>,
    /// What the batch before `last` claimed to end at, if `last` is all that speaks against it.
    doubted: Option<i64>,
}

impl Furthest {
    /// Begins at the position `from`, where the last good batch ended, at the offset `expected`.
    pub(crate) fn new(from: u64, expected: i64) -> Self {
        Self {
            after: expected,
            end: from,
            last: None,
            doubted: None,
        }
    }

    pub(crate) fn found(&mut self, pos: u64, peek: Peek) {
        self.doubted = None;
        self.judge(Some(&peek));
        self.last = Some((peek, pos.saturating_sub(self.end)));
        self.end = pos.saturating_add(peek.total_len);
    }

    /// Takes the last batch's word for where it ends, or, if that cannot be, counts its offsets after the others'.
    fn judge(&mut self, following: Option<&Peek>) {
        let Some((peek, missing)) = self.last.take() else {
            return;
        };
        let possible = can_be_at(&peek, self.after, missing);
        let denied = following.is_some_and(|f| contradicts(f, &peek, self.after));
        let counted = self
            .after
            .saturating_add(i64::from(peek.last_offset_delta))
            .saturating_add(1);
        let claimed = peek.next_offset().filter(|_| possible);
        if denied {
            self.doubted = claimed;
        }
        self.after = claimed.filter(|_| !denied).unwrap_or(counted);
    }

    /// The offset after all of them. Of two that contradict each other with nothing after them to say which is right, the
    /// further one counts: offsets left out harm nobody, one given twice does.
    pub(crate) fn offset(mut self) -> i64 {
        self.judge(None);
        self.after.max(self.doubted.unwrap_or(0))
    }
}

/// A stretch of a segment that holds nothing to be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Hole {
    /// Where it begins and ends in the file.
    pub from: u64,
    pub to: u64,
    /// The offset after the good batches before it, and the offset of the first good one after it (or of the next segment).
    pub offset: Offset,
    pub resumes_at: Offset,
    /// The newest timestamp of the records before it.
    pub after_ms: Option<TimestampMs>,
}

/// The holes in a finished segment that begins at the offset `base` and is followed by one that begins at `next`.
pub(crate) fn holes<L: FsFile>(
    log: &L,
    size: u64,
    (base, next): (Offset, Offset),
) -> io::Result<Vec<Hole>> {
    let mut window = Window::new(log, size);
    let (mut pos, mut at) = (0, base);
    let mut out = Vec::new();
    while pos < size {
        let run = scan_from(&mut window, size, (pos, at), next)?;
        if run.valid_end == size {
            break;
        }
        let (to, resumes_at) =
            first_good(&mut window, (run.valid_end, size), (run.next_offset, next))?;
        out.push(Hole {
            from: run.valid_end,
            to,
            offset: run.next_offset,
            resumes_at,
            after_ms: run.max_timestamp,
        });
        (pos, at) = (to, resumes_at);
    }
    Ok(out)
}

/// The first batch after the damage at `from` that is whole and at an offset that can be, and that offset; the end of the
/// segment if there is none.
fn first_good<L: FsFile>(
    window: &mut Window<'_, L>,
    (from, size): (u64, u64),
    (expected, next): (Offset, Offset),
) -> io::Result<(u64, Offset)> {
    let mut pos = from;
    while let Some((at, peek)) = next_whole(window, pos, size)? {
        let after = at.saturating_add(peek.total_len);
        let inside = peek.base_offset >= expected.get()
            && peek.next_offset().is_some_and(|end| end <= next.get());
        if inside {
            let following = whole_at(window, after, size)?;
            let denied = following.is_some_and(|f| contradicts(&f, &peek, expected.get()));
            if let (false, Some(offset)) = (denied, Offset::new(peek.base_offset)) {
                return Ok((at, offset));
            }
        }
        pos = after;
    }
    Ok((size, next))
}

#[cfg(test)]
mod tests;
