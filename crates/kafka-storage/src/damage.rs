//! What recovery cuts off a segment that has whole batches after the damage, kept in a file beside it.
//!
//! An append the power interrupted leaves bytes at the end that are no batch, and nothing after them: those are cut and
//! that is all. Whole batches after the damage are something else: records that were written and acknowledged, behind a
//! place the disk (or something that writes to it) spoiled. The log cannot go on past the place, so they leave it, but
//! they are not thrown away: everything from the damage to the end of the file goes, flushed, to
//! `<base>.log.damaged-<position>-<offset>-<resumes at>` before the segment is cut.
//!
//! The file's name also says which offset the log must go on from, so that no offset of a record in it is given to
//! another one, whatever the power does between the cut and the next append. Nothing here ever removes such a file (it
//! goes with its topic).

use std::io;
use std::path::Path;

use kafka_wire::batch::{HEADER_LEN, Peek};
use kafka_wire::ids::Offset;

use crate::fs::{Fs, FsFile};
use crate::scan::Window;

/// Between a segment's file name and the numbers.
const MARK: &str = ".log.damaged-";
/// How much is copied, or looked through, at a time.
const STEP: usize = 1 << 20;

/// Bytes that recovery cut off a log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Damage {
    /// The first offset that is no longer in the log.
    pub offset: Offset,
    /// How many bytes were cut.
    pub bytes: u64,
    /// The file they are in, beside the log; `None` if nothing followed the damage (an append that was interrupted).
    pub kept: Option<String>,
    /// Where the log goes on.
    pub resumes_at: Offset,
    /// Whether this open cut them; if not, an earlier one did and the file is still there.
    pub now: bool,
}

/// What an earlier open kept, if `name` is such a file's.
pub(crate) fn kept_before(name: &str, bytes: u64) -> Option<Damage> {
    let (_, numbers) = name.split_once(MARK)?;
    let mut numbers = numbers.split('-').map(|n| n.parse::<i64>().ok());
    let (_position, offset, resumes_at) = (numbers.next()??, numbers.next()??, numbers.next()??);
    Some(Damage {
        offset: Offset::new(offset)?,
        bytes,
        kept: Some(name.to_owned()),
        resumes_at: Offset::new(resumes_at)?,
        now: false,
    })
}

/// Whether a file name is one of these.
pub(crate) fn is_kept(name: &str) -> bool {
    name.contains(MARK)
}

/// Decides what to do with the bytes of the segment `base` from `from`, where its last good batch ends (the next offset
/// being `next`), to `size`: keeps them if a whole batch is among them. On return they may be cut.
///
/// # Errors
/// They could not be read or kept, and must not be cut.
pub(crate) fn before_cut<F: Fs>(
    fs: &F,
    dir: &Path,
    log: &F::File,
    base: Offset,
    (from, size): (u64, u64),
    next: Offset,
) -> io::Result<Damage> {
    let mut damage = Damage {
        offset: next,
        bytes: size - from,
        kept: None,
        resumes_at: next,
        now: true,
    };
    if let Some(after) = end_of_later_batches(log, from, size)? {
        damage.resumes_at = after.max(next);
        let name = format!(
            "{:020}{MARK}{from}-{next}-{}",
            base.get(),
            damage.resumes_at
        );
        copy(fs, dir, log, (from, size), &name)?;
        damage.kept = Some(name);
    }
    Ok(damage)
}

/// Looks for whole batches after the damage at `from`: the offset after the furthest one, or `None` if there is none.
///
/// The damage may have hit a length, so where the next batch begins is not known: every position is tried. A batch is one
/// if its checksum says so. (Its offset is outside the checksum, so one that seems to go backwards still counts: the batch
/// before it may be the one whose offset is wrong.)
fn end_of_later_batches<L: FsFile>(log: &L, from: u64, size: u64) -> io::Result<Option<Offset>> {
    let mut window = Window::new(log, size);
    let mut furthest = None;
    let mut pos = from.saturating_add(1);
    while pos.saturating_add(HEADER_LEN as u64) <= size {
        let ahead = window.read(pos, STEP)?;
        let Some(step) = ahead.windows(HEADER_LEN).position(may_begin_batch) else {
            // The last positions of this stretch did not have a whole header in it.
            pos += (ahead.len().saturating_sub(HEADER_LEN) + 1) as u64;
            continue;
        };
        pos += step as u64;
        let whole = match Peek::read(window.read(pos, HEADER_LEN)?) {
            Ok(peek) if pos.saturating_add(peek.total_len) <= size => Some(peek),
            _ => None,
        };
        let mut found = None;
        if let Some(peek) = whole {
            let len = usize::try_from(peek.total_len).unwrap_or(usize::MAX);
            if Peek::read_verified(window.read(pos, len)?).is_ok() {
                found = Some(peek);
            }
        }
        match found {
            Some(peek) => {
                furthest = furthest.max(peek.next_offset().and_then(Offset::new));
                pos += peek.total_len.max(1);
            }
            None => pos += 1,
        }
    }
    Ok(furthest)
}

/// Whether a batch could begin with these bytes: the format's number, 2, is where it should be. Almost every wrong
/// position is passed over by this alone.
fn may_begin_batch(header: &[u8]) -> bool {
    header.get(16) == Some(&2)
}

/// Copies a stretch of `log` to the file `name` in `dir`, whole and flushed or not there at all.
fn copy<F: Fs>(
    fs: &F,
    dir: &Path,
    log: &F::File,
    (from, to): (u64, u64),
    name: &str,
) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let (file, _) = fs.open_or_create(&tmp)?;
    file.set_len(0)?;
    let mut buf = vec![0; STEP];
    let mut at = from;
    while at < to {
        let want = usize::try_from(to - at).unwrap_or(STEP).min(STEP);
        let got = log.read_at(buf.get_mut(..want).unwrap_or_default(), at)?;
        if got == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        file.write_all_at(buf.get(..got).unwrap_or_default(), at - from)?;
        at += got as u64;
    }
    file.sync_data()?;
    fs.rename(&tmp, &dir.join(name))?;
    fs.sync_dir(dir)
}
