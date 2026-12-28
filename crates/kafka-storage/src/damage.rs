//! What was damaged in a log, and the file beside the log that keeps it.
//!
//! An append the power interrupted leaves bytes at the end that are no batch, and nothing after them: those are cut and
//! that is all. Damage with whole batches after it is something else: a record that was written and acknowledged, in a
//! place the disk (or something that writes to it) spoiled. It cannot stay in the log, but it is not thrown away: it goes,
//! flushed, to `<base>.log.damaged-<position>-<offset>-<resumes at>` before the log is written without it (`log/mend.rs`).
//!
//! The file's name also says which offset the log must go on from at the least, so that no offset of a record in it is given
//! to another one, whatever the power does next. Nothing here ever removes such a file (it goes with its topic).

use std::io;
use std::path::Path;

use kafka_wire::ids::Offset;

use crate::fs::{Fs, FsFile};
use crate::scan::Window;
use crate::segment::base_of_log;

/// Between a segment's file name and the numbers.
const MARK: &str = ".log.damaged-";
/// How much is copied at a time.
const STEP: usize = 1 << 20;

/// Bytes that left a log because they were damaged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Damage {
    /// The first offset that is no longer in the log.
    pub offset: Offset,
    /// How many bytes left it.
    pub bytes: u64,
    /// The file they are in, beside the log; `None` if nothing followed the damage (an append that was interrupted).
    pub kept: Option<String>,
    /// Where the log goes on.
    pub resumes_at: Offset,
    /// Whether they were found now; if not, an earlier open did and the file is still there.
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
    name.split_once(MARK)
        .is_some_and(|(segment, _)| base_of_log(&format!("{segment}.log")).is_some())
}

/// Keeps the bytes from `from` to `to` of the segment `base` in a file beside it, whose name it returns. The log ends at
/// `offset` before them and goes on at `resumes_at`.
pub(crate) fn keep<F: Fs>(
    fs: &F,
    dir: &Path,
    log: &F::File,
    base: Offset,
    (from, to): (u64, u64),
    (offset, resumes_at): (Offset, Offset),
) -> io::Result<String> {
    let numbers = format!("{:020}{MARK}{from}-{offset}-{resumes_at}", base.get());
    let mut name = numbers.clone();
    let mut nth = 1;
    // The same place can be damaged again, after an earlier piece of it was kept. A file with these very bytes is from an
    // open that was stopped before it could cut them.
    while let Some(there) = existing(fs, &dir.join(&name))? {
        if same(log, (from, to), &there)? {
            break;
        }
        nth += 1;
        name = format!("{numbers}-{nth}");
    }
    copy(fs, dir, log, (from, to), &name)?;
    Ok(name)
}

fn existing<F: Fs>(fs: &F, path: &Path) -> io::Result<Option<F::File>> {
    match fs.open_existing(path) {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Whether `kept` holds just the bytes of `log` from `from` to `to`.
fn same<L: FsFile>(log: &L, (from, to): (u64, u64), kept: &L) -> io::Result<bool> {
    let size = to - from;
    if kept.size()? != size {
        return Ok(false);
    }
    let (mut ours, mut theirs) = (Window::new(log, to), Window::new(kept, size));
    let mut at = 0;
    while at < size {
        if ours.read(from + at, STEP)? != theirs.read(at, STEP)? {
            return Ok(false);
        }
        at += STEP as u64;
    }
    Ok(true)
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
