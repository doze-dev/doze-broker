//! The operating system's files on macOS, with an order the drive must keep.
//!
//! `fsync` there hands the data to the drive, which may write it down in any order (docs/decisions.md). For records at the
//! end of a log that is fine: a power cut costs the last of them, and recovery cuts what is half there. It is not fine
//! where something old is replaced or vouched for. If the new name of a compacted segment reaches the disk and its bytes
//! do not, the old records are gone too; the note of a clean stop would vouch for a log that is not there; and a database
//! page written before the ones it points to is a database that cannot be read.
//!
//! So everything that is not a segment being written is flushed with `F_BARRIERFSYNC`: the drive writes down all it was
//! given before the barrier ahead of anything after it. It does not wait for that to happen, which is what makes
//! `F_FULLFSYNC` slow, so the last write before a power cut may still be lost, whole.

use std::fs::File;
use std::io;
use std::path::Path;

use doze_fs::fs::{DirEntry, FileStat, Fs, FsFile, RealFs as Plain, Space};
use nix::errno::Errno;
use nix::fcntl::{FcntlArg, fcntl};

/// The operating system's files. A flush of a segment, or of its index, is a plain one; every other flush is a barrier.
#[derive(Debug, Clone, Copy, Default)]
pub struct RealFs;

/// An open file of the operating system.
#[derive(Debug)]
pub struct RealFile {
    file: <Plain as Fs>::File,
    /// The same file, open once more to raise the barrier through; `None` for a segment and its index.
    barrier: Option<File>,
}

/// Whether what is written to this file stands for something else, or in its place: everything but the segments, whose
/// end recovery checks.
fn needs_order(path: &Path) -> bool {
    !path.extension().is_some_and(|e| e == "log" || e == "index")
}

fn opened(file: <Plain as Fs>::File, path: &Path) -> io::Result<RealFile> {
    let barrier = needs_order(path).then(|| File::open(path)).transpose()?;
    Ok(RealFile { file, barrier })
}

/// Flushes `file` and has the drive write down all it holds ahead of whatever comes later.
fn raise(file: &File) -> io::Result<()> {
    #[cfg(test)]
    tests::RAISED.with(|n| n.set(n.get() + 1));
    match fcntl(file, FcntlArg::F_BARRIERFSYNC) {
        Ok(_) => Ok(()),
        // A file system without barriers (a network share, a stick) has the full flush, or failing that the plain one.
        Err(Errno::ENOTSUP | Errno::EINVAL | Errno::ENOTTY) => file.sync_all(),
        Err(e) => Err(e.into()),
    }
}

impl Fs for RealFs {
    type File = RealFile;

    fn open_existing(&self, path: &Path) -> io::Result<RealFile> {
        opened(Plain.open_existing(path)?, path)
    }

    fn open_or_create(&self, path: &Path) -> io::Result<(RealFile, bool)> {
        let (file, made) = Plain.open_or_create(path)?;
        Ok((opened(file, path)?, made))
    }

    fn open_or_create_private(&self, path: &Path) -> io::Result<(RealFile, bool)> {
        let (file, made) = Plain.open_or_create_private(path)?;
        Ok((opened(file, path)?, made))
    }

    fn restrict_to_owner(&self, path: &Path) -> io::Result<bool> {
        Plain.restrict_to_owner(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        Plain.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<bool> {
        Plain.remove_file(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<bool> {
        Plain.create_dir(path)
    }

    fn remove_dir(&self, path: &Path) -> io::Result<bool> {
        Plain.remove_dir(path)
    }

    fn list_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        Plain.list_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        raise(&File::open(path)?)
    }

    fn space(&self, path: &Path) -> io::Result<Option<Space>> {
        Plain.space(path)
    }

    fn stat(&self, path: &Path) -> io::Result<FileStat> {
        Plain.stat(path)
    }
}

impl FsFile for RealFile {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<usize> {
        self.file.read_at(buf, pos)
    }

    fn write_all_at(&self, data: &[u8], pos: u64) -> io::Result<()> {
        self.file.write_all_at(data, pos)
    }

    fn write_all_vectored_at(&self, parts: &[&[u8]], pos: u64) -> io::Result<()> {
        self.file.write_all_vectored_at(parts, pos)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn size(&self) -> io::Result<u64> {
        self.file.size()
    }

    fn sync_data(&self) -> io::Result<()> {
        match &self.barrier {
            Some(file) => raise(file),
            None => self.file.sync_data(),
        }
    }

    fn modified_ms(&self) -> io::Result<i64> {
        self.file.modified_ms()
    }
}

#[cfg(test)]
mod tests;
