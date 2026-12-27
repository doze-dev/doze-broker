//! Carrying on after the disk refused a write.
//!
//! redb takes nothing more once a read, a write or a flush of its file has failed: every later write fails too, until
//! the database is opened again. A disk that was full for a second would cost every offset commit until the broker's
//! next start. So the store opens it again itself, at once after a commit that failed and before any later write.
//!
//! It opens a copy. A system may forget which bytes a failed flush left unwritten and say yes to the next flush, so the
//! file as it stands cannot be trusted to be on the disk; what it reads as is written to a new file, flushed, and
//! moved into its place.
//!
//! The write that failed may be in the file all the same, though its caller was told it failed (as it could be after a
//! restart before the store did this). Where that would lose something it is put right. Topics are made what the broker
//! holds them to be, so that one whose deletion was refused is not gone at the next start with its records left behind;
//! and the offsets that a refused deletion (of a topic, a group, or offsets) was to take are put back (`store/undo.rs`). A
//! broker that dies before the disk takes a write again cannot do that: the deletion that was asked for may then stand.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::ops::Deref;
use std::path::Path;
use std::sync::{OnceLock, PoisonError, RwLock, TryLockError};

use doze_store::Store;
use kafka_storage::fs::{Fs, FsFile};
use redb::{ReadTransaction, ReadableDatabase, ReadableTable, WriteTransaction};

use super::undo::Taken;
use super::{META_FILE, MetaStore, TOPICS, lock, open_file};
use crate::MetaError;

/// The copy while it is made. One that a crash left behind is removed by the next.
const COPY: &str = "meta.redb.copy.tmp";
/// Bytes copied at a time.
const CHUNK: usize = 64 << 10;

/// Puts a copy of the database in its place and opens that.
type Again = Box<dyn Fn(&Db) -> Result<Store, MetaError> + Send + Sync>;

/// The database, which can be closed and opened again under the store that uses it.
pub(super) struct Db {
    /// `None` only between a copy moved into place and its opening, or if that opening failed.
    now: RwLock<Option<Store>>,
    again: Again,
}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

impl Db {
    pub(super) fn open<F: Fs>(fs: &F, dir: &Path) -> Result<Self, MetaError> {
        let store = open_file(fs, dir)?;
        let (fs, dir) = (fs.clone(), dir.to_path_buf());
        Ok(Self {
            now: RwLock::new(Some(store)),
            again: Box::new(move |db| {
                if let Err(e) = copy(&fs, &dir) {
                    // Half a copy on a full disk is in the way of everything, the next copy too.
                    fs.remove_file(&dir.join(COPY)).ok();
                    return Err(e);
                }
                // Closed before its file is replaced; it writes nothing as it closes, as it takes no writes.
                db.set(None);
                fs.rename(&dir.join(COPY), &dir.join(META_FILE))?;
                fs.sync_dir(&dir)?;
                open_file(&fs, &dir)
            }),
        })
    }

    fn now(&self) -> Result<Store, MetaError> {
        let now = self.now.read().unwrap_or_else(PoisonError::into_inner);
        now.clone().ok_or_else(|| {
            io::Error::other("the metadata database is closed after a failure").into()
        })
    }

    fn set(&self, store: Option<Store>) {
        *self.now.write().unwrap_or_else(PoisonError::into_inner) = store;
    }

    pub(super) fn begin_read(&self) -> Result<ReadTransaction, MetaError> {
        Ok(self.now()?.begin_read()?)
    }

    fn begin_write(&self) -> Result<WriteTransaction, MetaError> {
        // Flushed at commit, whatever the library's default says.
        Ok(self.now()?.begin()?)
    }

    pub(super) fn close(self) -> Result<(), MetaError> {
        match self
            .now
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
        {
            Some(store) => Ok(store.close()?),
            None => Ok(()),
        }
    }
}

/// Writes what the database file reads as to a new file, and flushes it.
fn copy<F: Fs>(fs: &F, dir: &Path) -> Result<(), MetaError> {
    let from = fs.open_existing(&dir.join(META_FILE))?;
    // A new file, not an earlier copy cut to nothing: that one may have failed its flush, and a failed file stays suspect.
    fs.remove_file(&dir.join(COPY))?;
    let (to, _) = fs.open_or_create_private(&dir.join(COPY))?;
    let mut chunk = vec![0; CHUNK];
    let mut at = 0;
    loop {
        let n = from.read_at(&mut chunk, at)?;
        if n == 0 {
            break;
        }
        to.write_all_at(chunk.get(..n).unwrap_or_default(), at)?;
        at += n as u64;
    }
    if at != from.size()? {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
    }
    Ok(to.sync_data()?)
}

/// Told whenever the metadata stops taking writes (why) and when it takes them again (`None`).
pub(super) type Listener = OnceLock<Box<dyn Fn(Option<&MetaError>) + Send + Sync>>;

/// Shown in place of the listener, which has nothing to show.
#[derive(Default)]
pub(super) struct Trouble(Listener);

impl fmt::Debug for Trouble {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Trouble").finish_non_exhaustive()
    }
}

/// A write under way. If its commit fails, the database is opened again for the next.
pub(super) struct Write<'a> {
    store: &'a MetaStore,
    txn: WriteTransaction,
    /// What it deletes and must be there again if it is refused.
    taken: Vec<Taken>,
}

impl Deref for Write<'_> {
    type Target = WriteTransaction;

    fn deref(&self) -> &WriteTransaction {
        &self.txn
    }
}

impl Write<'_> {
    /// If the commit fails, these are put back: the failed commit may be in the file all the same.
    pub(super) fn or_put_back(&mut self, taken: impl IntoIterator<Item = Taken>) {
        self.taken.extend(taken);
    }

    pub(super) fn commit(self) -> Result<(), MetaError> {
        let Self { store, txn, taken } = self;
        let failed = match txn.commit() {
            Ok(()) => return Ok(()),
            Err(e) => e.into(),
        };
        lock(&store.owed).extend(taken);
        // The caller is told of this failure; one to open the database again is the next write's.
        store.mend(&failed).ok();
        Err(failed)
    }
}

impl MetaStore {
    /// Has `listener` told when the metadata stops taking writes although it was opened again, with the reason, and with
    /// `None` when a write goes through once more. Only the first listener is kept.
    pub fn on_trouble(&self, listener: impl Fn(Option<&MetaError>) + Send + Sync + 'static) {
        self.trouble.0.set(Box::new(listener)).ok();
    }

    fn say(&self, trouble: Option<&MetaError>) {
        if let Some(listener) = self.trouble.0.get() {
            listener(trouble);
        }
    }

    /// Begins a write. The caller holds the write lock: opening the database again compares the topics with those in
    /// memory, which must not be between a commit and its place there.
    pub(super) fn begin(&self) -> Result<Write<'_>, MetaError> {
        let txn = match self.db.begin_write() {
            Ok(txn) => txn,
            Err(e) => {
                self.mend(&e)?;
                self.db.begin_write()?
            }
        };
        Ok(Write {
            store: self,
            txn,
            taken: Vec::new(),
        })
    }

    /// A read. One that finds the database closed has it opened again, unless a write is doing so.
    pub(super) fn begin_read(&self) -> Result<ReadTransaction, MetaError> {
        let failed = match self.db.begin_read() {
            Ok(txn) => return Ok(txn),
            Err(e) => e,
        };
        let _one_at_a_time = match self.write.try_lock() {
            Ok(held) => held,
            Err(TryLockError::Poisoned(held)) => held.into_inner(),
            Err(TryLockError::WouldBlock) => return Err(failed),
        };
        self.mend(&failed)?;
        self.db.begin_read()
    }

    /// Opens the database again if it takes no writes because of `cause`. The caller holds the write lock.
    fn mend(&self, cause: &MetaError) -> Result<(), MetaError> {
        if self.db.begin_write().is_ok() {
            return Ok(());
        }
        let opened = (self.db.again)(&self.db).and_then(|store| {
            self.settle(&store)?;
            lock(&self.owed).clear();
            self.db.set(Some(store));
            Ok(())
        });
        // What broke it says more than what kept it from being opened, which may only follow from it.
        self.say(opened.is_err().then_some(cause));
        opened
    }

    /// Makes `store` agree with what the clients were told: its topics are those in memory, and what a refused deletion
    /// was to take is there.
    fn settle(&self, store: &Store) -> Result<(), MetaError> {
        let mut stored: HashMap<String, Vec<u8>> = HashMap::new();
        for entry in store.begin_read()?.open_table(TOPICS)?.iter()? {
            let (name, record) = entry?;
            stored.insert(name.value().to_owned(), record.value().to_vec());
        }
        let mut wanted = Vec::new();
        for topic in self.topics() {
            let record = topic.encode()?;
            if stored.remove(topic.name.as_str()).as_ref() != Some(&record) {
                wanted.push((topic, record));
            }
        }
        let owed = lock(&self.owed);
        if wanted.is_empty() && stored.is_empty() && owed.is_empty() {
            return Ok(());
        }
        let txn = store.begin()?;
        {
            let mut table = txn.open_table(TOPICS)?;
            for (topic, record) in &wanted {
                table.insert(topic.name.as_str(), record.as_slice())?;
            }
            for name in stored.keys() {
                table.remove(name.as_str())?;
            }
        }
        for taken in owed.iter() {
            taken.put_back(&txn)?;
        }
        Ok(txn.commit()?)
    }
}

#[cfg(test)]
mod tests;
