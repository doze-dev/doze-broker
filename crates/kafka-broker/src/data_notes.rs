//! What a person must be told about the records in the data directory: that some were set aside, that topics were made
//! again without their settings, that a partition was damaged, that a transaction was aborted because nothing said how it ended, or that the metadata takes no changes. Whoever tells them (the doze module's health report) waits on the watch; the log says
//! each thing when it happens.

use std::path::PathBuf;

use kafka_meta::MetaStore;
use kafka_storage::Damage;
use kafka_storage::fs::Fs;
use kafka_storage::set_aside::{SET_ASIDE, list_set_aside};
use kafka_wire::ids::TopicName;
use tokio::sync::watch;

use crate::remake::{self, RemadeTopic};
use crate::{Broker, blocking};

/// Everything there is to say now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataNotes {
    /// The partition directories set aside, by this run or an earlier one, as paths from the data directory: they stay
    /// until a person moves or removes them.
    pub set_aside: Vec<PathBuf>,
    /// The topics made again from their directories, by this start or an earlier one, because the metadata database was
    /// gone: until their retention is set, they are deleted, or a person removes the file [`Self::MADE_AGAIN`].
    pub remade: Vec<RemadeTopic>,
    /// What left partitions because it was damaged: found when a partition is first used, and
    /// again at each later start for as long as a file of it is kept.
    pub damaged: Vec<DamagedPartition>,
    /// The transactions this run aborted because nothing says how they ended.
    pub given_up: Vec<LostEnd>,
    /// The transactions that end, or ended, as a later one of their producer does: said again whenever their partition is
    /// opened, as long as they are in the log.
    pub joined: Vec<LostEnd>,
    /// Why the metadata database takes no writes, although it was opened again; `None` once it does.
    pub metadata_refused: Option<String>,
}

/// Records that are no longer in a partition's log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DamagedPartition {
    pub topic: String,
    pub partition: i32,
    /// The first offset that was cut, and the offset the log goes on at.
    pub offset: i64,
    pub resumes_at: i64,
    /// How many bytes were cut.
    pub bytes: u64,
    /// The file that holds them, in the partition's directory; `None` when no whole record batch was among them.
    pub kept: Option<String>,
}

/// A transaction in a partition's log that had lost its end, so that it may have come out other than it was decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostEnd {
    pub topic: String,
    pub partition: i32,
    /// Its first offset, and the last before the marker that ends it (or the end of the log): other producers' records between are not concerned.
    pub first: i64,
    pub last: i64,
}

/// The broker's notes, written by whoever finds something to say.
pub(crate) type Notes = watch::Sender<DataNotes>;

/// Where damage in one partition is said.
#[derive(Debug, Clone)]
pub(crate) struct DamageNotes {
    pub(crate) notes: Notes,
    pub(crate) topic: String,
    pub(crate) partition: i32,
}

impl DamageNotes {
    /// Says, in the notes, that the transaction that began at `first` was aborted by the marker at `marker` for want of its
    /// outcome.
    pub(crate) fn given_up(&self, first: i64, marker: i64) {
        let lost = self.lost_end(first, marker);
        self.notes.send_modify(|n| n.given_up.push(lost));
    }

    /// Says, in the log and the notes, that the transaction that began at `first` ends as a later one of its producer: by
    /// the marker at `end`, or by one to come after it.
    pub(crate) fn joined(&self, first: i64, end: i64) {
        let lost = self.lost_end(first, end);
        self.notes.send_if_modified(|n| {
            let known = |j: &LostEnd| {
                (&j.topic, j.partition, j.first) == (&lost.topic, lost.partition, first)
            };
            if n.joined.iter().any(known) {
                return false;
            }
            tracing::warn!(
                topic = lost.topic,
                partition = lost.partition,
                first,
                last = lost.last,
                "a transaction in the log has lost its end; it ends as the next one of its producer does"
            );
            n.joined.push(lost.clone());
            true
        });
    }

    fn lost_end(&self, first: i64, end: i64) -> LostEnd {
        LostEnd {
            topic: self.topic.clone(),
            partition: self.partition,
            first,
            last: end - 1,
        }
    }

    /// Says, in the log and the notes, what left the partition's log because it was damaged.
    pub(crate) fn tell(&self, damage: &[Damage]) {
        for d in damage {
            let found = DamagedPartition {
                topic: self.topic.clone(),
                partition: self.partition,
                offset: d.offset.get(),
                resumes_at: d.resumes_at.get(),
                bytes: d.bytes,
                kept: d.kept.clone(),
            };
            if d.now {
                say_cut(&found);
            }
            self.notes.send_if_modified(|n| {
                let new = !n.damaged.contains(&found);
                if new {
                    n.damaged.push(found);
                }
                new
            });
        }
    }
}

fn say_cut(d: &DamagedPartition) {
    let (topic, partition, offset, bytes) = (&d.topic, d.partition, d.offset, d.bytes);
    match &d.kept {
        Some(file) => tracing::error!(
            topic,
            partition,
            offset,
            bytes,
            file,
            resumes_at = d.resumes_at,
            "damaged records were found; they left the log and are kept in a file in the partition's folder"
        ),
        None => tracing::warn!(
            topic,
            partition,
            offset,
            bytes,
            "the end of the log was not a whole record batch (an interrupted write, or damage) and was cut"
        ),
    }
}

/// Has the metadata store tell, in the log and the notes, when it takes no writes.
pub(crate) fn follow_metadata(notes: &Notes, meta: &MetaStore) {
    let notes = notes.clone();
    meta.on_trouble(move |why| {
        let why = why.map(ToString::to_string);
        notes.send_if_modified(|n| {
            // The first reason stays: later ones may only follow from it.
            if why.is_some() == n.metadata_refused.is_some() {
                return false;
            }
            match &why {
                Some(error) => tracing::error!(
                    error,
                    "the metadata database takes no writes, and could not be opened again; each later write tries"
                ),
                None => tracing::info!("the metadata database takes writes again"),
            }
            n.metadata_refused = why;
            true
        });
    });
}

impl DataNotes {
    /// The directory in the data directory that holds what was set aside.
    pub const SET_ASIDE: &str = SET_ASIDE;
    /// The file in the data directory that lists the topics made again.
    pub const MADE_AGAIN: &str = remake::FILE;
}

/// The notes at a start.
pub(crate) fn at_start<F: Fs>(fs: &F, data: &std::path::Path, remade: Vec<RemadeTopic>) -> Notes {
    let set_aside = list_set_aside(fs, data).unwrap_or_else(|e| {
        tracing::warn!(error = %e, "could not look for records that were set aside earlier");
        Vec::new()
    });
    watch::Sender::new(DataNotes {
        set_aside,
        remade,
        ..DataNotes::default()
    })
}

impl<F: Fs> Broker<F> {
    /// What must be said about the data, and every change to it.
    #[must_use]
    pub fn data_notes(&self) -> watch::Receiver<DataNotes> {
        self.data_notes.subscribe()
    }

    /// Forgets what was said of a topic's partitions, which went with it.
    pub(crate) fn forget_damage(&self, topic: &str) {
        self.data_notes.send_if_modified(|n| {
            let count = |n: &DataNotes| n.damaged.len() + n.given_up.len() + n.joined.len();
            let before = count(n);
            n.damaged.retain(|d| d.topic != topic);
            n.given_up.retain(|t| t.topic != topic);
            n.joined.retain(|t| t.topic != topic);
            count(n) != before
        });
    }

    /// Forgets that a topic was made again, here and in the file that says so: it was deleted, or given a retention.
    pub(crate) fn seen_to(&self, topic: &TopicName) {
        let named = |n: &DataNotes| n.remade.iter().any(|r| r.topic == topic.as_str());
        if !named(&self.data_notes.borrow()) {
            return;
        }
        let data = &self.config.data_dir;
        if let Err(e) = blocking::run(|| remake::seen_to(&self.fs, data, topic)) {
            tracing::warn!(%topic, error = %e, "the list of topics made again could not be changed; the next start looks at it again");
        }
        self.data_notes
            .send_modify(|n| n.remade.retain(|r| r.topic != topic.as_str()));
    }

    /// Says that these directories of `topic` were set aside.
    pub(crate) fn note_set_aside(&self, topic: &str, dirs: Vec<PathBuf>) {
        let data = &self.config.data_dir;
        for dir in &dirs {
            tracing::warn!(
                topic,
                kept_in = %dir.display(),
                "found records under this topic's name that belong to no topic; they were set aside and nothing removes them"
            );
        }
        if dirs.is_empty() {
            return;
        }
        self.data_notes.send_modify(|notes| {
            notes.set_aside.extend(
                dirs.iter()
                    .map(|d| d.strip_prefix(data).unwrap_or(d).to_path_buf()),
            );
        });
    }
}
