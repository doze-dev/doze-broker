//! What a person must be told about the records in the data directory: that some were set aside, or that topics were made
//! again without their settings. Whoever tells them (the doze module's health report) waits on the watch; the log says
//! each thing when it happens.

use std::path::PathBuf;

use kafka_storage::fs::Fs;
use kafka_storage::set_aside::{SET_ASIDE, list_set_aside};
use tokio::sync::watch;

use crate::Broker;

/// Everything there is to say now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataNotes {
    /// The partition directories set aside, by this run or an earlier one, as paths from the data directory: they stay
    /// until a person moves or removes them.
    pub set_aside: Vec<PathBuf>,
    /// The topics this start made again from their directories, because the metadata database was gone.
    pub remade: Vec<String>,
}

impl DataNotes {
    /// The directory in the data directory that holds what was set aside.
    pub const SET_ASIDE: &str = SET_ASIDE;
}

/// The notes at a start.
pub(crate) fn at_start<F: Fs>(
    fs: &F,
    data: &std::path::Path,
    remade: Vec<String>,
) -> watch::Sender<DataNotes> {
    let set_aside = list_set_aside(fs, data).unwrap_or_else(|e| {
        tracing::warn!(error = %e, "could not look for records that were set aside earlier");
        Vec::new()
    });
    watch::Sender::new(DataNotes { set_aside, remade })
}

impl<F: Fs> Broker<F> {
    /// What must be said about the data, and every change to it.
    #[must_use]
    pub fn data_notes(&self) -> watch::Receiver<DataNotes> {
        self.data_notes.subscribe()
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
