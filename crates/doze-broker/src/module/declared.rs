//! Which topic settings came from doze.hcl.
//!
//! A topic keeps the settings it was given, so one that is taken out of doze.hcl would stay in force, and a
//! `retention.ms` nobody can see any more would go on deleting. To take off exactly what doze.hcl put there, converge
//! keeps a record in the data directory, `declared.json`: each topic, each setting, and the values doze.hcl gave it. A
//! setting whose value is not one of those was set by someone else, and is theirs.
//!
//! The record is written before the broker is asked for a change, with the old values beside the new ones, and again
//! after it: a stop between them leaves a record that covers both.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use kafka_storage::fs::{RealFs, read_file, write_durably};

/// The record's name in the data directory.
const FILE: &str = "declared.json";

/// A topic's settings, each with the values doze.hcl gave it.
type Settings = BTreeMap<String, BTreeSet<String>>;

/// The record: each topic doze.hcl declares, or declared and has not been seen to lose its settings yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Declared(BTreeMap<String, Settings>);

impl Declared {
    /// What the block's topics declare.
    pub(crate) fn of(topics: &[super::Topic]) -> Self {
        let one = |v: String| BTreeSet::from([v]);
        Self(
            topics
                .iter()
                .map(|t| {
                    let settings = t.configs().into_iter().map(|(k, v)| (k, one(v)));
                    (t.name.clone(), settings.collect())
                })
                .collect(),
        )
    }

    /// The record in `data`; `None` when there is none (a store from before it was kept).
    ///
    /// # Errors
    /// It is there and cannot be read.
    pub(crate) fn read(data: &Path) -> Result<Option<Self>, String> {
        let path = data.join(FILE);
        let said = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
        match read_file(&RealFs, &path).map_err(|e| said(&e))? {
            None => Ok(None),
            Some(raw) => serde_json::from_slice(&raw)
                .map(|topics| Some(Self(topics)))
                .map_err(|e| said(&e)),
        }
    }

    fn write(&self, data: &Path) -> Result<(), String> {
        let path: PathBuf = data.join(FILE);
        let text = serde_json::to_vec_pretty(&self.0).map_err(|e| e.to_string())?;
        write_durably(&RealFs, &path, &text).map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Makes `self` the record in place of `was`, if it says anything else.
    ///
    /// # Errors
    /// It cannot be written.
    pub(crate) fn replace(&self, was: Option<&Self>, data: &Path) -> Result<(), String> {
        if was == Some(self) {
            return Ok(());
        }
        self.write(data)
    }

    /// Everything either record says.
    pub(crate) fn and(&self, other: &Self) -> Self {
        let mut both = self.clone();
        for (topic, settings) in &other.0 {
            let into = both.0.entry(topic.clone()).or_default();
            for (k, values) in settings {
                into.entry(k.clone())
                    .or_default()
                    .extend(values.iter().cloned());
            }
        }
        both
    }

    /// The topics it names.
    pub(crate) fn topics(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// Of `own`, a topic's settings now, those doze.hcl gave it and `want` declares no longer.
    pub(crate) fn no_longer(
        &self,
        topic: &str,
        own: &BTreeMap<String, String>,
        want: &BTreeMap<String, String>,
    ) -> Vec<(String, String)> {
        let Some(settings) = self.0.get(topic) else {
            return Vec::new();
        };
        own.iter()
            .filter(|(k, v)| {
                !want.contains_key(*k) && settings.get(*k).is_some_and(|given| given.contains(*v))
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

/// Whether a topic setting makes the broker delete records.
pub(crate) fn deletes(key: &str, value: &str) -> bool {
    match key {
        "retention.ms" | "retention.bytes" => value.trim().parse::<i64>().is_ok_and(|n| n >= 0),
        "cleanup.policy" => value.split(',').any(|p| p.trim() == "compact"),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
