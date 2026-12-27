//! What is wrong with the running broker, said to doze when doze started it with a health channel (the module's plan
//! sets `notify`). `partition_offline`: a partition whose flush failed takes no more writes until
//! a restart reads its files again (kafka-storage `log/sync.rs`). It is raised the moment the writer finds the failure,
//! and cleared when the last offline partition's writer ends (its topic deleted, or closed to make room, after which it
//! opens afresh). A restart, which doze offers as the fix, clears it too: the process goes and its conditions with it.
//!
//! What must be said about the records themselves (some set aside, topics made again) is in `health/data.rs`.
//!
//! Run by hand, or by a doze too old to hand a channel, nothing is started and nothing is said. No timer: the task
//! waits on the broker's set of offline partitions and its notes about the data, which change only when something happens.

use std::sync::Arc;

use doze_module::health::{Condition, Fix, Reporter};
use kafka_broker::{Broker, OfflinePartition};
use kafka_storage::fs::RealFs;

mod data;

/// The condition's id.
pub(crate) const PARTITION_OFFLINE: &str = "partition_offline";
/// The page that says why a partition goes offline.
const DOC: &str = "https://github.com/doze-dev/doze-broker/blob/main/docs/kafka/data.md";
/// The most partitions named in the detail; the rest are counted.
const NAMED: usize = 5;

/// Starts saying the broker's health, if doze gave this process a channel to say it on.
pub(crate) fn report(broker: &Arc<Broker<RealFs>>) -> Option<tokio::task::JoinHandle<()>> {
    let reporter = Reporter::from_doze();
    if !reporter.connected() {
        return None;
    }
    let mut offline = broker.offline();
    let mut notes = broker.data_notes();
    Some(tokio::spawn(async move {
        let mut said = Said::default();
        loop {
            let now = condition(&offline.borrow_and_update().partitions());
            match said.next(now) {
                Some(Change::Raise(c)) => reporter.raise(c),
                Some(Change::Clear) => reporter.clear(PARTITION_OFFLINE),
                None => {}
            }
            for (id, now) in data::conditions(&notes.borrow_and_update()) {
                // The reporter sends only what differs from what it last sent.
                match now {
                    Some(c) => reporter.raise(c),
                    None => reporter.clear(id),
                }
            }
            let gone = tokio::select! {
                changed = offline.changed() => changed.is_err(),
                changed = notes.changed() => changed.is_err(),
            };
            if gone {
                return;
            }
        }
    }))
}

/// The condition for a set of offline partitions; `None` when there are none.
pub(crate) fn condition(partitions: &[&OfflinePartition]) -> Option<Condition> {
    let first = partitions.first()?;
    let count = partitions.len();
    let mut names: Vec<String> = partitions
        .iter()
        .take(NAMED)
        .map(|p| format!("{}-{}", p.topic, p.partition))
        .collect();
    if count > NAMED {
        names.push(format!("{} more", count - NAMED));
    }
    let (title, detail) = if count == 1 {
        (
            "1 partition is offline".to_owned(),
            format!(
                "{}-{}: {}. It takes no more writes until a restart reads its files again.",
                first.topic, first.partition, first.cause
            ),
        )
    } else {
        (
            format!("{count} partitions are offline"),
            format!(
                "{}. The first: {}. They take no more writes until a restart reads their files again.",
                names.join(", "),
                first.cause
            ),
        )
    };
    Some(
        Condition::bad(PARTITION_OFFLINE, title)
            .detail(detail)
            .fix(Fix::Restart)
            .doc(DOC),
    )
}

/// What to tell the reporter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    Raise(Condition),
    Clear,
}

/// What was last said, so that only a change is said: the same condition again says nothing, and a clear says
/// something only after a raise.
#[derive(Debug, Default)]
pub(crate) struct Said {
    now: Option<Condition>,
}

impl Said {
    /// The change from what was said to `wanted`, if there is one.
    pub(crate) fn next(&mut self, wanted: Option<Condition>) -> Option<Change> {
        if self.now == wanted {
            return None;
        }
        self.now.clone_from(&wanted);
        Some(wanted.map_or(Change::Clear, Change::Raise))
    }
}

#[cfg(test)]
mod tests;
