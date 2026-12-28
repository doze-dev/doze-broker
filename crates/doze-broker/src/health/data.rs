//! What a person must be told about the records in the data directory: some were set aside, or topics were made again
//! because their metadata was gone, or a partition was damaged. Nothing doze can restart mends these, so no fix is offered; the detail says what to do.
//! The exception is metadata that takes no writes, which a restart opens afresh.

use doze_module::health::{Condition, Fix};
use kafka_broker::{DamagedPartition, DataNotes, LostEnd};

use super::DOC;

/// Records that belong to no topic were set aside. Said for as long as they are there at a start.
pub(crate) const RECORDS_SET_ASIDE: &str = "records_set_aside";
/// Topics were made again from their directories at this start.
pub(crate) const TOPICS_MADE_AGAIN: &str = "topics_made_again";
/// A partition's log was cut at damage.
pub(crate) const RECORDS_DAMAGED: &str = "records_damaged";
/// Transactions were aborted because nothing says how they ended.
pub(crate) const TRANSACTIONS_GIVEN_UP: &str = "transactions_given_up";
/// Transactions end as a later one of their producer does.
pub(crate) const TRANSACTIONS_JOINED: &str = "transactions_joined";
/// The metadata database takes no writes.
pub(crate) const METADATA_OFFLINE: &str = "metadata_offline";
/// The most names in a detail; the rest are counted.
const NAMED: usize = 5;

/// Each condition about the data by its id, and what it says now (`None`: nothing is wrong).
pub(crate) fn conditions(notes: &DataNotes) -> [(&'static str, Option<Condition>); 6] {
    [
        (RECORDS_SET_ASIDE, set_aside(notes)),
        (TOPICS_MADE_AGAIN, made_again(notes)),
        (RECORDS_DAMAGED, damaged(notes)),
        (TRANSACTIONS_GIVEN_UP, given_up(notes)),
        (TRANSACTIONS_JOINED, joined(notes)),
        (METADATA_OFFLINE, metadata(notes)),
    ]
}

fn metadata(notes: &DataNotes) -> Option<Condition> {
    let why: String = notes.metadata_refused.as_ref()?.chars().take(120).collect();
    let detail = format!(
        "{why}. Records are still taken and read, but offset commits and changes to topics, users and ACLs are refused. Each new one tries again; if the disk is full, make room. Nothing already stored is lost."
    );
    Some(
        Condition::bad(METADATA_OFFLINE, "Offset commits and changes are refused")
            .detail(detail)
            .fix(Fix::Restart)
            .doc(DOC),
    )
}

fn set_aside(notes: &DataNotes) -> Option<Condition> {
    if notes.set_aside.is_empty() {
        return None;
    }
    let names = notes.set_aside.iter().filter_map(|p| p.file_name());
    let detail = format!(
        "{}: kept in the {} folder of the data directory. They were found under the name of a new topic and belonged to none. Nothing removes them; move or delete that folder when you no longer need them.",
        some(names.map(|n| n.to_string_lossy().into_owned()).collect()),
        DataNotes::SET_ASIDE
    );
    Some(
        Condition::warn(RECORDS_SET_ASIDE, "Older records were set aside")
            .detail(detail)
            .doc(DOC),
    )
}

fn made_again(notes: &DataNotes) -> Option<Condition> {
    if notes.remade.is_empty() {
        return None;
    }
    let (waits, made): (Vec<_>, Vec<_>) = notes.remade.iter().partition(|t| t.waits.is_some());
    let mut detail = "The metadata database (meta.redb) was gone.".to_owned();
    if !made.is_empty() {
        let names = made.iter().map(|t| t.topic.clone()).collect();
        detail += &format!(
            " {}: made again from their folders, with their records. Settings and committed offsets are lost. They keep every record until you set retention on them.",
            some(names)
        );
    }
    let missing: Vec<String> = made
        .iter()
        .flat_map(|t| t.missing.iter().map(|n| format!("{}-{n}", t.topic)))
        .collect();
    if !missing.is_empty() {
        detail += &format!(" No folder for {}: now empty.", some(missing));
    }
    if let Some((first, why)) = waits
        .first()
        .and_then(|t| Some((&t.topic, t.waits.as_ref()?)))
    {
        let more = match waits.len() - 1 {
            0 => String::new(),
            n => format!(" (and {n} more)"),
        };
        detail += &format!(" Not made: {first}{more}, as {why}; each start tries again.");
    }
    detail += &format!(
        " To hide this, remove {} from the data folder and restart.",
        DataNotes::MADE_AGAIN
    );
    Some(
        Condition::warn(
            TOPICS_MADE_AGAIN,
            "Topic settings and committed offsets were lost",
        )
        .detail(detail)
        .doc(DOC),
    )
}

fn damaged(notes: &DataNotes) -> Option<Condition> {
    // What is kept in a file comes first: those were records.
    let (kept, torn): (Vec<_>, Vec<_>) = notes.damaged.iter().partition(|d| d.kept.is_some());
    let place = |d: &DamagedPartition| {
        format!(
            "{}-{} from offset {} ({} bytes)",
            d.topic, d.partition, d.offset, d.bytes
        )
    };
    if let Some(first) = kept.first() {
        let more = match notes.damaged.len() - 1 {
            0 => String::new(),
            n => format!(", and {n} more"),
        };
        let detail = format!(
            "{}{more}. The damaged part left the log and is kept in the partition's folder, in a file with .damaged- in its name. The log goes on at offset {}.",
            place(first),
            first.resumes_at
        );
        return Some(
            Condition::bad(RECORDS_DAMAGED, "A partition was damaged")
                .detail(detail)
                .doc(DOC),
        );
    }
    let detail = format!(
        "{}: not a whole record batch, so it was cut. This is what a write leaves that a crash or a power cut interrupted.",
        some(torn.into_iter().map(place).collect())
    );
    (!notes.damaged.is_empty()).then(|| {
        Condition::warn(RECORDS_DAMAGED, "An unfinished write was cut off")
            .detail(detail)
            .doc(DOC)
    })
}

fn given_up(notes: &DataNotes) -> Option<Condition> {
    if notes.given_up.is_empty() {
        return None;
    }
    let detail = format!(
        "{}: the end of a transaction there was lost, to damage or with the metadata, so it counts as aborted, even if it was committed. The records are still in the log, but read_committed consumers skip them. The broker's log says this too.",
        some(notes.given_up.iter().map(offsets).collect())
    );
    Some(
        Condition::warn(
            TRANSACTIONS_GIVEN_UP,
            "A transaction was aborted because its outcome was lost",
        )
        .detail(detail)
        .doc(DOC),
    )
}

fn joined(notes: &DataNotes) -> Option<Condition> {
    if notes.joined.is_empty() {
        return None;
    }
    let detail = format!(
        "{}: the end of a transaction there was damaged, and its producer's next one followed. Both end as the second does: records that were aborted can count as committed, or the other way round. The broker's log says this too.",
        some(notes.joined.iter().map(offsets).collect())
    );
    Some(
        Condition::warn(
            TRANSACTIONS_JOINED,
            "A transaction ends as the one after it, as its own end was lost",
        )
        .detail(detail)
        .doc(DOC),
    )
}

fn offsets(t: &LostEnd) -> String {
    format!(
        "{}-{} offsets {} to {}",
        t.topic, t.partition, t.first, t.last
    )
}

/// The first few names, and how many more there are.
fn some(mut names: Vec<String>) -> String {
    let more = names.len().saturating_sub(NAMED);
    names.truncate(NAMED);
    if more > 0 {
        names.push(format!("{more} more"));
    }
    names.join(", ")
}

#[cfg(test)]
mod tests;
