//! What a person must be told about the records in the data directory: some were set aside, or topics were made again
//! because their metadata was gone. Nothing doze can restart mends these, so no fix is offered; the detail says what to do.

use doze_module::health::Condition;
use kafka_broker::DataNotes;

use super::DOC;

/// Records that belong to no topic were set aside. Said for as long as they are there at a start.
pub(crate) const RECORDS_SET_ASIDE: &str = "records_set_aside";
/// Topics were made again from their directories at this start.
pub(crate) const TOPICS_MADE_AGAIN: &str = "topics_made_again";
/// The most names in a detail; the rest are counted.
const NAMED: usize = 5;

/// Each condition about the data by its id, and what it says now (`None`: nothing is wrong).
pub(crate) fn conditions(notes: &DataNotes) -> [(&'static str, Option<Condition>); 2] {
    [
        (RECORDS_SET_ASIDE, set_aside(notes)),
        (TOPICS_MADE_AGAIN, made_again(notes)),
    ]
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
    let detail = format!(
        "The metadata database (meta.redb) was gone. {}: made again from their folders, with their records. Their settings, the committed offsets, ACLs, users and schemas are lost. These topics keep every record until you set retention on them.",
        some(notes.remade.clone())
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
