//! Transactions that are open in a partition's log and that nobody will ever end.
//!
//! The coordinator ends a transaction by a marker in each partition it wrote to, flushed before it forgets which those were.
//! Two things break that: the metadata was lost and made again, so that the coordinator knows of no such transaction; or the
//! marker was in a part of the log that was damaged. A `read_committed` reader would wait at such a transaction for ever, and
//! everything after it with it. So when a log is opened, a transaction in it that the coordinator is not going to end is ended
//! here: with the outcome the coordinator still has, or aborted, as one whose outcome nobody knows must be.
//!
//! A marker ends everything its producer has open in the log. So if the marker of one transaction was lost and the producer's
//! next one is still going in this partition, its records in the log, none is written: the end of that one ends both, and
//! the first may come out other than it was decided. A person is told.

use kafka_meta::{MetaStore, TxnRecord, TxnState, TxnVersion};
use kafka_storage::fs::Fs;
use kafka_storage::{PartitionLog, StorageError};
use kafka_wire::batch::{Batch, Marker, TimestampType};
use kafka_wire::ids::{ProducerEpoch, ProducerId, TimestampMs};

use crate::data_notes::DamageNotes;
use crate::txn_index::{Open, TxnIndex};

/// Ends them, in the log and in `index`. One that cannot be ended now stays open until the partition is opened again.
pub(super) fn end<F: Fs>(
    log: &mut PartitionLog<F>,
    index: &mut TxnIndex,
    meta: &MetaStore,
    notes: &DamageNotes,
) {
    let at = (notes.topic.as_str(), notes.partition);
    for (first, marker) in index.joined() {
        notes.joined(*first, *marker);
    }
    let open = index.open();
    if open.is_empty() {
        return;
    }
    // Metadata that cannot be read does not say that a transaction is not there.
    let records = match meta.txns() {
        Ok(records) => records,
        Err(e) => {
            tracing::error!(topic = at.0, partition = at.1, error = %e, "the transactions open in a partition could not be looked up");
            return;
        }
    };
    let mut ended = false;
    for txn in open {
        let Some(end) = outcome(&records, &txn, at) else {
            if txn.overtaken {
                notes.joined(txn.first, log.end_offset().get());
            }
            continue;
        };
        let outcome = end.marker();
        match write(log, &txn, outcome) {
            Ok(offset) => {
                index.marker(txn.producer, offset, outcome);
                ended = true;
                if end == End::Unknown {
                    notes.given_up(txn.first, offset);
                }
                tracing::warn!(
                    topic = at.0,
                    partition = at.1,
                    producer = txn.producer,
                    epoch = txn.epoch,
                    first = txn.first,
                    marker = offset,
                    outcome = ?end,
                    "a transaction in the log had no end and nobody left to end it: it is ended"
                );
            }
            Err(e) => {
                tracing::error!(topic = at.0, partition = at.1, producer = txn.producer, error = %e, "a transaction with nobody left to end it could not be ended");
            }
        }
    }
    // On disk before a reader acts on it, as every marker. If this fails the log takes itself offline and says so.
    if ended && let Err(e) = log.sync() {
        tracing::error!(topic = at.0, partition = at.1, error = %e, "the end of a transaction could not be flushed");
    }
}

/// How a transaction with nobody left to end it is ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// As the coordinator says it was decided.
    Decided(Marker),
    /// Aborted, as nothing says how it was decided.
    Unknown,
}

impl End {
    fn marker(self) -> Marker {
        match self {
            Self::Decided(outcome) => outcome,
            Self::Unknown => Marker::Abort,
        }
    }
}

/// How a transaction open in the log is to be ended; `None`: its producer's next marker will do it.
fn outcome(records: &[TxnRecord], txn: &Open, at: (&str, i32)) -> Option<End> {
    let raised = txn.epoch.saturating_add(1);
    if records.iter().any(|r| is_to_end(r, txn, raised, at)) {
        return None;
    }
    if txn.overtaken {
        // The coordinator knows no more than the outcome of the last of them, and there is one marker for all.
        return Some(End::Unknown);
    }
    let decided = records.iter().find(|r| was_last(r, txn, raised));
    Some(match decided.map(|r| r.state) {
        Some(TxnState::CompleteCommit) => End::Decided(Marker::Commit),
        Some(TxnState::CompleteAbort) => End::Decided(Marker::Abort),
        _ => End::Unknown,
    })
}

/// Whether the coordinator is still to end, in the partition `at`, the record's transaction, and that is this one or one that
/// overtook it. A decision may have raised the epoch already.
fn is_to_end(rec: &TxnRecord, txn: &Open, raised: i16, at: (&str, i32)) -> bool {
    let this_one = match rec.state {
        TxnState::Ongoing => rec.epoch == txn.epoch,
        TxnState::PrepareCommit | TxnState::PrepareAbort => {
            rec.epoch == txn.epoch || rec.epoch == raised
        }
        _ => return false,
    };
    (this_one || txn.overtaken)
        && rec.producer_id == txn.producer
        && rec.partitions.iter().any(|(t, p)| (t.as_str(), *p) == at)
}

/// Whether the transaction the record says is complete is this one: at its epoch, or at the one its end raised that to (the
/// first of a new producer id, if they had run out).
fn was_last(rec: &TxnRecord, txn: &Open, raised: i16) -> bool {
    match rec.client_version {
        TxnVersion::Classic => rec.producer_id == txn.producer && rec.epoch == txn.epoch,
        TxnVersion::EpochBump => {
            rec.last_epoch == txn.epoch
                && ((rec.producer_id == txn.producer && rec.epoch == raised)
                    || (rec.prev_producer_id == txn.producer && rec.epoch == 0))
        }
    }
}

/// Appends the marker, and says its offset.
fn write<F: Fs>(
    log: &mut PartitionLog<F>,
    txn: &Open,
    outcome: Marker,
) -> Result<i64, StorageError> {
    let made = |source| StorageError::Io {
        doing: "making a transaction marker",
        source,
    };
    let producer = ProducerId::new(txn.producer)
        .ok_or_else(|| made(std::io::ErrorKind::InvalidData.into()))?;
    let now = TimestampMs::now();
    let marker = outcome.batch(producer, ProducerEpoch::from_wire(txn.epoch), 0, now);
    let marker = Batch::parse(marker).map_err(|e| made(std::io::Error::other(e)))?;
    let appended = log.append(&[marker], now, TimestampType::Create)?;
    Ok(appended.first_offset.get())
}

#[cfg(test)]
mod tests;
