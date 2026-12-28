//! The task that owns a partition's writer.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use kafka_storage::fs::Fs;
use kafka_storage::{Appended, PartitionLog, Retention, StorageError};
use kafka_wire::ResponseError;
use kafka_wire::batch::{Batch, TimestampType};
use kafka_wire::ids::{Offset, TimestampMs};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until};

use super::offline::Mark;
use super::upkeep::Upkeep;
use crate::blocking;
use crate::data_notes::DamageNotes;
use crate::producers::{FirstSequence, Producers, Stored, Verdict, last_of};
use crate::txn_index::{Open, TxnIndex};

/// The most appends taken in one go, so that a partition under load still hears a Close.
const GROUP: usize = 64;
/// How much of the log's tail is read to relearn its producers after a restart.
const HISTORY_BYTES: u64 = 16 << 20;

pub(super) enum Command<F: Fs> {
    Append(Append),
    /// What the partition knows of its transactions and producers.
    Txns(oneshot::Sender<Result<TxnView, StorageError>>),
    /// Each producer's window of recent batches, for the console.
    Windows(oneshot::Sender<Result<Vec<crate::producers::Window>, StorageError>>),
    /// Move the start of the log up; answers the start now in force.
    Trim(Trim, oneshot::Sender<Result<Offset, StorageError>>),
    /// Remove every record, unless a transaction is open in the log (the console's Empty topic).
    Empty(oneshot::Sender<Result<Emptying, StorageError>>),
    /// Apply retention now; answers the start now in force and when retention could next take something.
    Retain(
        Retention,
        TimestampMs,
        oneshot::Sender<Result<Retained, StorageError>>,
    ),
    /// Plan a round of cleaning, if the log is due one; answers with the count of changes it was judged at.
    Clean(
        kafka_storage::compact::Params,
        oneshot::Sender<Result<(kafka_storage::compact::Planned<F>, u64), StorageError>>,
    ),
    /// Put a round of cleaning in place; answers how many segments it replaced.
    Install(
        kafka_storage::compact::Cleaned,
        oneshot::Sender<Result<usize, StorageError>>,
    ),
    /// Take back the files of a round that will not be put in place.
    Discard(kafka_storage::compact::Cleaned),
    /// Judge appends by this config from now on, unless it was read in an older round of reconfiguration than the
    /// config in force: two senders can arrive out of the order they read the topic in (`Partitions::reconfigure`).
    Configure(kafka_storage::LogConfig, u64),
    /// Flush and close; answers whether that worked.
    Close(oneshot::Sender<bool>),
}

/// How the start of a log is moved up.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Trim {
    /// Delete what retention no longer keeps, judged at `now`.
    Retention(Retention, TimestampMs),
    /// DeleteRecords: everything below the offset, or (`None`) everything.
    Before(Option<Offset>),
}

/// What became of a request to empty a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Emptying {
    /// Every record is gone: the log starts where it ends, and `offsets` offsets were below that.
    Emptied { offsets: i64 },
    /// A transaction has records in the log and no marker yet: emptying would leave its marker with nothing to end, and its
    /// producer's commit would commit nothing. Nothing was done.
    TxnOpen,
}

/// What a pass of retention left.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Retained {
    /// The log start now in force.
    pub(crate) start: Offset,
    /// How many whole segments the pass removed.
    pub(crate) segments: usize,
    /// When retention could next take something, if nothing is written (`PartitionLog::retention_due`).
    pub(crate) due_ms: Option<i64>,
    /// The writer's count of changes when that was judged.
    pub(crate) changes: u64,
}

/// What became of an append.
#[derive(Debug)]
pub(crate) enum Written {
    /// It was written.
    Appended(Appended),
    /// An idempotent producer's retry of a batch already written: where it went, and its timestamp as stored.
    Duplicate { offset: Offset, timestamp: i64 },
    /// The producer's sequence or epoch is wrong; nothing was written.
    Refused(ResponseError),
}

/// What the partition's writer knows of its open transactions and its producers.
#[derive(Debug, Clone)]
pub(crate) struct TxnView {
    pub(crate) open: Vec<Open>,
    /// (id, epoch, last sequence, last used in ms)
    pub(crate) producers: Vec<(i64, i16, i32, i64)>,
}

pub(super) struct Append {
    pub(super) batch: Batch,
    pub(super) now: TimestampMs,
    pub(super) clock: TimestampType,
    /// The next flush must cover this append (acks=all).
    pub(super) durable: bool,
    /// Where a producer the partition knows no batch of may start.
    pub(super) first: FirstSequence,
    pub(super) reply: oneshot::Sender<Result<Written, StorageError>>,
}

/// What the writer remembers besides the log.
struct Memory {
    producers: Producers,
    /// The log's recent history has been read in.
    loaded: bool,
    /// The transactions the log holds, shared with the readers.
    txns: Arc<RwLock<TxnIndex>>,
    /// How far the last round of cleaning that was put in place got. The aborted transactions that ended before it have no
    /// record left; they are let go one round later, so that a reader that began on the old segments is not told less than
    /// what it reads.
    cleaned_to: i64,
    /// Counts the changes this writer makes, for the chores that leave an unchanged partition alone.
    upkeep: Arc<Upkeep>,
    /// The round of reconfiguration the log's config was read in (`Command::Configure`).
    config_round: u64,
    /// Its place in the broker's set of offline partitions.
    offline: Mark,
    /// Where damage found in the log is said.
    damage: DamageNotes,
}

impl Memory {
    /// Of a log whose history has not been read.
    fn new(ties: Ties) -> Self {
        Self {
            producers: Producers::default(),
            loaded: false,
            txns: ties.txns,
            cleaned_to: 0,
            upkeep: ties.upkeep,
            config_round: ties.config_round,
            offline: ties.offline,
            damage: ties.damage,
        }
    }
}

/// What a writer shares with the registry, handed over when it starts.
pub(super) struct Ties {
    pub(super) txns: Arc<RwLock<TxnIndex>>,
    pub(super) upkeep: Arc<Upkeep>,
    pub(super) config_round: u64,
    pub(super) offline: Mark,
    pub(super) damage: DamageNotes,
}

/// The writer's state, moved to the blocking pool and back for work that may block.
struct Writer<F: Fs> {
    log: PartitionLog<F>,
    memory: Memory,
    /// The commands of one wakeup, kept across wakeups so a busy partition allocates once. It starts empty and grows to
    /// the largest group seen: an idle partition holds nothing.
    group: Vec<Command<F>>,
}

/// The most bytes of appends written on the writer's own task. Such a group is a write into the page cache (no roll, no
/// flush, no history to read), cheaper than handing the task's state to the blocking pool and back: an app's batches of
/// a few kilobytes. A bulk producer's batches (up to a megabyte) go to the pool: a write that size can stall while the
/// kernel holds back dirty pages, and two stalled writers would hold both of the runtime's workers (measured: 256 KiB here
/// let a 1 KB-record load fall from about 1M to 400k records/s in two rounds of five on a busy machine).
const WRITTEN_HERE: u64 = 64 << 10;

/// Takes commands until the queue closes or a Close arrives: appends are written in the order they came, then one
/// flush is made if any of them asked to be durable (every producer waiting on it is released by that one
/// flush). Appends that did not ask for it are flushed `fsync_interval` after the first of them, and only while
/// there is something to flush: an idle partition holds no timer.
///
/// A small group of appends that need no flush is written here, on the runtime's worker; everything else that may block
/// (a flush, a roll, the first read of the producers' history, the chores) moves the writer to the blocking pool and
/// back, so a worker is never swapped out (docs/decisions.md).
pub(super) async fn run<F: Fs>(
    log: PartitionLog<F>,
    mut queue: mpsc::Receiver<Command<F>>,
    fsync_interval: Duration,
    ties: Ties,
) {
    // What a killed broker left is read back and may not be on disk: it is flushed as if written now.
    let mut unflushed_since = log.unflushed().then(Instant::now);
    let memory = Memory::new(ties);
    let mut finds = Finds::new(log.reader());
    let mut w = Writer {
        log,
        memory,
        group: Vec::new(),
    };
    loop {
        let flush_at = unflushed_since.map(|since| since + fsync_interval);
        let next = tokio::select! {
            c = queue.recv() => c,
            () = sleep_until(flush_at.unwrap_or_else(Instant::now)), if flush_at.is_some() => {
                (w, ()) = blocking::with_moved(w, |w| flush(&mut w.log)).await;
                w.memory.offline.look(&w.log);
                unflushed_since = None;
                continue;
            }
            segment = finds.next() => {
                w = finds.mend(w, segment).await;
                if w.log.unflushed() {
                    unflushed_since.get_or_insert_with(Instant::now);
                }
                continue;
            }
        };
        let Some(first) = next else { break };
        w.group.push(first);
        while w.group.len() < GROUP {
            match queue.try_recv() {
                Ok(c) => w.group.push(c),
                Err(_) => break,
            }
        }
        let (closing, outcome) = if light(&w.log, &w.memory, &w.group) {
            work(&mut w.log, &mut w.memory, &mut w.group)
        } else {
            let (back, out) =
                blocking::with_moved(w, |w| work(&mut w.log, &mut w.memory, &mut w.group)).await;
            w = back;
            out
        };
        w.memory.offline.look(&w.log);
        match outcome {
            Flushed::Everything => unflushed_since = None,
            Flushed::NotYet => {
                unflushed_since.get_or_insert_with(Instant::now);
            }
            Flushed::NothingWritten => {}
        }
        if let Some(done) = closing {
            let clean = blocking::in_background(move || w.log.close()).await.is_ok();
            // Out of the offline set before the close is answered: the next open reads the files afresh.
            drop(w.memory);
            drop(finds);
            done.send(clean).ok();
            return;
        }
    }
    // Every handle is gone: flush what there is. Nobody is left to tell if that fails; the next start checks the files.
    if let Err(e) = blocking::in_background(move || w.log.close()).await {
        tracing::warn!(error = %e, "a partition's last flush failed: the next start checks its files");
    }
}

/// Whether a group can be written on the writer's own task: only appends, none asking for a flush, at most
/// [`WRITTEN_HERE`] bytes, none that would roll the segment, none that would first read the producers' history back
/// (a writer that has not yet) or first record that the log holds transactions (a small file, flushed).
fn light<F: Fs>(log: &PartitionLog<F>, memory: &Memory, group: &[Command<F>]) -> bool {
    let (mut bytes, mut now) = (0u64, None);
    for command in group {
        let Command::Append(a) = command else {
            return false;
        };
        let attributes = a.batch.attributes();
        let transactional = attributes.is_transactional() || attributes.is_control();
        if a.durable
            || (transactional && !log.holds_transactions())
            || (a.batch.producer().is_some() && !memory.loaded)
        {
            return false;
        }
        bytes += a.batch.len() as u64;
        now = now.max(Some(a.now));
    }
    bytes <= WRITTEN_HERE && now.is_some_and(|now| !log.would_roll(bytes, now))
}

enum Flushed {
    /// A flush after the appends covered everything.
    Everything,
    /// Something was written and not flushed.
    NotYet,
    /// Nothing was written.
    NothingWritten,
}

fn work<F: Fs>(
    log: &mut PartitionLog<F>,
    memory: &mut Memory,
    group: &mut Vec<Command<F>>,
) -> (Option<oneshot::Sender<bool>>, Flushed) {
    let (mut wrote, mut wants_flush, mut closing) = (false, false, None);
    for command in group.drain(..) {
        match command {
            Command::Append(a) => {
                let result = append_one(log, memory, &a);
                if matches!(result, Ok(Written::Appended(_))) {
                    memory.upkeep.changed();
                    wrote = true;
                    wants_flush |= a.durable;
                }
                // The producer waiting on this learns of the append now and of its flush by the ticket.
                a.reply.send(result).ok();
            }
            Command::Windows(reply) => {
                reply.send(transactions::windows(log, memory)).ok();
            }
            Command::Txns(reply) => {
                reply.send(view(log, memory)).ok();
            }
            Command::Trim(how, reply) => {
                memory.upkeep.changed();
                reply.send(trim(log, memory, how)).ok();
            }
            Command::Empty(reply) => {
                memory.upkeep.changed();
                reply.send(transactions::empty(log, memory)).ok();
            }
            Command::Retain(policy, now, reply) => {
                reply.send(retain(log, memory, policy, now)).ok();
            }
            Command::Clean(params, reply) => {
                let planned = cleaning::plan(log, memory, &params);
                reply
                    .send(planned.map(|p| (p, memory.upkeep.changes())))
                    .ok();
            }
            Command::Install(cleaned, reply) => {
                let installed = log.install_cleaned(&cleaned);
                if installed.is_ok() {
                    memory.upkeep.changed();
                    memory
                        .txns
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .forget_before(memory.cleaned_to);
                    memory.cleaned_to = memory.cleaned_to.max(cleaned.clean_to);
                }
                reply.send(installed).ok();
            }
            Command::Discard(cleaned) => log.discard_cleaned(&cleaned),
            Command::Configure(config, round) => {
                if round >= memory.config_round {
                    memory.config_round = round;
                    memory.upkeep.changed();
                    log.set_config(config);
                }
            }
            Command::Close(done) => closing = Some(done),
        }
    }
    let flushed = if wants_flush {
        // One flush for the whole group. Its failure is carried by the tickets of the appends it covered.
        flush(log);
        Flushed::Everything
    } else if wrote {
        Flushed::NotYet
    } else {
        Flushed::NothingWritten
    };
    (closing, flushed)
}

/// Applies retention, and says when it could next take something. A pass that took something is a change.
/// Flushes the log for a caller with no one waiting on the answer. A failed flush is not lost: the log takes itself
/// offline (`PartitionLog::sync`), refuses the next write, and every ticket waiting on a flush sees the failure. The
/// first failure is also said in the broker's log; a log already offline was said when it went.
fn flush<F: Fs>(log: &mut PartitionLog<F>) {
    match log.sync() {
        Ok(()) | Err(StorageError::Offline { .. }) => {}
        Err(e) => tracing::warn!(error = %e, "a partition's flush failed: it takes no more writes"),
    }
}

fn retain<F: Fs>(
    log: &mut PartitionLog<F>,
    memory: &mut Memory,
    policy: Retention,
    now: TimestampMs,
) -> Result<Retained, StorageError> {
    let before = log.start_offset();
    let (start, segments) = transactions::trim_counted(log, memory, Trim::Retention(policy, now))?;
    if start != before {
        memory.upkeep.changed();
    }
    Ok(Retained {
        start,
        segments,
        due_ms: log.retention_due(policy)?,
        changes: memory.upkeep.changes(),
    })
}

/// Judges the batch by what is known of its producer, if it has one, writes it if it is to be, and remembers it.
fn append_one<F: Fs>(
    log: &mut PartitionLog<F>,
    memory: &mut Memory,
    a: &Append,
) -> Result<Written, StorageError> {
    let Some(producer) = a.batch.producer() else {
        return write(log, memory, a).map(Written::Appended);
    };
    // A batch with a producer and no sequence is a transaction marker: it is not sequenced, but it raises the producer's epoch.
    let Some(first) = producer.base_sequence.and_then(|s| i32::try_from(s).ok()) else {
        let appended = write(log, memory, a)?;
        if !memory.loaded {
            relearn(log, memory)?;
        }
        memory
            .producers
            .marked(producer.id.get(), producer.epoch.get(), a.now.get());
        return Ok(Written::Appended(appended));
    };
    if !memory.loaded {
        relearn(log, memory)?;
    }
    let (id, epoch) = (producer.id.get(), producer.epoch.get());
    let last = last_of(first, a.batch.record_count());
    match memory.producers.check_from(id, epoch, first, last, a.first) {
        Verdict::Accept => {
            let appended = write(log, memory, a)?;
            // The newest timestamp as stored: the batch's own, or the time of the append if the topic says so.
            let stored = match a.clock {
                TimestampType::LogAppend => a.now.get(),
                _ => a.batch.max_timestamp().get(),
            };
            memory.producers.record(
                Stored {
                    id,
                    epoch,
                    first,
                    last,
                    base_offset: appended.first_offset.get(),
                    max_timestamp: stored,
                },
                a.now.get(),
            );
            Ok(Written::Appended(appended))
        }
        Verdict::Duplicate { offset, timestamp } => Ok(Written::Duplicate {
            offset: Offset::new(offset).unwrap_or(Offset::ZERO),
            timestamp,
        }),
        Verdict::OutOfOrder => Ok(Written::Refused(ResponseError::OutOfOrderSequenceNumber)),
        Verdict::Fenced => Ok(Written::Refused(ResponseError::InvalidProducerEpoch)),
    }
}

/// Reads the producers' recent batches back from the log, once: a producer retrying a batch whose acknowledgement was
/// lost in a stop must be recognised, not written twice.
fn relearn<F: Fs>(log: &mut PartitionLog<F>, memory: &mut Memory) -> Result<(), StorageError> {
    let history = mending(log, &memory.damage, |log| {
        log.reader().producer_history(HISTORY_BYTES)
    })?;
    // The batch after a hole that a producer misses some in, by producer.
    let mut gaps = HashMap::new();
    for batch in history {
        let Some(p) = batch.producer else { continue };
        let Some(first) = p.base_sequence.and_then(|s| i32::try_from(s).ok()) else {
            // A marker: the producer is at least at its epoch (a fence raised it), and starts its sequences again. If it is
            // all that is left of the producer, the sequences it ended are not known.
            memory.producers.marked_in_history(
                p.id.get(),
                p.epoch.get(),
                batch.max_timestamp.get(),
            );
            continue;
        };
        let stored = Stored {
            id: p.id.get(),
            epoch: p.epoch.get(),
            first,
            // The span of sequences is the span of offsets, whatever compaction left in the batch.
            last: last_of(first, batch.last_offset_delta.saturating_add(1)),
            base_offset: batch.base_offset,
            max_timestamp: batch.max_timestamp.get(),
        };
        if memory.producers.misses_some(&stored, log.damage()) {
            gaps.insert(stored.id, stored.base_offset);
        }
        let at = batch.max_timestamp.get();
        memory.producers.record(stored, at);
    }
    for (producer, offset) in gaps {
        memory.producers.unsure_since(producer, offset);
    }
    memory.loaded = true;
    Ok(())
}

mod cleaning;
mod mending;
mod transactions;
use mending::Finds;
pub(super) use mending::mending;
pub(super) use transactions::{read_index, shared};
use transactions::{trim, view, write};
