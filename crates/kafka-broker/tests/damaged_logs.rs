//! Damage in a partition's files, as clients meet it: what is left can be read to the end, and what was lost is said.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod support;

use std::path::{Path, PathBuf};
use std::time::Duration;

use kafka_storage::fs::{Fs, FsFile};
use kafka_storage::sim::SimFs;
use kafka_wire::batch::Batches;

use support::{Rig, Txn, compacted, keyed, open_on, records, rig, topic};

const LOG0: &str = "t-0/00000000000000000000.log";

fn at(path: &str) -> PathBuf {
    Path::new(support::DATA).join(path)
}

/// Stops the broker as a kill would leave the disk, all of it written, for a test to damage.
async fn killed(r: Rig) -> SimFs {
    r.broker.shutdown().await.unwrap();
    let fs = r.fs.process_restart();
    fs.remove_file(&at("clean-shutdown")).unwrap();
    fs
}

fn spoil(fs: &SimFs, pos: u64, bytes: &[u8]) {
    let file = fs.open_existing(&at(LOG0)).unwrap();
    file.write_all_at(bytes, pos).unwrap();
}

/// The offsets of the records a consumer gets, reading from the start until it is at the end (`committed`: with
/// `read_committed`, skipping what it is told was aborted, up to the marker). It panics if the consumer is given nothing before that.
async fn consume(r: &Rig, committed: bool) -> Vec<i64> {
    let (mut next, mut seen) = (0, Vec::new());
    let mut skipping = std::collections::BTreeSet::new();
    let level = i8::from(committed);
    let end = r.list_offset_with("t", -1, level, -1).await.offset;
    while next < end {
        let answer = if committed {
            r.fetch_committed("t", 0, next).await
        } else {
            r.fetch_now(&[("t", 0, next, 1 << 20)]).await.remove(0)
        };
        assert_eq!(answer.error_code, 0, "at {next}");
        let aborted = answer.aborted_transactions.unwrap_or_default();
        let bytes = answer.records.unwrap_or_default();
        assert!(
            !bytes.is_empty(),
            "nothing at {next}, before the end at {end}"
        );
        for batch in Batches::new(bytes) {
            let batch = batch.unwrap();
            let base = batch.base_offset().unwrap().get();
            let producer = batch.producer().map(|p| p.id.get());
            let begun = aborted.iter().filter(|a| a.first_offset == base);
            skipping.extend(begun.map(|a| a.producer_id.0));
            if batch.attributes().is_control() {
                skipping.remove(&producer.unwrap());
            } else if !producer.is_some_and(|p| skipping.contains(&p)) {
                batch
                    .each_record(1 << 20, |rec| seen.push(rec.offset))
                    .unwrap();
            }
            next = batch.next_offset().unwrap().get().max(base);
        }
    }
    seen
}

#[tokio::test]
async fn a_consumer_gets_past_what_was_damaged_before_anything_new_is_written() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    for _ in 0..20 {
        r.produce(-1, "t", 0, records(1)).await;
    }
    let fs = killed(r).await;
    let one = fs.contents(&at(LOG0)).unwrap().len() as u64 / 20;
    spoil(&fs, 10 * one + 65, &[0xff]);
    let r = open_on(fs);
    let whole: Vec<i64> = (0..10).chain(11..20).collect();
    assert_eq!(consume(&r, false).await, whole);
    assert_eq!(consume(&r, true).await, whole);
    assert_eq!(r.list_offset(7, "t", 0, -1).await.offset, 20);
}

/// Waits until the broker has said that a partition was damaged.
async fn told_of_damage(r: &Rig) {
    let mut notes = r.broker.data_notes();
    let told = notes.wait_for(|n| !n.damaged.is_empty());
    let told = tokio::time::timeout(Duration::from_secs(10), told).await;
    assert!(told.is_ok(), "no damage was said");
}

/// A batch of `n` records from an idempotent producer.
fn from_producer(id: i64, sequence: i32, n: u32) -> bytes::Bytes {
    kafka_wire::batch::build::BatchBuilder::new()
        .records(n)
        .timestamps(1_000, 1_000)
        .producer(id, 0, sequence)
        .build()
}

/// The last batch of a finished segment is damaged and nothing was written after it.
#[tokio::test]
async fn a_finished_segment_with_a_damaged_end_is_read_and_written_on_and_reported() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    for i in 0..6 {
        r.produce(-1, "t", 0, from_producer(7, i, 1)).await;
    }
    let fs = killed(r).await;
    for ext in ["log", "index"] {
        fs.open_or_create(&at(&format!("t-0/{:020}.{ext}", 6)))
            .unwrap();
    }
    let one = fs.contents(&at(LOG0)).unwrap().len() as u64 / 6;
    spoil(&fs, 5 * one + 8, &[0xff; 8]);
    let r = open_on(fs);
    assert_eq!(consume(&r, false).await, (0..5).collect::<Vec<_>>());
    let said = r.broker.data_notes().borrow().damaged.clone();
    assert_eq!(said.len(), 1, "{said:?}");
    assert_eq!((said[0].offset, said[0].resumes_at), (5, 6));
    let wrote = r.produce(-1, "t", 0, from_producer(9, 0, 1)).await;
    assert_eq!((wrote.error_code, wrote.base_offset), (0, 6));
}

/// A broker that was stopped cleanly, so that it looks only at the end of its log, with a batch of 100 records damaged
/// well before that: the one from offset 500 of 2,000.
async fn damaged_where_nobody_looks() -> Rig {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    for i in 0..20 {
        r.produce(-1, "t", 0, from_producer(7, i * 100, 100)).await;
    }
    r.broker.shutdown().await.unwrap();
    let fs = r.fs.process_restart();
    let one = fs.contents(&at(LOG0)).unwrap().len() as u64 / 20;
    spoil(&fs, 5 * one + 8, &[0xff; 8]);
    open_on(fs)
}

/// Damage in the middle of a segment the broker had no reason to look at: the first read finds it, and a retry gets every
/// good record on both sides.
#[tokio::test]
async fn damage_found_by_a_read_is_mended_and_the_read_works_when_it_is_tried_again() {
    let r = damaged_where_nobody_looks().await;
    let first = r.fetch_now(&[("t", 0, 0, 1 << 20)]).await.remove(0);
    assert_ne!(first.error_code, 0);
    let mut notes = r.broker.data_notes();
    notes.wait_for(|n| !n.damaged.is_empty()).await.unwrap();
    let whole: Vec<i64> = (0..2_000).filter(|o| o / 100 != 5).collect();
    assert_eq!(consume(&r, false).await, whole);
    let retried = r.produce(-1, "t", 0, from_producer(7, 1_900, 100)).await;
    assert_eq!((retried.error_code, retried.base_offset), (0, 1_900));
}

/// What the producer of `from_producer(7, …)` is told when it sends these one-record batches.
async fn sent(r: &Rig, sequences: std::ops::Range<i32>) -> Vec<(i16, i64)> {
    let mut told = Vec::new();
    for i in sequences {
        let wrote = r.produce(-1, "t", 0, from_producer(7, i, 1)).await;
        told.push((wrote.error_code, wrote.base_offset));
    }
    told
}

/// A log of `n` one-record batches of a producer whose fifth, sequence 4, did not reach the disk before the power went,
/// although those after it did.
async fn torn_at_four(n: i32) -> Rig {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    sent(&r, 0..n).await;
    let fs = killed(r).await;
    let one = fs.contents(&at(LOG0)).unwrap().len() / usize::try_from(n).unwrap();
    spoil(&fs, 4 * one as u64, &vec![0; one]);
    open_on(fs)
}

/// The producer has no answer for 4 nor for 5, so it sends both again.
#[tokio::test]
async fn a_producer_can_send_again_what_a_power_cut_tore_out_of_its_sequence() {
    let r = torn_at_four(6).await;
    assert_eq!(sent(&r, 4..6).await, [(0, 6), (0, 7)]);
    // From there on it is judged as ever.
    assert_eq!(sent(&r, 5..6).await, [(0, 7)], "a retry");
    assert_eq!(sent(&r, 9..10).await[0].0, 45, "a gap");
    assert_eq!(sent(&r, 6..7).await, [(0, 8)]);
}

/// It had the answer for 4, and only that for 5 was lost: 5 is known, and it goes on.
#[tokio::test]
async fn a_retry_of_a_batch_that_was_kept_after_a_hole_is_known() {
    let r = torn_at_four(6).await;
    assert_eq!(sent(&r, 5..7).await, [(0, 5), (0, 6)]);
}

/// A producer waits for five answers at most, so one with six batches after the hole had its answer for what is gone.
#[tokio::test]
async fn a_hole_long_past_does_not_loosen_what_a_producer_is_held_to() {
    let r = torn_at_four(11).await;
    assert_eq!(sent(&r, 4..5).await[0].0, 45);
    assert_eq!(sent(&r, 12..13).await[0].0, 45);
    assert_eq!(sent(&r, 11..12).await, [(0, 11)]);
}

/// The disk is full when the damage is found, so that it cannot be kept in a file. It is mended once there is room, by a
/// read half a minute later, and not by those before it.
#[tokio::test(start_paused = true)]
async fn a_segment_that_could_not_be_mended_is_tried_again_after_a_while() {
    let r = damaged_where_nobody_looks().await;
    let read = || async { r.fetch_now(&[("t", 0, 0, 1 << 20)]).await[0].error_code };
    r.fs.set_capacity(Some(1));
    assert_ne!(read().await, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    r.fs.set_capacity(None);
    assert_ne!(read().await, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(r.broker.data_notes().borrow().damaged, [], "too soon");
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_ne!(read().await, 0);
    told_of_damage(&r).await;
    assert_eq!(consume(&r, false).await.len(), 1_900);
}

/// Damage inside a record, which no read notices. Compaction does: its round stops there, the writer mends the segment, and
/// the next round goes through.
#[tokio::test]
async fn damage_that_compaction_finds_is_mended_for_the_next_round() {
    let r = rig();
    r.create(vec![compacted("compact")], false).await;
    for i in 0..60 {
        let one = keyed(&[(&format!("k{}", i % 5), Some("value"))]);
        r.produce(-1, "c", 0, one).await;
    }
    let first = at("c-0/00000000000000000000.log");
    let file = r.fs.open_existing(&first).unwrap();
    file.write_all_at(&[0xff], file.size().unwrap() - 2)
        .unwrap();
    let read = r.fetch_now(&[("c", 0, 0, 1 << 20)]).await.remove(0);
    assert_eq!(
        read.error_code, 0,
        "sent as it is, for the consumer to find"
    );
    r.broker.clean_logs().await;
    told_of_damage(&r).await;
    assert_eq!(support::consume(&r, 0, false).await.len(), 59);
    r.broker.clean_logs().await;
    let left = support::consume(&r, 0, false).await;
    assert!(left.len() < 30, "{left:?}");
    for key in 0..5 {
        assert!(left.contains(&(55 + key, format!("k{key}"))), "{left:?}");
    }
}

/// The transactional id a test's producer has.
const TX: &str = "tx";

/// Three records written in a transaction that is left open, and the log's size after them.
async fn left_open(r: &Rig) -> (Txn, u64) {
    let t = r.init_txn(TX, 60_000).await.unwrap();
    r.add_partitions(TX, t, "t", &[0]).await;
    r.produce_txn(TX, t, ("t", 0), 0, 3).await;
    (t, r.fs.contents(&at(LOG0)).unwrap().len() as u64)
}

/// The metadata was lost: nobody knows of the transaction, and nobody would ever end it.
#[tokio::test]
async fn a_transaction_left_open_in_a_topic_that_is_made_again_does_not_hide_what_follows() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    left_open(&r).await;
    r.broker.shutdown().await.unwrap();
    let fs = r.fs.process_restart();
    fs.remove_file(&at("meta.redb")).unwrap();
    let r = open_on(fs);
    r.produce(-1, "t", 0, records(5)).await;
    assert_eq!(consume(&r, false).await, [0, 1, 2, 4, 5, 6, 7, 8]);
    let end = r.list_offset_with("t", -1, 1, -1).await.offset;
    assert_eq!(end, 9, "the last stable offset is the end");
    let aborted = r.fetch_committed("t", 0, 0).await.aborted_transactions;
    assert_eq!(aborted.unwrap().len(), 1, "the reader is told to skip them");
    // The id works as before.
    let t = r.init_txn(TX, 60_000).await.unwrap();
    r.add_partitions(TX, t, "t", &[0]).await;
    r.produce_txn(TX, t, ("t", 0), 0, 3).await;
    assert_eq!(r.end_txn(TX, t, true).await, 0);
    assert_eq!(r.list_offset_with("t", -1, 1, -1).await.offset, 13);
}

/// The marker of a transaction that was committed is damaged, and it was not its producer's last: nothing says any more that
/// it was committed, so it is aborted, and a person is told which records `read_committed` readers no longer get.
#[tokio::test]
async fn a_transaction_that_is_aborted_for_want_of_its_outcome_is_named() {
    let r = rig();
    r.create(vec![topic("t", 1), topic("u", 1)], false).await;
    let (t, marker) = left_open(&r).await;
    assert_eq!(r.end_txn(TX, t, true).await, 0);
    r.produce(-1, "t", 0, records(1)).await;
    let later = r.init_txn(TX, 60_000).await.unwrap();
    r.add_partitions(TX, later, "u", &[0]).await;
    r.produce_txn(TX, later, ("u", 0), 0, 1).await;
    assert_eq!(r.end_txn(TX, later, true).await, 0);
    let fs = killed(r).await;
    spoil(&fs, marker + 65, &[0xff]);
    let r = open_on(fs);
    assert_eq!(r.list_offset_with("t", -1, 1, -1).await.offset, 6);
    let said = r.broker.data_notes().borrow().given_up.clone();
    let expected = kafka_broker::LostEnd {
        topic: "t".to_owned(),
        partition: 0,
        first: 0,
        last: 4,
    };
    assert_eq!(said, [expected]);
    r.delete_by_name(&["t"]).await;
    assert_eq!(r.broker.data_notes().borrow().given_up, []);
}

/// Opens a broker on what a kill left of `r`, with these markers in partition 0 of `t` damaged.
async fn without_markers(r: Rig, markers: &[u64]) -> Rig {
    let fs = killed(r).await;
    for marker in markers {
        spoil(&fs, marker + 65, &[0xff]);
    }
    open_on(fs)
}

/// The last stable offset of `t` is its end: no `read_committed` reader waits.
async fn nobody_waits(r: &Rig) {
    let end = r.list_offset(7, "t", 0, -1).await.offset;
    assert_eq!(r.list_offset_with("t", -1, 1, -1).await.offset, end);
}

/// A producer whose transaction in `t` was ended, its marker the last batch there, and that has another going in `u` alone.
async fn going_elsewhere(commit: bool) -> (Rig, Txn, u64) {
    let r = rig();
    r.create(vec![topic("t", 1), topic("u", 1)], false).await;
    let (t, marker) = left_open(&r).await;
    assert_eq!(r.end_txn(TX, t, commit).await, 0);
    let later = r.init_txn(TX, 60_000).await.unwrap();
    r.add_partitions(TX, later, "u", &[0]).await;
    r.produce_txn(TX, later, ("u", 0), 0, 1).await;
    (r, later, marker)
}

/// The end of the transaction elsewhere brings no marker to this partition.
#[tokio::test]
async fn a_reader_does_not_wait_for_the_end_of_a_transaction_in_another_topic() {
    let (r, later, marker) = going_elsewhere(true).await;
    let r = without_markers(r, &[marker]).await;
    r.produce(-1, "t", 0, records(5)).await;
    nobody_waits(&r).await;
    assert_eq!(r.end_txn(TX, later, true).await, 0);
    assert_eq!(consume(&r, true).await, [4, 5, 6, 7, 8]);
    assert_eq!(r.broker.data_notes().borrow().given_up.len(), 1);
}

#[tokio::test]
async fn aborted_records_do_not_come_back_with_a_transaction_that_reaches_the_partition_later() {
    let (r, later, marker) = going_elsewhere(false).await;
    let r = without_markers(r, &[marker]).await;
    nobody_waits(&r).await;
    r.add_partitions(TX, later, "t", &[0]).await;
    r.produce_txn(TX, later, ("t", 0), 0, 2).await;
    assert_eq!(r.end_txn(TX, later, true).await, 0);
    assert_eq!(consume(&r, true).await, [4, 5]);
}

/// Two transactions of one producer without an end between them or after, and nobody who will bring one.
#[tokio::test]
async fn a_reader_does_not_wait_for_two_transactions_that_nobody_will_end() {
    for metadata_lost in [true, false] {
        let r = rig();
        r.create(vec![topic("t", 1)], false).await;
        let (t, first) = left_open(&r).await;
        assert_eq!(r.end_txn(TX, t, true).await, 0);
        let (t, second) = left_open(&r).await;
        let r = if metadata_lost {
            let r = without_markers(r, &[first]).await;
            let fs = killed(r).await;
            fs.remove_file(&at("meta.redb")).unwrap();
            open_on(fs)
        } else {
            assert_eq!(r.end_txn(TX, t, true).await, 0);
            r.produce(-1, "t", 0, records(1)).await;
            without_markers(r, &[first, second]).await
        };
        r.produce(-1, "t", 0, records(5)).await;
        nobody_waits(&r).await;
        let own = if metadata_lost { 5 } else { 6 };
        assert_eq!(consume(&r, true).await.len(), own, "{metadata_lost}");
    }
}

/// A restart alone changes nothing about an open transaction: its producer goes on with it.
#[tokio::test]
async fn a_transaction_the_coordinator_knows_stays_open_over_a_restart() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    let (t, _) = left_open(&r).await;
    let r = open_on(killed(r).await);
    assert_eq!(r.list_offset_with("t", -1, 1, -1).await.offset, 0);
    assert_eq!(r.list_offset(7, "t", 0, -1).await.offset, 3, "no marker");
    r.produce_txn(TX, t, ("t", 0), 3, 3).await;
    assert_eq!(r.end_txn(TX, t, true).await, 0);
    assert_eq!(r.list_offset_with("t", -1, 1, -1).await.offset, 7);
}

/// The marker is what was damaged. The coordinator still has the outcome.
#[tokio::test]
async fn a_transaction_whose_marker_was_damaged_is_ended_as_it_was() {
    for commit in [true, false] {
        let r = rig();
        r.create(vec![topic("t", 1)], false).await;
        let (t, marker) = left_open(&r).await;
        assert_eq!(r.end_txn(TX, t, commit).await, 0);
        r.produce(-1, "t", 0, records(5)).await;
        let fs = killed(r).await;
        spoil(&fs, marker + 65, &[0xff]);
        let r = open_on(fs);
        assert_eq!(consume(&r, false).await, [0, 1, 2, 4, 5, 6, 7, 8]);
        assert_eq!(r.list_offset_with("t", -1, 1, -1).await.offset, 10);
        let aborted = r.fetch_committed("t", 0, 0).await.aborted_transactions;
        assert_eq!(
            aborted.unwrap_or_default().is_empty(),
            commit,
            "{commit}: as it was decided"
        );
        assert_eq!(r.broker.data_notes().borrow().given_up, []);
    }
}

/// The marker of a transaction was damaged, and its producer's next one is still going: that one is not ended with it. The
/// first comes out as the second does, and a person is told, now and after another start.
#[tokio::test]
async fn a_transaction_that_goes_on_is_not_ended_for_an_older_one_without_its_marker() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    let (t, marker) = left_open(&r).await;
    assert_eq!(r.end_txn(TX, t, true).await, 0);
    let (later, _) = left_open(&r).await;
    let fs = killed(r).await;
    spoil(&fs, marker + 65, &[0xff]);
    let r = open_on(fs);
    assert_eq!(
        r.list_offset(7, "t", 0, -1).await.offset,
        7,
        "nothing was written"
    );
    assert_eq!(r.end_txn(TX, later, true).await, 0);
    assert_eq!(consume(&r, true).await, [0, 1, 2, 4, 5, 6]);
    let aborted = r.fetch_committed("t", 0, 0).await.aborted_transactions;
    assert_eq!(aborted.unwrap_or_default(), [], "all of it is committed");
    let joined = |last| {
        [kafka_broker::LostEnd {
            topic: "t".to_owned(),
            partition: 0,
            first: 0,
            last,
        }]
    };
    let notes = r.broker.data_notes().borrow().clone();
    assert_eq!(
        (&notes.joined[..], &notes.given_up[..]),
        (&joined(6)[..], &[][..])
    );
    let r = open_on(killed(r).await);
    nobody_waits(&r).await;
    assert_eq!(r.broker.data_notes().borrow().joined, joined(6));
    r.delete_by_name(&["t"]).await;
    assert_eq!(r.broker.data_notes().borrow().joined, []);
}

/// A log with transactions is read whole when it is opened. Damage that is met there does not keep the partition shut.
#[tokio::test]
async fn a_log_with_transactions_is_mended_while_it_is_opened() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    let (t, start) = left_open(&r).await;
    assert_eq!(r.end_txn(TX, t, true).await, 0);
    let from = r.fs.contents(&at(LOG0)).unwrap().len() as u64;
    assert!(from > start);
    for i in 0..20 {
        r.produce(-1, "t", 0, from_producer(7, i * 100, 100)).await;
    }
    r.broker.shutdown().await.unwrap();
    let fs = r.fs.process_restart();
    spoil(&fs, from + 8, &[0xff; 8]);
    let r = open_on(fs);
    let whole: Vec<i64> = (0..3).chain(104..2_004).collect();
    assert_eq!(consume(&r, true).await, whole);
    assert_eq!(r.broker.data_notes().borrow().damaged.len(), 1);
}

/// The writer reads the log itself, to learn what its producers wrote: it mends what it finds.
#[tokio::test]
async fn an_idempotent_producer_is_not_refused_for_damage_in_the_log() {
    let r = damaged_where_nobody_looks().await;
    let wrote = r.produce(-1, "t", 0, from_producer(9, 0, 1)).await;
    assert_eq!((wrote.error_code, wrote.base_offset), (0, 2_000));
    assert_eq!(r.broker.data_notes().borrow().damaged.len(), 1);
}
