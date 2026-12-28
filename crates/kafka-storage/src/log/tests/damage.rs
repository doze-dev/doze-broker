//! Damage in the middle of a log: nothing that was written is thrown away, and no offset is given to a second record.

use kafka_wire::batch::Batches;

use super::compaction::{append_all, kv, plain};
use super::*;
use crate::Damage;
use crate::fs::{Fs, FsFile};
use crate::sim::{Cut, DataCut, Failure, NameCut};
use crate::testutil::{offset, raw};

/// Twenty batches, and one byte of the eleventh (offset 10) changed.
fn damaged() -> (SimFs, PathBuf, Vec<u8>) {
    let (fs, dir) = written(20, NEVER);
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&[0xff], 10 * one() + 65).unwrap();
    file.sync_data().unwrap();
    let bytes = fs.contents(&dir.join(LOG0)).unwrap();
    (fs, dir, bytes)
}

/// Where the damaged batch is in the file.
fn eleventh() -> std::ops::Range<usize> {
    let one = usize::try_from(one()).unwrap();
    10 * one..11 * one
}

/// The nine batches behind it, as [`read_from`] says them.
fn behind() -> Vec<(i64, u32)> {
    (11..20).map(|o| (o, 1)).collect()
}

/// The files kept beside the log, with their bytes.
fn kept(fs: &SimFs, dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    fs.names(dir)
        .into_iter()
        .filter(|n| n.contains(".damaged-"))
        .map(|n| {
            let bytes = fs.contents(&dir.join(&n)).unwrap();
            (n, bytes)
        })
        .collect()
}

fn append(log: &mut PartitionLog<SimFs>) -> Offset {
    log.append(&ones(1, 0), NOW, TimestampType::Create)
        .unwrap()
        .first_offset
}

/// What a consumer is given at an offset, as (offset, records) of each batch, and where it asks next.
fn read_from(log: &PartitionLog<SimFs>, from: i64) -> (Vec<(i64, u32)>, i64) {
    let got = log.reader().read(offset(from), usize::MAX, None).unwrap();
    let batches: Vec<_> = Batches::new(got).map(|b| b.unwrap()).collect();
    let next = batches.last().unwrap().next_offset().unwrap().get();
    let seen = |b: &Batch| (b.base_offset().unwrap().get(), b.record_count());
    (batches.iter().map(seen).collect(), next)
}

/// The offsets of the batches that hold records, read from the start to the end as a consumer does.
fn records(log: &PartitionLog<SimFs>) -> Vec<i64> {
    Batches::new(all(&log.reader()))
        .map(|b| b.unwrap())
        .filter(|b| b.record_count() > 0)
        .map(|b| b.base_offset().unwrap().get())
        .collect()
}

#[test]
fn a_damaged_batch_is_kept_in_a_file_and_those_after_it_stay_in_the_log() {
    let (fs, dir, before) = damaged();
    let mut log = reopen(&fs, &dir);
    let files = kept(&fs, &dir);
    assert_eq!(files.len(), 1, "{:?}", fs.names(&dir));
    assert_eq!(files[0].1, before[eleventh()]);
    let said = Damage {
        offset: offset(10),
        bytes: one(),
        kept: Some(files[0].0.clone()),
        resumes_at: offset(11),
        now: true,
    };
    assert_eq!(log.damage(), std::slice::from_ref(&said));
    assert_eq!(log.end_offset(), offset(20));
    // Before anything is appended: a consumer that has read what is left gets to the end.
    assert_eq!(read_from(&log, 10), (behind(), 20));
    assert_eq!(append(&mut log), offset(20));
    let whole: Vec<i64> = (0..10).chain(11..=20).collect();
    assert_eq!(records(&log), whole);
    log.close().unwrap();
    // Kept over later starts, and nothing more is cut.
    let log = open(&fs.process_restart(), &dir, NEVER, Trust::Unvouched);
    assert_eq!(log.end_offset(), offset(21));
    assert_eq!(kept(&fs, &dir), files);
    assert_eq!(log.damage(), [Damage { now: false, ..said }]);
}

/// The power may go, or the disk fail, at any step of that: the bytes are in the log or in the file, and the offsets
/// are still not given again.
#[test]
fn a_power_cut_or_a_failure_at_any_step_of_keeping_it_loses_nothing() {
    for op in [
        Op::Create,
        Op::Write,
        Op::Fsync,
        Op::Rename,
        Op::DirSync,
        Op::Truncate,
    ] {
        for nth in 1..5 {
            let (fs, dir, before) = damaged();
            fs.fail(op, nth, Failure::Io);
            drop(PartitionLog::open(
                fs.clone(),
                dir.clone(),
                config(NEVER),
                Trust::Unvouched,
            ));
            fs.clear_faults();
            for (names, data) in [
                (NameCut::Durable, DataCut::Drop),
                (NameCut::Volatile, DataCut::Drop),
                (NameCut::Durable, DataCut::Keep),
            ] {
                let after = fs.power_cut(Cut {
                    data,
                    names,
                    seed: 1,
                });
                let mut log = reopen(&after, &dir);
                let at = format!("{op:?} {nth} {names:?} {data:?}");
                assert_eq!(append(&mut log), offset(20), "{at}");
                assert_eq!(kept(&after, &dir)[0].1, before[eleventh()], "{at}");
                let whole: Vec<i64> = (0..10).chain(11..=20).collect();
                assert_eq!(records(&log), whole, "{at}");
            }
        }
    }
}

/// Compaction and a clean stop take the filled gap for what it is.
#[test]
fn a_filled_gap_is_opened_again_after_a_clean_stop_and_is_no_damage() {
    let (fs, dir, _) = damaged();
    let log = reopen(&fs, &dir);
    log.close().unwrap();
    for trust in [Trust::Vouched, Trust::Unvouched] {
        let log = open(&fs.process_restart(), &dir, NEVER, trust);
        assert_eq!(log.end_offset(), offset(20));
        assert!(log.damage().iter().all(|d| !d.now));
        assert_eq!(read_from(&log, 10), (behind(), 20));
    }
}

#[test]
fn compaction_leaves_a_filled_gap_that_can_be_read_past() {
    let (fs, dir, _) = damaged();
    let mut log = open(&fs, &dir, 25 * one(), Trust::Unvouched);
    append_all(
        &mut log,
        &(0..60).map(|_| kv("k", Some("v"))).collect::<Vec<_>>(),
    );
    plain(&mut log).expect("due");
    let last = records(&log).last().copied();
    assert_eq!(last, Some(79), "every record to the end is reached");
}

/// More offsets than one batch can cover.
#[test]
fn a_gap_wider_than_a_batch_can_say_takes_several() {
    let (fs, dir) = written(3, NEVER);
    let far = 5 + 3 * i64::from(i32::MAX);
    let name = format!("{:020}.log.damaged-{}-3-{far}", 0, 3 * one());
    fs.open_or_create(&dir.join(name)).unwrap();
    let log = reopen(&fs, &dir);
    assert_eq!(log.end_offset(), offset(far));
    assert_eq!(read_from(&log, 3).1, far);
}

/// A file name that says a gap no damage could leave is not filled batch by batch.
#[test]
fn a_gap_too_wide_to_be_true_does_not_fill_the_disk() {
    let (fs, dir) = written(3, NEVER);
    let name = format!("{:020}.log.damaged-{}-3-{}", 0, 3 * one(), i64::MAX - 1);
    fs.open_or_create(&dir.join(name)).unwrap();
    let log = reopen(&fs, &dir);
    assert_eq!(log.end_offset(), offset(i64::MAX - 1));
    assert_eq!(fs.names(&dir).len(), 5, "{:?}", fs.names(&dir));
}

#[test]
fn a_disk_with_no_room_to_keep_it_refuses_the_open_and_cuts_nothing() {
    let (fs, dir, before) = damaged();
    fs.set_capacity(Some(1));
    assert!(PartitionLog::open(fs.clone(), dir.clone(), config(NEVER), Trust::Unvouched).is_err());
    assert_eq!(fs.contents(&dir.join(LOG0)).unwrap(), before);
    fs.set_capacity(None);
    assert_eq!(reopen(&fs, &dir).end_offset(), offset(20));
}

/// Damage to the length, the offset or the first bytes hides where the next batch begins: it is looked for.
#[test]
fn batches_after_the_damage_are_found_whatever_field_is_damaged() {
    for field in [0, 4, 8, 11, 16, 17, 23, 57] {
        let (fs, dir) = written(20, NEVER);
        let file = fs.open_existing(&dir.join(LOG0)).unwrap();
        file.write_all_at(&[0x7f], 10 * one() + field).unwrap();
        let mut log = reopen(&fs, &dir);
        assert!(append(&mut log) >= offset(20), "byte {field}");
        assert_eq!(kept(&fs, &dir).len(), 1, "byte {field}");
    }
}

#[test]
fn a_torn_tail_after_the_damage_does_not_hide_the_batches_between() {
    let (fs, dir, _) = damaged();
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&raw(20, 1, 0)[..40], 20 * one()).unwrap();
    let log = reopen(&fs, &dir);
    assert_eq!(log.end_offset(), offset(20));
    assert_eq!(read_from(&log, 10), (behind(), 20));
    let bytes: usize = kept(&fs, &dir).iter().map(|(_, b)| b.len()).sum();
    assert_eq!(bytes as u64, one() + 40, "the torn bytes too");
}

/// A batch's offset is outside its checksum: one that is false must not carry the end of the log off with it.
#[test]
fn a_flipped_bit_in_an_offset_does_not_move_the_end_of_the_log() {
    // The batch at 10 says it is far away; those after it carry on from 11.
    for (byte, bits) in [(0, 0x7f), (1, 0x01), (5, 0x01), (7, 0x7f)] {
        let (fs, dir) = written(20, NEVER);
        let file = fs.open_existing(&dir.join(LOG0)).unwrap();
        file.write_all_at(&[bits], 10 * one() + byte).unwrap();
        let mut log = reopen(&fs, &dir);
        let [cut] = log.damage() else {
            panic!("one cut: {:?}", log.damage())
        };
        assert_eq!((cut.offset, cut.resumes_at), (offset(10), offset(11)));
        assert_eq!(cut.bytes, one(), "the batch with the false offset");
        assert_eq!(append(&mut log), offset(20), "byte {byte}");
    }
    // So does one among those behind the damage.
    let (fs, dir, _) = damaged();
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&[0x01], 15 * one() + 1).unwrap();
    assert_eq!(reopen(&fs, &dir).end_offset(), offset(20));
}

/// Nothing follows it, so nothing contradicts it, but no batch can have taken the log that far. It is a whole batch, so
/// it is kept, and its offset is not given again.
#[test]
fn the_last_batch_at_an_impossible_offset_is_kept_and_counted() {
    let (fs, dir) = written(20, NEVER);
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&[0x7f], 19 * one()).unwrap();
    let mut log = reopen(&fs, &dir);
    assert_eq!(kept(&fs, &dir).len(), 1);
    assert_eq!(append(&mut log), offset(20));
}

#[test]
fn a_torn_tail_alone_is_cut_without_a_file() {
    let (fs, dir) = written(3, NEVER);
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&raw(3, 1, 0)[..40], 3 * one()).unwrap();
    let log = reopen(&fs, &dir);
    assert_eq!(log.end_offset(), offset(3));
    let [cut] = log.damage() else {
        panic!("one cut: {:?}", log.damage())
    };
    assert_eq!((cut.offset, cut.bytes, &cut.kept), (offset(3), 40, &None));
    assert!(kept(&fs, &dir).is_empty());
}

/// The last batch of a sealed segment is damaged and the active one is still empty: the empty one says where the log
/// ended, and is not a leftover.
#[test]
fn damage_at_the_end_of_a_sealed_segment_does_not_take_the_end_of_the_log_back() {
    for trust in [Trust::Unvouched, Trust::Vouched] {
        damaged_before_an_empty_segment(trust);
    }
}

fn damaged_before_an_empty_segment(trust: Trust) {
    let (fs, dir) = written(6, NEVER);
    for ext in ["log", "index"] {
        fs.open_or_create(&dir.join(format!("{:020}.{ext}", 6)))
            .unwrap();
    }
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&[0xff; 8], 5 * one() + 8).unwrap();
    let last = fs.contents(&dir.join(LOG0)).unwrap();
    let mut log = open(&fs, &dir, NEVER, trust);
    // What is left is read to the end, before anything is appended, and what was damaged is kept and said.
    assert_eq!(records(&log), (0..5).collect::<Vec<_>>());
    assert_eq!(read_from(&log, 5), (vec![(5, 0)], 6));
    let files = kept(&fs, &dir);
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].1, last[usize::try_from(5 * one()).unwrap()..]);
    let [said] = log.damage() else {
        panic!("one cut: {:?}", log.damage())
    };
    assert_eq!((said.offset, said.resumes_at), (offset(5), offset(6)));
    assert_eq!(append(&mut log), offset(6));
}
