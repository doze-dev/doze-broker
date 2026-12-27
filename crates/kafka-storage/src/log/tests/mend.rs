//! Damage in a finished segment: found by a read, and mended with nothing good lost and nothing damaged thrown away.

use kafka_wire::batch::Batches;

use super::compaction::{append_all, kv, plain};
use super::*;
use crate::StorageError;
use crate::fs::{Fs, FsFile};
use crate::sim::{Cut, DataCut, Failure, NameCut};
use crate::testutil::offset;

/// Thirty one-record batches, ten to a segment, flushed; the middle segment's file.
fn three_tens() -> (SimFs, PathBuf, PathBuf) {
    let (fs, dir) = written(30, 10 * one());
    let middle = dir.join(format!("{:020}.log", 10));
    assert_eq!(fs.contents(&middle).unwrap().len() as u64, 10 * one());
    (fs, dir, middle)
}

fn spoil(fs: &SimFs, path: &std::path::Path, at: u64, bytes: &[u8]) {
    let file = fs.open_existing(path).unwrap();
    file.write_all_at(bytes, at).unwrap();
    file.sync_data().unwrap();
}

fn reading(log: &PartitionLog<SimFs>) -> Result<Vec<i64>, StorageError> {
    let reader = log.reader();
    let (mut at, end) = (reader.start_offset(), reader.end_offset());
    let mut seen = Vec::new();
    while at < end {
        let got = reader.read(at, 3 * 70, None)?;
        assert!(!got.is_empty(), "nothing at {at}, before the end at {end}");
        for batch in Batches::new(got) {
            let batch = batch.unwrap();
            if batch.record_count() > 0 {
                seen.push(batch.base_offset().unwrap().get());
            }
            at = batch.next_offset().unwrap();
        }
    }
    Ok(seen)
}

/// Reads to the end, mending what the reads find, and says how often that was.
fn read_and_mend(log: &mut PartitionLog<SimFs>) -> (Vec<i64>, usize) {
    let found = log.reader().damage_found();
    for mended in 0..5 {
        match reading(log) {
            Ok(seen) => return (seen, mended),
            Err(StorageError::Damaged { segment, .. }) => {
                assert_eq!(*found.borrow(), Offset::new(segment), "it is said");
                log.mend(offset(segment)).unwrap();
                log.reader().damage_seen_to();
            }
            Err(e) => panic!("{e}"),
        }
    }
    panic!("mending does not end");
}

fn without(gone: &[i64]) -> Vec<i64> {
    (0..30).filter(|o| !gone.contains(o)).collect()
}

fn kept_bytes(fs: &SimFs, dir: &std::path::Path) -> Vec<Vec<u8>> {
    fs.names(dir)
        .iter()
        .filter(|n| n.contains(".damaged-"))
        .map(|n| fs.contents(&dir.join(n)).unwrap())
        .collect()
}

#[test]
fn what_is_good_on_both_sides_of_the_damage_is_read_and_the_damage_is_kept() {
    let (fs, dir, middle) = three_tens();
    spoil(&fs, &middle, 4 * one() + 8, &[0xff; 20]);
    let before = fs.contents(&middle).unwrap();
    let mut log = open(&fs, &dir, 10 * one(), Trust::Vouched);
    let (seen, _) = read_and_mend(&mut log);
    assert_eq!(seen, without(&[14]));
    let hole = usize::try_from(4 * one()).unwrap()..usize::try_from(5 * one()).unwrap();
    assert_eq!(kept_bytes(&fs, &dir), [before[hole].to_vec()]);
    let [said] = log.damage() else {
        panic!("{:?}", log.damage())
    };
    assert_eq!((said.offset, said.resumes_at), (offset(14), offset(15)));
    // As it is after a stop, and the log goes on where it was.
    log.close().unwrap();
    let mut log = open(&fs.process_restart(), &dir, 10 * one(), Trust::Unvouched);
    assert_eq!(reading(&log).unwrap(), without(&[14]));
    let next = log.append(&ones(1, 0), NOW, TimestampType::Create).unwrap();
    assert_eq!(next.first_offset, offset(30));
}

/// Wherever it is: the first batch, the last, two places, a false offset, any field.
#[test]
fn every_kind_of_damage_a_read_meets_is_mended() {
    for (spots, gone) in [
        (vec![(8, 0xffu8)], vec![10]),
        (vec![(9 * one() + 8, 0xff)], vec![19]),
        (
            vec![(2 * one() + 8, 0xff), (6 * one() + 16, 0xff)],
            vec![12, 16],
        ),
        (vec![(3 * one() + 16, 7)], vec![13]),
    ] {
        let (fs, dir, middle) = three_tens();
        for (at, byte) in &spots {
            spoil(&fs, &middle, *at, &[*byte]);
        }
        let mut log = open(&fs, &dir, 10 * one(), Trust::Vouched);
        let (seen, mended) = read_and_mend(&mut log);
        assert_eq!(seen, without(&gone), "{spots:?}");
        assert_eq!(mended, 1, "{spots:?}: one mending sees to all of a segment");
    }
}

/// The newest segment is damaged while the log is open, or was vouched for: it is finished first, then mended.
#[test]
fn the_segment_being_written_is_mended_too() {
    let (fs, dir) = written(30, NEVER);
    spoil(&fs, &dir.join(LOG0), 4 * one() + 8, &[0xff; 4]);
    let mut log = open(&fs, &dir, NEVER, Trust::Vouched);
    assert_eq!(read_and_mend(&mut log).0, without(&[4]));
    let next = log.append(&ones(1, 0), NOW, TimestampType::Create).unwrap();
    assert_eq!(next.first_offset, offset(30));
}

#[test]
fn a_damaged_index_is_made_again() {
    let (fs, dir, middle) = three_tens();
    let index = middle.with_extension("index");
    let size = fs.contents(&index).unwrap().len();
    spoil(&fs, &index, 0, &vec![0x01; size]);
    let mut log = open(&fs, &dir, 10 * one(), Trust::Vouched);
    log.mend(offset(10)).unwrap();
    assert_eq!(reading(&log).unwrap(), without(&[]));
    assert!(log.damage().is_empty());
}

#[test]
fn a_failure_or_a_power_cut_at_any_step_loses_nothing() {
    for op in [
        Op::Create,
        Op::Write,
        Op::Fsync,
        Op::Rename,
        Op::DirSync,
        Op::Remove,
    ] {
        for nth in 1..7 {
            let (fs, dir, middle) = three_tens();
            spoil(&fs, &middle, 4 * one() + 8, &[0xff; 20]);
            let mut log = open(&fs, &dir, 10 * one(), Trust::Vouched);
            fs.fail(op, nth, Failure::Io);
            drop(log.mend(offset(10)));
            drop(log);
            fs.clear_faults();
            for (names, data) in [
                (NameCut::Durable, DataCut::Drop),
                (NameCut::Volatile, DataCut::Drop),
                (NameCut::Durable, DataCut::Keep),
            ] {
                let cut = Cut {
                    data,
                    names,
                    seed: 1,
                };
                let after = fs.power_cut(cut);
                let mut log = open(&after, &dir, 10 * one(), Trust::Unvouched);
                let at = format!("{op:?} {nth} {names:?} {data:?}");
                assert_eq!(read_and_mend(&mut log).0, without(&[14]), "{at}");
                assert_eq!(log.end_offset(), offset(30), "{at}");
                assert_eq!(kept_bytes(&after, &dir).len(), 1, "{at}");
            }
        }
    }
}

/// A round of cleaning that meets the damage says which segment it is in, and can clean it once it is mended.
#[test]
fn compaction_goes_on_after_the_segment_is_mended() {
    let (fs, dir, mut log) = fresh(400);
    append_all(
        &mut log,
        &(0..30).map(|_| kv("k", Some("v"))).collect::<Vec<_>>(),
    );
    let second = log.reader().segments()[1].base;
    spoil(
        &fs,
        &dir.join(format!("{:020}.log", second.get())),
        8,
        &[0xff; 4],
    );
    let job = log
        .clean_job(
            &super::compaction::PARAMS,
            log.end_offset(),
            Vec::new(),
            Default::default(),
        )
        .unwrap()
        .expect("due");
    let Err(StorageError::Damaged { segment, .. }) = job.run() else {
        panic!("the damage was not met");
    };
    assert_eq!(segment, second.get());
    log.mend(second).unwrap();
    plain(&mut log).expect("due");
    assert_eq!(reading(&log).unwrap().last(), Some(&29));
}
