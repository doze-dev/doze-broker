//! Mending and a round of cleaning both write a segment anew. The writer mends while the round runs on another thread.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use kafka_wire::batch::Batches;

use super::compaction::{PARAMS, kv};
use super::compaction_stop::Tripwire;
use super::*;
use crate::fs::{Fs, FsFile};
use crate::offset_file::CLEANER_CHECKPOINT;
use crate::testutil::offset;

/// The offsets that can be read, each batch's checksum checked.
fn readable<F: Fs>(log: &PartitionLog<F>) -> Vec<i64> {
    let reader = log.reader();
    let (mut at, end) = (reader.start_offset(), reader.end_offset());
    let mut seen = Vec::new();
    while at < end {
        for batch in Batches::new(reader.read(at, 1 << 20, None).unwrap()) {
            let batch = batch.unwrap();
            if batch.record_count() > 0 {
                seen.push(batch.base_offset().unwrap().get());
            }
            at = batch.next_offset().unwrap();
        }
    }
    seen
}

/// Two finished segments of forty big batches and one that is written to. The first is clean already, but for two records
/// that the second supersedes, and its 38th batch is damaged.
fn to_be_cleaned_and_mended(trip: &Tripwire, dir: &std::path::Path) -> PartitionLog<Tripwire> {
    let value = "v".repeat(100_000);
    let one = kv("k00", Some(&value)).len() as u64;
    let mut log = PartitionLog::open(
        trip.clone(),
        dir.to_path_buf(),
        config(40 * one),
        Trust::Unvouched,
    )
    .unwrap();
    for i in 0..90 {
        let key = match i {
            50 => 0,
            51 => 30,
            other => other,
        };
        let batch = kv(&format!("k{key:02}"), Some(&value));
        log.append(&[batch], NOW, TimestampType::Create).unwrap();
    }
    log.sync().unwrap();
    CLEANER_CHECKPOINT.write(trip, dir, offset(40)).unwrap();
    trip.disk
        .open_existing(&dir.join(format!("{:020}.log", 0)))
        .unwrap()
        .write_all_at(&[0xff; 8], 37 * one + 8)
        .unwrap();
    log
}

fn no_temporary_files(fs: &SimFs, dir: &std::path::Path) {
    let left = fs.names(dir);
    assert!(left.iter().all(|n| !n.ends_with(".tmp")), "{left:?}");
}

#[test]
fn a_segment_mended_while_a_round_writes_it_anew_loses_nothing() {
    let (disk, dir) = disk();
    let (begun, has_begun) = mpsc::channel();
    let mended = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&mended);
    let waited = Arc::new(AtomicBool::new(false));
    let had_to = Arc::clone(&waited);
    let trip = Tripwire {
        disk: disk.clone(),
        writes_left: Arc::new(AtomicU64::new(0)),
        // The round goes on when the segment has been mended, or when the mend has had ample time and must be waiting.
        tripped: Arc::new(move || {
            begun.send(()).unwrap();
            let until = Instant::now() + Duration::from_millis(300);
            while !done.load(Ordering::SeqCst) && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
            had_to.store(!done.load(Ordering::SeqCst), Ordering::SeqCst);
        }),
    };
    let mut log = to_be_cleaned_and_mended(&trip, &dir);
    let job = log
        .clean_job(&PARAMS, log.end_offset(), vec![], HashMap::new())
        .unwrap()
        .expect("due");
    trip.writes_left.store(1, Ordering::SeqCst);
    let round = std::thread::spawn(move || job.run());
    has_begun
        .recv_timeout(Duration::from_secs(30))
        .expect("the round writes");
    let found = log.mend(offset(0)).unwrap();
    mended.store(true, Ordering::SeqCst);
    assert_eq!(found.len(), 1);
    assert!(waited.load(Ordering::SeqCst), "both wrote at one time");
    let round = round.join().unwrap();
    let all_but = |gone: &[i64]| (0..90).filter(|o| !gone.contains(o)).collect::<Vec<_>>();
    assert_eq!(readable(&log), all_but(&[37]));
    // It did not go on until it met the damage.
    let gave_up = matches!(&round, Err(crate::StorageError::Io { source, .. }) if source.kind() == ErrorKind::Interrupted);
    assert!(gave_up, "{round:?}");
    no_temporary_files(&disk, &dir);

    // The next round finds the segment whole.
    let job = log
        .clean_job(&PARAMS, log.end_offset(), vec![], HashMap::new())
        .unwrap()
        .expect("due");
    log.install_cleaned(&job.run().unwrap()).unwrap();
    assert_eq!(readable(&log), all_but(&[0, 30, 37]));
    no_temporary_files(&disk, &dir);
}

#[test]
fn what_a_round_made_of_a_segment_that_is_another_now_is_not_put_in_place() {
    let (fs, dir, mut log) = fresh(3 * kv("a", Some("v")).len() as u64);
    super::compaction::append_all(&mut log, &vec![kv("a", Some("v")); 10]);
    let job = log
        .clean_job(&PARAMS, log.end_offset(), vec![], HashMap::new())
        .unwrap()
        .expect("due");
    let cleaned = job.run().unwrap();
    assert!(!cleaned.replacements.is_empty());
    // The same size and the same first offset, and yet not the segment that the round read.
    for base in [0, 3, 6] {
        log.mend(offset(base)).unwrap();
    }
    assert_eq!(log.install_cleaned(&cleaned).unwrap(), 0);
    assert_eq!(readable(&log), (0..10).collect::<Vec<_>>());
    no_temporary_files(&fs, &dir);
}

#[test]
fn what_an_interrupted_mend_left_is_removed_at_the_next_open() {
    let (fs, dir) = written(3, 10 * one());
    for name in ["log.mend.tmp", "index.mend.tmp"] {
        fs.open_or_create(&dir.join(format!("{:020}.{name}", 0)))
            .unwrap();
    }
    let _log = reopen(&fs, &dir);
    no_temporary_files(&fs, &dir);
}
