//! Offsets that no batch covers, up to the end of the log: a consumer there is told where to go on.

use kafka_wire::batch::Batches;

use super::*;
use crate::fs::{Fs, FsFile};
use crate::testutil::offset;

/// The offsets of the records a consumer gets from the start on, and where it is when it is given nothing more.
fn consumed(log: &PartitionLog<SimFs>, limit: Option<Offset>) -> (Vec<i64>, Offset) {
    let reader = log.reader();
    let (mut at, mut seen) = (reader.start_offset(), Vec::new());
    loop {
        let got = reader.read(at, 1, limit).unwrap();
        let Some(last) = Batches::new(got.clone()).last() else {
            return (seen, at);
        };
        let next = last.unwrap().next_offset().unwrap();
        assert!(next > at, "it is given what it has had");
        for batch in Batches::new(got) {
            let batch = batch.unwrap();
            batch.each_record(1 << 20, |r| seen.push(r.offset)).unwrap();
        }
        at = next;
    }
}

/// What the fuzzer found. A log whose first batch (offsets 0 and 1) is damaged, then a whole one of one record that says
/// it is at offset 33,554,432 and was written at 2, then a whole one of three records at 3 to 5, the last. Of the two
/// that contradict each other the further one counts, so the log goes on at 33,554,433: nothing was between 6 and there.
#[test]
fn the_fuzzers_log_is_read_to_its_end() {
    let input = include_bytes!("../../../fuzz/seeds/fuzz_recovery/regression-hole-before-the-end");
    let (log, index) = input[1..].split_at(225);
    let (fs, dir) = crate::testutil::disk();
    for (name, bytes) in [(LOG0, log), (INDEX0, index)] {
        let (file, _) = fs.open_or_create(&dir.join(name)).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }
    let log = reopen(&fs, &dir);
    assert_eq!(log.end_offset(), offset(33_554_433));
    assert_eq!(consumed(&log, None).1, log.end_offset());
}

/// One bit is enough, and no checksum sees it: the last batch but one says it is further on than it is.
#[test]
fn a_flipped_bit_in_the_last_offset_but_one_does_not_hold_a_consumer_up() {
    let (fs, dir) = written(20, NEVER);
    let file = fs.open_existing(&dir.join(LOG0)).unwrap();
    file.write_all_at(&[2], 18 * one() + 4).unwrap();
    for trust in [Trust::Unvouched, Trust::Vouched] {
        let log = open(&fs, &dir, NEVER, trust);
        let end = offset((2 << 24) + 19);
        assert_eq!(log.end_offset(), end);
        let whole: Vec<i64> = (0..18).chain([19]).collect();
        assert_eq!(consumed(&log, None), (whole, end));
        log.close().unwrap();
    }
}

/// However wide it is: a consumer is over it with one answer.
#[test]
fn a_hole_too_wide_to_be_filled_is_passed_at_once() {
    let (fs, dir) = written(3, NEVER);
    let end = offset(i64::MAX - 1);
    let name = format!("{:020}.log.damaged-{}-3-{}", 0, 3 * one(), end.get());
    fs.open_or_create(&dir.join(name)).unwrap();
    let log = reopen(&fs, &dir);
    let told = log.reader().read(offset(3), 1, None).unwrap();
    let [Ok(only)] = &Batches::new(told).collect::<Vec<_>>()[..] else {
        panic!("one batch")
    };
    assert_eq!((only.record_count(), only.next_offset()), (0, Some(end)));
    assert_eq!(consumed(&log, None), (vec![0, 1, 2], end));
    // A limit within it is not passed.
    let limit = offset(10);
    assert_eq!(consumed(&log, Some(limit)), (vec![0, 1, 2], limit));
    assert!(log.reader().read(limit, 1, Some(limit)).unwrap().is_empty());
}
