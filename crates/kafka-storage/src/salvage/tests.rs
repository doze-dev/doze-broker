use super::*;
use crate::sim::SimFs;
use crate::testutil::{raw, run};

fn peek(base: i64, records: u32) -> Peek {
    Peek::read(&raw(base, records, 0)).unwrap()
}

/// Where a log goes on after these batches, found one after another where the good ones ended, at the offset 10.
fn after(found: &[Peek]) -> i64 {
    let (mut furthest, mut pos) = (Furthest::new(0, 10), 0);
    for p in found {
        furthest.found(pos, *p);
        pos += p.total_len;
    }
    furthest.offset()
}

#[test]
fn the_offset_after_batches_that_agree_is_the_last_ones() {
    assert_eq!(after(&[peek(11, 1), peek(12, 5)]), 17);
    assert_eq!(after(&[]), 10);
}

/// One of them has a bit of its offset flipped, low or high, up or down, wherever it is.
#[test]
fn a_batch_at_a_false_offset_is_counted_and_not_believed() {
    for bit in 0..63 {
        for wrong in 0..4 {
            let mut found = [peek(10, 2), peek(12, 2), peek(14, 2), peek(16, 2)];
            found[wrong].base_offset ^= 1 << bit;
            let got = after(&found);
            assert!(got >= 18, "bit {bit} of batch {wrong}: {got}");
            let most = if wrong >= 2 {
                2 * i64::from(i32::MAX)
            } else {
                18
            };
            assert!(got <= most, "bit {bit} of batch {wrong}: {got}");
        }
    }
}

#[test]
fn the_search_reads_the_file_once_however_many_batches_it_holds() {
    let bytes = run(0, &[1; 2_000]);
    let fs = SimFs::new();
    let (file, _) = crate::fs::Fs::open_or_create(&fs, std::path::Path::new("/log")).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
    let size = bytes.len() as u64;
    let before = fs.count(crate::sim::Op::Read);
    let mut window = Window::new(&file, size);
    let (mut pos, mut found) = (1, 0);
    while let Some((at, peek)) = next_whole(&mut window, pos, size).unwrap() {
        found += 1;
        pos = at + peek.total_len;
    }
    assert_eq!(found, 1_999);
    assert!(fs.count(crate::sim::Op::Read) - before < 5);
}

#[test]
fn a_segment_with_many_holes_is_read_once() {
    let mut bytes = run(0, &[1; 400]);
    let one = bytes.len() / 400;
    for damaged in (0..400).step_by(2) {
        bytes[damaged * one + 8..][..20].fill(0xff);
    }
    let fs = SimFs::new();
    let (file, _) = crate::fs::Fs::open_or_create(&fs, std::path::Path::new("/log")).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
    let size = bytes.len() as u64;
    let offset = |o| Offset::new(o).unwrap();
    let before = fs.count(crate::sim::Op::Read);
    assert_eq!(
        holes(&file, size, (offset(0), offset(400))).unwrap().len(),
        200
    );
    let reads = fs.count(crate::sim::Op::Read) - before;
    assert!(reads < 5, "{reads} reads for the holes");
    let end = end_of_later_batches(&file, (0, size), offset(0)).unwrap();
    assert_eq!(end, Some(offset(400)));
    let reads = fs.count(crate::sim::Op::Read) - before - reads;
    assert!(reads < 5, "{reads} reads for the end");
}
