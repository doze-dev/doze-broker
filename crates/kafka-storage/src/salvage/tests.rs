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
