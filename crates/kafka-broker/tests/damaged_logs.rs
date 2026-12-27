//! Damage in a partition's files, as clients meet it: what is left can be read to the end, and what was lost is said.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod support;

use std::path::{Path, PathBuf};

use kafka_storage::fs::{Fs, FsFile};
use kafka_storage::sim::SimFs;
use kafka_wire::batch::Batches;
use support::{Rig, open_on, records, rig, topic};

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
/// `read_committed`). It panics if the consumer is given nothing before that.
async fn consume(r: &Rig, committed: bool) -> Vec<i64> {
    let (mut next, mut seen) = (0, Vec::new());
    let level = i8::from(committed);
    let end = r.list_offset_with("t", -1, level, -1).await.offset;
    while next < end {
        let answer = if committed {
            r.fetch_committed("t", 0, next).await
        } else {
            r.fetch_now(&[("t", 0, next, 1 << 20)]).await.remove(0)
        };
        assert_eq!(answer.error_code, 0, "at {next}");
        let bytes = answer.records.unwrap_or_default();
        assert!(
            !bytes.is_empty(),
            "nothing at {next}, before the end at {end}"
        );
        for batch in Batches::new(bytes) {
            let batch = batch.unwrap();
            let base = batch.base_offset().unwrap().get();
            if !batch.attributes().is_control() {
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
async fn a_consumer_gets_past_what_was_cut_before_anything_new_is_written() {
    let r = rig();
    r.create(vec![topic("t", 1)], false).await;
    for _ in 0..20 {
        r.produce(-1, "t", 0, records(1)).await;
    }
    let fs = killed(r).await;
    let one = fs.contents(&at(LOG0)).unwrap().len() as u64 / 20;
    spoil(&fs, 10 * one + 65, &[0xff]);
    let r = open_on(fs);
    let whole: Vec<i64> = (0..10).collect();
    assert_eq!(consume(&r, false).await, whole);
    assert_eq!(consume(&r, true).await, whole);
    assert_eq!(r.list_offset(7, "t", 0, -1).await.offset, 20);
}
