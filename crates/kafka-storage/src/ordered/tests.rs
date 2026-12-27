//! A power cut cannot be made here, so these look at which flushes ask the drive for an order.

use std::path::PathBuf;

use kafka_wire::batch::{Batch, TimestampType};
use kafka_wire::ids::TimestampMs;

use super::*;
use crate::testutil::batch;
use crate::{LogConfig, PartitionLog, Trust};

thread_local! {
    /// How many barriers this thread has raised.
    pub(super) static RAISED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn raised_by(act: impl FnOnce()) -> usize {
    let before = RAISED.with(std::cell::Cell::get);
    act();
    RAISED.with(std::cell::Cell::get) - before
}

struct Folder(PathBuf);

impl Drop for Folder {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

fn folder(name: &str) -> Folder {
    let dir = std::env::temp_dir().join(format!("kafka-ordered-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    Folder(dir)
}

#[test]
fn what_replaces_or_vouches_is_flushed_with_a_barrier_and_appends_are_not() {
    let data = folder("kinds");
    let fs = RealFs;
    for (name, barriers) in [
        ("00000000000000000000.log", 0),
        ("00000000000000000000.index", 0),
        ("00000000000000000000.log.cleaned.tmp", 1),
        ("clean-shutdown.tmp", 1),
        ("log-start.tmp", 1),
        ("meta.redb", 1),
    ] {
        let (file, _) = fs.open_or_create(&data.0.join(name)).unwrap();
        file.write_all_at(b"x", 0).unwrap();
        assert_eq!(raised_by(|| file.sync_data().unwrap()), barriers, "{name}");
    }
    assert_eq!(raised_by(|| fs.sync_dir(&data.0).unwrap()), 1);
}

#[test]
fn a_log_appends_without_barriers_and_moves_its_start_with_them() {
    let data = folder("log");
    let config = LogConfig {
        segment_bytes: 1 << 20,
        index_interval_bytes: 4096,
        segment_ms: None,
    };
    let dir = data.0.join("t-0");
    let mut log = PartitionLog::open(RealFs, dir, config, Trust::Unvouched).unwrap();
    let now = TimestampMs::from_wire(1);
    let one = || -> Vec<Batch> { vec![batch(1, 0)] };
    log.append(&one(), now, TimestampType::Create).unwrap();
    log.sync().unwrap(); // its names too, once
    let appends = raised_by(|| {
        for _ in 0..5 {
            log.append(&one(), now, TimestampType::Create).unwrap();
            log.sync().unwrap();
        }
    });
    assert_eq!(appends, 0);
    let end = log.end_offset();
    assert!(raised_by(|| assert_eq!(log.delete_before(Some(end)).unwrap(), end)) >= 2);
}
