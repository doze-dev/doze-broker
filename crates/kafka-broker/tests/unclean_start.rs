//! What a killed broker had written and not flushed is flushed by the next one, whether or not anyone uses it.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::time::Duration;

use kafka_storage::sim::{Cut, DataCut, NameCut, SimFs};
use support::{open_on, open_on_with, records, topic};

/// The disk of a broker that was killed (`kill -9`) with ten records of `orders` not flushed.
async fn killed() -> SimFs {
    let fs = SimFs::new();
    let rig = open_on_with(fs, |c| {
        c.fsync_on_ack = false;
        c.fsync_interval = Duration::from_secs(3600);
    });
    rig.create(vec![topic("orders", 1)], false).await;
    let answer = rig.produce(1, "orders", 0, records(10)).await;
    assert_eq!(answer.error_code, 0);
    rig.fs.process_restart()
}

/// The records of `orders` left when the power goes now.
async fn left_by_a_power_cut(fs: &SimFs) -> i64 {
    let after = fs.power_cut(Cut {
        data: DataCut::Drop,
        names: NameCut::Durable,
        seed: 1,
    });
    open_on(after).list_offset(7, "orders", 0, -1).await.offset
}

/// Waits up to ten seconds for all ten to be on disk.
async fn flushed(fs: &SimFs) -> bool {
    for _ in 0..200 {
        if left_by_a_power_cut(fs).await == 10 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test]
async fn a_partition_read_after_a_kill_is_flushed_within_the_interval() {
    let fs = killed().await;
    assert_eq!(left_by_a_power_cut(&fs).await, 0, "not flushed yet");
    let rig = open_on_with(fs, |c| c.fsync_interval = Duration::from_millis(20));
    // Opened by a reader; nothing is written to it.
    assert_eq!(rig.list_offset(7, "orders", 0, -1).await.offset, 10);
    assert!(flushed(&rig.fs).await);
}

#[tokio::test]
async fn a_partition_nobody_uses_after_a_kill_is_flushed_too() {
    let rig = open_on(killed().await);
    rig.broker.start_background();
    assert!(flushed(&rig.fs).await);
    // It was opened for that and closed again.
    assert_eq!(rig.broker.open_partitions(), 0);
    rig.broker.shutdown().await.unwrap();

    // After a clean stop there is nothing to flush, so nothing is opened.
    let next = open_on(rig.fs.process_restart());
    let before = next.fs.ops();
    next.broker.start_background();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(next.fs.ops(), before);
}
