//! `Broker::offline`: the partitions a failed flush has taken offline, as the doze module's health report reads them.
//! A partition goes in once, when its flush fails, and out once, when its writer ends (a deleted topic, a close to make
//! room); a healthy broker's set never changes.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::time::Duration;

use kafka_broker::{Offline, OfflinePartition};
use kafka_storage::sim::{Failure, Op};
use support::{records, rig, rig_with, topic};
use tokio::sync::watch;

/// The set's topic, partition and whether it has a cause, in order.
fn listed(o: &Offline) -> Vec<(String, i32, bool)> {
    o.partitions()
        .into_iter()
        .map(|p: &OfflinePartition| (p.topic.clone(), p.partition, !p.cause.is_empty()))
        .collect()
}

/// Waits for the set to satisfy `pred`, and marks it seen.
async fn until(rx: &mut watch::Receiver<Offline>, pred: impl FnMut(&Offline) -> bool) -> Offline {
    tokio::time::timeout(Duration::from_secs(10), rx.wait_for(pred))
        .await
        .expect("the set did not change in time")
        .unwrap()
        .clone()
}

#[tokio::test]
async fn a_healthy_broker_never_changes_the_set() {
    let rig = rig();
    let mut rx = rig.broker.offline();
    rig.create(vec![topic("t", 2)], false).await;
    rig.produce(-1, "t", 0, records(3)).await;
    rig.produce(1, "t", 1, records(3)).await;
    assert!(rx.borrow_and_update().is_empty());
    assert!(!rx.has_changed().unwrap(), "nothing was said");
}

#[tokio::test]
async fn a_failed_flush_is_said_once_and_a_deleted_topic_takes_it_away_once() {
    let rig = rig();
    let mut rx = rig.broker.offline();
    rig.create(vec![topic("t", 2)], false).await;
    rig.produce(-1, "t", 0, records(1)).await;
    rig.produce(-1, "t", 1, records(1)).await;
    rig.fs.fail(Op::Fsync, 1, Failure::Io);
    assert_eq!(rig.produce(-1, "t", 0, records(1)).await.error_code, 56);
    let now = until(&mut rx, |o| !o.is_empty()).await;
    assert_eq!(listed(&now), [("t".to_owned(), 0, true)]);
    let cause = &now.partitions()[0].cause;
    assert!(cause.starts_with("flushing"), "{cause}");
    // The same partition refusing again, and the healthy one writing, say nothing new.
    assert_ne!(rig.produce(-1, "t", 0, records(1)).await.error_code, 0);
    rig.produce(-1, "t", 1, records(1)).await;
    assert!(
        !rx.has_changed().unwrap(),
        "the same fact again is not a change"
    );
    // The topic goes: its writers end, and the partition leaves the set.
    rig.delete_by_name(&["t"]).await;
    until(&mut rx, Offline::is_empty).await;
    assert!(!rx.has_changed().unwrap(), "one clear");
}

#[tokio::test]
async fn an_offline_partition_closed_to_make_room_leaves_the_set_and_takes_writes_when_it_opens_again()
 {
    let rig = rig_with(|c| c.max_open_partitions = 1);
    let mut rx = rig.broker.offline();
    rig.create(vec![topic("t", 2)], false).await;
    rig.produce(-1, "t", 0, records(1)).await;
    rig.fs.fail(Op::Fsync, 1, Failure::Io);
    assert_eq!(rig.produce(-1, "t", 0, records(1)).await.error_code, 56);
    until(&mut rx, |o| !o.is_empty()).await;
    // Partition 1 takes the one place; partition 0's writer ends.
    assert_eq!(rig.produce(-1, "t", 1, records(1)).await.error_code, 0);
    until(&mut rx, Offline::is_empty).await;
    // Opened again, it reads its files afresh and takes writes: still not offline.
    assert_eq!(rig.produce(-1, "t", 0, records(1)).await.error_code, 0);
    assert!(rx.borrow_and_update().is_empty());
}

#[tokio::test]
async fn two_offline_partitions_are_listed_by_topic_and_number() {
    let rig = rig();
    let mut rx = rig.broker.offline();
    rig.create(vec![topic("b", 2), topic("a", 1)], false).await;
    for (t, p) in [("b", 1), ("a", 0), ("b", 0)] {
        rig.produce(-1, t, p, records(1)).await;
    }
    for (t, p) in [("b", 1), ("a", 0)] {
        rig.fs.fail(Op::Fsync, 1, Failure::Io);
        assert_eq!(rig.produce(-1, t, p, records(1)).await.error_code, 56);
    }
    let now = until(&mut rx, |o| o.partitions().len() == 2).await;
    assert_eq!(
        listed(&now),
        [("a".to_owned(), 0, true), ("b".to_owned(), 1, true)]
    );
}
