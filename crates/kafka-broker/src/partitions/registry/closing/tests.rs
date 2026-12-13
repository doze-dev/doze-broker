//! A partition's life in the registry, and the stop.
//!
//! | from | event | to | what must hold |
//! |---|---|---|---|
//! | unopened | get | opening, then open | one open, shared by callers that arrive together |
//! | open | close (quiet, limit, topic, discard) | closing, then unopened | a get meanwhile waits; it never opens a second log |
//! | open | stop (`close_all`) | stopped | flushed and closed, vouched for if the flush worked |
//! | opening | stop | stopped | the stop waits for the open and closes what it opened |
//! | stopped | get | stopped | refused: nothing opens again |
//! | stopped | stop again | stopped | nothing more to close; the same verdicts |

use std::sync::Arc;
use std::time::Duration;

use kafka_storage::Trust;
use kafka_storage::sim::SimFs;
use kafka_wire::batch::build::BatchBuilder;
use kafka_wire::batch::{Batch, TimestampType};
use kafka_wire::ids::{PartitionId, TimestampMs};

use crate::partitions::Partition;
use crate::partitions::registry::Slot;
use crate::partitions::tests::setup_full;

fn id(n: i32) -> PartitionId {
    PartitionId::new(n).unwrap()
}

/// Whether the partition's writer has gone: an append is refused.
async fn writer_gone(p: &Partition<SimFs>) -> bool {
    let batch = Batch::parse(BatchBuilder::new().build()).unwrap();
    p.submit(
        batch,
        TimestampMs::from_wire(1),
        TimestampType::Create,
        false,
    )
    .await
    .is_err()
}

/// Once the stop has begun nothing opens a partition again: a background pass or a late request that asks is refused,
/// so no log is left open on files the stop has closed.
#[tokio::test]
async fn a_partition_asked_for_after_the_stop_began_is_refused_and_not_opened() {
    let (partitions, topic, ..) = setup_full(|_| {}, 2);
    partitions.get(&topic, id(0)).await.unwrap();
    let verdicts = partitions.close_all().await;
    assert_eq!(verdicts.get("t-0"), Some(&Trust::Vouched));
    assert!(partitions.get(&topic, id(0)).await.is_err());
    assert!(partitions.get(&topic, id(1)).await.is_err());
    assert_eq!(partitions.len(), 0);
    // A second stop finds nothing open and says what the first did.
    assert_eq!(partitions.close_all().await, verdicts);
}

/// A stop that finds a partition still opening waits for the open and closes it with the rest; the opener is told the
/// broker is stopping.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_an_open_under_way_and_closes_what_it_opened() {
    let (partitions, topic, ..) = setup_full(|_| {}, 1);
    let open = partitions.get(&topic, id(0)).await.unwrap();
    // As it stands while its open is under way: its place is in the registry, and empty.
    let slot: Slot<SimFs> = Slot::default();
    partitions
        .registry()
        .open
        .get_mut(&(topic.id, id(0)))
        .unwrap()
        .slot = Arc::clone(&slot);
    let opener = async {
        slot.get_or_try_init(|| async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok::<_, kafka_storage::StorageError>(Arc::clone(&open))
        })
        .await
        .map(drop)
    };
    let (verdicts, opened) = tokio::join!(partitions.close_all(), opener);
    opened.unwrap();
    assert_eq!(
        verdicts.get("t-0"),
        Some(&Trust::Vouched),
        "closed by the stop"
    );
    assert!(writer_gone(&open).await, "its writer is gone");
}

/// A partition being closed is not opened again until its close is over: a get meanwhile waits, and then opens it
/// afresh.
#[tokio::test]
async fn a_get_while_a_topics_partitions_close_waits_and_then_opens_afresh() {
    let (partitions, topic, ..) = setup_full(|_| {}, 1);
    let first = partitions.get(&topic, id(0)).await.unwrap();
    let (closed, again) = tokio::join!(partitions.close_topic(topic.id), async {
        tokio::task::yield_now().await;
        partitions.get(&topic, id(0)).await.unwrap()
    });
    let () = closed;
    assert!(
        !Arc::ptr_eq(&first, &again),
        "a new log, after the old one closed"
    );
    assert!(writer_gone(&first).await);
}
