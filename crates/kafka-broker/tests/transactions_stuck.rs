//! A transaction that cannot go on. An id whose first write fails is not left in memory as if it were stored; and a
//! decision that one partition cannot take is not written again and again to the partitions that have it.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use kafka_storage::sim::{Failure, Op};
use kafka_wire::api::{Request, Response};
use kafka_wire::messages::ListTransactionsRequest;
use support::{Rig, records, rig, topic};

async fn listed(rig: &Rig) -> Vec<String> {
    let request = Request::ListTransactions(ListTransactionsRequest::default());
    let Response::ListTransactions(r) = rig.ask(1, request).await else {
        panic!("not ListTransactions")
    };
    r.transaction_states
        .iter()
        .map(|s| s.transactional_id.to_string())
        .collect()
}

/// The log end of partition `p` of `t`.
async fn end_of(rig: &Rig, p: i32) -> i64 {
    rig.list_offset(7, "t", p, -1).await.offset
}

#[tokio::test]
async fn an_id_whose_first_write_fails_is_not_kept_in_memory() {
    let rig = rig();
    rig.fs.fail_any(1, Failure::Io);
    assert!(rig.init_txn("tx", 60_000).await.is_err());
    assert!(listed(&rig).await.is_empty(), "{:?}", listed(&rig).await);
    let usage = rig.broker.data_usage(&support::caller()).unwrap();
    assert_eq!(usage.transactional_ids, 0, "counted though never stored");
}

#[tokio::test]
async fn a_decision_one_partition_cannot_take_is_written_once_to_the_partitions_that_can() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    let tx = rig.init_txn("tx", 60_000).await.unwrap();
    assert_eq!(rig.add_partitions("tx", tx, "t", &[0, 1]).await, [0, 0]);
    rig.produce_txn("tx", tx, ("t", 0), 0, 1).await;
    rig.produce_txn("tx", tx, ("t", 1), 0, 1).await;
    // Partition 1 goes offline: a flush of it fails, and it takes no write after.
    rig.fs.fail(Op::Fsync, 1, Failure::Io);
    assert_ne!(rig.produce(-1, "t", 1, records(1)).await.error_code, 0);
    assert_ne!(rig.end_txn("tx", tx, true).await, 0, "it cannot finish");
    let after_first = end_of(&rig, 0).await;
    // The coordinator tries again, as it does twice a second, and so does the client.
    for _ in 0..3 {
        rig.broker.sweep_transactions().await;
        assert_ne!(rig.end_txn("tx", tx, true).await, 0);
    }
    assert_eq!(
        end_of(&rig, 0).await,
        after_first,
        "partition 0 has its marker: it is not given another at each attempt"
    );
}

#[tokio::test]
async fn an_abort_taken_over_at_a_higher_epoch_marks_every_partition_at_that_epoch_once() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    let tx = rig.init_txn("tx", 60_000).await.unwrap();
    assert_eq!(rig.add_partitions("tx", tx, "t", &[0, 1]).await, [0, 0]);
    rig.produce_txn("tx", tx, ("t", 0), 0, 1).await;
    rig.produce_txn("tx", tx, ("t", 1), 0, 1).await;
    rig.fs.fail(Op::Fsync, 1, Failure::Io);
    assert_ne!(rig.produce(-1, "t", 1, records(1)).await.error_code, 0);
    assert_ne!(rig.end_txn("tx", tx, false).await, 0, "it cannot finish");
    let at_old_epoch = end_of(&rig, 0).await;
    // A new owner takes the id over: the abort is carried out at a raised epoch, which partition 0's marker of the
    // old epoch does not stand for.
    assert!(rig.init_txn("tx", 60_000).await.is_err());
    assert_eq!(end_of(&rig, 0).await, at_old_epoch + 1);
    // And that one is not written again at each attempt of the coordinator's own.
    for _ in 0..3 {
        rig.broker.sweep_transactions().await;
    }
    assert_eq!(end_of(&rig, 0).await, at_old_epoch + 1);
}
