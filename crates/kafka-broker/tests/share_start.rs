//! Where a share-partition starts, once decided: a group reading from `latest` whose only member goes abruptly, or
//! whose broker is stopped cleanly, is given what was written meanwhile; and a run of aborted records as long as the
//! in-flight limit does not stop a `read_committed` group for good.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::time::Duration;

use kafka_wire::Uuid;
use kafka_wire::api::{Request, Response};
use support::share::{acquired, fetch_request};
use support::{Rig, open_on, records, rig_with, topic};

const M: &str = "member-a";

async fn rig() -> (Rig, Uuid) {
    let rig = rig_with(|c| c.share_assignment_interval = Some(Duration::ZERO));
    rig.create(vec![topic("t", 1)], false).await;
    let id = rig.metadata(12, Some(&["t"]), false).await.topics[0].topic_id;
    (rig, id)
}

/// A first fetch by `M` over connection 7: the start is decided (the log's end, by `latest`), nothing is acquired.
async fn first_fetch(rig: &Rig, t: Uuid) {
    rig.produce(-1, "t", 0, records(3)).await;
    assert_eq!(rig.share_join("g", M, &["t"]).await.error_code, 0);
    let on = support::at().on_connection(7);
    let head = support::head(kafka_wire::messages::ApiKey::ShareFetch, 1);
    let req = Request::ShareFetch(fetch_request("g", M, 0, &[(t, 0, vec![])]));
    match rig.broker.handle(&on, &support::caller(), &head, req).await {
        kafka_broker::Outcome::Respond(Response::ShareFetch(r)) => {
            assert!(acquired(&r).is_empty(), "{:?}", acquired(&r));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn records_written_after_the_only_member_went_abruptly_are_delivered_when_it_is_back() {
    let (rig, t) = rig().await;
    first_fetch(&rig, t).await;
    rig.broker.connection_closed(7);
    rig.produce(-1, "t", 0, records(2)).await;
    let back = rig
        .share_fetch(fetch_request("g", M, 0, &[(t, 0, vec![])]))
        .await;
    assert_eq!(acquired(&back), [(0, 3, 4, 1)]);
}

#[tokio::test]
async fn records_written_after_a_clean_stop_are_delivered_by_the_next_run() {
    let (rig, t) = rig().await;
    first_fetch(&rig, t).await;
    rig.broker.shutdown().await.unwrap();
    let again = open_on(rig.fs.process_restart());
    again.produce(-1, "t", 0, records(2)).await;
    assert_eq!(again.share_join("g", M, &["t"]).await.error_code, 0);
    let back = again
        .share_fetch(fetch_request("g", M, 0, &[(t, 0, vec![])]))
        .await;
    assert_eq!(acquired(&back), [(0, 3, 4, 1)]);
}

#[tokio::test]
async fn a_run_of_aborted_records_as_long_as_the_in_flight_limit_does_not_stop_the_group() {
    let (rig, t) = rig().await;
    let configs = [
        ("share.isolation.level", "read_committed"),
        ("share.auto.offset.reset", "earliest"),
        ("share.partition.max.record.locks", "100"),
    ];
    assert_eq!(rig.group_config("g", &configs).await, 0);
    let tx = rig.init_txn("tx", 60_000).await.unwrap();
    rig.add_partitions("tx", tx, "t", &[0]).await;
    rig.produce_txn("tx", tx, ("t", 0), 0, 100).await;
    assert_eq!(rig.end_txn("tx", tx, false).await, 0);
    rig.produce(-1, "t", 0, records(2)).await;
    assert_eq!(rig.share_join("g", M, &["t"]).await.error_code, 0);
    // A read that ends before the transaction's marker: one batch, the hundred aborted records, all archived.
    let mut small = fetch_request("g", M, 0, &[(t, 0, vec![])]);
    small.max_bytes = 1;
    let first = rig.share_fetch(small).await;
    assert!(acquired(&first).is_empty(), "{:?}", acquired(&first));
    // The next fetch goes on from behind them: the marker (acquired, to come back as a gap) and the plain records.
    let next = rig
        .share_fetch(fetch_request("g", M, 1, &[(t, 0, vec![])]))
        .await;
    assert_eq!(acquired(&next), [(0, 100, 102, 1)]);
}
