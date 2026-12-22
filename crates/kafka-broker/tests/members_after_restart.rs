//! A consumer group and a share group across a stop with a member in them. The group comes back from its record,
//! empty; the member of the last run is told it is unknown, which a client takes as "join again", and never that the
//! group is not there, which the Java client takes as fatal. After a clean stop the group is at the epoch it had.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use kafka_storage::sim::{Cut, DataCut, NameCut, SimFs};
use support::share::heartbeat_request;
use support::{Rig, beat_848, join_848, open_on, rig, topic};

const UNKNOWN_MEMBER_ID: i16 = 25;
const GROUP_ID_NOT_FOUND: i16 = 69;
const NON_EMPTY_GROUP: i16 = 68;

fn stops(rig: &Rig) -> [SimFs; 2] {
    [
        rig.fs.process_restart(),
        rig.fs.power_cut(Cut {
            data: DataCut::Drop,
            names: NameCut::Durable,
            seed: 11,
        }),
    ]
}

#[tokio::test]
async fn a_consumer_member_of_the_last_run_is_unknown_and_joins_again_at_a_later_epoch() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    let joined = rig.heartbeat_848(1, join_848("g", "m", &["t"])).await;
    assert_eq!(joined.error_code, 0);
    let epoch = joined.member_epoch;
    for disk in stops(&rig) {
        let again = open_on(disk.process_restart());
        let stale = again
            .heartbeat_848(1, beat_848("g", "m", epoch, None))
            .await;
        assert_eq!(stale.error_code, UNKNOWN_MEMBER_ID, "{stale:?}");
        let back = again.heartbeat_848(1, join_848("g", "m", &["t"])).await;
        assert_eq!(back.error_code, 0);
        assert!(back.member_epoch > 0);
    }
}

#[tokio::test]
async fn a_consumer_member_leaving_after_the_restart_is_unknown_too() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    assert_eq!(
        rig.heartbeat_848(1, join_848("g", "m", &["t"]))
            .await
            .error_code,
        0
    );
    let again = open_on(rig.fs.process_restart());
    let left = again.heartbeat_848(1, beat_848("g", "m", -1, None)).await;
    assert_eq!(left.error_code, UNKNOWN_MEMBER_ID, "{left:?}");
}

#[tokio::test]
async fn a_share_member_of_the_last_run_is_unknown_and_joins_again_at_a_later_epoch() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    let joined = rig.share_join("s", "m", &["t"]).await;
    assert_eq!(joined.error_code, 0);
    let epoch = joined.member_epoch;
    for disk in stops(&rig) {
        let again = open_on(disk.process_restart());
        let stale = again
            .share_heartbeat(heartbeat_request("s", "m", epoch, None))
            .await;
        assert_eq!(stale.error_code, UNKNOWN_MEMBER_ID, "{stale:?}");
        let back = again.share_join("s", "m", &["t"]).await;
        assert_eq!(back.error_code, 0);
        assert!(back.member_epoch > 0);
    }
}

#[tokio::test]
async fn a_heartbeat_of_one_kind_does_not_bring_back_a_group_of_another() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    assert_eq!(rig.share_join("s", "m", &["t"]).await.error_code, 0);
    let again = open_on(rig.fs.process_restart());
    // A consumer heartbeat that is not a join, to an id whose record is a share group: no consumer group is there.
    let other = again.heartbeat_848(1, beat_848("s", "m", 3, None)).await;
    assert_eq!(other.error_code, GROUP_ID_NOT_FOUND, "{other:?}");
    // And a group nobody recorded is still not there.
    let nobody = again.heartbeat_848(1, beat_848("none", "m", 3, None)).await;
    assert_eq!(nobody.error_code, GROUP_ID_NOT_FOUND, "{nobody:?}");
    let nobody = again
        .share_heartbeat(heartbeat_request("none", "m", 3, None))
        .await;
    assert_eq!(nobody.error_code, GROUP_ID_NOT_FOUND, "{nobody:?}");
}

#[tokio::test]
async fn after_a_clean_stop_a_group_starts_again_at_the_epoch_it_had() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    // Two members each: the second join moves the epoch past what the first member's record was written with.
    let mut consumer = 0;
    let mut share = 0;
    for m in ["a", "b"] {
        consumer = rig
            .heartbeat_848(1, join_848("g", m, &["t"]))
            .await
            .member_epoch;
        share = rig.share_join("s", m, &["t"]).await.member_epoch;
    }
    rig.broker.shutdown().await.unwrap();
    let again = open_on(rig.fs.process_restart());
    let back = again.heartbeat_848(1, join_848("g", "a", &["t"])).await;
    assert!(
        back.member_epoch > consumer,
        "{} after {consumer}",
        back.member_epoch
    );
    let back = again.share_join("s", "a", &["t"]).await;
    assert!(
        back.member_epoch > share,
        "{} after {share}",
        back.member_epoch
    );
}

/// The members of the last run are presumed to be coming back for as long as their session: the group is not deleted
/// under them, whether or not a heartbeat has brought it back into memory. Once the session has run out with nobody
/// back, the group is empty, and its record says so.
#[tokio::test(start_paused = true)]
async fn a_group_is_not_deleted_while_the_members_of_the_last_run_may_come_back_and_is_after() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    let epoch = rig
        .heartbeat_848(1, join_848("g", "m", &["t"]))
        .await
        .member_epoch;
    let again = open_on(rig.fs.process_restart());
    assert_eq!(again.delete_group("g").await, NON_EMPTY_GROUP);
    let stale = again
        .heartbeat_848(1, beat_848("g", "m", epoch, None))
        .await;
    assert_eq!(stale.error_code, UNKNOWN_MEMBER_ID);
    assert_eq!(again.delete_group("g").await, NON_EMPTY_GROUP);
    // The consumer session (45 s) runs out with nobody back.
    tokio::time::sleep(std::time::Duration::from_secs(46)).await;
    let third = open_on(again.fs.process_restart());
    assert_eq!(
        third.delete_group("g").await,
        0,
        "recorded as empty by the run before"
    );
}

/// The members of the last run are presumed to be coming back for their session from when the broker started, not from
/// when a late heartbeat happens to bring the group back into memory: a group that has become deletable is not made
/// undeletable again by a member that does not join.
#[tokio::test(start_paused = true)]
async fn a_late_heartbeat_does_not_start_the_wait_for_the_last_runs_members_again() {
    let rig = rig();
    rig.create(vec![topic("t", 2)], false).await;
    let epoch = rig
        .heartbeat_848(1, join_848("g", "m", &["t"]))
        .await
        .member_epoch;
    let again = open_on(rig.fs.process_restart());
    // The consumer session (45 s) runs out with nobody back and the group not in memory.
    tokio::time::sleep(std::time::Duration::from_secs(46)).await;
    let stale = again
        .heartbeat_848(1, beat_848("g", "m", epoch, None))
        .await;
    assert_eq!(stale.error_code, UNKNOWN_MEMBER_ID);
    // The group's task writes its record as empty at once; it is given a moment to.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert_eq!(again.delete_group("g").await, 0);
}
