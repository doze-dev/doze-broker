//! A share consumer that has caught up costs no hand-off: its fetches are answered from memory, where they arrive.
//! Alone in its file, because the count of hand-offs is the process's.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::time::Duration;

use support::share::{acquired, fetch_request};
use support::{records, rig_with, topic};

#[tokio::test]
async fn a_caught_up_share_consumer_is_answered_without_a_hand_off_and_still_gets_what_is_written()
{
    let rig = rig_with(|c| c.share_assignment_interval = Some(Duration::ZERO));
    rig.create(vec![topic("t", 1)], false).await;
    let t = rig.metadata(12, Some(&["t"]), false).await.topics[0].topic_id;
    rig.produce(-1, "t", 0, records(3)).await;
    assert_eq!(rig.share_join("g", "m", &["t"]).await.error_code, 0);
    let ask = || fetch_request("g", "m", 0, &[(t, 0, vec![])]);
    // The first fetch reads the store and decides the start (the log's end).
    assert!(acquired(&rig.share_fetch(ask()).await).is_empty());
    let before = kafka_broker::hand_offs();
    for _ in 0..5 {
        let got = rig.share_fetch(ask()).await;
        assert_eq!(got.error_code, 0);
        assert!(acquired(&got).is_empty());
    }
    assert_eq!(
        kafka_broker::hand_offs(),
        before,
        "an idle fetch handed off"
    );
    // And a record written is read, which is a hand-off.
    rig.produce(-1, "t", 0, records(1)).await;
    assert_eq!(acquired(&rig.share_fetch(ask()).await), [(0, 3, 3, 1)]);
}
