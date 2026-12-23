//! One copy of a share-partition in memory.
//!
//! | from | event | to | what must hold |
//! |---|---|---|---|
//! | not in memory | fetch | in memory (read from the store) | a copy read before a reset is not put in |
//! | in memory | reset (offsets altered or deleted, group deleted) | retired, not in memory | the reset's write is the last word |
//! | in memory | topic deleted, group's last session gone | retired, not in memory | the next fetch reads the store |
//! | retired | a change by a request that found it before | retired | refused (FENCED_STATE_EPOCH), nothing stored |
//! | retired | a fetch that found it before | retired | acquires nothing |
//! | retired | reset again | retired | nothing more to do |

use std::sync::Arc;

use kafka_wire::ResponseError as E;
use kafka_wire::Uuid;
use kafka_wire::ids::{GroupId, PartitionId, TopicName};

use super::partition::{Acked, SharePartition};
use super::{Held, Key, Shares};

fn key(group: &GroupId) -> Key {
    Key {
        group: group.clone(),
        topic: Uuid::from_u128(7),
        partition: 0,
    }
}

fn held() -> Held {
    Held::new(
        TopicName::parse("t").unwrap(),
        PartitionId::new(0).unwrap(),
        SharePartition::new(0, 0),
        false,
    )
}

/// A copy read from the store before a reset is not put in memory: the reset's write would be undone by it.
#[test]
fn a_copy_read_before_a_reset_is_not_put_in() {
    let shares = Shares::new(8);
    let g = GroupId::parse("g").unwrap();
    let seen = shares.resets();
    shares.reset(&g, None, || ());
    assert!(shares.insert(key(&g), held(), seen).is_none());
    let now = shares.resets();
    assert!(shares.insert(key(&g), held(), now).is_some());
}

/// A copy read from the store while a reset's write is under way is not put in either: it may be the state from before
/// the write.
#[test]
fn a_copy_read_while_a_reset_writes_is_not_put_in() {
    let shares = Shares::new(8);
    let g = GroupId::parse("g").unwrap();
    let mut seen = 0;
    shares.reset(&g, None, || seen = shares.resets());
    assert!(shares.insert(key(&g), held(), seen).is_none());
}

/// A copy found before a reset changes nothing after it: the change is refused and nothing is stored over the reset.
#[test]
fn a_change_to_a_copy_let_go_of_is_refused_and_not_stored() {
    let broker = crate::Broker::open(
        kafka_storage::sim::SimFs::new(),
        crate::Config::new("/data".into()),
    )
    .unwrap();
    let g = GroupId::parse("g").unwrap();
    let found = broker
        .shares
        .insert(key(&g), held(), broker.shares.resets())
        .unwrap();
    let mut written = 0;
    broker.shares.reset(&g, None, || written += 1);
    broker.shares.reset(&g, None, || written += 1);
    assert_eq!(
        written, 2,
        "each reset writes; the second finds nothing to let go of"
    );
    assert!(found.lock().is_none());
    assert!(broker.shares.get(&key(&g)).is_none());
    let changed = broker.change_share(&g, &found, false, |_| {
        Ok(Acked {
            changed: true,
            released: false,
        })
    });
    assert_eq!(changed.unwrap_err().code, E::FencedStateEpoch);
    // Another group's copies are not touched.
    let other = GroupId::parse("other").unwrap();
    let kept = broker
        .shares
        .insert(key(&other), held(), broker.shares.resets())
        .unwrap();
    broker.shares.reset(&g, None, || ());
    assert!(kept.lock().is_some());
    assert!(Arc::ptr_eq(
        &kept,
        &broker.shares.get(&key(&other)).unwrap()
    ));
}
