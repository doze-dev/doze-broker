use doze_module::health::Level;
use doze_module::proto::msg::health::{MAX_DETAIL, MAX_TITLE, id_ok};

use kafka_broker::{LostEnd, RemadeTopic};

use super::*;

/// What is raised for these notes; the words fit the host's limits.
fn raised(notes: &DataNotes) -> Vec<Condition> {
    let raised: Vec<Condition> = conditions(notes)
        .into_iter()
        .filter_map(|(id, c)| {
            let c = c?;
            assert_eq!(c.id, id);
            assert!(id_ok(id));
            assert!(c.title.chars().count() <= MAX_TITLE);
            assert!(c.detail.chars().count() <= MAX_DETAIL, "{}", c.detail);
            Some(c)
        })
        .collect();
    raised
}

#[test]
fn nothing_to_say_raises_nothing() {
    assert_eq!(raised(&DataNotes::default()), []);
}

#[test]
fn records_set_aside_say_which_and_where_and_that_nothing_removes_them() {
    let notes = DataNotes {
        set_aside: (0..7)
            .map(|n| format!("+set-aside/1/orders-{n}").into())
            .collect(),
        ..DataNotes::default()
    };
    let c = raised(&notes).remove(0);
    assert_eq!(c.level, Some(Level::Warn));
    assert!(c.detail.starts_with("orders-0, orders-1, "), "{}", c.detail);
    assert!(
        c.detail
            .contains("orders-4, 2 more: kept in the +set-aside folder")
    );
    assert!(c.detail.contains("Nothing removes them"));
}

#[test]
fn topics_made_again_say_what_was_lost_and_that_the_records_are_there() {
    let notes = DataNotes {
        remade: vec![RemadeTopic {
            topic: "orders".to_owned(),
            missing: vec![1, 3],
            waits: None,
        }],
        ..DataNotes::default()
    };
    let c = raised(&notes).remove(0);
    assert_eq!(c.id, TOPICS_MADE_AGAIN);
    assert!(
        c.detail
            .contains("orders: made again from their folders, with their records")
    );
    assert!(c.title.contains("committed offsets were lost"));
    assert!(
        c.detail
            .contains("No folder for orders-1, orders-3: now empty")
    );
    assert!(c.detail.contains("remove topics-made-again"));
}

#[test]
fn a_topic_that_could_not_be_made_again_says_why() {
    let topic = |name: &str, waits: Option<&str>| RemadeTopic {
        topic: name.to_owned(),
        missing: vec![],
        waits: waits.map(str::to_owned),
    };
    let notes = DataNotes {
        remade: vec![
            topic("Orders", None),
            topic(
                "orders",
                Some("its name differs from that of Orders in letter case alone"),
            ),
        ],
        ..DataNotes::default()
    };
    let c = raised(&notes).remove(0);
    assert!(c.detail.contains("Orders: made again"), "{}", c.detail);
    assert!(c.detail.contains(
        "Not made: orders, as its name differs from that of Orders in letter case alone;"
    ));
}

fn cut(partition: i32, kept: bool) -> DamagedPartition {
    DamagedPartition {
        topic: "orders".to_owned(),
        partition,
        offset: 10,
        resumes_at: 1000,
        bytes: 67_320,
        kept: kept.then(|| "00000000000000000000.log.damaged-680-10-1000".to_owned()),
    }
}

#[test]
fn a_cut_names_its_partition_offset_and_size_and_says_whether_records_followed() {
    let of = |damaged| {
        raised(&DataNotes {
            damaged,
            ..DataNotes::default()
        })
        .remove(0)
    };
    let c = of(vec![cut(0, false), cut(3, true)]);
    assert_eq!(c.level, Some(Level::Bad));
    assert!(
        c.detail
            .starts_with("orders-3 from offset 10 (67320 bytes), and 1 more. "),
        "{}",
        c.detail
    );
    assert!(c.detail.contains("goes on at offset 1000"));
    let c = of(vec![cut(0, false)]);
    assert_eq!(c.level, Some(Level::Warn));
    assert!(
        c.detail
            .starts_with("orders-0 from offset 10 (67320 bytes): not a whole record batch")
    );
}

#[test]
fn a_transaction_that_lost_its_end_is_named_with_its_partition_and_offsets() {
    let lost = |partition| LostEnd {
        topic: "orders".to_owned(),
        partition,
        first: 10,
        last: 19,
    };
    let notes = |lost: Vec<LostEnd>| DataNotes {
        given_up: lost.clone(),
        joined: lost,
        ..DataNotes::default()
    };
    let one = raised(&notes(vec![lost(3)]));
    let ids: Vec<_> = one.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, [TRANSACTIONS_GIVEN_UP, TRANSACTIONS_JOINED]);
    for c in one {
        assert_eq!(c.level, Some(Level::Warn));
        let named = c.detail.starts_with("orders-3 offsets 10 to 19: ");
        assert!(named, "{}", c.detail);
    }
    for c in raised(&notes((0..9).map(lost).collect())) {
        assert!(c.detail.contains("4 more: "), "{}", c.detail);
    }
}

#[test]
fn metadata_that_takes_no_writes_says_what_is_refused_and_offers_a_restart() {
    let notes = DataNotes {
        metadata_refused: Some("no space left on device ".repeat(20)),
        ..DataNotes::default()
    };
    let c = raised(&notes).remove(0);
    assert_eq!(c.id, METADATA_OFFLINE);
    assert_eq!(c.level, Some(Level::Bad));
    assert_eq!(c.fix, Some(Fix::Restart));
    assert!(c.detail.contains("offset commits"));
}
