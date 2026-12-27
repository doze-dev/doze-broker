use doze_module::health::Level;
use doze_module::proto::msg::health::{MAX_DETAIL, MAX_TITLE, id_ok};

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
        remade: vec!["orders".to_owned()],
        ..DataNotes::default()
    };
    let c = raised(&notes).remove(0);
    assert_eq!(c.id, TOPICS_MADE_AGAIN);
    assert!(
        c.detail
            .contains("orders: made again from their folders, with their records")
    );
    assert!(c.title.contains("committed offsets were lost"));
}
