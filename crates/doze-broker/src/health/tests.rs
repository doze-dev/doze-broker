#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use super::*;
use doze_module::health::Level;
use doze_module::proto::msg::health::{MAX_DETAIL, MAX_TITLE, id_ok};

fn part(topic: &str, partition: i32) -> OfflinePartition {
    OfflinePartition {
        topic: topic.to_owned(),
        partition,
        cause: "flushing the active segment: Input/output error (os error 5)".to_owned(),
    }
}

fn of(parts: &[OfflinePartition]) -> Option<Condition> {
    condition(&parts.iter().collect::<Vec<_>>())
}

#[test]
fn no_offline_partition_is_no_condition() {
    assert_eq!(of(&[]), None);
}

#[test]
fn one_offline_partition_is_named_with_its_cause_and_a_restart() {
    let c = of(&[part("orders", 0)]).unwrap();
    assert_eq!(c.id, PARTITION_OFFLINE);
    assert_eq!(c.level, Some(Level::Bad));
    assert_eq!(c.title, "1 partition is offline");
    assert_eq!(
        c.detail,
        "orders-0: flushing the active segment: Input/output error (os error 5). It takes no more writes until a restart reads its files again."
    );
    assert_eq!(c.fix, Some(Fix::Restart));
    assert_eq!(c.doc.as_deref(), Some(DOC));
}

#[test]
fn several_are_counted_and_the_first_few_named() {
    let two = of(&[part("orders", 0), part("orders", 3)]).unwrap();
    assert_eq!(two.title, "2 partitions are offline");
    assert!(
        two.detail
            .starts_with("orders-0, orders-3. The first: flushing"),
        "{}",
        two.detail
    );
    assert!(
        two.detail
            .ends_with("They take no more writes until a restart reads their files again.")
    );
    let many: Vec<OfflinePartition> = (0..9).map(|p| part("t", p)).collect();
    let c = of(&many).unwrap();
    assert_eq!(c.title, "9 partitions are offline");
    assert!(
        c.detail.starts_with("t-0, t-1, t-2, t-3, t-4, 4 more. "),
        "{}",
        c.detail
    );
}

#[test]
fn the_words_fit_the_hosts_limits_even_with_long_names() {
    let long = "x".repeat(249);
    let many: Vec<OfflinePartition> = (0..40).map(|p| part(&long, p)).collect();
    for parts in [&many[..1], &many[..]] {
        let c = of(parts).unwrap();
        assert!(id_ok(&c.id));
        assert!(c.title.chars().count() <= MAX_TITLE);
        // The host cuts a longer detail; the start, which names the partitions, is what matters.
        assert!(c.detail.starts_with(&format!("{long}-0")));
    }
    assert!(of(&[part("orders", 0)]).unwrap().detail.chars().count() <= MAX_DETAIL);
}

/// Every pair of what was said and what is wanted, and the one change (or none) each gives.
#[test]
fn said_state_table() {
    let a = of(&[part("orders", 0)]);
    let b = of(&[part("orders", 0), part("orders", 1)]);
    let cases: [(Option<Condition>, Option<Condition>, Option<Change>); 7] = [
        (None, None, None),
        (None, a.clone(), Some(Change::Raise(a.clone().unwrap()))),
        (a.clone(), a.clone(), None),
        (
            a.clone(),
            b.clone(),
            Some(Change::Raise(b.clone().unwrap())),
        ),
        (a.clone(), None, Some(Change::Clear)),
        (
            b.clone(),
            a.clone(),
            Some(Change::Raise(a.clone().unwrap())),
        ),
        (b.clone(), None, Some(Change::Clear)),
    ];
    for (was, wanted, change) in cases {
        let mut said = Said::default();
        said.next(was.clone());
        assert_eq!(said.next(wanted.clone()), change, "{was:?} -> {wanted:?}");
    }
}

#[test]
fn the_same_condition_twice_is_one_raise_and_a_clear_after_it_is_one_clear() {
    let a = of(&[part("orders", 0)]);
    let mut said = Said::default();
    let changes: Vec<Change> = [a.clone(), a.clone(), None, None, a.clone(), a.clone()]
        .into_iter()
        .filter_map(|w| said.next(w))
        .collect();
    let raise = Change::Raise(a.unwrap());
    assert_eq!(changes, [raise.clone(), Change::Clear, raise]);
}
