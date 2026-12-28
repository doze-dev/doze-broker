use super::*;

fn set(value: &str) -> Change {
    Change::Configs(vec![("cleanup.policy".to_owned(), value.to_owned())])
}

#[test]
fn starting_to_compact_a_topic_warns_that_records_without_a_key_go() {
    for policy in ["compact", "compact,delete"] {
        assert_eq!(set(policy).level(), WARN);
        let said = set(policy).say("orders");
        assert!(said.contains("deletes every record without one"), "{said}");
    }
    assert_eq!(set("delete").level(), INFO);
    assert!(!set("delete").say("orders").contains("compaction"));
}

/// A setting that deletes may have come from a doze.hcl of before the record was kept, on any topic there is.
#[test]
fn without_a_record_every_topic_is_looked_at_and_then_those_doze_hcl_declared() {
    let declared = |names: &[&str]| {
        let topics: Vec<Topic> = names
            .iter()
            .map(|name| Topic {
                name: (*name).to_owned(),
                partitions: 1,
                config: BTreeMap::new(),
            })
            .collect();
        Declared::of(&topics)
    };
    let have = ["audit", "old", "orders"];
    let (now, none) = (declared(&["orders"]), Declared::default());
    assert_eq!(undeclared(&have, &now, &none, true), ["audit", "old"]);
    let was = declared(&["orders", "old", "gone"]);
    assert_eq!(undeclared(&have, &now, &was, false), ["old"]);
}
