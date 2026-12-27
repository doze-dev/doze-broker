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
