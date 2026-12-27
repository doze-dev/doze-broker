use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use kafka_storage::fs::Fs;
use kafka_storage::sim::{Cut, DataCut, Failure, NameCut, Op, SimFs};
use kafka_wire::ids::{PartitionCount, TopicName};

use super::super::lock;
use crate::{MetaError, MetaStore};

const DATA: &str = "/data";

fn disk() -> SimFs {
    let fs = SimFs::new();
    fs.create_dir(Path::new(DATA)).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();
    // A failed flush leaves pages that no later flush of that file writes.
    fs.lose_pages_on_failed_fsync(true);
    fs
}

fn open(fs: &SimFs) -> MetaStore {
    MetaStore::open(fs, Path::new(DATA)).unwrap()
}

fn name(s: &str) -> TopicName {
    TopicName::parse(s).unwrap()
}

fn create(store: &MetaStore, n: &str) -> Result<(), MetaError> {
    let parts = PartitionCount::new(3).unwrap();
    store
        .create_topic(&name(n), parts, BTreeMap::new(), &HashSet::new())
        .map(drop)
}

fn topics(store: &MetaStore) -> Vec<String> {
    let all = store.topics();
    all.iter().map(|t| t.name.as_str().to_owned()).collect()
}

/// What is there after the power goes, with only what was flushed left.
fn after_a_cut(fs: &SimFs) -> Vec<String> {
    let cut = Cut {
        data: DataCut::Drop,
        names: NameCut::Durable,
        seed: 1,
    };
    topics(&open(&fs.power_cut(cut)))
}

#[test]
fn a_flush_that_failed_once_fails_one_write_and_not_the_next() {
    let fs = disk();
    let store = open(&fs);
    create(&store, "orders").unwrap();
    fs.fail(Op::Fsync, 1, Failure::Full);
    assert!(create(&store, "refused").is_err());
    create(&store, "next").unwrap();
    assert_eq!(topics(&store), ["next", "orders"]);
    assert_eq!(after_a_cut(&fs), ["next", "orders"]);
}

#[test]
fn a_topic_whose_deletion_was_refused_is_there_at_the_next_start() {
    let fs = disk();
    let store = open(&fs);
    create(&store, "orders").unwrap();
    fs.fail(Op::Fsync, 1, Failure::Io);
    assert!(store.delete_topic(&name("orders")).is_err());
    assert_eq!(topics(&store), ["orders"]);
    drop(store);
    assert_eq!(topics(&open(&fs.process_restart())), ["orders"]);
}

#[test]
fn metadata_that_cannot_be_opened_again_is_told_until_it_can() {
    let fs = disk();
    let store = open(&fs);
    create(&store, "orders").unwrap();
    let told = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&told);
    store.on_trouble(move |why| lock(&sink).push(why.is_some()));
    // The commit's flush, then the copy's, twice.
    for nth in 1..=3 {
        fs.fail(Op::Fsync, nth, Failure::Io);
    }
    assert!(create(&store, "one").is_err());
    assert!(create(&store, "two").is_err());
    assert_eq!(*lock(&told), [true, true]);
    create(&store, "three").unwrap();
    assert_eq!(*lock(&told), [true, true, false]);
    assert_eq!(after_a_cut(&fs), ["orders", "three"]);
}

/// Whichever step of opening the database again fails, nothing acknowledged is lost and a later write goes through.
#[test]
fn a_failure_at_any_step_of_opening_it_again_loses_nothing() {
    for nth in 1..40 {
        let fs = disk();
        let store = open(&fs);
        create(&store, "orders").unwrap();
        fs.fail(Op::Fsync, 1, Failure::Io);
        fs.fail_any(nth, Failure::Io);
        let mut kept = vec!["orders".to_owned()];
        for n in ["one", "two", "zebra"] {
            if create(&store, n).is_ok() {
                kept.push(n.to_owned());
            }
        }
        kept.sort();
        assert!(kept.contains(&"zebra".to_owned()), "step {nth}: {kept:?}");
        assert_eq!(topics(&store), kept, "step {nth}");
        assert_eq!(after_a_cut(&fs), kept, "step {nth}");
    }
}
