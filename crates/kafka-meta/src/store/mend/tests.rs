use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use kafka_storage::fs::Fs;
use kafka_storage::sim::{Cut, DataCut, Failure, NameCut, Op, SimFs};
use kafka_wire::ids::{GroupId, PartitionCount, PartitionId, TopicName};

use super::super::lock;
use crate::{GroupLife, MetaError, MetaStore, OffsetCommit, ShareState, StoredOffset};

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

fn group() -> GroupId {
    GroupId::parse("g").unwrap()
}

/// A topic with an offset of each kind and a group's record.
fn read_by_a_group(store: &MetaStore) {
    let p = PartitionId::new(0).unwrap();
    create(store, "orders").unwrap();
    let offset = StoredOffset {
        offset: 42,
        leader_epoch: -1,
        metadata: String::new(),
        committed_ms: 1,
    };
    let commit = OffsetCommit {
        topic: name("orders"),
        partition: p,
        offset,
    };
    store.commit_offsets(&group(), &[commit]).unwrap();
    store
        .commit_zk_offsets(&group(), &[(name("orders"), p, 7)])
        .unwrap();
    let state = ShareState {
        state_epoch: 0,
        start_offset: 3,
        batches: Vec::new(),
    };
    let life = GroupLife {
        live: false,
        session_ms: 10_000,
        empty_since_ms: Some(1),
        protocol_type: "consumer".into(),
        consumer: None,
        share: None,
        streams: None,
    };
    store
        .set_share_states(&group(), &[(&name("orders"), p, &state)])
        .unwrap();
    store.set_group_life(&group(), &life).unwrap();
}

/// What is there of that: the offset, the v0 offset, a share state, the group's record.
fn progress(store: &MetaStore) -> (Option<i64>, Option<i64>, bool, bool) {
    let p = PartitionId::new(0).unwrap();
    let (g, t) = (group(), name("orders"));
    (
        store.offset(&g, &t, p).unwrap().map(|o| o.offset),
        store.zk_offset(&g, &t, p).unwrap(),
        store.share_state(&g, &t, p).unwrap().is_some(),
        store.group_life(&g).unwrap().is_some(),
    )
}

/// What was answered with an error is all there: now, and at the next start.
#[test]
fn a_refused_deletion_takes_no_offset_with_it() {
    let p = PartitionId::new(0).unwrap();
    type Deletion = fn(&MetaStore, PartitionId) -> Result<(), MetaError>;
    let deletions: [(&str, Deletion); 4] = [
        ("topic", |s, _| s.delete_topic(&name("orders")).map(drop)),
        ("group", |s, _| s.delete_group(&group()).map(drop)),
        ("offsets", |s, p| {
            s.delete_offsets(&group(), &[(name("orders"), p)]).map(drop)
        }),
        ("states", |s, _| {
            s.delete_share_states(&group(), None).map(drop)
        }),
    ];
    let whole = (Some(42), Some(7), true, true);
    for (what, delete) in deletions {
        // The commit's flush alone, and then the flushes of opening it again too, so that a later write does that.
        for failures in [1, 2, 3] {
            let fs = disk();
            let store = open(&fs);
            read_by_a_group(&store);
            for nth in 1..=failures {
                fs.fail(Op::Fsync, nth, Failure::Io);
            }
            assert!(delete(&store, p).is_err(), "{what}");
            fs.clear_faults();
            create(&store, "later").unwrap();
            assert_eq!(progress(&store), whole, "{what}, {failures}");
            drop(store);
            let again = open(&fs.process_restart());
            assert_eq!(
                progress(&again),
                whole,
                "{what}, {failures}: at the next start"
            );
            // Asked again, it is done.
            delete(&again, p).unwrap();
            assert_ne!(progress(&again), whole, "{what}, {failures}");
        }
    }
}

/// However an offset came to be there without its topic, a new topic of the name does not get it.
#[test]
fn a_new_topic_never_has_the_offsets_of_an_old_one() {
    let fs = disk();
    let store = open(&fs);
    read_by_a_group(&store);
    let txn = store.begin().unwrap();
    txn.open_table(super::TOPICS)
        .unwrap()
        .remove("orders")
        .unwrap();
    txn.commit().unwrap();
    drop(store);
    let store = open(&fs.process_restart());
    assert_eq!(progress(&store).0, Some(42));
    create(&store, "orders").unwrap();
    assert_eq!(progress(&store), (None, None, false, true));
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
