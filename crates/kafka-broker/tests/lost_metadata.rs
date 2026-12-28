//! The records outlive their metadata: a data directory without `meta.redb`, with one that cannot be read, and with
//! partition directories no topic owns.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::path::{Path, PathBuf};

use kafka_broker::Broker;
use kafka_storage::fs::{Fs, FsFile};
use kafka_storage::sim::{Cut, DataCut, Failure, NameCut, Op, SimFs};
use support::{Rig, open_on, records, rig, topic};

const LOG: &str = "00000000000000000000.log";

fn at(path: &str) -> PathBuf {
    Path::new(support::DATA).join(path)
}

fn log(fs: &SimFs, dir: &str) -> Option<Vec<u8>> {
    fs.contents(&at(dir).join(LOG))
}

/// A stopped broker's disk: `orders` with three partitions (records in 0 and 2) and `audit` with one.
async fn stopped() -> SimFs {
    let rig = rig();
    rig.create(vec![topic("orders", 3), topic("audit", 1)], false)
        .await;
    for (name, partition) in [("orders", 0), ("orders", 2), ("audit", 0)] {
        let answer = rig.produce(-1, name, partition, records(10)).await;
        assert_eq!(answer.error_code, 0);
    }
    rig.broker.shutdown().await.unwrap();
    rig.fs.process_restart()
}

async fn end(rig: &Rig, name: &str, partition: i32) -> i64 {
    rig.list_offset(7, name, partition, -1).await.offset
}

#[tokio::test]
async fn topics_are_made_again_from_their_folders_when_the_metadata_is_gone() {
    let fs = stopped().await;
    fs.remove_file(&at("meta.redb")).unwrap();
    let rig = open_on(fs);
    let mut names = rig.topic_names().await;
    names.sort();
    assert_eq!(names, ["audit", "orders"]);
    assert_eq!(end(&rig, "orders", 0).await, 10);
    assert_eq!(end(&rig, "orders", 1).await, 0);
    assert_eq!(end(&rig, "orders", 2).await, 10);
    assert_eq!(end(&rig, "audit", 0).await, 10);
    // What the topic kept is not known any more, so nothing may be deleted for its age or size.
    let orders = rig
        .broker
        .meta()
        .topic(&kafka_wire::ids::TopicName::parse("orders").unwrap())
        .unwrap();
    assert_eq!(orders.config["retention.ms"], "-1");
    assert_eq!(orders.config["retention.bytes"], "-1");
    // A topic made with the name finds it taken, and the records go on where they were.
    let again = rig.create(vec![topic("orders", 3)], false).await;
    assert_eq!(again[0].error_code, 36, "TOPIC_ALREADY_EXISTS");
    let next = rig.produce(-1, "orders", 0, records(1)).await;
    assert_eq!((next.error_code, next.base_offset), (0, 10));
}

/// The power may go at any step of the start that makes the topics again: the next start still makes them all.
#[tokio::test]
async fn a_power_cut_while_the_topics_are_made_again_leaves_the_next_start_to_finish() {
    for op in [Op::Fsync, Op::DirSync, Op::Rename, Op::Remove] {
        for nth in 1..12 {
            let fs = stopped().await;
            fs.remove_file(&at("meta.redb")).unwrap();
            fs.sync_dir(Path::new(support::DATA)).unwrap();
            fs.fail(op, nth, Failure::Io);
            drop(Broker::open(fs.clone(), support::config()));
            let after = fs.power_cut(Cut {
                data: DataCut::Drop,
                names: NameCut::Durable,
                seed: 1,
            });
            let rig = open_on(after);
            assert_eq!(rig.topic_names().await.len(), 2, "{op:?} {nth}");
            assert_eq!(end(&rig, "orders", 2).await, 10, "{op:?} {nth}");
        }
    }
}

#[tokio::test]
async fn a_folder_with_records_that_no_topic_owns_is_set_aside_by_a_new_topic_of_its_name() {
    let rig = rig();
    leave_stray(&rig.fs, "orders-0", b"old records");
    let made = rig.create(vec![topic("orders", 1)], false).await;
    assert_eq!(made[0].error_code, 0);
    assert_eq!(end(&rig, "orders", 0).await, 0, "none of the old records");
    assert_eq!(
        log(&rig.fs, "+set-aside/1/orders-0").as_deref(),
        Some(b"old records".as_slice())
    );
}

#[tokio::test]
async fn a_partition_added_to_a_topic_sets_aside_a_folder_with_records_in_its_place() {
    let rig = rig();
    rig.create(vec![topic("orders", 1)], false).await;
    leave_stray(&rig.fs, "orders-1", b"old records");
    rig.fs.fail(Op::Rename, 1, Failure::Io);
    assert_ne!(rig.grow("orders", 2).await, 0, "it cannot be set aside");
    assert_eq!(
        log(&rig.fs, "orders-1").as_deref(),
        Some(b"old records".as_slice())
    );
    assert_eq!(rig.grow("orders", 2).await, 0);
    assert_eq!(end(&rig, "orders", 1).await, 0);
    assert_eq!(
        log(&rig.fs, "+set-aside/2/orders-1").as_deref(),
        Some(b"old records".as_slice())
    );
}

#[tokio::test]
async fn a_topic_is_refused_when_the_old_records_of_its_name_cannot_be_set_aside() {
    let rig = rig();
    leave_stray(&rig.fs, "orders-0", b"old records");
    rig.fs.fail(Op::Rename, 1, Failure::Io);
    let made = rig.create(vec![topic("orders", 1)], false).await;
    assert_ne!(made[0].error_code, 0);
    assert!(rig.topic_names().await.is_empty());
    assert_eq!(
        log(&rig.fs, "orders-0").as_deref(),
        Some(b"old records".as_slice())
    );
}

#[tokio::test]
async fn metadata_that_cannot_be_read_is_refused_with_words_that_keep_the_records_safe() {
    for keep in [0, 100, 4096] {
        let fs = stopped().await;
        let records = log(&fs, "orders-0");
        let file = fs.open_existing(&at("meta.redb")).unwrap();
        file.set_len(keep).unwrap();
        let refused = Broker::open(fs.clone(), support::config()).unwrap_err();
        let words = refused.to_string();
        assert!(words.contains("meta.redb"), "{words}");
        assert!(words.contains("records are intact"), "{words}");
        assert!(words.contains("Do not delete"), "{words}");
        assert_eq!(log(&fs, "orders-0"), records);
    }
}

/// What is said of the topics made again: (topic, missing partitions, whether it waits).
fn said(rig: &Rig) -> Vec<(String, Vec<i32>, bool)> {
    let notes = rig.broker.data_notes();
    let all = notes.borrow().remade.clone();
    all.into_iter()
        .map(|t| (t.topic, t.missing, t.waits.is_some()))
        .collect()
}

#[tokio::test]
async fn a_topic_made_again_is_named_with_its_missing_partitions_until_its_retention_is_set() {
    let fs = stopped().await;
    fs.remove_file(&at("meta.redb")).unwrap();
    fs.remove_dir(&at("orders-1")).unwrap();
    let mut rig = open_on(fs);
    let audit = ("audit".to_owned(), vec![], false);
    let orders = ("orders".to_owned(), vec![1], false);
    for _ in 0..2 {
        assert_eq!(said(&rig), [audit.clone(), orders.clone()]);
        rig.broker.shutdown().await.unwrap();
        rig = open_on(rig.fs.process_restart());
    }
    assert_eq!(end(&rig, "orders", 1).await, 0);
    let set = rig
        .alter(
            1,
            false,
            &[(2, "orders", vec![("retention.ms", Some("1000000"))])],
        )
        .await;
    assert_eq!(set[0].0, 0);
    assert_eq!(said(&rig), std::slice::from_ref(&audit));
    rig.broker.shutdown().await.unwrap();
    let rig = open_on(rig.fs.process_restart());
    assert_eq!(said(&rig), [audit]);
    rig.delete_by_name(&["audit"]).await;
    assert_eq!(said(&rig), []);
    assert_eq!(rig.fs.contents(&at("topics-made-again")), None);
}

/// A disk with a record in each of these folders, and no metadata.
fn with_a_record_in(dirs: &[&str]) -> SimFs {
    let fs = rig().fs.process_restart();
    for dir in dirs {
        fs.create_dir(&at(dir)).unwrap();
        let (file, _) = fs.open_or_create(&at(dir).join(LOG)).unwrap();
        file.write_all_at(&kafka_wire::batch::build::BatchBuilder::new().build(), 0)
            .unwrap();
    }
    fs.remove_file(&at("meta.redb")).unwrap();
    fs
}

/// Kafka refuses a topic beside one whose name differs in `.` against `_`, but makes both when they are asked for at once.
#[tokio::test]
async fn topics_that_were_made_together_though_their_names_collide_are_both_made_again() {
    let rig = open_on(with_a_record_in(&["a.b-0", "a_b-0"]));
    for name in ["a.b", "a_b"] {
        assert_eq!(end(&rig, name, 0).await, 1, "{name}");
    }
}

/// Names that differ in letter case alone are never both topics: the second is made as soon as its name is free.
#[tokio::test]
async fn a_topic_whose_name_is_taken_is_said_and_made_once_it_can_be() {
    let mut rig = open_on(with_a_record_in(&["Orders-0", "orders-0"]));
    for _ in 0..2 {
        assert_eq!(rig.topic_names().await, ["Orders"]);
        let both = [("Orders", false), ("orders", true)].map(|(t, w)| (t.to_owned(), vec![], w));
        assert_eq!(said(&rig), both);
        rig.broker.shutdown().await.unwrap();
        rig = open_on(rig.fs.process_restart());
    }
    rig.delete_by_name(&["Orders"]).await;
    rig.broker.shutdown().await.unwrap();
    let rig = open_on(rig.fs.process_restart());
    assert_eq!(rig.topic_names().await, ["orders"]);
    assert_eq!(end(&rig, "orders", 0).await, 1, "its record is there");
}

/// A person's folders can be named like partitions. They become no topic, and no topic takes them along when it goes.
#[tokio::test]
async fn a_folder_that_only_looks_like_a_partition_is_left_alone() {
    let fs = stopped().await;
    fs.remove_file(&at("meta.redb")).unwrap();
    fs.create_dir(&at("backup-2024")).unwrap();
    fs.create_dir(&at("photos-12")).unwrap();
    for file in ["photos-12/me.jpg", "orders-0/note.txt"] {
        let (file, _) = fs.open_or_create(&at(file)).unwrap();
        file.write_all_at(b"mine", 0).unwrap();
    }
    let rig = open_on(fs);
    let mut names = rig.topic_names().await;
    names.sort();
    assert_eq!(
        names,
        ["audit", "orders"],
        "a note beside records hides none"
    );
    assert_eq!(end(&rig, "orders", 0).await, 10);
    rig.delete_by_name(&["orders"]).await;
    assert_eq!(rig.fs.names(&at("orders-0")), ["note.txt"]);
    assert!(!rig.fs.names(&at("")).contains(&"orders-1".to_owned()));
    // A topic that needs the places sets both aside.
    rig.create(vec![topic("orders", 1), topic("photos", 13)], false)
        .await;
    for kept in ["orders-0/note.txt", "photos-12/me.jpg"] {
        let there = [1, 2].map(|n| rig.fs.contents(&at(&format!("+set-aside/{n}/{kept}"))));
        assert!(there.contains(&Some(b"mine".to_vec())), "{kept}");
    }
}

fn leave_stray(fs: &SimFs, dir: &str, bytes: &[u8]) {
    let dir = at(dir);
    fs.create_dir(&dir).unwrap();
    let (file, _) = fs.open_or_create(&dir.join(LOG)).unwrap();
    file.write_all_at(bytes, 0).unwrap();
}

/// Damage found when a partition is first used is said, with its place and the file that keeps it, until its topic goes.
#[tokio::test]
async fn a_partition_cut_at_damage_is_named_until_its_topic_is_deleted() {
    let fs = stopped().await;
    fs.remove_file(&at("clean-shutdown")).unwrap();
    let file = fs.open_existing(&at("orders-2").join(LOG)).unwrap();
    let batch = file.size().unwrap();
    // The same batch again, whole, after a damaged first one.
    let bytes = fs.contents(&at("orders-2").join(LOG)).unwrap();
    file.write_all_at(&bytes, batch).unwrap();
    file.write_all_at(&[0xff], 65).unwrap();
    let rig = open_on(fs);
    assert!(rig.broker.data_notes().borrow().damaged.is_empty());
    assert_eq!(end(&rig, "orders", 2).await, 10);
    let next = rig.produce(-1, "orders", 2, records(1)).await;
    assert_eq!((next.error_code, next.base_offset), (0, 10));
    let said = rig.broker.data_notes().borrow().damaged.clone();
    assert_eq!(said.len(), 1);
    assert_eq!((said[0].topic.as_str(), said[0].partition), ("orders", 2));
    assert_eq!((said[0].offset, said[0].resumes_at), (0, 0));
    assert_eq!(said[0].bytes, batch, "the whole one after it stays");
    let kept = at("orders-2").join(said[0].kept.as_ref().unwrap());
    assert_eq!(rig.fs.contents(&kept).unwrap().len() as u64, batch);
    rig.delete_by_name(&["orders"]).await;
    assert!(rig.broker.data_notes().borrow().damaged.is_empty());
}

#[tokio::test]
async fn a_metadata_flush_that_fails_refuses_one_change_and_is_told_only_while_it_lasts() {
    let rig = rig();
    let refused = |rig: &Rig| rig.broker.data_notes().borrow().metadata_refused.clone();
    let make = async |name| rig.create(vec![topic(name, 1)], false).await[0].error_code;
    rig.fs.fail(Op::Fsync, 1, Failure::Full);
    assert_ne!(make("one").await, 0);
    assert_eq!(refused(&rig), None, "opened again at once");
    assert_eq!(make("two").await, 0);

    // The change's flush and the new file's both fail: the next change is the one that finds the disk well.
    rig.fs.fail(Op::Fsync, 1, Failure::Full);
    rig.fs.fail(Op::Fsync, 2, Failure::Full);
    assert_ne!(make("three").await, 0);
    assert!(refused(&rig).is_some());
    assert_eq!(make("four").await, 0);
    assert_eq!(refused(&rig), None);
    let restarted = open_on(rig.fs.process_restart());
    let mut names = restarted.topic_names().await;
    names.sort();
    assert_eq!(names, ["four", "two"]);
}
