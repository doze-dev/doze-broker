//! A Fetch from version 13 names its topics by id: the recorder asks the metadata store, which owns that fact, for the name.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use kafka_meta::MetaStore;
use kafka_server::Answer;
use kafka_storage::fs::Fs;
use kafka_storage::sim::SimFs;
use kafka_wire::api::{Request, Response};
use kafka_wire::ids::{PartitionCount, TopicId, TopicName};
use kafka_wire::messages::*;

use super::{open, play};
use crate::model::WireQuery;
use crate::recorder::Recorder;

fn store() -> Arc<MetaStore> {
    let fs = SimFs::new();
    let dir = Path::new("/data/meta");
    fs.create_dir_all(dir).unwrap();
    Arc::new(MetaStore::open(&fs, dir).unwrap())
}

fn create(meta: &MetaStore, name: &str) -> TopicId {
    meta.create_topic(
        &TopicName::parse(name).unwrap(),
        PartitionCount::new(1).unwrap(),
        BTreeMap::new(),
        &HashSet::new(),
    )
    .unwrap()
    .id
}

/// Plays a Fetch v13 of partition 1 of the topic with `id`, and returns the target of the newest row (the tape is newest first).
fn fetch_target(rec: &Recorder, id: TopicId) -> String {
    let mut ft = fetch_request::FetchTopic::default();
    ft.topic_id = id.to_uuid();
    let mut p = fetch_request::FetchPartition::default();
    p.partition = 1;
    p.fetch_offset = 7402;
    ft.partitions = vec![p];
    let mut q = FetchRequest::default();
    q.topics = vec![ft];
    play(
        rec,
        1,
        "app",
        &Request::Fetch(q),
        Answer::Response(&Response::Fetch(FetchResponse::default())),
        13,
    );
    let tape = rec.tape(
        &WireQuery {
            hide_idle: false,
            ..WireQuery::default()
        },
        kafka_wire::ids::TimestampMs::now().get(),
    );
    let fetch = tape.rows.iter().find(|r| r.api == "Fetch").unwrap();
    assert_eq!(fetch.target_sub.as_deref(), Some("from 7,402"));
    fetch.target.clone()
}

#[test]
fn a_fetch_by_id_is_named_by_the_metadata_store_with_no_metadata_answer_seen() {
    let meta = store();
    let id = create(&meta, "payments.settled");
    let rec = Recorder::new();
    rec.read_names_from(Arc::clone(&meta));
    open(&rec, 1);
    assert_eq!(fetch_target(&rec, id), "payments.settled-1");
}

#[test]
fn a_topic_made_after_thousands_of_others_is_named_and_a_deleted_one_is_not() {
    let meta = store();
    for i in 0..2100 {
        create(&meta, &format!("t{i}"));
    }
    let late = create(&meta, "late.arrival");
    let rec = Recorder::new();
    rec.read_names_from(Arc::clone(&meta));
    open(&rec, 1);
    assert_eq!(
        fetch_target(&rec, late),
        "late.arrival-1",
        "no cap on names"
    );
    meta.delete_topic(&TopicName::parse("late.arrival").unwrap())
        .unwrap();
    assert_eq!(
        fetch_target(&rec, late),
        format!("{}-1", late.to_uuid().hyphenated()),
        "a deleted topic's id is shown as the id: the store no longer names it"
    );
}

#[test]
fn a_metadata_answer_passing_teaches_the_recorder_nothing_of_its_own() {
    let id = kafka_wire::Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
    let mut t = metadata_response::MetadataResponseTopic::default();
    t.name = Some(kafka_wire::messages::TopicName(
        kafka_wire::StrBytes::from_static_str("payments.settled"),
    ));
    t.topic_id = id;
    let mut m = MetadataResponse::default();
    m.topics = vec![t];
    let rec = Recorder::new();
    open(&rec, 1);
    play(
        &rec,
        1,
        "app",
        &Request::Metadata(MetadataRequest::default()),
        Answer::Response(&Response::Metadata(m)),
        12,
    );
    let tid = TopicId::from_uuid(id).unwrap();
    assert_eq!(
        fetch_target(&rec, tid),
        format!("{}-1", id.hyphenated()),
        "without the store the id stays an id"
    );
}
