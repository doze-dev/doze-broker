//! The fields Apache Kafka 4.4.0 added to the APIs served (vendor/kafka-protocol/PATCHES.md, patch 6, the wire tail):
//! TxnOffsetCommit v6 (topic ids, KIP-516), InitProducerId v6 (two-phase commit, KIP-939), ApiVersions v5, DeleteGroups v3,
//! DescribeLogDirs v5, and the topic ids of OffsetCommit and OffsetFetch v10, each written and read back where it is, and
//! not on the wire where it is not. Produce v13 was in 0.18.0 already; its id is held here too.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::describe_log_dirs_response::DescribeLogDirsResult;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::TopicProduceData;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, DeleteGroupsResponse, DescribeLogDirsResponse, GroupId,
    InitProducerIdRequest, InitProducerIdResponse, OffsetCommitRequest, OffsetFetchRequest,
    ProduceRequest, ProducerId, TopicName, TransactionalId, TxnOffsetCommitRequest,
    TxnOffsetCommitResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use uuid::Uuid;

fn bytes<T: Encodable>(m: &T, version: i16) -> Bytes {
    let mut out = BytesMut::new();
    m.encode(&mut out, version).unwrap();
    assert_eq!(out.len(), m.compute_size(version).unwrap(), "v{version}");
    out.freeze()
}

fn back<T: Decodable>(mut b: Bytes, version: i16) -> T {
    let m = T::decode(&mut b, version).unwrap();
    assert!(b.is_empty(), "v{version}: bytes left over");
    m
}

fn name(s: &'static str) -> TopicName {
    TopicName(StrBytes::from_static_str(s))
}

const ID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);

#[test]
fn the_keys_are_at_kafka_4_4_versions() {
    let range = |k: ApiKey| (k.valid_versions().min, k.valid_versions().max);
    assert_eq!(
        range(ApiKey::Produce),
        (0, 13),
        "v0 to v2 since patch 8, for the older profiles"
    );
    assert_eq!(range(ApiKey::TxnOffsetCommit), (0, 6));
    assert_eq!(range(ApiKey::InitProducerId), (0, 6));
    // From v0 since patch 8 (the older profiles).
    assert_eq!(range(ApiKey::ListOffsets), (0, 11));
    assert_eq!(range(ApiKey::ApiVersions), (0, 5));
    assert_eq!(range(ApiKey::DeleteGroups), (0, 3));
    assert_eq!(range(ApiKey::DescribeLogDirs), (0, 5));
    assert_eq!(range(ApiKey::OffsetCommit), (0, 10));
    assert_eq!(range(ApiKey::OffsetFetch), (0, 10));
}

fn commit_request() -> TxnOffsetCommitRequest {
    let mut p = TxnOffsetCommitRequestPartition::default();
    p.partition_index = 2;
    p.committed_offset = 41;
    let mut t = TxnOffsetCommitRequestTopic::default();
    t.name = name("orders");
    t.topic_id = ID;
    t.partitions = vec![p];
    let mut req = TxnOffsetCommitRequest::default();
    req.transactional_id = TransactionalId(StrBytes::from_static_str("tx"));
    req.group_id = kafka_protocol::messages::GroupId(StrBytes::from_static_str("g"));
    req.producer_id = ProducerId(7);
    req.generation_id_or_member_epoch = 3;
    req.topics = vec![t];
    req
}

/// v6 carries the topic's id and not its name; v5 and below the name and not the id.
#[test]
fn a_txn_offset_commit_names_its_topic_by_id_from_v6_and_by_name_before() {
    let req = commit_request();
    let at6: TxnOffsetCommitRequest = back(bytes(&req, 6), 6);
    assert_eq!(at6.topics[0].topic_id, ID);
    assert_eq!(at6.topics[0].name, name(""), "no name on the wire at v6");
    assert_eq!(at6.topics[0].partitions[0].committed_offset, 41);
    assert_eq!(at6.generation_id_or_member_epoch, 3);
    let at5: TxnOffsetCommitRequest = back(bytes(&req, 5), 5);
    assert_eq!(at5.topics[0].name, name("orders"));
    assert_eq!(
        at5.topics[0].topic_id,
        Uuid::nil(),
        "no id on the wire before v6"
    );
    // The name is ignorable at v6 and the id at v5: a request that sets both is written at either, less one.
    assert!(bytes(&req, 6).len() > bytes(&req, 5).len());
}

#[test]
fn a_txn_offset_commit_answer_carries_the_id_from_v6_and_the_name_before() {
    let mut p = TxnOffsetCommitResponsePartition::default();
    p.partition_index = 2;
    p.error_code = 100;
    let mut t = TxnOffsetCommitResponseTopic::default();
    t.name = name("orders");
    t.topic_id = ID;
    t.partitions = vec![p];
    let mut resp = TxnOffsetCommitResponse::default();
    resp.topics = vec![t];
    let at6: TxnOffsetCommitResponse = back(bytes(&resp, 6), 6);
    assert_eq!(
        (at6.topics[0].topic_id, &at6.topics[0].name),
        (ID, &name(""))
    );
    assert_eq!(at6.topics[0].partitions[0].error_code, 100);
    let at5: TxnOffsetCommitResponse = back(bytes(&resp, 5), 5);
    assert_eq!(
        (at5.topics[0].topic_id, &at5.topics[0].name),
        (Uuid::nil(), &name("orders"))
    );
}

/// v6's two flags are read and written there, and a request that sets either cannot be written below it (the fields are
/// not ignorable: a client must not send a two-phase commit to a broker that does not know one).
#[test]
fn init_producer_id_v6_carries_the_two_phase_commit_flags_and_older_versions_cannot() {
    let mut req = InitProducerIdRequest::default();
    req.transactional_id = Some(TransactionalId(StrBytes::from_static_str("tx")));
    req.transaction_timeout_ms = 60_000;
    req.enable_2_pc = true;
    req.keep_prepared_txn = true;
    let at6: InitProducerIdRequest = back(bytes(&req, 6), 6);
    assert!(at6.enable_2_pc && at6.keep_prepared_txn);
    let mut buf = BytesMut::new();
    assert!(req.encode(&mut buf, 5).is_err(), "v5 has no 2PC flags");
    req.enable_2_pc = false;
    assert!(
        req.encode(&mut BytesMut::new(), 5).is_err(),
        "nor KeepPreparedTxn"
    );
    req.keep_prepared_txn = false;
    let at5: InitProducerIdRequest = back(bytes(&req, 5), 5);
    assert!(!at5.enable_2_pc && !at5.keep_prepared_txn);
    // The two flags are one byte each, after the producer id and epoch.
    assert_eq!(bytes(&req, 6).len(), bytes(&req, 5).len() + 2);
}

#[test]
fn init_producer_id_v6_answers_with_the_ongoing_transaction_fields() {
    let resp = InitProducerIdResponse::default();
    assert_eq!(
        (
            resp.ongoing_txn_producer_id,
            resp.ongoing_txn_producer_epoch
        ),
        (ProducerId(-1), -1),
        "-1 when no transaction is kept"
    );
    let mut kept = resp.clone();
    kept.ongoing_txn_producer_id = ProducerId(9);
    kept.ongoing_txn_producer_epoch = 4;
    let at6: InitProducerIdResponse = back(bytes(&kept, 6), 6);
    assert_eq!(
        (at6.ongoing_txn_producer_id, at6.ongoing_txn_producer_epoch),
        (ProducerId(9), 4)
    );
    assert_eq!(bytes(&resp, 6).len(), bytes(&resp, 5).len() + 10);
}

#[test]
fn produce_names_its_topic_by_id_from_v13() {
    let mut t = TopicProduceData::default();
    t.name = name("orders");
    t.topic_id = ID;
    let mut req = ProduceRequest::default();
    req.topic_data = vec![t];
    let at13: ProduceRequest = back(bytes(&req, 13), 13);
    assert_eq!(
        (at13.topic_data[0].topic_id, &at13.topic_data[0].name),
        (ID, &name(""))
    );
    let at12: ProduceRequest = back(bytes(&req, 12), 12);
    assert_eq!(
        (at12.topic_data[0].topic_id, &at12.topic_data[0].name),
        (Uuid::nil(), &name("orders"))
    );
}

#[test]
fn api_versions_v5_carries_the_cluster_and_node_and_v4_does_not() {
    let mut q = ApiVersionsRequest::default();
    q.client_software_name = StrBytes::from_static_str("c");
    q.client_software_version = StrBytes::from_static_str("1");
    q.cluster_id = Some(StrBytes::from_static_str("cluster"));
    q.node_id = 7;
    let r: ApiVersionsRequest = back(bytes(&q, 5), 5);
    assert_eq!((r.cluster_id.as_deref(), r.node_id), (Some("cluster"), 7));
    // Ignorable: below v5 neither is written, and a reader of v4 sees the defaults.
    assert_eq!(bytes(&q, 5).len(), bytes(&q, 4).len() + 1 + 7 + 4);
    let r: ApiVersionsRequest = back(bytes(&q, 4), 4);
    assert_eq!((r.cluster_id, r.node_id), (None, -1));
}

#[test]
fn delete_groups_v3_carries_an_error_message() {
    let mut g = DeletableGroupResult::default();
    g.group_id = GroupId(StrBytes::from_static_str("g"));
    g.error_code = 69;
    g.error_message = Some(StrBytes::from_static_str("why"));
    let mut resp = DeleteGroupsResponse::default();
    resp.results = vec![g];
    let r: DeleteGroupsResponse = back(bytes(&resp, 3), 3);
    assert_eq!(r.results[0].error_message.as_deref(), Some("why"));
    let r: DeleteGroupsResponse = back(bytes(&resp, 2), 2);
    assert_eq!(r.results[0].error_message, None);
}

#[test]
fn describe_log_dirs_v5_says_whether_a_directory_is_cordoned() {
    let mut d = DescribeLogDirsResult::default();
    d.log_dir = StrBytes::from_static_str("/data");
    d.is_cordoned = true;
    let mut resp = DescribeLogDirsResponse::default();
    resp.results = vec![d];
    let r: DescribeLogDirsResponse = back(bytes(&resp, 5), 5);
    assert!(r.results[0].is_cordoned);
    let r: DescribeLogDirsResponse = back(bytes(&resp, 4), 4);
    assert!(!r.results[0].is_cordoned);
}

#[test]
fn offset_commit_and_fetch_v10_name_topics_by_id_and_v9_by_name() {
    let mut p = OffsetCommitRequestPartition::default();
    p.partition_index = 1;
    p.committed_offset = 9;
    let mut t = OffsetCommitRequestTopic::default();
    t.name = TopicName(StrBytes::from_static_str("orders"));
    t.topic_id = ID;
    t.partitions = vec![p];
    let mut req = OffsetCommitRequest::default();
    req.group_id = GroupId(StrBytes::from_static_str("g"));
    req.topics = vec![t];
    let r: OffsetCommitRequest = back(bytes(&req, 10), 10);
    assert_eq!(
        (r.topics[0].topic_id, r.topics[0].name.0.as_str()),
        (ID, "")
    );
    let r: OffsetCommitRequest = back(bytes(&req, 9), 9);
    assert_eq!(
        (r.topics[0].topic_id, r.topics[0].name.0.as_str()),
        (Uuid::nil(), "orders")
    );

    let mut ft = OffsetFetchRequestTopics::default();
    ft.name = TopicName(StrBytes::from_static_str("orders"));
    ft.topic_id = ID;
    ft.partition_indexes = vec![0, 1];
    let mut g = OffsetFetchRequestGroup::default();
    g.group_id = GroupId(StrBytes::from_static_str("g"));
    g.topics = Some(vec![ft]);
    let mut freq = OffsetFetchRequest::default();
    freq.groups = vec![g];
    let r: OffsetFetchRequest = back(bytes(&freq, 10), 10);
    let topic = &r.groups[0].topics.as_ref().unwrap()[0];
    assert_eq!((topic.topic_id, topic.name.0.as_str()), (ID, ""));
    let r: OffsetFetchRequest = back(bytes(&freq, 9), 9);
    let topic = &r.groups[0].topics.as_ref().unwrap()[0];
    assert_eq!(
        (topic.topic_id, topic.name.0.as_str()),
        (Uuid::nil(), "orders")
    );
}
