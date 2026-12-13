//! Members and commits for the live group tests: real JoinGroup, SyncGroup, ConsumerGroupHeartbeat and OffsetCommit requests
//! put to the in-process broker, the way clients put them.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use bytes::Bytes;
use kafka_console::backend::requests::admin_commit;
use kafka_wire::StrBytes;
use kafka_wire::api::{Request, Response};
use kafka_wire::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_wire::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_wire::messages::{
    ConsumerGroupHeartbeatRequest, GroupId, JoinGroupRequest, JoinGroupResponse,
    ShareGroupHeartbeatRequest, SyncGroupRequest, TopicName,
};

use crate::support_write::World;

fn text(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_owned())
}

/// A classic subscription (version 0) to `topics`.
pub fn subscription(topics: &[&str]) -> Vec<u8> {
    let mut b = vec![0, 0];
    b.extend(i32::try_from(topics.len()).unwrap().to_be_bytes());
    for t in topics {
        b.extend(i16::try_from(t.len()).unwrap().to_be_bytes());
        b.extend(t.as_bytes());
    }
    b.extend((-1_i32).to_be_bytes());
    b
}

/// A classic assignment (version 0).
pub fn assignment(topics: &[(&str, &[i32])]) -> Vec<u8> {
    let mut b = vec![0, 0];
    b.extend(i32::try_from(topics.len()).unwrap().to_be_bytes());
    for (t, ps) in topics {
        b.extend(i16::try_from(t.len()).unwrap().to_be_bytes());
        b.extend(t.as_bytes());
        b.extend(i32::try_from(ps.len()).unwrap().to_be_bytes());
        for p in *ps {
            b.extend(p.to_be_bytes());
        }
    }
    b.extend((-1_i32).to_be_bytes());
    b
}

pub fn join_request(
    group: &str,
    member: &str,
    assignor: &str,
    topics: &[&str],
) -> JoinGroupRequest {
    let mut req = JoinGroupRequest::default();
    req.group_id = GroupId(text(group));
    req.member_id = text(member);
    req.session_timeout_ms = 45_000;
    req.rebalance_timeout_ms = 60_000;
    req.protocol_type = text("consumer");
    let mut p = JoinGroupRequestProtocol::default();
    p.name = text(assignor);
    p.metadata = Bytes::from(subscription(topics));
    req.protocols = vec![p];
    req
}

/// A member joins (JoinGroup v3, which hands an id out at once) and is the only one: its answer is the generation.
pub async fn join(w: &World, group: &str, assignor: &str, topics: &[&str]) -> JoinGroupResponse {
    let Response::JoinGroup(r) = w
        .ask(
            3,
            Request::JoinGroup(join_request(group, "", assignor, topics)),
        )
        .await
    else {
        panic!("not JoinGroup")
    };
    assert_eq!(r.error_code, 0, "{r:?}");
    r
}

/// The leader syncs, giving `assignments` (member, bytes).
pub async fn sync(
    w: &World,
    group: &str,
    member: &str,
    generation: i32,
    assignments: &[(&str, Vec<u8>)],
) {
    let mut req = SyncGroupRequest::default();
    req.group_id = GroupId(text(group));
    req.member_id = text(member);
    req.generation_id = generation;
    req.assignments = assignments
        .iter()
        .map(|(m, a)| {
            let mut x = SyncGroupRequestAssignment::default();
            x.member_id = text(m);
            x.assignment = Bytes::from(a.clone());
            x
        })
        .collect();
    let Response::SyncGroup(r) = w.ask(3, Request::SyncGroup(req)).await else {
        panic!("not SyncGroup")
    };
    assert_eq!(r.error_code, 0, "{r:?}");
}

/// A stable classic group of one member holding the given partitions.
pub async fn stable_group(
    w: &World,
    group: &str,
    assignor: &str,
    held: &[(&str, &[i32])],
) -> String {
    let topics: Vec<&str> = held.iter().map(|(t, _)| *t).collect();
    let j = join(w, group, assignor, &topics).await;
    let id = j.member_id.to_string();
    sync(w, group, &id, j.generation_id, &[(&id, assignment(held))]).await;
    id
}

/// A commit with no generation (an administrator's), which Kafka accepts for a group with no members.
pub async fn commit(w: &World, group: &str, topic: &str, offsets: &[(i32, i64)]) {
    let Response::OffsetCommit(r) = w.ask(9, admin_commit(group, topic, offsets)).await else {
        panic!("not OffsetCommit")
    };
    for t in &r.topics {
        for p in &t.partitions {
            assert_eq!(p.error_code, 0, "{r:?}");
        }
    }
}

/// A consumer of the new protocol joins `group` as `member` and heartbeats until it has its assignment.
pub async fn join_848(w: &World, group: &str, member: &str, topics: &[&str]) {
    let mut req = ConsumerGroupHeartbeatRequest::default();
    req.group_id = GroupId(text(group));
    req.member_id = text(member);
    req.member_epoch = 0;
    req.rebalance_timeout_ms = 60_000;
    req.subscribed_topic_names = Some(topics.iter().map(|t| TopicName(text(t))).collect());
    req.topic_partitions = Some(Vec::new());
    let Response::ConsumerGroupHeartbeat(r) = w.ask(0, Request::ConsumerGroupHeartbeat(req)).await
    else {
        panic!("not ConsumerGroupHeartbeat")
    };
    assert_eq!(r.error_code, 0, "{r:?}");
}

/// A share consumer (KIP-932) joins `group` as `member` reading `topic`; the topic's id, from its assignment.
pub async fn join_share(w: &World, group: &str, member: &str, topic: &str) -> kafka_wire::Uuid {
    let mut req = ShareGroupHeartbeatRequest::default();
    req.group_id = GroupId(text(group));
    req.member_id = text(member);
    req.subscribed_topic_names = Some(vec![TopicName(text(topic))]);
    let Response::ShareGroupHeartbeat(r) = w.ask(1, Request::ShareGroupHeartbeat(req)).await else {
        panic!("not ShareGroupHeartbeat")
    };
    assert_eq!(r.error_code, 0, "{r:?}");
    r.assignment
        .as_ref()
        .and_then(|a| a.topic_partitions.first())
        .map(|t| t.topic_id)
        .unwrap_or_else(|| panic!("no assignment: {r:?}"))
}

/// One ShareFetch (v1, no wait) of `partitions` of a topic at a share session epoch; the ranges acquired, by partition.
pub async fn share_fetch(
    w: &World,
    group: &str,
    member: &str,
    epoch: i32,
    topic: kafka_wire::Uuid,
    partitions: &[i32],
) -> Vec<(i32, i64, i64)> {
    use kafka_wire::messages::ShareFetchRequest;
    use kafka_wire::messages::share_fetch_request::{FetchPartition, FetchTopic};
    let mut req = ShareFetchRequest::default();
    req.group_id = Some(GroupId(text(group)));
    req.member_id = Some(text(member));
    req.share_session_epoch = epoch;
    req.min_bytes = 1;
    req.max_bytes = 1 << 20;
    req.max_records = 500;
    req.batch_size = 500;
    let mut t = FetchTopic::default();
    t.topic_id = topic;
    t.partitions = partitions
        .iter()
        .map(|p| {
            let mut x = FetchPartition::default();
            x.partition_index = *p;
            x
        })
        .collect();
    req.topics = vec![t];
    let Response::ShareFetch(r) = w.ask(1, Request::ShareFetch(req)).await else {
        panic!("not ShareFetch")
    };
    assert_eq!(r.error_code, 0, "{r:?}");
    r.responses
        .iter()
        .flat_map(|t| &t.partitions)
        .flat_map(|p| {
            p.acquired_records
                .iter()
                .map(|a| (p.partition_index, a.first_offset, a.last_offset))
        })
        .collect()
}

/// One ShareAcknowledge (v1) of a partition, as `member` of `group` at a share session epoch: `types` from `first` on, one
/// each (1 accept, 2 release, 3 reject).
pub async fn share_acknowledge(
    w: &World,
    (group, member, epoch): (&str, &str, i32),
    topic: kafka_wire::Uuid,
    partition: i32,
    first: i64,
    types: &[i8],
) {
    use kafka_wire::messages::ShareAcknowledgeRequest;
    use kafka_wire::messages::share_acknowledge_request::{
        AcknowledgePartition, AcknowledgeTopic, AcknowledgementBatch,
    };
    let mut b = AcknowledgementBatch::default();
    b.first_offset = first;
    b.last_offset = first + i64::try_from(types.len()).unwrap() - 1;
    b.acknowledge_types = types.to_vec();
    let mut p = AcknowledgePartition::default();
    p.partition_index = partition;
    p.acknowledgement_batches = vec![b];
    let mut t = AcknowledgeTopic::default();
    t.topic_id = topic;
    t.partitions = vec![p];
    let mut req = ShareAcknowledgeRequest::default();
    req.group_id = Some(GroupId(text(group)));
    req.member_id = Some(text(member));
    req.share_session_epoch = epoch;
    req.topics = vec![t];
    let Response::ShareAcknowledge(r) = w.ask(1, Request::ShareAcknowledge(req)).await else {
        panic!("not ShareAcknowledge")
    };
    assert_eq!(r.error_code, 0, "{r:?}");
    assert!(
        r.responses
            .iter()
            .flat_map(|t| &t.partitions)
            .all(|p| p.error_code == 0),
        "{r:?}"
    );
}

/// Writes `n` small records to a partition.
pub async fn produce(w: &World, topic: &str, partition: i32, n: usize) {
    use kafka_wire::batch::build::{BatchBuilder, Rec};
    use kafka_wire::messages::ProduceRequest;
    use kafka_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
    let recs: Vec<Rec> = (0..n)
        .map(|i| Rec {
            timestamp_delta: i64::try_from(i).unwrap(),
            offset_delta: None,
            key: Some(b"k".to_vec()),
            value: Some(b"v".to_vec()),
            headers: vec![],
        })
        .collect();
    let batch =
        BatchBuilder::from_records(kafka_wire::ids::TimestampMs::now().get() - 10_000, &recs)
            .last_offset_delta(i32::try_from(n).unwrap() - 1)
            .attributes(0)
            .build();
    let mut p = PartitionProduceData::default();
    p.index = partition;
    p.records = Some(batch);
    let mut t = TopicProduceData::default();
    t.name = TopicName(text(topic));
    t.partition_data = vec![p];
    let mut r = ProduceRequest::default();
    r.acks = -1;
    r.timeout_ms = 5000;
    r.topic_data = vec![t];
    let Response::Produce(r) = w.ask(9, Request::Produce(r)).await else {
        panic!("not Produce")
    };
    assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
}

/// What a group committed on a topic, by partition (OffsetFetch as a client asks it).
pub async fn committed(w: &World, group: &str) -> Vec<(String, i32, i64)> {
    let Response::OffsetFetch(r) = w
        .ask(
            9,
            kafka_console::backend::requests::committed_of(&[group.to_owned()]),
        )
        .await
    else {
        panic!("not OffsetFetch")
    };
    r.groups
        .iter()
        .flat_map(|g| &g.topics)
        .flat_map(|t| {
            t.partitions
                .iter()
                .filter(|p| p.committed_offset >= 0)
                .map(|p| (t.name.0.to_string(), p.partition_index, p.committed_offset))
        })
        .collect()
}

/// A broker with `orders` (3 partitions holding 4, 3 and 2 records).
pub async fn with_orders(name: &str, tweak: impl FnOnce(&mut kafka_broker::Config)) -> World {
    let w = crate::support_write::world(name, |b, _| tweak(b)).await;
    w.create_topic("orders", 3, &[]).await;
    produce(&w, "orders", 0, 4).await;
    produce(&w, "orders", 1, 3).await;
    produce(&w, "orders", 2, 2).await;
    w
}

/// A commit on `orders` by a member, at its generation (what a consumer in the group sends).
pub async fn commit_as_member(
    w: &World,
    group: &str,
    member: &str,
    generation: i32,
    offsets: &[(i32, i64)],
) {
    let Request::OffsetCommit(mut r) = admin_commit(group, "orders", offsets) else {
        panic!()
    };
    r.generation_id_or_member_epoch = generation;
    r.member_id = text(member);
    let Response::OffsetCommit(a) = w.ask(8, Request::OffsetCommit(r)).await else {
        panic!()
    };
    assert_eq!(a.topics[0].partitions[0].error_code, 0, "{a:?}");
}

/// A JoinGroup that waits for the group (a member joining a group that must rebalance): run it in a task.
pub async fn join_in_background(
    broker: &std::sync::Arc<kafka_broker::Broker<kafka_storage::fs::RealFs>>,
    group: &str,
    assignor: &str,
    topics: &[&str],
) {
    use kafka_auth::Principal;
    use kafka_broker::{Caller, Listener};
    let caller = Caller::new(Principal::console(), Some("127.0.0.1".parse().unwrap()));
    let listener = Listener {
        advertised_host: "127.0.0.1".into(),
        advertised_port: 1,
        client_host: "/127.0.0.1".into(),
        connection: 0,
    };
    let request = Request::JoinGroup(join_request(group, "", assignor, topics));
    let head = kafka_wire::header::RequestHead {
        key: request.api_key(),
        version: 3,
        correlation_id: 1,
        client_id: None,
    };
    let _ = broker.handle(&listener, &caller, &head, request).await;
}
