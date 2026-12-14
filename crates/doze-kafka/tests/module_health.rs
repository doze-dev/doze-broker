//! The broker's health report, read as the core reads it (doze-module-test's reader on the plan's `notify` channel): a
//! booted broker says nothing while it is well; a partition that cannot record its first transaction (its directory
//! made read-only, so the write fails as a full or failing disk would) is one `partition_offline` condition; the same
//! partition failing again changes nothing; deleting its topic clears it.
//!
//! Unix only: it takes a directory's write permission away. Run as root, which ignores that, it is skipped.
#![cfg(all(feature = "module", feature = "console", unix))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod module_support;

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use doze_module_proto::msg::health::{Condition, Fix, Level};
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, ApiKey, DeleteTopicsRequest,
    DeleteTopicsResponse, InitProducerIdRequest, InitProducerIdResponse, ProduceRequest,
    ProduceResponse, ProducerId, TopicName, TransactionalId,
};
use kafka_wire::batch::build::BatchBuilder;
use module_support::{backend, graceful, harness, kafka_call, name};

const WAIT: Duration = Duration::from_secs(20);

fn offline(c: &[Condition]) -> Vec<&Condition> {
    c.iter().filter(|c| c.id == "partition_offline").collect()
}

/// A Produce (v9, acks=all) of one batch to `topic`-`partition`; the partition's error code.
fn produce(addr: &str, txn: Option<&str>, (topic, partition): (&str, i32), batch: Bytes) -> i16 {
    let mut p = PartitionProduceData::default();
    p.index = partition;
    p.records = Some(batch);
    let mut t = TopicProduceData::default();
    t.name = TopicName(name(topic));
    t.partition_data.push(p);
    let mut q = ProduceRequest::default();
    q.transactional_id = txn.map(|id| TransactionalId(name(id)));
    q.acks = -1;
    q.timeout_ms = 10_000;
    q.topic_data.push(t);
    let a: ProduceResponse = kafka_call(addr, ApiKey::Produce, 9, &q);
    a.responses[0].partition_responses[0].error_code
}

/// A transactional batch to `topic`-`partition` from a new producer of transactional id `id`; its error code.
fn produce_in_txn(addr: &str, id: &str, at: (&str, i32), seq: i32) -> i16 {
    let mut init = InitProducerIdRequest::default();
    init.transactional_id = Some(TransactionalId(name(id)));
    init.transaction_timeout_ms = 60_000;
    let pid: InitProducerIdResponse = kafka_call(addr, ApiKey::InitProducerId, 4, &init);
    assert_eq!(pid.error_code, 0);
    let mut topic = AddPartitionsToTxnTopic::default();
    topic.name = TopicName(name(at.0));
    topic.partitions = vec![at.1];
    let mut add = AddPartitionsToTxnRequest::default();
    add.v3_and_below_transactional_id = TransactionalId(name(id));
    add.v3_and_below_producer_id = pid.producer_id;
    add.v3_and_below_producer_epoch = pid.producer_epoch;
    add.v3_and_below_topics.push(topic);
    let added: AddPartitionsToTxnResponse = kafka_call(addr, ApiKey::AddPartitionsToTxn, 3, &add);
    assert_eq!(
        added.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );
    let ProducerId(producer) = pid.producer_id;
    let batch = BatchBuilder::new()
        .records(1)
        .attributes(0x10)
        .producer(producer, pid.producer_epoch, seq)
        .build();
    produce(addr, Some(id), at, batch)
}

fn set_writable(dir: &Path, writable: bool) {
    let mode = if writable { 0o755 } else { 0o555 };
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Whether this process can make a file in `dir` (root can, whatever its mode).
fn can_write_in(dir: &Path) -> bool {
    let probe = dir.join("probe");
    let made = std::fs::write(&probe, b"").is_ok();
    std::fs::remove_file(&probe).ok();
    made
}

#[tokio::test(flavor = "current_thread")]
async fn a_partition_that_goes_offline_is_one_condition_and_its_deleted_topic_clears_it() {
    let b = harness().boot_example().await.unwrap();
    let addr = backend(&b);
    // Well: the channel is there and nothing is said.
    assert!(b.health().now().is_empty());
    // Open orders-0 with a plain write, then take its directory's write permission away.
    assert_eq!(
        produce(
            &addr,
            None,
            ("orders", 0),
            BatchBuilder::new().records(1).build()
        ),
        0
    );
    let dir = Path::new(&b.instance.data_dir).join("orders-0");
    set_writable(&dir, false);
    if can_write_in(&dir) {
        set_writable(&dir, true);
        kafka_wire::testing::skip("running as root: a read-only directory is still written");
        return;
    }
    // The first transactional batch must first record that the log holds transactions: that write fails, and the
    // partition goes offline.
    assert_ne!(produce_in_txn(&addr, "t1", ("orders", 0), 0), 0);
    let now = b
        .health()
        .wait(|c| !offline(c).is_empty(), WAIT)
        .await
        .unwrap();
    let c = offline(&now)[0];
    assert_eq!(now.len(), 1, "{now:?}");
    assert_eq!(c.level, Some(Level::Bad));
    assert_eq!(c.title, "1 partition is offline");
    assert!(
        c.detail
            .starts_with("orders-0: recording that the log holds transactions: "),
        "{}",
        c.detail
    );
    assert_eq!(c.fix, Some(Fix::Restart));
    // The same partition refusing again, and the other partitions writing, change nothing.
    assert_ne!(
        produce(
            &addr,
            None,
            ("orders", 0),
            BatchBuilder::new().records(1).build()
        ),
        0
    );
    assert_eq!(
        produce(
            &addr,
            None,
            ("orders", 1),
            BatchBuilder::new().records(1).build()
        ),
        0
    );
    tokio::time::sleep(doze_module::health::SETTLE * 2).await;
    assert_eq!(b.health().now(), now);
    // The topic goes, and with its writer the condition.
    set_writable(&dir, true);
    let mut del = DeleteTopicsRequest::default();
    del.topic_names = vec![TopicName(name("orders"))];
    del.timeout_ms = 10_000;
    let gone: DeleteTopicsResponse = kafka_call(&addr, ApiKey::DeleteTopics, 5, &del);
    assert_eq!(gone.responses[0].error_code, 0);
    let after = b
        .health()
        .wait(<[Condition]>::is_empty, WAIT)
        .await
        .unwrap();
    assert!(after.is_empty());
    graceful(&b.stop(Duration::from_secs(10)).await);
}
