use kafka_storage::sim::SimFs;
use kafka_wire::batch::build::{BatchBuilder, Rec};
use kafka_wire::batch::{Batch, TimestampType};
use kafka_wire::ids::{PartitionCount, TopicName};

use super::*;
use crate::Config;

/// A broker with a compacted topic that is due: one key, written often enough to finish several segments.
async fn due() -> (Broker<SimFs>, Arc<Topic>) {
    let broker = Broker::open(SimFs::new(), Config::new("/data".into())).unwrap();
    let config = [
        ("cleanup.policy", "compact"),
        ("segment.bytes", "1024"),
        ("min.cleanable.dirty.ratio", "0.01"),
    ];
    let config = config.map(|(k, v)| (k.to_owned(), v.to_owned())).into();
    let (name, one) = (TopicName::parse("c").unwrap(), PartitionCount::new(1));
    let topic = broker
        .meta
        .create_topic(&name, one.unwrap(), config, &Default::default())
        .unwrap();
    let id = PartitionId::new(0).unwrap();
    let partition = broker.partitions.get(&topic, id).await.unwrap();
    let rec = Rec {
        key: Some(b"k".to_vec()),
        value: Some(vec![b'v'; 100]),
        ..Rec::default()
    };
    for _ in 0..40 {
        let batch = BatchBuilder::from_records(1_000, std::slice::from_ref(&rec)).build();
        let (batch, now) = (Batch::parse(batch).unwrap(), TimestampMs::from_wire(1));
        let written = partition.submit(batch, now, TimestampType::Create, false);
        written.await.unwrap().await.unwrap().unwrap();
    }
    (broker, topic)
}

/// Two rounds of one partition would write the same files. The second waits until what the first made is in place.
#[tokio::test(start_paused = true)]
async fn a_round_waits_for_the_one_that_is_going() {
    let (broker, topic) = due().await;
    let cleaned = || {
        broker
            .log_notes
            .cleaner_of(topic.id, 0)
            .and_then(|n| n.last)
    };
    let going = broker.cleaning.lock().await;
    let round = broker.clean_logs();
    tokio::pin!(round);
    let waited = tokio::time::timeout(Duration::from_secs(60), &mut round).await;
    assert!(waited.is_err(), "it did not wait");
    assert_eq!(cleaned(), None);
    drop(going);
    round.await;
    assert!(cleaned().is_some_and(|round| round.replaced > 0));
}
