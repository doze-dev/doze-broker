//! Telling the open partitions that their topic's config, or the broker's defaults, have changed.
//!
//! Each change is a round, counted. A partition is sent its topic's config as the registry holds it after the round
//! began, with the round's number; the writer takes a config only from a round at least as new as the one it has, so two
//! senders that arrive out of order cannot leave the older config in force. A partition still being opened when a round
//! begins is not waited for: it read the round before it read its config, and [`Partitions::catch_up`] sends it the
//! newer one once it is open.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use kafka_storage::fs::Fs;
use kafka_wire::ids::TopicId;

use super::{Partition, Partitions};

impl<F: Fs> Partitions<F> {
    /// Hands the open partitions of `only` (or of every topic) their topic's present config, which they judge appends by
    /// from then on. The caller has stored the change first (the topic's configs, or the broker's defaults).
    pub(crate) async fn reconfigure(&self, only: Option<TopicId>) {
        let round = self.config_round.fetch_add(1, Ordering::SeqCst) + 1;
        let open: Vec<(TopicId, Arc<Partition<F>>)> = self
            .registry()
            .open
            .iter()
            .filter(|((id, _), _)| only.is_none_or(|o| o == *id))
            .filter_map(|((id, _), e)| Some((*id, Arc::clone(e.slot.get()?))))
            .collect();
        for (topic, partition) in open {
            if let Some(config) = self.config_now(topic) {
                partition.configure(config, round).await;
            }
        }
    }

    /// Sends a partition just opened the config of a round that began while it was opening, if one did.
    pub(super) async fn catch_up(&self, topic: TopicId, partition: &Partition<F>) {
        let round = self.config_round.load(Ordering::SeqCst);
        if partition.config_round() < round
            && let Some(config) = self.config_now(topic)
        {
            partition.configure(config, round).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use kafka_storage::sim::SimFs;
    use kafka_wire::batch::build::BatchBuilder;
    use kafka_wire::batch::{Batch, TimestampType};
    use kafka_wire::ids::{PartitionId, TimestampMs};

    use super::*;
    use crate::partitions::Partition;
    use crate::partitions::registry::Slot;
    use crate::partitions::tests::setup_full;

    async fn write(p: &Partition<SimFs>) {
        let batch = Batch::parse(BatchBuilder::new().records(2).build()).unwrap();
        let pending = p
            .submit(
                batch,
                TimestampMs::from_wire(1),
                TimestampType::Create,
                true,
            )
            .await
            .unwrap();
        pending.await.unwrap().unwrap();
    }

    fn one_byte_segments() -> BTreeMap<String, String> {
        BTreeMap::from([("segment.bytes".to_owned(), "1".to_owned())])
    }

    /// A segment of one byte holds one batch: more than one segment after four writes is the new config in force.
    async fn takes_the_new_config(p: &Partition<SimFs>) -> bool {
        for _ in 0..4 {
            write(p).await;
        }
        p.reader().segment_count() > 1
    }

    /// A partition opened through a copy of its topic read before an AlterConfigs stored the change opens with the
    /// change: its config is the registry's now, not the copy's.
    #[tokio::test]
    async fn a_partition_opens_with_its_topics_config_as_stored_not_as_the_caller_read_it() {
        let (partitions, before, meta, _) = setup_full(|_| {}, 1);
        meta.update_topic(&before.name, |t| t.with_config(one_byte_segments()))
            .unwrap()
            .unwrap();
        let open = partitions
            .get(&before, PartitionId::new(0).unwrap())
            .await
            .unwrap();
        assert!(takes_the_new_config(&open).await);
    }

    /// A partition whose open is under way when its topic's config changes is given the change when it is next asked
    /// for, however long the open took: nothing gives up on it. (It used to be waited for a second, then left with the
    /// config it read before the change.)
    #[tokio::test(start_paused = true)]
    async fn a_change_made_while_a_partition_opens_reaches_it_however_long_the_open_takes() {
        let (partitions, topic, meta, _) = setup_full(|_| {}, 1);
        let id = PartitionId::new(0).unwrap();
        let open = partitions.get(&topic, id).await.unwrap();
        // As it stands while its open is under way: its place is in the registry, and empty.
        let slot: Slot<SimFs> = Slot::default();
        partitions
            .registry()
            .open
            .get_mut(&(topic.id, id))
            .unwrap()
            .slot = Arc::clone(&slot);
        meta.update_topic(&topic.name, |t| t.with_config(one_byte_segments()))
            .unwrap()
            .unwrap();
        let finish = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            slot.set(Arc::clone(&open)).ok().unwrap();
        };
        tokio::join!(partitions.reconfigure(Some(topic.id)), finish);
        let asked = partitions.get(&topic, id).await.unwrap();
        assert!(takes_the_new_config(&asked).await);
    }

    /// Two configs that reach a writer out of the order they were read in: the newer round's stays in force.
    #[tokio::test]
    async fn an_older_rounds_config_arriving_late_does_not_replace_a_newer_one() {
        let (partitions, topic, ..) = setup_full(|_| {}, 1);
        let open = partitions
            .get(&topic, PartitionId::new(0).unwrap())
            .await
            .unwrap();
        let defaults = partitions.defaults.get();
        let newer = crate::topic_config::log_config(&defaults, &one_byte_segments());
        let older = crate::topic_config::log_config(&defaults, &BTreeMap::new());
        assert!(open.configure(newer, 2).await);
        assert!(open.configure(older, 1).await);
        assert!(takes_the_new_config(&open).await);
        assert_eq!(open.config_round(), 2);
    }

    /// A round for one topic leaves the others' partitions alone, and repeating a round changes nothing.
    #[tokio::test]
    async fn a_round_reaches_its_topics_open_partitions_and_a_repeat_is_harmless() {
        let (partitions, topic, meta, _) = setup_full(|_| {}, 2);
        let (p0, p1) = (PartitionId::new(0).unwrap(), PartitionId::new(1).unwrap());
        let a = partitions.get(&topic, p0).await.unwrap();
        meta.update_topic(&topic.name, |t| t.with_config(one_byte_segments()))
            .unwrap()
            .unwrap();
        partitions.reconfigure(Some(topic.id)).await;
        partitions.reconfigure(Some(topic.id)).await;
        assert_eq!(a.config_round(), 2);
        assert!(takes_the_new_config(&a).await);
        // Not open during the rounds: opened with the stored config.
        let b = partitions.get(&topic, p1).await.unwrap();
        assert!(takes_the_new_config(&b).await);
    }
}
