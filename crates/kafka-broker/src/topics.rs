//! A topic's life, on disk and in the registry together.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use kafka_meta::{MetaError, Topic};
use kafka_storage::fs::Fs;
use kafka_storage::topic_dirs;
use kafka_wire::ids::{PartitionCount, TopicName};
use tracing::warn;

use crate::{Broker, BrokerError, blocking};

impl<F: Fs> Broker<F> {
    /// Makes a topic's partition directories and then registers it, so that it is there after a restart even if nothing is
    /// ever produced to it. The directories are cleared and made after the registry has found the name free and before
    /// the topic is seen by anyone (`MetaStore::create_topic_with`): a Produce or a fetch cannot open one of its partitions
    /// while the directories are being cleared, which would hand its files to the clearing. A write of the registry that
    /// fails takes the directories back, so a failure leaves nothing.
    ///
    /// The caller holds `topic_admin`, so no delete of the same name runs meanwhile.
    ///
    /// # Errors
    /// The topic exists or collides with one (nothing is touched), or a write failed (nothing is left).
    pub(crate) fn make_topic(
        &self,
        name: &TopicName,
        partitions: PartitionCount,
        config: BTreeMap<String, String>,
        beside: &HashSet<TopicName>,
    ) -> Result<Arc<Topic>, BrokerError> {
        let data = &self.config.data_dir;
        let mut touched = false;
        let made = self
            .meta
            .create_topic_with(name, partitions, config, beside, || {
                touched = true;
                self.clear_stray_dirs(name);
                topic_dirs::create_partition_dirs(&self.fs, data, name, partitions)
                    .map_err(BrokerError::from)
            });
        if made.is_err()
            && touched
            && let Err(undo) = topic_dirs::remove_topic_dirs(&self.fs, data, name, partitions)
        {
            warn!(topic = %name, error = %undo, "taking back the partition directories failed");
        }
        made
    }

    /// Removes the partition directories of `name` left on disk by no topic. Run only once the registry has found the
    /// name free (a lost metadata database leaves them): a new topic adopting one would be handed old records.
    fn clear_stray_dirs(&self, name: &TopicName) {
        match topic_dirs::remove_stray_dirs(&self.fs, &self.config.data_dir, name) {
            Ok(0) => {}
            Ok(n) => {
                warn!(topic = %name, directories = n, "removed leftover partition directories that belonged to no topic")
            }
            Err(e) => {
                warn!(topic = %name, error = %e, "could not clear leftover partition directories")
            }
        }
    }

    /// Deletes a topic: the registry first, so that nothing new opens its partitions; then the open ones finish and
    /// close; then its share-partitions in memory go (their records went with the topic's) and its files are removed.
    /// The one sequence DeleteTopics and Erase both run; the caller holds `topic_admin` and tells the fetches and the
    /// groups that the topics changed (once, after every topic it deletes).
    ///
    /// # Errors
    /// The registry could not be written: nothing was deleted. `Ok(false)`: there was no such topic.
    pub(crate) async fn retire_topic(&self, topic: &Topic) -> Result<bool, MetaError> {
        if blocking::run(|| self.meta.delete_topic(&topic.name))?.is_none() {
            return Ok(false);
        }
        self.partitions.close_topic(topic.id).await;
        self.shares.forget_topic(topic.id.to_uuid());
        blocking::run(|| self.clear_topic_data(topic));
        Ok(true)
    }

    /// Removes a topic's partition directories with everything in them. A failure is logged and not reported: the
    /// topic is already gone from the registry, and what is left is out of anyone's reach (a topic of the same
    /// name later clears it).
    fn clear_topic_data(&self, topic: &Topic) {
        let cleared = topic_dirs::remove_topic_dirs(
            &self.fs,
            &self.config.data_dir,
            &topic.name,
            topic.partitions,
        );
        if let Err(e) = cleared {
            warn!(topic = %topic.name, error = %e, "removing a deleted topic's partitions failed");
        }
    }
}

#[cfg(test)]
mod tests;
