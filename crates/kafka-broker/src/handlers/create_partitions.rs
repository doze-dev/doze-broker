//! CreatePartitions: gives a topic more partitions (source: `ControllerApis.createPartitions`,
//! `ReplicationControlManager.createPartitions`, `validateManualPartitionAssignment`).

use kafka_wire::ids::TimestampMs;
use std::collections::HashMap;

use kafka_auth::authz::Operation;
use kafka_meta::Topic;
use kafka_storage::fs::Fs;
use kafka_storage::topic_dirs;
use kafka_wire::ResponseError as E;
use kafka_wire::StrBytes;
use kafka_wire::api::Response;
use kafka_wire::ids::{PartitionCount, TopicName};
use kafka_wire::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_wire::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_wire::messages::{CreatePartitionsRequest, CreatePartitionsResponse};
use tracing::warn;

use crate::quotas::Mutations;
use crate::refusal::Refusal;
use crate::{Broker, Caller, Outcome, blocking};

impl<F: Fs> Broker<F> {
    /// Each topic named is answered once: a name listed twice is refused (both entries), first in the answer; the rest
    /// follow in the order asked, a refusal of one not stopping the others.
    ///
    /// The caller must be allowed to ALTER each topic, asked after the duplicates are set aside and before the topic is
    /// looked for (an absent topic is TOPIC_AUTHORIZATION_FAILED, not UNKNOWN_TOPIC_OR_PARTITION, to a caller that may
    /// not alter it). The topics refused are answered
    /// after the duplicates and before the rest, with no message (`ControllerApis.createPartitions`).
    ///
    /// The partitions a topic would gain are counted against the caller's controller mutation quota once their number has
    /// been checked, before the assignments are (`ReplicationControlManager.createPartitions`).
    pub(crate) async fn create_partitions(
        &self,
        caller: &Caller,
        req: &CreatePartitionsRequest,
        mutations: &mut Mutations<'_>,
    ) -> Outcome {
        let _one_change_at_a_time = self.topic_admin.lock().await;
        let mut count: HashMap<&str, usize> = HashMap::new();
        for t in &req.topics {
            *count.entry(t.name.0.as_str()).or_default() += 1;
        }
        let mut resp = CreatePartitionsResponse::default();
        let mut answered = std::collections::HashSet::new();
        for t in &req.topics {
            let raw = t.name.0.as_str();
            if count.get(raw).copied().unwrap_or(0) > 1 && answered.insert(raw) {
                let dup = Refusal::new(E::InvalidRequest, "Duplicate topic name.");
                resp.results.push(answer(t, Err(dup)));
            }
        }
        let single = req
            .topics
            .iter()
            .filter(|t| count.get(t.name.0.as_str()).copied().unwrap_or(0) <= 1);
        let (permitted, refused): (Vec<_>, Vec<_>) =
            single.partition(|t| self.topic_allows(caller, &t.name.0, Operation::Alter));
        for t in refused {
            let denied = Refusal::bare(E::TopicAuthorizationFailed);
            resp.results.push(answer(t, Err(denied)));
        }
        let mut grown = false;
        for t in permitted {
            let done = blocking::run(|| self.grow(t, req.validate_only, mutations));
            grown |= matches!(done, Ok(true));
            resp.results.push(answer(t, done.map(|_| ())));
        }
        if grown {
            // A consumer group that subscribes to the topic is waiting to be given the new partitions.
            self.groups.topics_changed().await;
        }
        Outcome::Respond(Response::CreatePartitions(resp))
    }

    /// Gives one topic its new partitions. `Ok(true)` if it now has more, `Ok(false)` if it only could.
    fn grow(
        &self,
        t: &CreatePartitionsTopic,
        validate_only: bool,
        mutations: &mut Mutations<'_>,
    ) -> Result<bool, Refusal> {
        // Kafka 1.1 and 2.8 say which topic (ZooKeeper's `AdminManager.createPartitions`); the controller (3 and 4) nothing.
        let unknown = (self.config.kafka_major.get() <= 2)
            .then(|| format!("The topic '{}' does not exist.", t.name.0));
        let topic = TopicName::parse(&t.name.0)
            .ok()
            .and_then(|n| self.meta.topic(&n))
            .ok_or(Refusal {
                code: E::UnknownTopicOrPartition,
                message: unknown,
            })?;
        let have = topic.partitions.get();
        if t.count == have {
            return Err(Refusal::new(
                E::InvalidPartitions,
                format!("Topic already has {have} partition(s)."),
            ));
        }
        if t.count < have {
            return Err(Refusal::new(
                E::InvalidPartitions,
                format!(
                    "The topic {} currently has {have} partition(s); {} would not be an increase.",
                    t.name.0, t.count
                ),
            ));
        }
        let additional = t.count - have;
        if let Some(assignments) = &t.assignments
            && usize::try_from(additional).ok() != Some(assignments.len())
        {
            return Err(Refusal::new(
                E::InvalidReplicaAssignment,
                format!(
                    "Attempted to add {additional} additional partition(s), but only {} assignment(s) were specified.",
                    assignments.len()
                ),
            ));
        }
        let limit = self.config.max_partitions;
        if t.count > limit {
            return Err(Refusal::new(
                E::InvalidPartitions,
                format!(
                    "{} partitions is above this broker's limit of {limit} (--max-partitions)",
                    t.count
                ),
            ));
        }
        mutations
            .record(additional, TimestampMs::now().get())
            // No message: Kafka's is the error's own, which `ApiError.fromThrowable` leaves out.
            .map_err(|_| Refusal::bare(E::ThrottlingQuotaExceeded))?;
        for a in t.assignments.iter().flatten() {
            self.check_assignment(&a.broker_ids.iter().map(|b| b.0).collect::<Vec<_>>())?;
        }
        if validate_only {
            return Ok(false);
        }
        let count = PartitionCount::new(t.count).ok_or(Refusal::bare(E::InvalidPartitions))?;
        self.add_partitions(&topic, count)?;
        Ok(true)
    }

    /// A manual assignment of one new partition: Kafka's checks, on a cluster of this one broker, whose partitions each
    /// have one replica.
    fn check_assignment(&self, brokers: &[i32]) -> Result<(), Refusal> {
        let bad = |m: String| Refusal::new(E::InvalidReplicaAssignment, m);
        if brokers.is_empty() {
            return Err(bad(
                "The manual partition assignment includes an empty replica list.".to_owned(),
            ));
        }
        let mut sorted = brokers.to_vec();
        sorted.sort_unstable();
        let mut previous = None;
        for b in &sorted {
            if *b != self.config.node_id {
                return Err(bad(format!(
                    "The manual partition assignment includes broker {b}, but no such broker is registered."
                )));
            }
            if previous == Some(*b) {
                return Err(bad(format!(
                    "The manual partition assignment includes the broker {b} more than once."
                )));
            }
            previous = Some(*b);
        }
        if sorted.len() != 1 {
            return Err(bad(format!(
                "The manual partition assignment includes a partition with {} replica(s), but this is not consistent with previous partitions, which have 1 replica(s).",
                sorted.len()
            )));
        }
        Ok(())
    }

    /// Makes the new partitions' directories (and flushes them), then records the new count. The directories come first:
    /// a stop between the two leaves empty directories no topic has yet, which the next attempt reuses; the other
    /// way round it would leave a topic with partitions that have no place on disk.
    fn add_partitions(&self, topic: &Topic, count: PartitionCount) -> Result<(), Refusal> {
        let data = &self.config.data_dir;
        let from = usize::try_from(topic.partitions.get()).unwrap_or(0);
        let storage = |e: &dyn std::fmt::Display| {
            warn!(topic = %topic.name, error = %e, "could not add partitions");
            Refusal::new(E::KafkaStorageError, "The partitions could not be made.")
        };
        // The registry has no such partitions, so what is in their place is nobody's.
        self.clear_the_way(&topic.name, from)
            .map_err(|e| storage(&e))?;
        let undo = || {
            if let Err(e) =
                topic_dirs::remove_partition_dirs_from(&self.fs, data, &topic.name, from, count)
            {
                warn!(topic = %topic.name, error = %e, "taking back the new partition directories failed");
            }
        };
        if let Err(e) =
            topic_dirs::create_partition_dirs_from(&self.fs, data, &topic.name, from, count)
        {
            undo();
            return Err(storage(&e));
        }
        let updated = self
            .meta
            .update_topic(&topic.name, |t| t.with_partitions(count));
        match updated {
            Ok(Some(_)) => Ok(()),
            Ok(None) => {
                undo();
                Err(Refusal::bare(E::UnknownTopicOrPartition))
            }
            Err(e) => {
                undo();
                Err(storage(&e))
            }
        }
    }
}

fn answer(t: &CreatePartitionsTopic, result: Result<(), Refusal>) -> CreatePartitionsTopicResult {
    let mut r = CreatePartitionsTopicResult::default();
    r.name = t.name.clone();
    if let Err(refusal) = result {
        r.error_code = refusal.code.code();
        r.error_message = refusal.message.map(StrBytes::from_string);
    }
    r
}

#[cfg(test)]
mod tests;
