//! DeleteGroups.

use kafka_auth::authz::Operation;
use kafka_storage::fs::Fs;
use kafka_wire::ResponseError;
use kafka_wire::StrBytes;
use kafka_wire::ids::GroupId;
use kafka_wire::messages::delete_groups_response::DeletableGroupResult;
use kafka_wire::messages::{DeleteGroupsRequest, DeleteGroupsResponse};

use crate::groups::{Deleted, kafka_order};
use crate::{Broker, Caller, Outcome, blocking};

impl<F: Fs> Broker<F> {
    /// Deletes each group named, in the order Kafka answers: a group with members is refused, an empty one goes with
    /// its committed offsets, and one that is neither there nor has offsets is not found.
    ///
    /// A name asked twice is answered once, as Kafka de-duplicates the request first (KA:1431). The caller must be
    /// allowed to DELETE each group. Those it is not are answered GROUP_AUTHORIZATION_FAILED, after the rest.
    pub(crate) async fn delete_groups(
        &self,
        caller: &Caller,
        req: &DeleteGroupsRequest,
    ) -> Outcome {
        let guard = self.guard(caller);
        let mut resp = DeleteGroupsResponse::default();
        let mut asked: Vec<String> = Vec::new();
        let mut refused: Vec<String> = Vec::new();
        for g in &req.groups_names {
            let name = g.0.as_str();
            if asked.iter().chain(&refused).any(|n| n == name) {
                continue;
            }
            if guard.group(Operation::Delete, name) {
                asked.push(name.to_owned());
            } else {
                refused.push(name.to_owned());
            }
        }
        for name in kafka_order(&asked) {
            let mut result = DeletableGroupResult::default();
            result.group_id = kafka_wire::messages::GroupId(StrBytes::from_string(name.clone()));
            result.error_code = self.delete_group(&name).await.map_or(0, |e| e.code());
            resp.results.push(result);
        }
        for name in refused {
            let mut result = DeletableGroupResult::default();
            result.group_id = kafka_wire::messages::GroupId(StrBytes::from_string(name));
            result.error_code = ResponseError::GroupAuthorizationFailed.code();
            resp.results.push(result);
        }
        Outcome::Respond(kafka_wire::api::Response::DeleteGroups(resp))
    }

    /// Whether the group, with no member in memory, is recorded as having had members when the broker last stopped
    /// and their session has not run out since it started: they are presumed to be coming back, as the offsets
    /// retention presumes, and Kafka, which keeps its members across a restart, would refuse to delete the group.
    ///
    /// # Errors
    /// The group's record could not be read: whether it has members is not known, and it is not deleted.
    async fn members_presumed(&self, group: &GroupId) -> Result<bool, kafka_meta::MetaError> {
        let described = self.groups.describe(group).await;
        let members = crate::groups::members_of(described.as_ref());
        let life = blocking::run(|| self.meta.group_life(group))?;
        Ok(crate::retention::may_have_members(
            &members,
            life.as_ref(),
            kafka_wire::ids::TimestampMs::now().get(),
            self.started_ms,
        ))
    }

    pub(crate) async fn delete_group(&self, name: &str) -> Option<ResponseError> {
        // An id no group can have (the empty one, one too long) is not found, as Kafka 4.4.0 answers the empty one: its
        // coordinator looks it up like any other (`tools/wire-tail-oracle`, `delete-groups`).
        let Ok(group) = GroupId::parse(name) else {
            return Some(ResponseError::GroupIdNotFound);
        };
        match self.members_presumed(&group).await {
            Ok(false) => {}
            Ok(true) => return Some(ResponseError::NonEmptyGroup),
            Err(e) => {
                tracing::error!(group = %group, error = %e, "a group's record could not be read: it is not deleted");
                return Some(ResponseError::UnknownServerError);
            }
        }
        // Done with the registry held, so that a join cannot make the group again between the deleting and the forgetting.
        // The offsets open transactions staged for the group go first, as Kafka's deletion drops them (its tombstones
        // remove a group's pending transactional offsets, and a later commit marker finds none to apply): a transaction
        // committed after the deletion does not bring them back.
        let (outcome, cleaned) = self
            .groups
            .delete_with(&group, || async {
                // A group with offsets staged and nothing else is there, as Kafka holds it (as an empty group).
                let Ok(staged) = self.drop_staged_offsets(&group).await else {
                    // (Said by the transaction's store, which failed.)
                    return Err(None);
                };
                blocking::run(|| {
                    // A share group's share-partition states go with it (Kafka's DeleteShareGroupState).
                    let removed = self.meta.delete_group_offsets(&group)?
                        + self
                            .shares
                            .reset(&group, None, || self.meta.delete_share_states(&group, None))?;
                    let had_record = self.meta.group_life(&group)?.is_some();
                    self.meta.forget_group_life(&group)?;
                    Ok::<_, kafka_meta::MetaError>((removed + staged, had_record))
                })
                .map_err(Some)
            })
            .await;
        match (outcome, cleaned) {
            (Deleted::NotEmpty, _) | (_, None) => Some(ResponseError::NonEmptyGroup),
            (_, Some(Err(e))) => {
                if let Some(e) = e {
                    tracing::error!(%group, error = %e, "deleting a group's offsets failed");
                }
                Some(ResponseError::KafkaStorageError)
            }
            // Gone from memory, recorded as having had members (the broker has started since), or with offsets: it was
            // there.
            (outcome, Some(Ok((removed, had_record)))) => {
                (outcome != Deleted::Gone && !had_record && removed == 0)
                    .then_some(ResponseError::GroupIdNotFound)
            }
        }
    }
}
