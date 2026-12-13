//! What the Groups pages ask of the source: the list, one group with its story, and the three writes with their dialogs.
//! Over a live broker each is protocol requests as the console's principal.

use super::Live;
use crate::gather::{self, DeleteGroupResult, OffsetDeleteResult, ResetResult};
use crate::model::{
    GroupDeleteView, GroupLagView, GroupStates, GroupsView, OffsetDeleteView, ResetView, StoryView,
};

/// What the Groups pages ask.
pub trait GroupPages {
    /// The groups whose id contains `filter`, in the state `state`. `hint` names a state for the fixtures only (`none`).
    fn groups(
        &self,
        filter: &str,
        state: &GroupStates,
        hint: Option<&str>,
    ) -> impl Future<Output = GroupsView> + Send;

    /// Every group id the broker lists (ListGroups, as the console's principal), by id: what the jump palette offers.
    fn group_names(&self) -> impl Future<Output = Vec<String>> + Send;

    /// One group with its lag; `None` if there is no such group or the console may not describe it.
    fn group(&self, id: &str, expiring: bool) -> impl Future<Output = Option<GroupLagView>> + Send;

    /// The story of group `id`; `None` if there is no such group or the console may not describe it.
    fn story(&self, id: &str) -> impl Future<Output = Option<StoryView>> + Send;

    /// The Reset dialog for a choice.
    fn reset_form(
        &self,
        id: &str,
        topic: &str,
        to: &str,
        value: &str,
    ) -> impl Future<Output = Option<ResetView>> + Send;

    /// Applies a reset.
    fn reset_offsets(
        &self,
        id: &str,
        topic: &str,
        to: &str,
        value: &str,
    ) -> impl Future<Output = ResetResult> + Send;

    /// The Delete-group dialog.
    fn delete_group_form(&self, id: &str) -> impl Future<Output = Option<GroupDeleteView>> + Send;

    /// Deletes a group.
    fn delete_group(&self, id: &str) -> impl Future<Output = DeleteGroupResult> + Send;

    /// The Delete-offsets dialog with `chosen` topics ticked.
    fn offset_delete_form(
        &self,
        id: &str,
        chosen: &[String],
    ) -> impl Future<Output = Option<OffsetDeleteView>> + Send;

    /// Forgets a group's commits on the topics named.
    fn offset_delete(
        &self,
        id: &str,
        chosen: &[String],
    ) -> impl Future<Output = OffsetDeleteResult> + Send;
}

impl GroupPages for Live {
    async fn groups(&self, filter: &str, state: &GroupStates, _hint: Option<&str>) -> GroupsView {
        gather::groups(&self.backend, filter, state).await
    }

    async fn group_names(&self) -> Vec<String> {
        gather::group::read::listed(&self.backend)
            .await
            .into_iter()
            .map(|g| g.id)
            .collect()
    }

    async fn group(&self, id: &str, expiring: bool) -> Option<GroupLagView> {
        gather::group(&self.backend, id, expiring).await
    }

    async fn story(&self, id: &str) -> Option<StoryView> {
        gather::story::story(&self.backend, id).await
    }

    async fn reset_form(&self, id: &str, topic: &str, to: &str, value: &str) -> Option<ResetView> {
        gather::reset_form(&self.backend, id, topic, to, value).await
    }

    async fn reset_offsets(&self, id: &str, topic: &str, to: &str, value: &str) -> ResetResult {
        gather::reset_offsets(&self.backend, id, topic, to, value).await
    }

    async fn delete_group_form(&self, id: &str) -> Option<GroupDeleteView> {
        gather::delete_group_form(&self.backend, id).await
    }

    async fn delete_group(&self, id: &str) -> DeleteGroupResult {
        gather::delete_group(&self.backend, id).await
    }

    async fn offset_delete_form(&self, id: &str, chosen: &[String]) -> Option<OffsetDeleteView> {
        gather::offset_delete_form(&self.backend, id, chosen).await
    }

    async fn offset_delete(&self, id: &str, chosen: &[String]) -> OffsetDeleteResult {
        gather::offset_delete(&self.backend, id, chosen).await
    }
}
