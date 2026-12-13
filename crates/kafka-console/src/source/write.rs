//! What the topic writes ask of the source: the live broker (a protocol request through `Broker::handle`, as the console's
//! principal).

use super::Live;
use crate::empty_records::{EmptyRecordsView, EmptyResult};
use crate::gather::{self, AddResult, DeleteResult, RecordsResult};
use crate::model::{
    AddView, CreateResult, CreateView, DeleteRecordsView, DeleteView, Draft, ProduceInput,
    ProduceResult, ProduceView, Step,
};

/// What the topic write dialogs ask.
pub trait WritePages {
    /// A form nobody has touched: the broker's default partition count, the event log's values.
    fn fresh_draft(&self) -> Draft;

    /// The Create-topic form at `wanted` (or the step an error sends it back to).
    fn create_form(&self, draft: Draft, wanted: Step) -> impl Future<Output = CreateView> + Send;

    /// Makes the topic, or with `validate_only` runs the checks and makes nothing.
    fn create_topic(
        &self,
        draft: Draft,
        validate_only: bool,
    ) -> impl Future<Output = CreateResult> + Send;

    /// The Produce dialog for a topic; `None` if there is no such topic.
    fn produce_form(
        &self,
        topic: &str,
        input: &ProduceInput,
    ) -> impl Future<Output = Option<ProduceView>> + Send;

    /// Writes one record.
    fn produce(
        &self,
        topic: &str,
        input: &ProduceInput,
    ) -> impl Future<Output = ProduceResult> + Send;

    /// The Add-partitions dialog for a topic; `None` if there is no such topic.
    fn add_form(
        &self,
        topic: &str,
        count: Option<&str>,
    ) -> impl Future<Output = Option<AddView>> + Send;

    /// Raises the topic to `count` partitions.
    fn add_partitions(&self, topic: &str, count: &str) -> impl Future<Output = AddResult> + Send;

    /// The Delete-records dialog for a partition; `None` if the topic or the partition is not there.
    fn delete_records_form(
        &self,
        topic: &str,
        partition: i32,
        offset: Option<&str>,
    ) -> impl Future<Output = Option<DeleteRecordsView>> + Send;

    /// Moves a partition's log start to `offset`.
    fn delete_records(
        &self,
        topic: &str,
        partition: i32,
        offset: &str,
    ) -> impl Future<Output = RecordsResult> + Send;

    /// The topic page's Empty dialog; `None` if there is no such topic (or no log to read, as over the fixtures).
    fn empty_records_form(
        &self,
        topic: &str,
    ) -> impl Future<Output = Option<EmptyRecordsView>> + Send;

    /// Empties `topic` (every partition to its high watermark) when `confirm` is its name; then moves `groups` to the new
    /// start.
    fn empty_records(
        &self,
        topic: &str,
        confirm: &str,
        groups: &[String],
    ) -> impl Future<Output = EmptyResult> + Send;

    /// The Delete-topic dialog; `None` if there is no such topic.
    fn delete_form(
        &self,
        topic: &str,
        typed: &str,
    ) -> impl Future<Output = Option<DeleteView>> + Send;

    /// Deletes the topic if `typed` is its name.
    fn delete_topic(&self, topic: &str, typed: &str) -> impl Future<Output = DeleteResult> + Send;
}

impl WritePages for Live {
    fn fresh_draft(&self) -> Draft {
        Draft::fresh(self.backend.limits().map_or(1, |x| x.default_partitions))
    }

    async fn create_form(&self, draft: Draft, wanted: Step) -> CreateView {
        let inputs = gather::create_inputs(&self.backend, &self.facts.bootstrap()).await;
        gather::landing_view(draft, wanted, &inputs)
    }

    async fn create_topic(&self, draft: Draft, validate_only: bool) -> CreateResult {
        gather::create(&self.backend, draft, validate_only, &self.facts.bootstrap()).await
    }

    async fn produce_form(&self, topic: &str, input: &ProduceInput) -> Option<ProduceView> {
        gather::produce_form(&self.backend, topic, input).await
    }

    async fn produce(&self, topic: &str, input: &ProduceInput) -> ProduceResult {
        gather::produce(&self.backend, topic, input).await
    }

    async fn add_form(&self, topic: &str, count: Option<&str>) -> Option<AddView> {
        gather::add_form(&self.backend, topic, count).await
    }

    async fn add_partitions(&self, topic: &str, count: &str) -> AddResult {
        gather::add(&self.backend, topic, count).await
    }

    async fn delete_records_form(
        &self,
        topic: &str,
        partition: i32,
        offset: Option<&str>,
    ) -> Option<DeleteRecordsView> {
        gather::delete_records_form(&self.backend, topic, partition, offset).await
    }

    async fn delete_records(&self, topic: &str, partition: i32, offset: &str) -> RecordsResult {
        gather::delete_records(&self.backend, topic, partition, offset).await
    }

    async fn empty_records_form(&self, topic: &str) -> Option<EmptyRecordsView> {
        gather::empty_records_form(&self.backend, topic).await
    }

    async fn empty_records(&self, topic: &str, confirm: &str, groups: &[String]) -> EmptyResult {
        gather::empty_records(&self.backend, topic, confirm, groups).await
    }

    async fn delete_form(&self, topic: &str, typed: &str) -> Option<DeleteView> {
        gather::delete_form(&self.backend, topic, typed).await
    }

    async fn delete_topic(&self, topic: &str, typed: &str) -> DeleteResult {
        gather::delete(&self.backend, topic, typed).await
    }
}
