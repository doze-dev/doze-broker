//! What the Data page asks of the source: the usage, what Empty topic will remove, and the three actions.

use kafka_broker::{DataRefusal, Emptied, EmptiedAll, Erased};

use super::Live;
use crate::gather;
use crate::model::{DataView, DiskAlarm, EmptyTopicView};

/// What Erase everything did: the broker's part, and the registry's (the subjects it removed, or why it could not).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErasedAll {
    pub broker: Erased,
    /// `None`: there is no registry. `Some(Err)`: the broker was erased and the registry refused.
    pub subjects: Option<Result<usize, String>>,
}

/// What the Data page asks.
pub trait DataPages {
    /// The Data page; `None` if the console may not describe the cluster.
    fn data(&self) -> impl Future<Output = Option<DataView>> + Send;

    /// The heads-up the latest look at the data directory called for, without looking again (the top bar asks on every
    /// page).
    fn disk_alarm(&self) -> Option<DiskAlarm>;

    /// What Empty topic will remove from `topic`; `None` if there is no such topic.
    fn empty_form(&self, topic: &str) -> impl Future<Output = Option<EmptyTopicView>> + Send;

    /// Empties `topic`; `Err` is the broker's refusal.
    fn empty_topic(&self, topic: &str)
    -> impl Future<Output = Result<Emptied, DataRefusal>> + Send;

    /// Empties every topic; the growth measured so far is let go. `Err` is the broker's refusal.
    fn empty_all(&self) -> impl Future<Output = Result<EmptiedAll, DataRefusal>> + Send;

    /// Erases the broker's topics, groups and transactional ids, then the registry's subjects. `Err` is the broker's
    /// refusal (the registry is not touched then).
    fn erase(&self) -> impl Future<Output = Result<ErasedAll, DataRefusal>> + Send;
}

impl DataPages for Live {
    async fn data(&self) -> Option<DataView> {
        let subjects = self
            .schemas
            .registry()
            .map(|r| r.subjects("", false, false).len());
        gather::data::view(&self.backend, &self.growth, subjects).await
    }

    fn disk_alarm(&self) -> Option<DiskAlarm> {
        self.growth.alarm()
    }

    async fn empty_form(&self, topic: &str) -> Option<EmptyTopicView> {
        gather::data::empty_form(&self.backend, topic).await
    }

    async fn empty_topic(&self, topic: &str) -> Result<Emptied, DataRefusal> {
        self.backend.empty_topic(topic).await
    }

    async fn empty_all(&self) -> Result<EmptiedAll, DataRefusal> {
        let done = self.backend.empty_topics().await;
        self.growth.forget();
        done
    }

    async fn erase(&self) -> Result<ErasedAll, DataRefusal> {
        let done = self.backend.erase_everything().await;
        self.growth.forget();
        let broker = done?;
        let subjects = self
            .schemas
            .registry()
            .map(|r| r.erase().map(|e| e.subjects).map_err(|e| e.to_string()));
        Ok(ErasedAll { broker, subjects })
    }
}
