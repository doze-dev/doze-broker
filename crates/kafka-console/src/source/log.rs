//! What the Log and Producers pages ask of the source: the broker's facts about a partition's log, DescribeProducers'
//! neighbours and the transactions.

use super::Live;
use crate::gather;
use crate::model::{LogView, ProducersView, TxnView};

/// What the Log and Producers pages ask.
pub trait LogPages {
    /// The Log page of a partition; `None` if there is no such topic.
    fn log(&self, topic: &str, partition: i32) -> impl Future<Output = Option<LogView>> + Send;

    /// The Producers page of a partition; `None` if there is no such topic.
    fn producers(
        &self,
        topic: &str,
        partition: i32,
        opened: Vec<i64>,
    ) -> impl Future<Output = Option<ProducersView>> + Send;

    /// The page of one transaction; `None` if the topic or the transaction is not there.
    fn txn(&self, topic: &str, id: &str) -> impl Future<Output = Option<TxnView>> + Send;

    /// The clients the tape saw stage writes in transaction `txn` of `producer` (id, epoch) since `since_ms`; `None`
    /// without a recorder.
    fn staged(&self, txn: &str, producer: (i64, i16), since_ms: i64) -> Option<Vec<String>>;
}

impl LogPages for Live {
    async fn log(&self, topic: &str, partition: i32) -> Option<LogView> {
        gather::log_view(&self.backend, topic, partition).await
    }

    async fn producers(
        &self,
        topic: &str,
        partition: i32,
        opened: Vec<i64>,
    ) -> Option<ProducersView> {
        let mut v = gather::producers_view(&self.backend, topic, partition, opened).await?;
        if let Some(r) = &self.recorder {
            let ids: Vec<i64> = v.producers.iter().map(|p| p.id).collect();
            let mut seen = r.seen_as(&ids);
            let mut epochs = r.epochs(&ids);
            for p in &mut v.producers {
                p.seen_as = seen.remove(&p.id).unwrap_or_default();
                p.epochs = epochs.remove(&p.id).unwrap_or_default();
            }
            for a in &mut v.aborted {
                a.by = a.at_ms.and_then(|at| r.abort_by(a.producer, at));
            }
        }
        Some(v)
    }

    async fn txn(&self, topic: &str, id: &str) -> Option<TxnView> {
        gather::txn_view(&self.backend, topic, id).await
    }

    fn staged(&self, txn: &str, producer: (i64, i16), since_ms: i64) -> Option<Vec<String>> {
        self.recorder
            .as_ref()
            .map(|r| r.staged(txn, producer, since_ms))
    }
}
