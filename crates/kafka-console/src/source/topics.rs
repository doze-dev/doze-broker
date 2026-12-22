//! What the Topics pages ask of the source: the list, a topic with its Messages and its Consumers, one record, the Live tail
//! page's looks.

use super::Live;
use crate::gather;
use crate::model::{ConsumersView, MessageQuery, MessagesView, RecordView, TopicHead, TopicsView};

/// What the Topics pages ask.
pub trait TopicPages {
    /// The topics whose name contains `filter`. `hint` names a state for the fixtures only (`none`).
    fn topics(
        &self,
        filter: &str,
        internal: bool,
        hint: Option<&str>,
    ) -> impl Future<Output = TopicsView> + Send;

    /// The clients the request recorder saw write to `topic`, newest first, at most three (none without a recorder).
    fn writers(&self, topic: &str) -> Vec<String>;

    /// A topic's Messages for `query`; `None` if there is no such topic.
    fn messages(
        &self,
        name: &str,
        query: MessageQuery,
        notes: Vec<String>,
    ) -> impl Future<Output = Option<MessagesView>> + Send;

    /// Where each partition of a topic ends, asked cheaply; `None` when that is not known (the fixtures, a topic that
    /// is gone), and the asker then reads the whole page.
    fn log_ends(&self, name: &str) -> impl Future<Output = Option<Vec<(i32, i64)>>> + Send {
        let _ = name;
        std::future::ready(None)
    }

    /// One look of a Live tail page's stream (`crate::tail`).
    fn tail_look(
        &self,
        f: &mut crate::tail::Follow,
    ) -> impl Future<Output = crate::tail::Looked> + Send;

    /// What every page of a topic says about it; `None` if there is no such topic.
    fn topic_head(&self, name: &str) -> impl Future<Output = Option<TopicHead>> + Send;

    /// One record; `None` if the topic, the partition or the record is not there.
    fn record(
        &self,
        name: &str,
        partition: i32,
        offset: i64,
    ) -> impl Future<Output = Option<RecordView>> + Send;

    /// The groups that have committed offsets on the topic, each with its lag on it; `None` if there is no such topic or the
    /// console may not describe it.
    fn consumers(&self, name: &str) -> impl Future<Output = Option<ConsumersView>> + Send;

    /// The address clients are told, for the commands the pages show.
    fn listen(&self) -> String;

    /// The fragments a page asks the stream to watch (none over a world that does not change).
    fn watching(&self, ids: &'static [&'static str]) -> &'static [&'static str];
}

impl TopicPages for Live {
    async fn topics(&self, filter: &str, internal: bool, _hint: Option<&str>) -> TopicsView {
        let mut view = gather::topics(&self.backend, filter, internal).await;
        if let Some(rec) = &self.recorder {
            let names: Vec<String> = view.rows.iter().map(|r| r.name.clone()).collect();
            let mut by = rec.writers(&names);
            for r in &mut view.rows {
                r.written_by = by.remove(&r.name).unwrap_or_default();
            }
        }
        view
    }

    fn writers(&self, topic: &str) -> Vec<String> {
        self.recorder.as_ref().map_or_else(Vec::new, |r| {
            r.writers(&[topic.to_owned()])
                .remove(topic)
                .unwrap_or_default()
        })
    }

    async fn messages(
        &self,
        name: &str,
        query: MessageQuery,
        notes: Vec<String>,
    ) -> Option<MessagesView> {
        gather::messages(&self.backend, name, query, notes).await
    }

    async fn log_ends(&self, name: &str) -> Option<Vec<(i32, i64)>> {
        gather::log_ends(&self.backend, name).await
    }

    async fn tail_look(&self, f: &mut crate::tail::Follow) -> crate::tail::Looked {
        gather::tail_look(&self.backend, f).await
    }

    async fn topic_head(&self, name: &str) -> Option<TopicHead> {
        gather::topic_head(&self.backend, name).await
    }

    async fn record(&self, name: &str, partition: i32, offset: i64) -> Option<RecordView> {
        gather::record(&self.backend, name, partition, offset).await
    }

    async fn consumers(&self, name: &str) -> Option<ConsumersView> {
        gather::consumers::consumers(&self.backend, name).await
    }

    fn listen(&self) -> String {
        self.facts.bootstrap()
    }

    fn watching(&self, ids: &'static [&'static str]) -> &'static [&'static str] {
        ids
    }
}
