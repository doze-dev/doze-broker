//! The Messages tail of the Topics API: server-sent events, server-paced, resumable.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, StreamExt};
use serde::Serialize;

use super::{fields, no_topic, valid};
use crate::api::error;
use crate::http::form::get as field;
use crate::http::state::Shared;
use crate::model::{MessageQuery, RecordRow};
use crate::source::Source;

/// The most records a Messages tail looks at in one look.
pub(crate) const TAIL_WINDOW: usize = crate::tail::stream::MESSAGES_WINDOW;

/// One event of the Messages tail: the rows a look found that the page did not have, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct TailRows {
    pub rows: Vec<RecordRow>,
}

/// What a tail follows: a topic's newest records, from a timestamp, with the keys of the last look.
struct Follow {
    topic: String,
    q: MessageQuery,
    since_ms: i64,
    last: Option<HashSet<(i32, i64)>>,
    /// Where the topic's partitions ended just before the last look that read the page.
    ends: Option<Vec<(i32, i64)>>,
}

impl Follow {
    /// One look: the rows that are new since the last one (`None`: nothing new, nothing is sent).
    ///
    /// The page is read only when a partition's end has moved since the last look that read it: a topic nobody writes
    /// to costs two requests a look and not the whole Messages page. The ends are those from before the read, so a
    /// record written while the page was read moves them and is looked for again.
    async fn look<S: Source>(&mut self, s: &Shared<S>) -> Option<(i64, Vec<RecordRow>)> {
        let ends = s.source.log_ends(&self.topic).await;
        if self.last.is_some() && ends.is_some() && ends == self.ends {
            return None;
        }
        // Forgotten until a whole page has been read: a read that fails, or comes back short, is made again at the next
        // look, written to or not.
        self.ends = None;
        let view = s
            .source
            .messages(&self.topic, self.q.clone(), vec![])
            .await?;
        let page_ends: Vec<(i32, i64)> = view
            .head
            .parts
            .iter()
            .map(|p| (p.partition, p.end))
            .collect();
        self.ends = ends.filter(|e| whole(&view.notes, &page_ends, e));
        let keys: HashSet<(i32, i64)> = view.rows.iter().map(|r| (r.partition, r.offset)).collect();
        let since = self.since_ms;
        let mut fresh: Vec<RecordRow> = view
            .rows
            .into_iter()
            .filter(|r| match &self.last {
                Some(prev) => !prev.contains(&(r.partition, r.offset)),
                None => r.timestamp_ms >= since,
            })
            .collect();
        self.last = Some(keys);
        s.source.schemas().decorate_rows(&mut fresh, &self.topic);
        let newest = fresh.iter().map(|r| r.timestamp_ms).max()?;
        self.since_ms = self.since_ms.max(newest);
        Some((self.since_ms, fresh))
    }
}

/// Whether a page read after the partitions ended at `ends` holds everything up to them: it says nothing went wrong
/// (a partition's refused read is a note), and it saw each partition end at least where it ended before the read. Only
/// then may a later look, finding the same ends, skip the read.
fn whole(notes: &[String], page_ends: &[(i32, i64)], ends: &[(i32, i64)]) -> bool {
    notes.is_empty()
        && ends
            .iter()
            .all(|(p, end)| page_ends.iter().any(|(q, seen)| q == p && seen >= end))
}

/// `GET /api/v1/tail/messages?topic=&pace=&since=&partition=&isolation=`: the Messages tail, server-paced
/// (`pace` seconds between looks, 1 to 30) and coalesced: an event only when a look found new rows, its `id` the cursor
/// to resume from (`Last-Event-ID` on a reconnect, else `since`), so a reconnect brings what it missed and nothing twice.
pub(super) async fn tail_messages<S: Source>(
    State(s): State<Shared<S>>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
) -> Response {
    let f = fields(q.as_deref());
    let topic = crate::http::form::text(&f, "topic").to_owned();
    if !valid(&topic) {
        return no_topic(&topic);
    }
    let (mut query, _notes) = MessageQuery::parse(&f);
    if query.key.is_some() || query.offset.is_some() || query.time.is_some() {
        return error(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "A key, an offset or a time asks for a fixed read: only the newest records can be tailed.",
        );
    }
    query.limit = TAIL_WINDOW;
    if s.source.topic_head(&topic).await.is_none() {
        return no_topic(&topic);
    }
    let since = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .or_else(|| field(&f, "since"))
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(0);
    let Ok(permit) = Arc::clone(&s.streams).try_acquire_owned() else {
        return crate::api::busy("The console has as many event streams open as it allows.");
    };
    let pace = crate::tail::stream::pace_of(field(&f, "pace"));
    let follow = Follow {
        topic,
        q: query,
        since_ms: since,
        last: None,
        ends: None,
    };
    let ready = stream::once(std::future::ready(Ok::<Event, Infallible>(
        Event::default().event("ready").data("ok"),
    )));
    let mut every = tokio::time::interval(pace);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let rest = stream::unfold(
        (s, follow, every, permit),
        |(s, mut follow, mut every, permit)| async move {
            loop {
                tokio::select! {
                    () = s.stop.cancelled() => return None,
                    _ = every.tick() => {}
                }
                if let Some((id, rows)) = follow.look(&s).await {
                    let data = serde_json::to_string(&TailRows { rows }).unwrap_or_default();
                    let ev = Event::default().event("rows").id(id.to_string()).data(data);
                    return Some((Ok(ev), (s, follow, every, permit)));
                }
            }
        },
    );
    Sse::new(ready.chain(rest))
        .keep_alive(
            KeepAlive::new()
                .interval(crate::tail::stream::KEEP_ALIVE)
                .text("keep-alive"),
        )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::whole;

    /// The ends are remembered, and later looks skipped, only after a page that read everything up to them.
    #[test]
    fn a_page_that_failed_or_came_back_short_is_read_again_at_the_next_look() {
        let ends = [(0, 5), (1, 9)];
        assert!(whole(&[], &[(0, 5), (1, 9)], &ends));
        // Written to while it was read: it saw more, which the next look finds by the ends having moved.
        assert!(whole(&[], &[(0, 6), (1, 9)], &ends));
        // A partition's read was refused.
        assert!(!whole(
            &["The read was refused.".to_owned()],
            &[(0, 5), (1, 9)],
            &ends
        ));
        // The page's own look at the offsets failed (a partition that did not answer reads 0), or left one out.
        assert!(!whole(&[], &[(0, 5), (1, 0)], &ends));
        assert!(!whole(&[], &[(0, 5)], &ends));
    }
}
