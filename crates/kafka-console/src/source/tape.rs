//! What the Live pages ask of the source: the tape, a request, the clients, the first request, the docks, Home's strip. A live
//! console reads the recorder (and, for a drawer, the topic's config as the broker says it now). A console started without a
//! recorder (a test that wants none) answers an empty tape, honestly.

use super::Live;
use crate::gather;
use crate::model::{
    ClientsView, FirstView, GroupWireView, LiveView, SpokeView, WireDetail, WireQuery, WireRow,
    WireWindow,
};
use crate::recorder::Recorder;
use crate::words::live::Limits as RequestLimits;

/// What the Live pages ask.
pub trait TapePages {
    /// The Live page for the filters in `q`. `hint` names a state for the fixtures only (`paused`, `quiet`, `load`).
    fn live(&self, q: &WireQuery, hint: Option<&str>) -> LiveView;

    /// One request in full, with what the broker says of its topic now (for a refusal's rules). `None`: not on the tape any
    /// more.
    fn request(&self, id: u64) -> impl Future<Output = Option<(WireDetail, RequestLimits)>> + Send;

    /// The clients connected now.
    fn clients(&self) -> ClientsView;

    /// The newest client the broker first heard from, with the address and profile the page says.
    fn first(&self) -> Option<FirstView>;

    /// The last requests that touched a topic, what the tape covers, and the time now.
    fn topic_wire(&self, topic: &str) -> (Vec<WireRow>, WireWindow, i64);

    /// Every client request that touched a group, and what the tape covers.
    fn group_wire(&self, q: &WireQuery) -> GroupWireView;

    /// Home's strip: how many clients the tape knows and when the last request landed; `None` with no recorder.
    fn spoke(&self) -> Option<SpokeView>;

    /// The rows a tail has not sent yet: what changed on the tape after `cursor` under the filters in `q`, and the cursor to
    /// ask from next. A console with no recorder (and a world that does not change) has none.
    fn tail_since(&self, q: &WireQuery, cursor: u64) -> (u64, Vec<WireRow>);
}

impl Live {
    fn tape(&self, q: &WireQuery) -> LiveView {
        let now = kafka_wire::ids::TimestampMs::now().get();
        let mut v = self
            .recorder
            .as_ref()
            .map_or_else(|| Recorder::new().tape(q, now), |r| r.tape(q, now));
        v.listen = self.facts.bootstrap();
        v.started_ms = self.backend.instance().map(|i| i.started_ms);
        v
    }
}

impl TapePages for Live {
    fn live(&self, q: &WireQuery, _hint: Option<&str>) -> LiveView {
        self.tape(q)
    }

    async fn request(&self, id: u64) -> Option<(WireDetail, RequestLimits)> {
        let d = self.recorder.as_ref()?.get(id)?;
        let limits = match d.topics.first() {
            Some((t, _))
                if matches!(
                    kafka_wire::ResponseError::try_from_code(d.row.code),
                    Some(
                        kafka_wire::ResponseError::MessageTooLarge
                            | kafka_wire::ResponseError::InvalidRecord
                    )
                ) =>
            {
                gather::request_limits(&self.backend, t).await
            }
            _ => RequestLimits::default(),
        };
        Some((d, limits))
    }

    fn clients(&self) -> ClientsView {
        self.recorder.as_ref().map_or(
            ClientsView {
                rows: vec![],
                connections: 0,
                now_ms: kafka_wire::ids::TimestampMs::now().get(),
            },
            |r| r.clients(kafka_wire::ids::TimestampMs::now().get()),
        )
    }

    fn first(&self) -> Option<FirstView> {
        let mut v = self.recorder.as_ref()?.first()?;
        v.listen = self.facts.bootstrap();
        v.profile = format!("Kafka {}", self.facts.kafka_major);
        v.produce = crate::words::live::first_produce(&v.listen, &v.client);
        Some(v)
    }

    fn topic_wire(&self, topic: &str) -> (Vec<WireRow>, WireWindow, i64) {
        let q = WireQuery {
            topic: vec![topic.to_owned()],
            hide_idle: false,
            limit: 12,
            ..WireQuery::default()
        };
        let v = self.tape(&q);
        (v.rows, v.window, v.now_ms)
    }

    fn group_wire(&self, q: &WireQuery) -> GroupWireView {
        let ask = WireQuery {
            hide_idle: false,
            limit: 50,
            ..q.clone()
        };
        let all = self.tape(&WireQuery {
            kind: String::new(),
            refused_only: false,
            text: String::new(),
            ..ask.clone()
        });
        let v = self.tape(&ask);
        GroupWireView {
            group: q.group.clone(),
            query: q.clone(),
            rows: v.rows,
            window: v.window,
            now_ms: v.now_ms,
            all: all.matched,
            refused: all.rows.iter().filter(|r| r.class.is_refusal()).count(),
        }
    }

    fn spoke(&self) -> Option<SpokeView> {
        self.recorder.as_ref().map(|r| r.spoke())
    }

    fn tail_since(&self, q: &WireQuery, cursor: u64) -> (u64, Vec<WireRow>) {
        self.recorder
            .as_ref()
            .map_or((cursor, vec![]), |r| r.since(q, cursor))
    }
}
