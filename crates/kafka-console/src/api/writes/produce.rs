//! Produce: the dialog for what was typed (`GET /api/v1/topics/{topic}/produce`), and the record written (`POST`).

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::get;
use serde::Serialize;

use super::{done, invalid, kafka_refused, no_topic, query};
use crate::api::json;
use crate::api::schemas::try_it::{Encoded, encode_with, schema_choice};
use crate::http::form::{parse_body, text};
use crate::http::state::Shared;
use crate::model::{
    ProduceInput, ProduceRefused, ProduceResult, ProduceView, Produced, Span, Teach,
};
use crate::source::Source;
use crate::words::phrases::{acked, clock_ms};
use crate::words::write as write_words;

/// The most header rows a produce carries (as the classic dialog).
const MOST_HEADERS: usize = 8;

/// `GET /api/v1/topics/{topic}/produce?partition=&key=&value=&acks=&hn0=&hv0=...`: the dialog for what was typed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct ProduceForm {
    pub view: ProduceView,
    pub acks_teach: Teach,
    pub key_help: Vec<Span>,
    /// The subjects a value may be encoded with (none without a registry).
    pub subjects: Vec<String>,
    /// The one the dialog starts on: `<topic>-value` when it exists.
    pub suggested: Option<String>,
    /// The value encoded with the chosen schema: what will be sent, or why it does not fit.
    pub encoded: Option<Encoded>,
}

/// A record the broker took (200), with the sentences of the banner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct ProducedAnswer {
    pub produced: Produced,
    /// `22:14:41.208` (UTC).
    pub clock: String,
    /// `acknowledged after the flush (acks -1)`.
    pub acked: String,
    /// Is it visible to read_committed: the lead and the sentence after it.
    pub visible_lead: String,
    pub visible: String,
}

/// A refused produce (the `detail` of a refused outcome).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct ProduceRefusedAnswer {
    pub refused: ProduceRefused,
    /// The sentence under the topic's name.
    pub sentence: String,
}

fn produce_input(f: &[(String, String)]) -> ProduceInput {
    let headers = (0..MOST_HEADERS)
        .map(|i| {
            (
                text(f, &format!("hn{i}")).to_owned(),
                text(f, &format!("hv{i}")).to_owned(),
            )
        })
        .filter(|(n, v)| !n.is_empty() || !v.is_empty())
        .collect();
    ProduceInput {
        partition: text(f, "partition").to_owned(),
        key: text(f, "key").to_owned(),
        value: text(f, "value").to_owned(),
        headers,
        acks: text(f, "acks").to_owned(),
        encoded: None,
    }
}

async fn produce_form<S: Source>(
    State(s): State<Shared<S>>,
    Path(topic): Path<String>,
    RawQuery(q): RawQuery,
) -> Response {
    let fields = query(q.as_ref());
    let input = produce_input(&fields);
    let Some(view) = s.source.produce_form(&topic, &input).await else {
        return no_topic(&topic);
    };
    let subjects = s
        .source
        .schemas()
        .registry()
        .map(|r| r.subjects("", false, false))
        .unwrap_or_default();
    let wanted = format!("{topic}-value");
    let suggested = subjects.iter().find(|x| **x == wanted).cloned();
    let encoded = schema_choice(&fields)
        .filter(|_| !input.value.trim().is_empty())
        .map(|choice| match encode_with(&s, &choice, &input.value) {
            Ok((e, _)) => e,
            Err(why) => Encoded {
                ok: false,
                error: Some(why),
                id: 0,
                version: 0,
                kind: String::new(),
                subject: choice.0,
                size: 0,
                hex: String::new(),
                json: None,
            },
        });
    json(
        StatusCode::OK,
        &ProduceForm {
            acks_teach: write_words::acks_teach(view.transaction.as_deref()),
            key_help: write_words::key_help(&view),
            view,
            subjects,
            suggested,
            encoded,
        },
    )
}

fn visibility(p: &Produced) -> (String, String) {
    let n = kafka_broker::amounts::number;
    let v = &p.visibility;
    if p.row.committed {
        (
            "Yes, to both isolation levels.".to_owned(),
            format!(
                "{}-{} has no open transaction below this record: its last stable offset is {} and its high watermark {}. A consumer reading read_committed gets offset {} as soon as it asks.",
                p.topic,
                p.partition,
                n(v.last_stable),
                n(v.high_watermark),
                n(p.offset)
            ),
        )
    } else {
        (
            "To read_uncommitted now; to read_committed when the transaction ends.".to_owned(),
            format!(
                "{}-{} has an open transaction: its last stable offset is {}, below this record at {}. A consumer reading read_committed does not get the record until the transaction commits or aborts; the high watermark is {}.",
                p.topic,
                p.partition,
                n(v.last_stable),
                n(p.offset),
                n(v.high_watermark)
            ),
        )
    }
}

async fn produce<S: Source>(
    State(s): State<Shared<S>>,
    Path(topic): Path<String>,
    body: Bytes,
) -> Response {
    let fields = parse_body(&body);
    let mut input = produce_input(&fields);
    if let Some(choice) = schema_choice(&fields) {
        match encode_with(&s, &choice, &input.value) {
            Ok((_, bytes)) => input.encoded = Some(bytes),
            Err(why) => {
                let Some(view) = s.source.produce_form(&topic, &input).await else {
                    return no_topic(&topic);
                };
                return invalid(&why, &view);
            }
        }
    }
    match s.source.produce(&topic, &input).await {
        ProduceResult::Sent(p) => {
            let (visible_lead, visible) = visibility(&p);
            done(&ProducedAnswer {
                clock: clock_ms(p.timestamp_ms),
                acked: acked(p.acks).to_owned(),
                visible_lead,
                visible,
                produced: *p,
            })
        }
        ProduceResult::Refused(r) => {
            let sentence = if r.view.compacts {
                "A compacted topic keeps the latest record for every key. Without a key a record has nothing to be the latest of."
            } else {
                "The record was not written. No offset was used."
            };
            kafka_refused(
                &r.refusal,
                &ProduceRefusedAnswer {
                    sentence: sentence.to_owned(),
                    refused: (*r).clone(),
                },
            )
        }
        ProduceResult::Invalid(v) => {
            let e = &v.errors;
            let first = e
                .partition
                .clone()
                .or_else(|| e.acks.clone())
                .or_else(|| e.key.clone())
                .unwrap_or_else(|| "The form is not complete.".to_owned());
            invalid(&first, &v)
        }
        ProduceResult::NoTopic => no_topic(&topic),
    }
}

/// The route of Produce under `web`.
pub(super) fn routes<S: Source>(web: &crate::http::base::Base) -> Router<Shared<S>> {
    Router::new().route(
        &web.url("/api/v1/topics/{topic}/produce"),
        get(produce_form::<S>).post(produce::<S>),
    )
}
