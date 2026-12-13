//! Create topic: the form at a step (`GET /api/v1/create-topic`), and the create or its check (`POST`).

use axum::Router;
use axum::body::Bytes;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::get;
use serde::Serialize;

use super::{done, invalid, kafka_refused, query};
use crate::api::json;
use crate::calls::{kcat_consume, kcat_produce};
use crate::http::form::{get as field, parse_body, text};
use crate::http::state::Shared;
use crate::model::{CreateRefused, CreateResult, CreateView, Created, Draft, Step, Template};
use crate::source::Source;
use crate::validate::retention_words;

/// `GET /api/v1/create-topic?step=&name=&partitions=&template=&cleanup.policy=&retention.ms=`: the form at a step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct CreateForm {
    pub view: CreateView,
    /// `= 7 d` beside the retention figure, empty when it is not one.
    pub retention_words: String,
    /// The sentence under the title for this step.
    pub sub: String,
}

/// What a create made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct CreatedAnswer {
    pub created: Created,
    /// `retention 7 d`, or the figure.
    pub retention: String,
    /// The two next steps, as terminal commands.
    pub produce: Vec<String>,
    pub consume: Vec<String>,
}

/// What a "Check only" said (200): every check passed and nothing was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct CheckedAnswer {
    pub checked: bool,
    pub partitions: i32,
}

fn draft_of(fresh: Draft, f: &[(String, String)]) -> Draft {
    let mut d = fresh;
    let template = Template::from_id(text(f, "template"));
    let (cleanup, retention) = crate::gather::template_values(template);
    d.template = template;
    text(f, "name").clone_into(&mut d.name);
    if let Some(p) = field(f, "partitions") {
        p.clone_into(&mut d.partitions);
    }
    field(f, "cleanup.policy")
        .unwrap_or(cleanup)
        .clone_into(&mut d.cleanup);
    field(f, "retention.ms")
        .unwrap_or(retention)
        .clone_into(&mut d.retention);
    d
}

fn step_sub(step: Step) -> &'static str {
    match step {
        Step::Name => {
            "Three steps. The call on the right is the one that will be sent; it changes as you type."
        }
        Step::Config => {
            "What the topic does with old records. Kafka's own sentence, the default and when it takes effect sit under each field."
        }
        Step::Review => "Check what will be sent, then create. Nothing exists until you do.",
    }
}

async fn create_form<S: Source>(State(s): State<Shared<S>>, RawQuery(q): RawQuery) -> Response {
    let f = query(q.as_ref());
    let draft = draft_of(s.source.fresh_draft(), &f);
    let view = s
        .source
        .create_form(draft, Step::from_id(text(&f, "step")))
        .await;
    json(
        StatusCode::OK,
        &CreateForm {
            retention_words: retention_words(&view.draft.retention),
            sub: step_sub(view.step).to_owned(),
            view,
        },
    )
}

fn first_error(v: &CreateView) -> String {
    v.errors
        .name
        .clone()
        .or_else(|| v.errors.partitions.clone())
        .or_else(|| v.errors.retention.clone())
        .unwrap_or_else(|| "The form is not complete.".to_owned())
}

/// `POST /api/v1/create-topic` (`mode=check` for "Check only", which sends `validate_only` and makes nothing).
async fn create<S: Source>(State(s): State<Shared<S>>, body: Bytes) -> Response {
    let f = parse_body(&body);
    let draft = draft_of(s.source.fresh_draft(), &f);
    let check = text(&f, "mode") == "check";
    match s.source.create_topic(draft, check).await {
        CreateResult::Created(c) => {
            let words = retention_words(&c.retention);
            done(&CreatedAnswer {
                retention: if words.is_empty() {
                    c.retention.clone()
                } else {
                    format!("retention {}", words.trim_start_matches("= "))
                },
                produce: kcat_produce(&c.address, &c.name),
                consume: kcat_consume(&c.address, &c.name),
                created: c,
            })
        }
        CreateResult::Checked(c) => done(&CheckedAnswer {
            checked: true,
            partitions: c.partitions,
        }),
        CreateResult::Refused(r) => kafka_refused::<CreateRefused>(&r.refusal.clone(), &r),
        CreateResult::Invalid(v) => invalid(&first_error(&v), &v),
    }
}

/// The route of Create topic under `web`.
pub(super) fn routes<S: Source>(web: &crate::http::base::Base) -> Router<Shared<S>> {
    Router::new().route(
        &web.url("/api/v1/create-topic"),
        get(create_form::<S>).post(create::<S>),
    )
}
