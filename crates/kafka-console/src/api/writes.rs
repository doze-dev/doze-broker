//! The topic writes of the React console: Create topic and Produce (`create`, `produce`), Add partitions, Delete records and
//! Delete topic (`admin`), and the one shape of a write's answer they share (as the Config and Data writes do).
//!
//! Each dialog has a GET that answers its view-model for what was typed so far (the call beside the form, the teaching, a
//! button's label: the words are Rust's), and a POST (form-encoded, as the classic forms post, behind the same-origin
//! proof of [`super::guard`]) that does the write through the same `Source` the classic console uses. A POST answers:
//! - `{ outcome: "done", ... }` and what was made (the topic, the record, the new count);
//! - `{ outcome: "refused", code, message, detail }` when Kafka refused: the code Kafka's error name, the message the
//!   broker's own sentence, `detail` the refused state the page draws;
//! - `{ outcome: "invalid", code: "INVALID", message, detail }` when the form could not be sent (a number that is not
//!   one), `detail` the dialog again with its field errors;
//! - `{missing: {code, message}}` when there is no such topic (as the topic lookups answer).
//!
//! Every answer to a write is a 200, as the group writes (`outcome`): a refusal is an answer, not a failure of the
//! request, and Chromium and WebKit log every non-2xx fetch as a console error, which the browser gate rightly forbids.
//! The client's `post` throws a refused or invalid outcome as an `ApiFailure` carrying `detail`.

use axum::Router;
use axum::http::StatusCode;
use axum::response::Response;
use serde::Serialize;

use crate::api::json;
use crate::http::form::parse;
use crate::http::state::Shared;
use crate::model::Refusal;
use crate::source::Source;

pub(crate) mod admin;
pub(crate) mod create;
pub(crate) mod produce;

/// What a write made: the value with `outcome: "done"` beside its fields.
pub(crate) fn done<T: Serialize>(value: &T) -> Response {
    #[derive(Serialize)]
    struct Body<'a, T: Serialize> {
        outcome: &'static str,
        #[serde(flatten)]
        value: &'a T,
    }
    json(
        StatusCode::OK,
        &Body {
            outcome: "done",
            value,
        },
    )
}

/// A refusal with the state the page draws: `{ outcome, code, message, detail }`.
fn refused_with<T: Serialize>(
    outcome: &'static str,
    code: &str,
    message: &str,
    detail: &T,
) -> Response {
    #[derive(Serialize)]
    struct Body<'a, T: Serialize> {
        outcome: &'static str,
        code: &'a str,
        message: &'a str,
        detail: &'a T,
    }
    json(
        StatusCode::OK,
        &Body {
            outcome,
            code,
            message,
            detail,
        },
    )
}

/// Kafka refused: its error name and the broker's sentence, and the state to draw.
pub(crate) fn kafka_refused<T: Serialize>(r: &Refusal, detail: &T) -> Response {
    refused_with("refused", &r.name, &r.message, detail)
}

/// The form could not be sent: its first error, and the dialog again.
pub(crate) fn invalid<T: Serialize>(message: &str, detail: &T) -> Response {
    refused_with("invalid", "INVALID", message, detail)
}

/// No such topic: a 200 `{missing}`, as the topic lookups answer (a 404 would be a console error in Chromium and Safari).
pub(crate) fn no_topic(topic: &str) -> Response {
    let shown: String = topic.chars().take(80).collect();
    crate::api::topics::missing(
        "UNKNOWN_TOPIC_OR_PARTITION",
        &format!("There is no topic called {shown}."),
    )
}

pub(crate) fn query(q: Option<&String>) -> Vec<(String, String)> {
    parse(q.map_or("", String::as_str))
}

/// The routes of the topic writes under `web`.
pub(super) fn routes<S: Source>(web: &crate::http::base::Base) -> Router<Shared<S>> {
    create::routes(web)
        .merge(produce::routes(web))
        .merge(admin::routes(web))
}
