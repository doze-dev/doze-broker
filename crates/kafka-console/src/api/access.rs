//! The Access page's API: the page (`GET /api/v1/access`), the Create ACL dialog's call for what was typed
//! (`GET /api/v1/access/acls/new?...`) and its write (`POST /api/v1/access/acls/new`), the Delete ACL dialog with what the broker
//! decides afterwards (`GET /api/v1/access/acls/delete?...`) and its write (`POST /api/v1/access/acls/delete`). The writes are
//! CreateAcls and DeleteAcls as the console's principal through the classic console's own paths; a refusal is Kafka's words.
//! Nothing here can hold a secret: a user is a name, its mechanisms and its iteration counts.

use axum::body::Bytes;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde::{Deserialize, Serialize};

use super::{error, json};
use crate::gather::access::dialogs::{AclFields, entry_of, input_of, missing};
use crate::http::state::Shared;
use crate::model::{
    AccessView, AclCreateResult, AclCreateView, AclDeleteResult, AclDeleteView, AclEntry,
};
use crate::source::Source;
use crate::words::acl::{KINDS, OPERATIONS};

/// A choice of a list of the ACL form: the word the form carries, Kafka's label, its wire number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct AclChoice {
    pub value: String,
    pub label: String,
    pub wire: String,
    pub number: i8,
}

/// `GET /api/v1/access`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
pub(crate) struct AccessResponse {
    pub access: AccessView,
    /// The resource types and the operations, for the form's lists and the table's labels.
    pub kinds: Vec<AclChoice>,
    pub operations: Vec<AclChoice>,
}

fn choices(list: &[(&str, &str, &str, i8)]) -> Vec<AclChoice> {
    list.iter()
        .map(|(v, l, w, n)| AclChoice {
            value: (*v).to_owned(),
            label: (*l).to_owned(),
            wire: (*w).to_owned(),
            number: *n,
        })
        .collect()
}

/// What the ACL dialogs post: the ACL, in the form's words.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct AclPost {
    #[serde(rename = "type")]
    pub kind: String,
    pub name: String,
    pub pattern: String,
    pub principal: String,
    pub host: String,
    pub op: String,
    pub perm: String,
}

impl AclPost {
    fn fields(&self) -> AclFields<'_> {
        AclFields {
            kind: &self.kind,
            name: &self.name,
            pattern: &self.pattern,
            principal: &self.principal,
            host: &self.host,
            op: &self.op,
            perm: &self.perm,
        }
    }

    fn of_query(q: Option<&str>) -> Self {
        let f = crate::http::form::parse(q.unwrap_or(""));
        let t = |k: &str| crate::http::form::text(&f, k).to_owned();
        Self {
            kind: t("type"),
            name: t("name"),
            pattern: t("pattern"),
            principal: t("principal"),
            host: t("host"),
            op: t("op"),
            perm: t("perm"),
        }
    }
}

/// What a Create ACL submit came to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum AclCreateOutcome {
    Created,
    /// A field is missing: the dialog with the sentence.
    Invalid {
        form: AclCreateView,
    },
    /// Kafka said no: the dialog with its words.
    Refused {
        form: AclCreateView,
    },
}

/// What a Set quota or Remove quota submit came to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum QuotaOutcome {
    Done,
    /// Kafka said no, in its words.
    Refused {
        #[serde(with = "crate::api::settings::refusal_one")]
        #[cfg_attr(test, ts(as = "crate::api::settings::KafkaRefusal"))]
        refused: crate::model::Refusal,
    },
}

/// `POST /api/v1/access/quotas`: one quota set or removed, as AlterClientQuotas from the console.
pub(super) async fn quota<S: Source>(State(s): State<Shared<S>>, body: Bytes) -> Response {
    let Ok(p) = serde_json::from_slice::<crate::gather::quotas::QuotaPost>(&body) else {
        return error(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "The quota was not in the form the console sends.",
        );
    };
    let outcome = match s.source.quota_alter(&p).await {
        Ok(()) => QuotaOutcome::Done,
        Err(refused) => QuotaOutcome::Refused { refused },
    };
    json(StatusCode::OK, &outcome)
}

/// What a Delete ACL submit came to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum AclDeleteOutcome {
    Deleted,
    /// The ACL is no longer there.
    Gone {
        form: AclDeleteView,
    },
    Refused {
        form: AclDeleteView,
    },
}

pub(super) async fn page<S: Source>(State(s): State<Shared<S>>, RawQuery(q): RawQuery) -> Response {
    // `?state=secured` is read by the fixtures only; a live broker decides by its data.
    let f = crate::http::form::parse(q.as_deref().unwrap_or(""));
    json(
        StatusCode::OK,
        &AccessResponse {
            access: s.source.access(crate::http::form::get(&f, "state")).await,
            kinds: choices(&KINDS),
            operations: choices(&OPERATIONS),
        },
    )
}

pub(super) async fn create_form<S: Source>(
    State(s): State<Shared<S>>,
    RawQuery(q): RawQuery,
) -> Response {
    let p = AclPost::of_query(q.as_deref());
    json(StatusCode::OK, &s.source.acl_create_form(&p.fields()))
}

fn posted(body: &[u8]) -> Option<AclPost> {
    serde_json::from_slice::<AclPost>(body).ok()
}

fn not_posted() -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        "The ACL was not in the form the console sends.",
    )
}

pub(super) async fn create<S: Source>(State(s): State<Shared<S>>, body: Bytes) -> Response {
    let Some(p) = posted(&body) else {
        return not_posted();
    };
    let outcome = match s.source.acl_create(&p.fields()).await {
        AclCreateResult::Created => AclCreateOutcome::Created,
        AclCreateResult::Invalid(v) => AclCreateOutcome::Invalid { form: *v },
        AclCreateResult::Refused(v) => AclCreateOutcome::Refused { form: *v },
    };
    json(StatusCode::OK, &outcome)
}

/// The ACL the fields name, if they name one.
fn target(p: &AclPost) -> Option<AclEntry> {
    let e = entry_of(&input_of(&p.fields()));
    missing(&e).is_none().then_some(e)
}

fn no_acl() -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
        "That does not name an ACL: it needs the resource, the principal and the operation.",
    )
}

pub(super) async fn delete_form<S: Source>(
    State(s): State<Shared<S>>,
    RawQuery(q): RawQuery,
) -> Response {
    match target(&AclPost::of_query(q.as_deref())) {
        Some(e) => json(StatusCode::OK, &s.source.acl_delete_form(e).await),
        None => no_acl(),
    }
}

pub(super) async fn delete<S: Source>(State(s): State<Shared<S>>, body: Bytes) -> Response {
    let Some(p) = posted(&body) else {
        return not_posted();
    };
    let Some(e) = target(&p) else {
        return no_acl();
    };
    let outcome = match s.source.acl_delete(e).await {
        AclDeleteResult::Deleted => AclDeleteOutcome::Deleted,
        AclDeleteResult::Gone(v) => AclDeleteOutcome::Gone { form: *v },
        AclDeleteResult::Refused(v) => AclDeleteOutcome::Refused { form: *v },
    };
    json(StatusCode::OK, &outcome)
}
