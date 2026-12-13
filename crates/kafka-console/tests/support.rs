//! Shared by the integration tests: a console over the fixtures, driven with `Router::oneshot`, and the address of every GET
//! endpoint, for the tests that read them all (the planted-secret test among them).
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, header};
use http_body_util::BodyExt;
use kafka_console::http::app::console as router;
use kafka_console::http::base::Base;
use kafka_console::http::state::{Shared, State};
use kafka_console::market::Market;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

/// A router over the fixtures with the given prefix and allowed hosts.
pub fn app(prefix: &str, allow: &[&str]) -> (Router, Shared<Market>) {
    let state = State::new(
        Market,
        &Base::new(prefix),
        allow.iter().map(|s| (*s).to_owned()).collect(),
        CancellationToken::new(),
    );
    (router(state.clone()), state)
}

pub const HOST: &str = "127.0.0.1:9093";

/// A GET with the right Host.
pub fn get(path: &str) -> Request<Body> {
    Request::builder()
        .uri(path)
        .header(header::HOST, HOST)
        .body(Body::empty())
        .unwrap()
}

/// A POST that proves it came from the console's own pages.
pub fn post(path: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header(header::HOST, HOST)
        .header(header::ORIGIN, format!("http://{HOST}"))
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

/// Sends `req` and reads the whole answer.
pub async fn send(app: &Router, req: Request<Body>) -> (Response<Body>, String) {
    let res = app.clone().oneshot(req).await.unwrap();
    let (parts, body) = res.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    let text = String::from_utf8_lossy(&bytes).into_owned();
    (Response::from_parts(parts, Body::empty()), text)
}

/// The head of the answer, the body unread (for a stream, which has no end).
pub async fn head(app: &Router, req: Request<Body>) -> Response<Body> {
    app.clone().oneshot(req).await.unwrap()
}

/// The local URLs a page links to or loads: every `href` and `src` that starts with a slash.
pub fn local_links(html: &str) -> Vec<String> {
    let mut out = Vec::new();
    for attr in ["href=\"", "src=\""] {
        let mut rest = html;
        while let Some(at) = rest.find(attr) {
            rest = &rest[at + attr.len()..];
            let end = rest.find('"').unwrap();
            let url = &rest[..end];
            if url.starts_with('/') {
                out.push(url.replace("&amp;", "&"));
            }
        }
    }
    out
}

/// A GET as the React app's fetch client sends it (the API asks for `X-Console: 1`).
pub fn api_get(path: &str) -> Request<Body> {
    let mut req = get(path);
    req.headers_mut()
        .insert("x-console", header::HeaderValue::from_static("1"));
    req
}

/// Every GET endpoint, with the queries worth reading.
pub const GET_PATHS: &[&str] = &[
    "/api/v1/home",
    "/api/v1/connect",
    "/api/v1/shell",
    "/api/v1/jump",
    "/api/v1/jump?q=or",
    // The topic writes and the Config tab (the worlds of the tests have `orders`).
    "/api/v1/create-topic",
    "/api/v1/create-topic?step=review&name=fresh&partitions=2",
    "/api/v1/topics/orders/produce",
    "/api/v1/topics/orders/produce?key=k&value=v&hn0=a&hv0=b",
    "/api/v1/topics/orders/add-partitions",
    "/api/v1/topics/orders/delete-records?partition=0",
    "/api/v1/topics/orders/delete",
    "/api/v1/topics/orders/config",
    "/api/v1/topics/orders/config/edit?key=retention.ms",
    "/api/v1/topics/orders/config/edit?key=cleanup.policy",
    "/api/v1/topics/orders/config/edit?key=min.compaction.lag.ms",
    "/api/v1/topics/orders/config/reset?key=retention.ms",
    // Groups: the addresses that answer whatever groups the broker has (those of one group are
    // `groups::GROUP_GET_PATHS`, over the fixtures' groups).
    "/api/v1/groups",
    "/api/v1/groups?q=pay&state=stable&state=empty",
    // Live. The tail (`/api/v1/tail/live`) is a stream that never ends: its own tests read it.
    "/api/v1/live",
    "/api/v1/live?refused=1&idle=0&client=orders&api=Produce&topic=orders",
    "/api/v1/live?lab=all",
    "/api/v1/live/clients",
    "/api/v1/live/first",
    "/api/v1/live/topic-wire?topic=orders",
    "/api/v1/live/group-wire?group=fulfilment",
    // The Topics pages. Messages and a record are not here: showing a record's key, value and headers is their job.
    "/api/v1/topics",
    "/api/v1/topics?q=or&internal=1",
    "/api/v1/topics/orders",
    "/api/v1/topics/orders/consumers",
    "/api/v1/topics/orders/log",
    "/api/v1/topics/orders/producers",
    "/api/v1/settings",
    "/api/v1/settings/edit?key=log.retention.ms",
    "/api/v1/access",
    "/api/v1/access?state=secured",
    "/api/v1/access/acls/new?type=topic&name=orders&principal=User:orders",
    "/api/v1/access/acls/delete?type=topic&name=orders&pattern=literal&principal=User:orders&host=*&op=write&perm=allow",
    // The Lab's other GETs answer LAB_OFF where the Lab is not installed (the fixtures, a broker with --lab=false); their tests
    // are in api/lab_tests.rs and the browser gate.
    "/api/v1/lab",
    "/api/v1/lab/guide",
    // 10d: the list says why there is no registry; the rest are read over one in tests/live_api_schemas*.rs.
    "/api/v1/schemas",
    // The Data page and what Empty topic will remove.
    "/api/v1/data",
    "/api/v1/data/empty?topic=orders",
];

/// The GET addresses of one group, over the fixtures' world (`analytics`, `fulfilment`, `search-indexer`); the tests read
/// them all.
pub const GROUP_GET_PATHS: &[&str] = &[
    "/api/v1/groups/search-indexer",
    "/api/v1/groups/analytics?expiring=1",
    "/api/v1/groups/fulfilment/story",
    "/api/v1/groups/analytics/reset?topic=orders&to=earliest",
    "/api/v1/groups/search-indexer/delete",
    "/api/v1/groups/analytics/offsets/delete",
];
